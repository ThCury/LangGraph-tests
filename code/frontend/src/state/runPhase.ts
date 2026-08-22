import type { Enlace } from "../events/runEvents";
import type { NodeAttempt, PipelineRun, SystemStatus } from "../types";
import { esperaNaFila } from "../utils/format";

/** Em que ponto a execução está, do ponto de vista de quem está olhando a tela.
 *
 * `status` da execução responde "o que o servidor registrou". Esta função responde
 * "o que eu devo dizer ao usuário agora" — que é diferente: `queued` com zero
 * consumidores no broker não é "na fila", é "isto não vai começar".
 *
 * Função pura de propósito: é a peça com mais regra de negócio da interface e a que
 * mais precisa de teste.
 */
export type Fase =
  | { tipo: "otimista" }
  | { tipo: "enfileirada"; msFila: number; aFrente: number | null; consumidores: number | null }
  | { tipo: "sem-worker"; msFila: number }
  | { tipo: "broker-offline"; msFila: number }
  | { tipo: "worker-ocupado"; msFila: number; consumidores: number }
  | { tipo: "iniciando"; msFila: number }
  | { tipo: "executando"; estados: string[]; msNoEstado: number | null; tentativa: number; volta: number }
  | { tipo: "aguardando-aprovacao"; msEsperando: number }
  | { tipo: "cancelando" }
  | { tipo: "concluida"; desfecho: string | null; ms: number | null }
  | { tipo: "falhou"; mensagem: string | null; estado: string | null }
  | { tipo: "cancelada" };

export interface FaseEnvelope {
  fase: Fase;
  /** Milissegundos desde o último byte recebido pelo canal, quando a fase é ativa. */
  silencioMs: number | null;
  ativa: boolean;
}

const ATIVAS = new Set(["queued", "running", "waiting_approval", "cancelling"]);

/** Acima disto vale avisar que faz tempo que nada chega. */
export const LIMITE_SILENCIO_MS = 25_000;

/** Tempo na fila a partir do qual "worker ocupado" é mais informativo que "na fila". */
const FILA_LONGA_MS = 60_000;

export function derivarFase(
  run: PipelineRun | undefined,
  attempts: NodeAttempt[],
  sistema: SystemStatus | null,
  enlace: Enlace,
  agora: number,
): FaseEnvelope {
  if (!run) return { fase: { tipo: "otimista" }, silencioMs: null, ativa: true };

  const ativa = ATIVAS.has(run.status);
  const silencioMs =
    ativa && (enlace.estado === "ativo" || enlace.estado === "silencioso" || enlace.estado === "sem-sinal")
      ? enlace.silencioMs
      : null;
  const msFila = esperaNaFila(run.created_at, run.started_at, agora) ?? 0;

  const fase = ((): Fase => {
    switch (run.status) {
      case "queued":
        return faseDaFila(msFila, sistema);
      case "running":
        return faseRodando(run, attempts, msFila, agora);
      case "waiting_approval":
        return {
          tipo: "aguardando-aprovacao",
          msEsperando: run.started_at ? agora - Date.parse(run.started_at) : 0,
        };
      case "cancelling":
        return { tipo: "cancelando" };
      case "completed":
        return {
          tipo: "concluida",
          desfecho: desfechoDe(attempts),
          ms: run.duration_ms ?? null,
        };
      case "failed":
        return {
          tipo: "falhou",
          mensagem: run.error?.message ?? null,
          estado: estadoQueFalhou(attempts),
        };
      case "cancelled":
        return { tipo: "cancelada" };
      default:
        return { tipo: "executando", estados: run.current_nodes, msNoEstado: null, tentativa: 1, volta: 1 };
    }
  })();

  return { fase, silencioMs, ativa };
}

function faseDaFila(msFila: number, sistema: SystemStatus | null): Fase {
  const broker = sistema?.broker;
  if (broker && !broker.reachable) return { tipo: "broker-offline", msFila };
  // Zero consumidores é a informação decisiva: sem worker conectado, esperar não resolve.
  if (broker && broker.consumers === 0) return { tipo: "sem-worker", msFila };
  // Mas consumidor conectado não é o mesmo que progresso: com prefetch 1, um worker preso
  // numa chamada longa deixa a mensagem na fila com consumidor vivo.
  if (broker && (broker.consumers ?? 0) > 0 && msFila > FILA_LONGA_MS) {
    return { tipo: "worker-ocupado", msFila, consumidores: broker.consumers ?? 0 };
  }
  return {
    tipo: "enfileirada",
    msFila,
    aFrente: broker?.messages_ready ?? null,
    consumidores: broker?.consumers ?? null,
  };
}

function faseRodando(
  run: PipelineRun,
  attempts: NodeAttempt[],
  msFila: number,
  agora: number,
): Fase {
  if (!attempts.length && !run.current_nodes.length) return { tipo: "iniciando", msFila };
  const atuais = run.current_nodes.length
    ? run.current_nodes
    : ultimoEstado(attempts) ?? [];
  if (!atuais.length) return { tipo: "iniciando", msFila };
  const emCurso = attempts
    .filter((item) => atuais.includes(item.node) || atuais.includes(item.node_id ?? ""))
    .sort((a, b) => cronologico(b) - cronologico(a))[0];
  const inicio = emCurso?.started_at ? Date.parse(emCurso.started_at) : null;
  return {
    tipo: "executando",
    estados: atuais,
    msNoEstado: inicio ? Math.max(0, agora - inicio) : null,
    tentativa: emCurso?.attempt ?? 1,
    volta: emCurso?.visit ?? 1,
  };
}

/** Instante de início, com `execution_seq` apenas como desempate.
 *
 * `execution_seq` não é cronológico num ciclo: ele codifica visita e posição do estado,
 * então um estado final visitado uma vez recebe número menor que um estado de agente na
 * terceira volta.
 */
function cronologico(item: NodeAttempt): number {
  const inicio = item.started_at ? Date.parse(item.started_at) : Number.NaN;
  return Number.isNaN(inicio) ? (item.execution_seq ?? 0) : inicio;
}

function ultimoEstado(attempts: NodeAttempt[]): string[] | null {
  const ultimo = [...attempts].sort((a, b) => cronologico(b) - cronologico(a))[0];
  return ultimo ? [ultimo.node] : null;
}

function desfechoDe(attempts: NodeAttempt[]): string | null {
  // O estado final grava o desfecho na própria resposta; é assim que "recusado" chega à
  // tela como uma conclusão nomeada e não como erro.
  for (const item of [...attempts].reverse()) {
    const resposta = item.answer;
    if (resposta && typeof resposta === "object" && "desfecho" in resposta) {
      const valor = (resposta as { desfecho?: unknown }).desfecho;
      if (typeof valor === "string") return valor;
    }
  }
  return null;
}

function estadoQueFalhou(attempts: NodeAttempt[]): string | null {
  const falha = [...attempts]
    .reverse()
    .find((item) => item.status === "failed" || item.status === "invalid_response");
  return falha?.node ?? null;
}

/** Intervalo de poll adequado à fase, em milissegundos.
 *
 * Na fila o poll é o mecanismo **primário**, não uma rede de segurança: entre
 * `pipeline_queued` e `pipeline_started` o servidor não emite evento nenhum, então o
 * stream fica legitimamente mudo e só o poll pode mover a tela.
 */
export function intervaloDePoll(envelope: FaseEnvelope): number | null {
  if (!envelope.ativa) return null;
  switch (envelope.fase.tipo) {
    case "otimista":
      return 1_500;
    case "enfileirada":
    case "sem-worker":
    case "worker-ocupado":
    case "broker-offline":
    case "cancelando":
      return 3_000;
    case "aguardando-aprovacao":
      return 15_000;
    default:
      return envelope.silencioMs !== null && envelope.silencioMs > LIMITE_SILENCIO_MS
        ? 5_000
        : 10_000;
  }
}
