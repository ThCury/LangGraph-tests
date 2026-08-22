import type { Enlace } from "../../events/runEvents";
import { LIMITE_SILENCIO_MS, type FaseEnvelope } from "../../state/runPhase";
import type { SystemStatus } from "../../types";
import { formatDuration, formatarCronometro, formatarHa, tokenCount } from "../../utils/format";

interface Props {
  envelope: FaseEnvelope;
  enlace: Enlace;
  sistema: SystemStatus | null;
  acoes?: React.ReactNode;
}

type Aparencia = "fila" | "rodando" | "erro" | "humano" | "ok" | "neutro";

interface Conteudo {
  aparencia: Aparencia;
  icone: string;
  titulo: string;
  numeros: React.ReactNode;
  animar?: boolean;
}

/** Diz, em uma frase e com números, o que está acontecendo agora.
 *
 * A regra que orienta o componente: o sinal mais forte da tela é a fase, nunca o
 * indicador de conexão. Antes era o contrário — o rótulo "tempo real conectado" ficava
 * verde enquanto a execução não saía do lugar, e era exatamente essa combinação
 * (verde + tela imóvel) que fazia parecer que a interface tinha travado.
 */
function conteudoDaFase(envelope: FaseEnvelope, sistema: SystemStatus | null): Conteudo {
  const { fase } = envelope;
  switch (fase.tipo) {
    case "otimista":
      return {
        aparencia: "neutro",
        icone: "",
        titulo: "Enviando para a fila…",
        numeros: <span>aguardando confirmação da API</span>,
        animar: true,
      };
    case "enfileirada":
      return {
        aparencia: "fila",
        icone: "⇥",
        titulo: "Na fila do RabbitMQ",
        numeros: (
          <>
            <span>
              há <b className="relogio">{formatarCronometro(fase.msFila)}</b>
            </span>
            {fase.aFrente !== null ? (
              <span>
                <b>{fase.aFrente}</b> {fase.aFrente === 1 ? "mensagem" : "mensagens"} na fila
              </span>
            ) : null}
            {fase.consumidores !== null ? (
              <span>
                <b>{fase.consumidores}</b>{" "}
                {fase.consumidores === 1 ? "worker conectado" : "workers conectados"}
              </span>
            ) : (
              <span className="muted">não foi possível verificar a fila</span>
            )}
          </>
        ),
      };
    case "sem-worker":
      // Nada pulsa aqui: um pulso afirmaria progresso que não existe.
      return {
        aparencia: "erro",
        icone: "⊘",
        titulo: "Nenhum worker conectado",
        numeros: (
          <>
            <span>
              na fila há <b className="relogio">{formatarCronometro(fase.msFila)}</b>
            </span>
            <span>a execução não vai começar até um worker subir</span>
          </>
        ),
      };
    case "broker-offline":
      return {
        aparencia: "erro",
        icone: "⚠",
        titulo: "Broker indisponível",
        numeros: (
          <>
            <span>a execução foi salva, mas não chegou à fila</span>
            {sistema?.broker.error ? (
              <span className="muted">{sistema.broker.error}</span>
            ) : null}
          </>
        ),
      };
    case "worker-ocupado":
      return {
        aparencia: "fila",
        icone: "◴",
        titulo: "Worker conectado, mas ocupado",
        numeros: (
          <>
            <span>
              na fila há <b className="relogio">{formatarCronometro(fase.msFila)}</b>
            </span>
            <span>
              <b>{fase.consumidores}</b> conectado(s), nenhum livre
            </span>
          </>
        ),
      };
    case "iniciando":
      return {
        aparencia: "rodando",
        icone: "▶",
        titulo: "Worker assumiu · preparando o grafo",
        numeros: (
          <span>
            esperou <b>{formatDuration(fase.msFila)}</b> na fila
          </span>
        ),
        animar: true,
      };
    case "executando":
      return {
        aparencia: "rodando",
        icone: "●",
        titulo: fase.estados.join(", ") || "Executando",
        numeros: (
          <>
            {fase.volta > 1 ? (
              <span>
                <b>{fase.volta}ª</b> volta
              </span>
            ) : null}
            {fase.tentativa > 1 ? (
              <span>
                tentativa <b>{fase.tentativa}</b>
              </span>
            ) : null}
            {fase.msNoEstado !== null ? (
              <span>
                neste estado há <b className="relogio">{formatarCronometro(fase.msNoEstado)}</b>
              </span>
            ) : null}
          </>
        ),
        animar: true,
      };
    case "aguardando-aprovacao":
      return {
        aparencia: "humano",
        icone: "👤",
        titulo: "Aguardando sua aprovação",
        numeros: (
          <span>
            há <b className="relogio">{formatarCronometro(fase.msEsperando)}</b>
          </span>
        ),
      };
    case "cancelando":
      return {
        aparencia: "fila",
        icone: "⊘",
        titulo: "Cancelamento solicitado",
        numeros: <span>a chamada atual pode terminar antes de parar</span>,
      };
    case "concluida":
      return {
        aparencia: "ok",
        icone: "✓",
        titulo: fase.desfecho ? `Concluída · ${fase.desfecho}` : "Concluída",
        numeros: (
          <span>
            em <b>{formatDuration(fase.ms ?? undefined)}</b>
          </span>
        ),
      };
    case "falhou":
      return {
        aparencia: "erro",
        icone: "✕",
        titulo: fase.estado ? `Falhou em ${fase.estado}` : "Execução falhou",
        numeros: <span>{fase.mensagem ?? "sem detalhe do erro"}</span>,
      };
    case "cancelada":
      return {
        aparencia: "neutro",
        icone: "⊘",
        titulo: "Cancelada",
        numeros: <span>a execução foi interrompida</span>,
      };
  }
}

function ressalva(envelope: FaseEnvelope, enlace: Enlace): string | null {
  if (enlace.estado === "reconectando") {
    const segundos = Math.round(enlace.proximaEmMs / 1_000);
    return `Reconectando ao tempo real (tentativa ${enlace.tentativa}${
      segundos ? `, nova tentativa em ${segundos} s` : ""
    }) — os números podem estar atrasados.`;
  }
  if (!envelope.ativa) return null;
  if (envelope.silencioMs !== null && envelope.silencioMs > LIMITE_SILENCIO_MS) {
    return `Sem sinal ${formatarHa(envelope.silencioMs)} — o estado atual pode estar aguardando o modelo.`;
  }
  return null;
}

export function PhaseCard({ envelope, enlace, sistema, acoes }: Props) {
  const conteudo = conteudoDaFase(envelope, sistema);
  const aviso = ressalva(envelope, enlace);
  const mortos = sistema?.broker.dead_letter_ready ?? 0;

  return (
    <section className={`fase fase--${conteudo.aparencia}`} aria-live="polite">
      <div className="fase__corpo">
        <div className="fase__titulo">
          {conteudo.animar && !conteudo.icone ? (
            <span className="spinner" aria-hidden />
          ) : (
            <span aria-hidden>{conteudo.icone}</span>
          )}
          <span>{conteudo.titulo}</span>
        </div>
        <div className="fase__numeros">{conteudo.numeros}</div>
        {aviso ? (
          <div className="fase__ressalva">
            <span aria-hidden>⚠</span>
            {aviso}
          </div>
        ) : null}
        {mortos > 0 ? (
          <div className="fase__ressalva">
            <span aria-hidden>⚠</span>
            {tokenCount(mortos)} mensagem(ns) na fila morta — alguma execução foi rejeitada.
          </div>
        ) : null}
      </div>
      {acoes ? <div className="fase__acoes">{acoes}</div> : null}
    </section>
  );
}
