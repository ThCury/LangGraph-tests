import type { RunEvent } from "../types";
import { formatDuration, tokenCount } from "../utils/format";

export type Tom = "fila" | "rodando" | "ok" | "aviso" | "erro" | "humano" | "neutro";

export interface Apresentacao {
  icone: string;
  tom: Tom;
  titulo: string;
  detalhe?: string;
  /** Eventos de alto volume, colapsados por padrão na linha do tempo. */
  ruido?: boolean;
}

function texto(dados: Record<string, unknown>, chave: string): string | null {
  const valor = dados[chave];
  return typeof valor === "string" ? valor : null;
}

function numero(dados: Record<string, unknown>, chave: string): number | null {
  const valor = dados[chave];
  return typeof valor === "number" ? valor : null;
}

function usoTotal(dados: Record<string, unknown>): number | null {
  const uso = dados.usage;
  if (uso && typeof uso === "object" && "total_tokens" in uso) {
    const valor = (uso as { total_tokens?: unknown }).total_tokens;
    if (typeof valor === "number") return valor;
  }
  return null;
}

function mensagemDeErro(dados: Record<string, unknown>): string | null {
  const erro = dados.error;
  if (typeof erro === "string") return erro;
  if (erro && typeof erro === "object" && "message" in erro) {
    const valor = (erro as { message?: unknown }).message;
    if (typeof valor === "string") return valor;
  }
  return null;
}

/** Traduz um evento em algo legível.
 *
 * O fallback é obrigatório, não uma cortesia: o servidor emite tipos que não estão no
 * enum declarado (`pipeline_resumed`, `node_waiting_external`,
 * `pipeline_limit_exceeded`, `pipeline_payload_exceeded`) e vai ganhar mais. Um tipo
 * desconhecido tem de aparecer como informação, nunca sumir e nunca quebrar a tela.
 */
export function apresentarEvento(evento: RunEvent): Apresentacao {
  const dados = evento.data ?? {};
  const no = texto(dados, "node") ?? evento.node_id ?? "";
  const tentativa = numero(dados, "attempt");
  const volta = numero(dados, "visit");
  const sufixoTentativa = [
    tentativa && tentativa > 1 ? `tentativa ${tentativa}` : null,
    volta && volta > 1 ? `${volta}ª volta` : null,
  ]
    .filter(Boolean)
    .join(" · ");

  switch (evento.type) {
    case "pipeline_queued":
      return {
        icone: "⇥",
        tom: "fila",
        titulo: "Execução enfileirada",
        detalhe: [
          texto(dados, "pipeline_id"),
          numero(dados, "run_number") ? `#${numero(dados, "run_number")}` : null,
        ]
          .filter(Boolean)
          .join(" "),
      };
    case "pipeline_started":
      return {
        icone: "▶",
        tom: "rodando",
        titulo: "Worker assumiu a execução",
        detalhe: texto(dados, "worker_id") ?? undefined,
      };
    case "pipeline_resumed":
      return {
        icone: "⟳",
        tom: "aviso",
        titulo: "Execução retomada",
        detalhe: texto(dados, "worker_id") ?? undefined,
      };
    case "node_started":
      return {
        icone: "●",
        tom: "rodando",
        titulo: `${no}: iniciou`,
        detalhe: [sufixoTentativa, texto(dados, "model")].filter(Boolean).join(" · "),
      };
    case "node_completed": {
      const duracao = numero(dados, "duration_ms");
      const tokens = usoTotal(dados);
      return {
        icone: "✓",
        tom: "ok",
        titulo: `${no}: concluído`,
        detalhe: [
          duracao !== null ? formatDuration(duracao) : null,
          tokens !== null ? `${tokenCount(tokens)} tokens` : null,
          sufixoTentativa,
        ]
          .filter(Boolean)
          .join(" · "),
      };
    }
    case "node_failed":
      return {
        icone: "✕",
        tom: "erro",
        titulo: `${no}: falhou`,
        detalhe: mensagemDeErro(dados) ?? texto(dados, "status") ?? undefined,
      };
    case "node_waiting_external":
      return {
        icone: "◴",
        tom: "aviso",
        titulo: `${no}: chamada ao provedor continua pendente`,
        detalhe: texto(dados, "reason") ?? undefined,
      };
    case "usage_updated": {
      const tokens = usoTotal(dados);
      return {
        icone: "∑",
        tom: "neutro",
        titulo: `Consumo: ${tokenCount(tokens ?? 0)} tokens`,
        ruido: true,
      };
    }
    case "pipeline_limit_exceeded": {
      const tipo = texto(dados, "kind");
      const limite = numero(dados, "limit");
      const titulo =
        tipo === "max_total_tokens"
          ? `Limite de tokens atingido${limite ? ` (${tokenCount(limite)})` : ""}`
          : `Limite de passos atingido${limite ? ` (${limite})` : ""}`;
      return { icone: "⚠", tom: "erro", titulo, detalhe: mensagemDeErro(dados) ?? undefined };
    }
    case "pipeline_payload_exceeded":
      return {
        icone: "⚠",
        tom: "erro",
        titulo: "Payload acima do limite",
        detalhe: mensagemDeErro(dados) ?? undefined,
      };
    case "pipeline_cancelling":
      return {
        icone: "⊘",
        tom: "aviso",
        titulo: "Cancelamento solicitado",
        detalhe: texto(dados, "requested_by") ?? undefined,
      };
    case "pipeline_cancelled":
      return { icone: "⊘", tom: "neutro", titulo: "Execução cancelada" };
    case "pipeline_completed": {
      const duracao = numero(dados, "duration_ms");
      return {
        icone: "✓✓",
        tom: "ok",
        titulo: "Execução concluída",
        detalhe: duracao !== null ? formatDuration(duracao) : undefined,
      };
    }
    case "pipeline_failed":
      return {
        icone: "✕",
        tom: "erro",
        titulo: "Execução falhou",
        detalhe: mensagemDeErro(dados) ?? undefined,
      };
    case "approval_required":
      return {
        icone: "👤",
        tom: "humano",
        titulo: `Aguardando aprovação em ${no}`,
        detalhe: texto(dados, "titulo") ?? texto(dados, "instrucao") ?? undefined,
      };
    case "approval_granted":
      return {
        icone: "✓",
        tom: "ok",
        titulo: `Aprovado por ${texto(dados, "decidido_por") ?? "alguém"}`,
        detalhe: texto(dados, "comentario") ?? undefined,
      };
    case "approval_rejected":
      return {
        icone: "↺",
        tom: "aviso",
        titulo: `Recusado por ${texto(dados, "decidido_por") ?? "alguém"}`,
        detalhe: texto(dados, "comentario") ?? undefined,
      };
    case "expressao_indefinida":
      return {
        icone: "?",
        tom: "aviso",
        titulo: "Expressão referenciou campo ausente",
        detalhe: texto(dados, "caminhos") ?? undefined,
      };
    default:
      return {
        icone: "·",
        tom: "neutro",
        titulo: evento.type.replaceAll("_", " "),
        detalhe: no || undefined,
      };
  }
}
