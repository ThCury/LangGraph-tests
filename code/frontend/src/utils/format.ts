export function formatDate(value?: string | null): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString("pt-BR");
}

export function formatDuration(value?: number | null): string {
  if (value === undefined || value === null) return "—";
  if (value < 1_000) return `${value} ms`;
  const seconds = Math.floor(value / 1_000);
  const minutes = Math.floor(seconds / 60);
  const rest = seconds % 60;
  return minutes ? `${minutes} min ${rest}s` : `${seconds}s`;
}

export function formatJson(value: unknown): string {
  if (typeof value === "string") return value;
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function tokenCount(value?: number): string {
  return new Intl.NumberFormat("pt-BR").format(value ?? 0);
}

/** Cronômetro: `00:07`, `12:04`, `1:03:22`. */
export function formatarCronometro(ms: number): string {
  const total = Math.max(0, Math.floor(ms / 1_000));
  const h = Math.floor(total / 3_600);
  const m = Math.floor((total % 3_600) / 60);
  const s = total % 60;
  const dois = (valor: number) => String(valor).padStart(2, "0");
  return h > 0 ? `${h}:${dois(m)}:${dois(s)}` : `${dois(m)}:${dois(s)}`;
}

/** Tempo relativo curto: `agora`, `há 3 s`, `há 2 min`, `há 1 h 14 min`. */
export function formatarHa(ms: number): string {
  if (ms < 2_000) return "agora";
  const s = Math.floor(ms / 1_000);
  if (s < 60) return `há ${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `há ${m} min`;
  const h = Math.floor(m / 60);
  return `há ${h} h ${m % 60} min`;
}

/** Hora com milissegundos, para a linha do tempo. */
export function formatarHora(value?: string | null): string {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return date.toLocaleTimeString("pt-BR", { hour12: false }) + "." +
    String(date.getMilliseconds()).padStart(3, "0");
}

/** Milissegundos entre dois instantes ISO. */
export function intervalo(de?: string | null, ate?: string | null): number | null {
  if (!de || !ate) return null;
  const a = Date.parse(de);
  const b = Date.parse(ate);
  if (Number.isNaN(a) || Number.isNaN(b)) return null;
  return Math.max(0, b - a);
}

/** Tempo que a execução passou na fila.
 *
 * Congela quando a execução começa: depois disso o número é histórico, não um
 * cronômetro. Enquanto não começou, cresce — é este número que mostra que a plataforma
 * está viva mesmo quando nenhum evento chega.
 */
export function esperaNaFila(
  criadaEm: string | undefined | null,
  iniciadaEm: string | undefined | null,
  agora: number,
): number | null {
  if (!criadaEm) return null;
  const inicio = Date.parse(criadaEm);
  if (Number.isNaN(inicio)) return null;
  if (iniciadaEm) {
    const fim = Date.parse(iniciadaEm);
    if (!Number.isNaN(fim)) return Math.max(0, fim - inicio);
  }
  return Math.max(0, agora - inicio);
}

/** Rótulo legível de um desfecho ou status. */
export function rotularStatus(status: string): string {
  const rotulos: Record<string, string> = {
    queued: "na fila",
    running: "rodando",
    waiting_approval: "aguardando aprovação",
    completed: "concluída",
    failed: "falhou",
    cancelling: "cancelando",
    cancelled: "cancelada",
    pending: "pendente",
    invalid_response: "resposta inválida",
    skipped: "ignorado",
  };
  return rotulos[status] ?? status.replaceAll("_", " ");
}
