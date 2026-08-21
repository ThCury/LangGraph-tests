export function formatDate(value?: string | null): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString("pt-BR");
}

export function formatDuration(value?: number): string {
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
