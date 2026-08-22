import type { Usage } from "../types";
import { rotularStatus, tokenCount } from "../utils/format";

export function StatusBadge({ status }: { status: string }) {
  return <span className={`status status--${status}`}>{rotularStatus(status)}</span>;
}

export function UsageCards({ usage }: { usage?: Usage }) {
  return (
    <div className="usage-grid" aria-label="Consumo de tokens">
      <div className="metric">
        <span>Entrada</span>
        <strong>{tokenCount(usage?.input_tokens)}</strong>
      </div>
      <div className="metric">
        <span>Saída</span>
        <strong>{tokenCount(usage?.output_tokens)}</strong>
      </div>
      <div className="metric metric--accent">
        <span>Total</span>
        <strong>{tokenCount(usage?.total_tokens)}</strong>
      </div>
      {usage?.source && (
        <div className="metric">
          <span>Origem</span>
          <strong className="small-value">{usage.source}</strong>
        </div>
      )}
    </div>
  );
}

export function ErrorBanner({ message }: { message?: string }) {
  if (!message) return null;
  return (
    <div className="banner banner--error" role="alert">
      {message}
    </div>
  );
}

export function Loading({ label = "Carregando…" }: { label?: string }) {
  return (
    <div className="loading">
      <span className="spinner" aria-hidden /> {label}
    </div>
  );
}

/** Espaço reservado enquanto o dado não chegou. */
export function Skeleton({ w = "100%", h = 14 }: { w?: number | string; h?: number }) {
  return <span className="skeleton" style={{ width: w, height: h }} aria-hidden />;
}
