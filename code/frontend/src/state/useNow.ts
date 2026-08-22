import { useSyncExternalStore } from "react";

/** Relógio compartilhado por toda a interface.
 *
 * A tela ficava parada entre "enfileirada" e o primeiro evento porque nada além do SSE
 * a fazia repintar — e nesse intervalo o servidor não emite evento nenhum. Um relógio
 * de um segundo resolve o sintoma principal: mesmo sem nenhuma novidade, o tempo na
 * fila continua andando na frente do usuário.
 *
 * Um único `setInterval` para o app inteiro, pausado quando a aba não está visível.
 */

let assinantes = new Set<() => void>();
let agora = Date.now();
let timer: number | undefined;
let desvio = 0;

function tick(): void {
  agora = Date.now() + desvio;
  for (const cb of assinantes) cb();
}

function ligar(): void {
  if (timer === undefined && assinantes.size > 0 && !document.hidden) {
    timer = window.setInterval(tick, 1_000);
  }
}

function desligar(): void {
  if (timer !== undefined) {
    window.clearInterval(timer);
    timer = undefined;
  }
}

if (typeof document !== "undefined") {
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      desligar();
    } else {
      // Ao voltar, o relógio pula para o valor certo em vez de continuar de onde parou.
      tick();
      ligar();
    }
  });
}

function assinar(cb: () => void): () => void {
  assinantes.add(cb);
  ligar();
  return () => {
    assinantes.delete(cb);
    if (assinantes.size === 0) desligar();
  };
}

/** Corrige a diferença entre o relógio do cliente e o do servidor.
 *
 * Sem isso, uma máquina com o relógio dois minutos adiantado mostra "há -118 s" em
 * todo lugar — uma classe inteira de bug estranho que custa dez linhas evitar.
 */
export function registrarDesvio(headerDate: string | null): void {
  if (!headerDate) return;
  const servidor = Date.parse(headerDate);
  if (Number.isNaN(servidor)) return;
  desvio = servidor - Date.now();
}

export function agoraCorrigido(): number {
  return Date.now() + desvio;
}

export function useNow(): number {
  return useSyncExternalStore(
    assinar,
    () => agora,
    () => agora,
  );
}
