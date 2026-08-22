import { useEffect, useRef, useState } from "react";

import { getSystemStatus } from "../api/client";
import type { SystemStatus } from "../types";

/** Consulta o diagnóstico da plataforma enquanto há algo ativo na tela.
 *
 * Degrada em silêncio: se o endpoint não existir (backend mais antigo) ou falhar, o
 * resultado é `null` e a interface diz que não conseguiu verificar a fila — nunca finge
 * que está tudo bem, e nunca transforma isso num erro vermelho, porque não é o erro que
 * o usuário está tentando resolver.
 */
export function useSystemStatus(ativo: boolean, intervaloMs = 5_000): SystemStatus | null {
  const [status, setStatus] = useState<SystemStatus | null>(null);
  const falhas = useRef(0);

  useEffect(() => {
    if (!ativo) return;
    let cancelado = false;
    let timer: number | undefined;
    const controller = new AbortController();

    const consultar = async () => {
      try {
        const resultado = await getSystemStatus(controller.signal);
        if (cancelado) return;
        falhas.current = 0;
        setStatus(resultado);
      } catch {
        if (cancelado) return;
        falhas.current += 1;
        setStatus(null);
      }
      if (cancelado) return;
      // Recua depois de falhas consecutivas: um backend sem o endpoint não deve gerar
      // uma requisição a cada cinco segundos para sempre.
      const espera = Math.min(intervaloMs * 2 ** Math.min(falhas.current, 3), 60_000);
      timer = window.setTimeout(consultar, falhas.current ? espera : intervaloMs);
    };

    const aoVoltar = () => {
      if (!document.hidden && !cancelado) {
        window.clearTimeout(timer);
        void consultar();
      }
    };

    void consultar();
    document.addEventListener("visibilitychange", aoVoltar);
    return () => {
      cancelado = true;
      window.clearTimeout(timer);
      controller.abort();
      document.removeEventListener("visibilitychange", aoVoltar);
    };
  }, [ativo, intervaloMs]);

  return ativo ? status : null;
}
