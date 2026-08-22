import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import { getRun, getRunAttempts } from "../api/client";
import {
  type Enlace,
  ehEventoTerminal,
  getCachedRunEvents,
  streamRunEvents,
} from "../events/runEvents";
import type { NodeAttempt, PipelineRun, RunEvent, SystemStatus } from "../types";
import { type FaseEnvelope, derivarFase, intervaloDePoll } from "./runPhase";
import { useNow } from "./useNow";
import { useSystemStatus } from "./useSystemStatus";

const PISO_ENTRE_BUSCAS_MS = 800;

export interface RunVivo {
  run: PipelineRun | undefined;
  attempts: NodeAttempt[];
  events: RunEvent[];
  enlace: Enlace;
  envelope: FaseEnvelope;
  sistema: SystemStatus | null;
  erro: unknown;
  agora: number;
  recarregar: () => void;
}

/** Reúne execução, tentativas, eventos, canal e diagnóstico numa fonte só.
 *
 * O ponto central é a escada de poll: o stream de eventos é legitimamente mudo enquanto
 * a execução está na fila (o servidor não emite nada entre `pipeline_queued` e
 * `pipeline_started`), então nessa fase o poll é o mecanismo primário e não uma rede de
 * segurança. Fora dela o poll recua, e em execução terminal para de vez.
 */
export function useRunLive(partitionId: string, runId: string): RunVivo {
  const [run, setRun] = useState<PipelineRun>();
  const [attempts, setAttempts] = useState<NodeAttempt[]>([]);
  const [events, setEvents] = useState<RunEvent[]>(() => getCachedRunEvents(runId));
  const [enlace, setEnlace] = useState<Enlace>({ estado: "conectando" });
  const [erro, setErro] = useState<unknown>(null);
  const [ultimoSinal, setUltimoSinal] = useState<number>(() => Date.now());

  const agora = useNow();
  const emVoo = useRef<AbortController | null>(null);
  const ultimaBusca = useRef(0);
  const gatilho = useRef(0);
  const [, forcar] = useState(0);

  const buscar = useCallback(async () => {
    emVoo.current?.abort();
    const controller = new AbortController();
    emVoo.current = controller;
    ultimaBusca.current = Date.now();
    try {
      const [proximaRun, proximasTentativas] = await Promise.all([
        getRun(partitionId, runId, controller.signal),
        getRunAttempts(partitionId, runId, controller.signal).catch(() => null),
      ]);
      if (controller.signal.aborted) return;
      setRun(proximaRun);
      if (proximasTentativas) setAttempts(proximasTentativas);
      setErro(null);
    } catch (falha) {
      if (controller.signal.aborted) return;
      if (falha instanceof DOMException && falha.name === "AbortError") return;
      setErro(falha);
    }
  }, [partitionId, runId]);

  const recarregar = useCallback(() => {
    gatilho.current += 1;
    forcar((valor) => valor + 1);
    void buscar();
  }, [buscar]);

  // Estado inicial e troca de execução.
  useEffect(() => {
    setRun(undefined);
    setAttempts([]);
    setEvents(getCachedRunEvents(runId));
    setEnlace({ estado: "conectando" });
    setErro(null);
    setUltimoSinal(Date.now());
    void buscar();
    return () => emVoo.current?.abort();
  }, [buscar, runId]);

  // Canal de eventos.
  useEffect(() => {
    const controller = new AbortController();
    let debounce: number | undefined;
    void streamRunEvents({
      partitionId,
      runId,
      signal: controller.signal,
      onEnlace: setEnlace,
      onSinal: setUltimoSinal,
      onError: (falha) => setErro(falha),
      onEvent: (event) => {
        setEvents((atual) =>
          atual.some((item) => item.event_id === event.event_id) ? atual : [...atual, event],
        );
        // Uma rajada de eventos (`node_started` + `node_completed` + `usage_updated` em
        // poucos milissegundos) disparava três buscas. Debounce com piso resolve.
        window.clearTimeout(debounce);
        const espera = Math.max(
          150,
          PISO_ENTRE_BUSCAS_MS - (Date.now() - ultimaBusca.current),
        );
        debounce = window.setTimeout(() => void buscar(), espera);
      },
    });
    return () => {
      controller.abort();
      window.clearTimeout(debounce);
    };
  }, [buscar, partitionId, runId]);

  const silencioMs = Math.max(0, agora - ultimoSinal);
  const enlaceComSilencio: Enlace = useMemo(() => {
    if (enlace.estado === "ativo" || enlace.estado === "silencioso" || enlace.estado === "sem-sinal") {
      if (silencioMs > 45_000) return { estado: "sem-sinal", silencioMs };
      if (silencioMs > 25_000) return { estado: "silencioso", silencioMs };
      return { estado: "ativo", silencioMs };
    }
    return enlace;
  }, [enlace, silencioMs]);

  const temTerminal = useMemo(() => events.some((item) => ehEventoTerminal(item.type)), [events]);
  const ativo = Boolean(
    run && ["queued", "running", "waiting_approval", "cancelling"].includes(run.status),
  );
  const sistema = useSystemStatus(ativo && !temTerminal);

  const envelope = useMemo(
    () => derivarFase(run, attempts, sistema, enlaceComSilencio, agora),
    [agora, attempts, enlaceComSilencio, run, sistema],
  );

  // Escada de poll.
  useEffect(() => {
    const intervalo = intervaloDePoll(envelope);
    if (intervalo === null) return;
    const timer = window.setInterval(() => {
      if (document.hidden) return;
      if (Date.now() - ultimaBusca.current < PISO_ENTRE_BUSCAS_MS) return;
      void buscar();
    }, intervalo);
    return () => window.clearInterval(timer);
  }, [buscar, envelope]);

  // Volta da aba: busca imediata, porque o poll ficou parado enquanto estava oculta.
  useEffect(() => {
    const aoVoltar = () => {
      if (!document.hidden && envelope.ativa) void buscar();
    };
    document.addEventListener("visibilitychange", aoVoltar);
    return () => document.removeEventListener("visibilitychange", aoVoltar);
  }, [buscar, envelope.ativa]);

  const eventosOrdenados = useMemo(
    () =>
      [...events].sort(
        (a, b) =>
          (a.event_seq ?? 0) - (b.event_seq ?? 0) ||
          Date.parse(a.occurred_at) - Date.parse(b.occurred_at),
      ),
    [events],
  );

  return {
    run,
    attempts,
    events: eventosOrdenados,
    enlace: enlaceComSilencio,
    envelope,
    sistema,
    erro,
    agora,
    recarregar,
  };
}
