"""Diagnóstico da plataforma para a interface.

A pergunta que este endpoint responde é "por que a minha execução não saiu da fila?".
Sem ele, a interface só sabe que nenhum evento chegou — e "nenhum evento" tem causas
muito diferentes: fila cheia com worker ocupado, worker desligado, ou broker fora do ar.

Nunca responde 503: se uma dependência caiu, isso aparece **no corpo**. Um erro HTTP
faria a interface mostrar "falha ao consultar" no lugar do diagnóstico.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Request

router = APIRouter(prefix="/system", tags=["system"])

#: Acima disto a foto da fila é antiga o bastante para a interface avisar.
LIMITE_DE_FRESCOR_SEGUNDOS = 10.0


@router.get("/status")
async def status(request: Request) -> dict[str, Any]:
    runtime = getattr(request.app.state, "runtime", None)
    agora = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    resposta: dict[str, Any] = {
        "observed_at": agora,
        "broker": {
            "reachable": False,
            "queue": None,
            "messages_ready": None,
            "consumers": None,
            "dead_letter_queue": None,
            "dead_letter_ready": None,
            "stale": True,
            "error": "runtime indisponível",
        },
        "checks": getattr(request.app.state, "readiness", {}) or {},
    }
    if runtime is None:
        return resposta

    checks = await runtime.readiness()
    request.app.state.readiness = checks
    resposta["checks"] = checks

    broker = getattr(runtime, "broker", None)
    sonda = getattr(broker, "queue_snapshot", None)
    if sonda is None:
        return resposta

    foto = await sonda()
    resposta["broker"] = {
        "reachable": foto.reachable,
        "queue": foto.queue,
        "messages_ready": foto.messages_ready,
        "consumers": foto.consumers,
        "dead_letter_queue": foto.dead_letter_queue,
        "dead_letter_ready": foto.dead_letter_ready,
        "stale": False,
        "error": foto.error,
    }
    return resposta
