from fastapi import APIRouter, Request, Response, status

router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live")
async def live() -> dict[str, str]:
    return {"status": "alive"}


@router.get("/ready")
async def ready(request: Request, response: Response) -> dict[str, object]:
    runtime = getattr(request.app.state, "runtime", None)
    if runtime is not None:
        checks = await runtime.readiness()
        request.app.state.readiness = checks
    else:
        checks = getattr(request.app.state, "readiness", {})
    is_ready = bool(checks) and all(checks.values())
    if not is_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {"status": "ready" if is_ready else "not_ready", "checks": checks}
