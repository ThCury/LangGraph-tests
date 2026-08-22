from fastapi import APIRouter

from app.api.routes.events import router as events_router
from app.api.routes.health import router as health_router
from app.api.routes.pipelines import router as pipelines_router
from app.api.routes.runs import router as runs_router
from app.api.routes.system import router as system_router

api_router = APIRouter(prefix="/api")
api_router.include_router(pipelines_router)
api_router.include_router(runs_router)
api_router.include_router(events_router)
api_router.include_router(system_router)

__all__ = ["api_router", "health_router"]
