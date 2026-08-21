from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.api import (
    api_router,
    application_lifespan,
    health_router,
    register_application_error_handlers,
)
from app.api.middleware import CorrelationIdMiddleware
from app.core.settings import get_settings
from app.core.tracing import configure_tracing


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title="Agent Pipeline Platform",
        version="0.1.0",
        lifespan=application_lifespan,
    )
    app.add_middleware(CorrelationIdMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(health_router)
    app.include_router(api_router)
    register_application_error_handlers(app)
    configure_tracing(settings, app=app)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()
