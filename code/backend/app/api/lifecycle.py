from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.application.runtime import BackendRuntime
from app.core.logging import configure_logging
from app.core.settings import get_settings


@asynccontextmanager
async def application_lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.settings = settings
    app.state.readiness = {
        "application": True,
        "catalog": False,
        "cassandra": False,
        "rabbitmq": False,
    }
    runtime = await BackendRuntime.create(settings)
    app.state.runtime = runtime
    app.state.execution_service = runtime.execution_service
    app.state.readiness = await runtime.readiness()
    try:
        yield
    finally:
        app.state.readiness = {
            key: False for key in app.state.readiness
        }
        await runtime.close()

