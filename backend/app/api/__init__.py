"""HTTP API."""
from app.api.errors import register_application_error_handlers
from app.api.lifecycle import application_lifespan
from app.api.routes import api_router, health_router

__all__ = [
    "api_router",
    "application_lifespan",
    "health_router",
    "register_application_error_handlers",
]
