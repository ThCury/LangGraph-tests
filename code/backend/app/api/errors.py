from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from app.application.errors import (
    ApplicationError,
    BrokerUnavailableError,
    ConflictError,
    DependencyUnavailableError,
    InvalidRequestError,
    NotFoundError,
    PayloadTooLargeError,
)


def status_for_error(error: Exception) -> int:
    if isinstance(error, NotFoundError):
        return status.HTTP_404_NOT_FOUND
    if isinstance(error, ConflictError):
        return status.HTTP_409_CONFLICT
    if isinstance(error, PayloadTooLargeError):
        return status.HTTP_413_REQUEST_ENTITY_TOO_LARGE
    if isinstance(error, DependencyUnavailableError):
        return status.HTTP_503_SERVICE_UNAVAILABLE
    if isinstance(error, InvalidRequestError):
        return status.HTTP_400_BAD_REQUEST
    return status.HTTP_400_BAD_REQUEST


def code_for_error(error: Exception) -> str:
    """Código estável de máquina.

    Sem ele, o cliente precisa comparar a mensagem em português para distinguir "o broker
    caiu" de "o Cassandra caiu" — o pior acoplamento possível entre interface e servidor.
    """
    if isinstance(error, BrokerUnavailableError):
        return "broker_unavailable"
    if isinstance(error, NotFoundError):
        return "not_found"
    if isinstance(error, ConflictError):
        return "conflict"
    if isinstance(error, PayloadTooLargeError):
        return "payload_too_large"
    if isinstance(error, DependencyUnavailableError):
        return "dependency_unavailable"
    if isinstance(error, InvalidRequestError):
        return "invalid_request"
    return "application_error"


def register_application_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApplicationError)
    async def application_error_handler(
        request: Request, error: ApplicationError
    ) -> JSONResponse:
        del request
        conteudo: dict[str, object] = {
            "detail": str(error),
            "code": code_for_error(error),
            "retryable": isinstance(error, DependencyUnavailableError),
        }
        run_id = getattr(error, "pipeline_run_id", None)
        if run_id is not None:
            conteudo["pipeline_run_id"] = str(run_id)
        return JSONResponse(status_code=status_for_error(error), content=conteudo)
