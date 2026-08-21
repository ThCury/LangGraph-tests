from fastapi import HTTPException, Request, status

from app.application.services import ExecutionService


def get_execution_service(request: Request) -> ExecutionService:
    service = getattr(request.app.state, "execution_service", None)
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Backend de execucao nao inicializado",
        )
    return service

