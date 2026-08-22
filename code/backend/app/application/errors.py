class ApplicationError(Exception):
    """Base para erros esperados e traduziveis pela API."""


class NotFoundError(ApplicationError):
    pass


class ConflictError(ApplicationError):
    pass


class PayloadTooLargeError(ApplicationError):
    pass


class DependencyUnavailableError(ApplicationError):
    pass


class BrokerUnavailableError(DependencyUnavailableError):
    """A execução foi salva, mas não chegou à fila.

    Carrega o ``pipeline_run_id`` porque a run existe e é retomável: sem ele, a interface
    só pode mostrar um erro e o usuário perde o rastro de uma execução que está no banco.
    """

    def __init__(self, message: str, *, pipeline_run_id: object | None = None) -> None:
        super().__init__(message)
        self.pipeline_run_id = pipeline_run_id


class InvalidRequestError(ApplicationError):
    pass


class StaleWorkerError(ApplicationError):
    pass
