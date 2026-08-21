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


class InvalidRequestError(ApplicationError):
    pass


class StaleWorkerError(ApplicationError):
    pass
