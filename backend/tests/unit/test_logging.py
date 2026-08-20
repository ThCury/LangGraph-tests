import logging

from app.core.logging import CorrelationFilter


def test_logging_filter_redacts_structured_and_inline_secrets() -> None:
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="authorization=Bearer abc.def password=hunter2",
        args=(),
        exc_info=None,
    )
    record.api_key = "super-secret"
    record.context = {"credential_ref": "vault/path", "safe": "visible"}

    assert CorrelationFilter().filter(record) is True
    assert "abc.def" not in record.msg
    assert "hunter2" not in record.msg
    assert record.api_key == "***"
    assert record.context == {"credential_ref": "***", "safe": "visible"}
