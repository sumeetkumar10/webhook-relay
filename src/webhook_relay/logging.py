"""Log setup that keeps customer data and secrets out of the logs."""

import logging
import re
import sys
import traceback
from types import TracebackType

type ExcInfo = (
    tuple[type[BaseException], BaseException, TracebackType | None] | tuple[None, None, None]
)


class SafeFormatter(logging.Formatter):
    """Prints where an exception happened and its type, but never its message.

    For a Postgres error it adds the SQLSTATE code and the constraint name, which come from our
    schema and not from customers.

    Exception messages can hold customer data. For example, Postgres repeats the whole failing row
    in the detail of a constraint error.
    """

    def format(self, record: logging.LogRecord) -> str:
        # Another handler may have cached a traceback that includes messages.
        record.exc_text = None
        try:
            return super().format(record)
        finally:
            record.exc_text = None

    def formatException(self, ei: ExcInfo) -> str:
        lines: list[str] = []
        seen: set[int] = set()
        error = ei[1]
        while error is not None and id(error) not in seen:
            seen.add(id(error))
            lines.append("Caused by:\n" if len(seen) > 1 else "Traceback:\n")
            lines.extend(traceback.format_tb(error.__traceback__))
            name = f"{type(error).__module__}.{type(error).__qualname__}"
            lines.append(f"{name}{_postgres_details(error)}\n")
            if error.__cause__ is not None:
                error = error.__cause__
            else:
                error = None if error.__suppress_context__ else error.__context__
        return "".join(lines).rstrip("\n")


def _postgres_details(error: BaseException) -> str:
    """The safe fields of an asyncpg error, checked so that nothing else can get through."""
    sqlstate = str(getattr(error, "sqlstate", None))
    if not re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
        return ""
    constraint = str(getattr(error, "constraint_name", None) or "")
    if not re.fullmatch(r"[a-z0-9_]{1,63}", constraint):
        return f" (sqlstate {sqlstate})"
    return f" (sqlstate {sqlstate}, constraint {constraint})"


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(SafeFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    # Uvicorn installs its own handlers first. Send its messages through ours instead.
    for name in ("uvicorn", "uvicorn.error"):
        logger = logging.getLogger(name)
        logger.handlers = []
        logger.propagate = True
    # httpx logs every full URL at INFO, and the URL of an endpoint can contain a token.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
    # Uvicorn's access log has full paths and query strings. RequestLogMiddleware replaces it.
    logging.getLogger("uvicorn.access").disabled = True
