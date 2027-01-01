from aiip_kit.errors import DependencyUnavailableError
from sqlalchemy.exc import DBAPIError


class PostgresConnectionRefused(DependencyUnavailableError):
    """PostgreSQL отклонил новое соединение до выполнения SQL."""


def is_lock_timeout(exc: DBAPIError) -> bool:
    # У ошибки COMMIT нет SQL-оператора; NOWAIT тоже возвращает 55P03.
    return (
        getattr(exc.orig, "sqlstate", None) == "55P03"
        and not exc.connection_invalidated
        and exc.statement is not None
        and "NOWAIT" not in exc.statement.upper()
    )
