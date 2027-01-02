from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from aiip_kit.rate_limit import BudgetError
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.core.context import log_context
from src.core.db.errors import is_lock_timeout


class NotificationNotFoundError(Exception):
    pass


class ChannelNotFoundError(Exception):
    pass


class WebhookNotFoundError(Exception):
    pass


class InvalidWebhookUrlError(ValueError):
    pass


class ApiErrorHandler:
    @classmethod
    def register(cls, app: FastAPI) -> None:
        @app.exception_handler(BudgetError)
        async def budget(request: Request, exc: BudgetError) -> JSONResponse:
            request_id = str((log_context.get() or {}).get("trace_id", "-"))
            return JSONResponse(exc.body(request_id), exc.status, exc.headers)

        for error in (
            ProjectNotFoundError,
            NotAuthenticatedError,
            PermissionDeniedError,
            DependencyUnavailableError,
            PoolTimeout,
            DBAPIError,
            NotificationNotFoundError,
            ChannelNotFoundError,
            WebhookNotFoundError,
            InvalidWebhookUrlError,
        ):
            app.add_exception_handler(error, cls.handle)

    @staticmethod
    async def handle(_: Request, exc: Exception) -> JSONResponse:
        match exc:
            case ProjectNotFoundError():
                status, detail = 404, "Project not found"
            case NotAuthenticatedError():
                status, detail = 401, "Authentication required"
            case PermissionDeniedError():
                status, detail = 403, "Permission denied"
            case DependencyUnavailableError() | PoolTimeout():
                status, detail = 503, "Dependency unavailable"
            case DBAPIError() if is_lock_timeout(exc):
                status, detail = 503, "Dependency unavailable"
            case NotificationNotFoundError():
                status, detail = 404, "Notification not found"
            case ChannelNotFoundError():
                status, detail = 404, "Channel not found"
            case WebhookNotFoundError():
                status, detail = 404, "Webhook not found"
            case InvalidWebhookUrlError():
                status, detail = 422, str(exc)
            case _:
                raise exc
        return JSONResponse({"detail": detail}, status_code=status)
