from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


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
        for error in (
            ProjectNotFoundError,
            NotAuthenticatedError,
            PermissionDeniedError,
            DependencyUnavailableError,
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
            case DependencyUnavailableError():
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
