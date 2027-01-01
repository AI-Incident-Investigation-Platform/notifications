import asyncio
import logging
import secrets
import time

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.core.context import REQUEST_ID_HEADER, get_span_id, get_trace_id, log_context
from src.core.metrics import UNOBSERVED_PATHS

log = logging.getLogger(__name__)


class RequestLoggingMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in UNOBSERVED_PATHS:
            await self.app(scope, receive, send)
            return

        start = time.monotonic()
        current_trace_id = get_trace_id()
        context: dict[str, object] = {
            "trace_id": current_trace_id if current_trace_id != "-" else secrets.token_hex(16),
            "span_id": get_span_id(),
        }
        state = scope.setdefault("state", {})
        state["log_context"] = context
        state["request_started_at"] = start
        token = log_context.set(context)
        status: int | None = None

        async def send_wrapper(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                message.setdefault("headers", []).append(
                    (REQUEST_ID_HEADER.encode(), str(context["trace_id"]).encode())
                )
                await send(message)
                status = message["status"]
            else:
                await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
            if state.get("error_logged"):
                return
            status_code = status or 0
            duration_ms = round((time.monotonic() - start) * 1000)
            if status_code >= 500:
                level = logging.ERROR
                message = "Запрос завершился ошибкой сервера"
            elif status_code >= 400:
                level = logging.INFO
                message = "Запрос отклонён"
            elif duration_ms >= 1000:
                level = logging.WARNING
                message = "Запрос обработан медленно"
            else:
                level = logging.DEBUG
                message = "Запрос обработан"
            log.log(
                level,
                message,
                extra={
                    "event": "http.request",
                    "http": {
                        "method": scope["method"],
                        "path": getattr(scope.get("route"), "path", "unmatched"),
                        "status_code": status_code,
                        "duration_ms": duration_ms,
                    },
                },
            )
        except asyncio.CancelledError:
            log.info(
                "Обработка запроса отменена",
                extra={
                    "event": "http.cancelled",
                    "http": {
                        "method": scope["method"],
                        "path": getattr(scope.get("route"), "path", "unmatched"),
                        "status_code": status,
                        "duration_ms": round((time.monotonic() - start) * 1000),
                    },
                },
            )
            raise
        except Exception as exc:
            log.error(
                "HTTP-запрос прерван",
                extra={
                    "event": "http.request",
                    "error_type": type(exc).__name__,
                    "http": {
                        "method": scope["method"],
                        "path": getattr(scope.get("route"), "path", "unmatched"),
                        "status_code": status or 500,
                        "duration_ms": round((time.monotonic() - start) * 1000),
                    },
                },
            )
            raise
        finally:
            state["request_duration_ms"] = round((time.monotonic() - start) * 1000)
            log_context.reset(token)
