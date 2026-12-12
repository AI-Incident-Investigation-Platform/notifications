import asyncio
import logging
from collections.abc import Coroutine
from typing import Any

log = logging.getLogger(__name__)


class BackgroundWorkers:
    def __init__(self, shutdown_timeout: float, cancel_timeout: float) -> None:
        self._shutdown_timeout = shutdown_timeout
        self._cancel_timeout = cancel_timeout
        self.stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    def start(self, name: str, job: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(job, name=name)
        self._tasks.append(task)
        task.add_done_callback(self._completed)

    async def close(self) -> None:
        self.stop.set()
        if not self._tasks:
            return
        _, pending = await asyncio.wait(self._tasks, timeout=self._shutdown_timeout)
        for task in pending:
            task.cancel()
        if pending:
            _, pending = await asyncio.wait(pending, timeout=self._cancel_timeout)
        if pending:
            raise TimeoutError("Background workers did not stop after cancellation")

    def _completed(self, task: asyncio.Task[None]) -> None:
        error = None if task.cancelled() else task.exception()
        if not self.stop.is_set():
            log.error(
                "Background worker stopped",
                extra={
                    "worker": task.get_name(),
                    "error_type": type(error).__name__ if error else None,
                },
            )
