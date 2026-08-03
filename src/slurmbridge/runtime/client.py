from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

import aiohttp


logger = logging.getLogger(__name__)


class Runtime:
    """Platform-independent client for one remote object server."""

    def __init__(
        self,
        endpoint: str,
        rpc_token: str,
        *,
        runtime_id: str,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.runtime_id = runtime_id
        self._rpc_token = rpc_token
        self._loop: asyncio.AbstractEventLoop | None = None
        self._session: aiohttp.ClientSession | None = None
        self._pending_destroy: set[str] = set()
        self._destroy_worker: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    async def health(self) -> dict[str, Any]:
        return await self._request("health", {})

    async def create(
        self,
        object_id: str,
        class_path: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        return await self._logged_request(
            "create",
            {
                "object_id": object_id,
                "class_path": class_path,
                "args": list(args),
                "kwargs": kwargs,
            },
        )

    async def call(
        self,
        object_id: str,
        method: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        return await self._logged_request(
            "call",
            {
                "object_id": object_id,
                "method": method,
                "args": list(args),
                "kwargs": kwargs,
            },
            timeout=timeout,
        )

    async def reconnect(self) -> dict[str, int]:
        return await self._request("reconnect", {})

    async def _close(self) -> None:
        """Ask the remote server to exit. Lifecycle is owned by Remote."""
        if self._closed:
            return
        self._require_loop()
        await self._stop_destroy_worker()
        try:
            await self._request("close", {})
        except BaseException:
            await self._close_session()
            raise
        else:
            self._closed = True
            await self._close_session()

    async def _request(
        self,
        operation: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        if self._closed:
            raise RuntimeError(f"Runtime {self.runtime_id!r} is closed")
        client_timeout = aiohttp.ClientTimeout(total=timeout)
        session = self._get_session()
        async with session.post(
            f"{self.endpoint}/rpc/{operation}",
            json=payload,
            headers={"Authorization": f"Bearer {self._rpc_token}"},
            timeout=client_timeout,
        ) as response:
            try:
                body = await response.json()
            except (aiohttp.ContentTypeError, ValueError) as exc:
                received = (await response.text())[:200]
                raise RuntimeError(
                    f"Invalid RPC response for {operation!r} "
                    f"(HTTP {response.status}): expected JSON object, "
                    f"received {received!r}"
                ) from exc
            if not isinstance(body, dict):
                raise RuntimeError(
                    f"Invalid RPC response for {operation!r} "
                    f"(HTTP {response.status}): expected JSON object"
                )
            if response.status >= 400 or body.get("ok") is not True:
                error = body.get("error")
                if isinstance(error, dict):
                    error_type = error.get("type", "error")
                    message = error.get("message", response.reason)
                else:
                    error_type = "error"
                    message = response.reason
                if not isinstance(error_type, str):
                    error_type = "error"
                if not isinstance(message, str):
                    message = response.reason
                raise RuntimeError(
                    f"RPC {operation!r} failed (HTTP {response.status}): "
                    f"Remote {error_type}: {message}"
                )
            if "result" not in body:
                raise RuntimeError(
                    f"Invalid RPC response for {operation!r} "
                    f"(HTTP {response.status}): missing result"
                )
            return body["result"]

    def _get_session(self) -> aiohttp.ClientSession:
        self._require_loop()
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None)
            )
        return self._session

    async def _close_session(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()

    def _schedule_destroy(self, object_id: str) -> None:
        """Queue one anonymous object for best-effort batched cleanup."""
        loop = self._loop
        if self._closed or loop is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(self._enqueue_destroy, object_id)
        except RuntimeError:
            # The loop may close between is_closed() and submission.
            pass

    def _enqueue_destroy(self, object_id: str) -> None:
        if self._closed:
            return
        self._pending_destroy.add(object_id)
        if self._destroy_worker is None or self._destroy_worker.done():
            self._destroy_worker = asyncio.create_task(
                self._run_destroy_worker()
            )

    async def _run_destroy_worker(self) -> None:
        await asyncio.sleep(0.05)
        while self._pending_destroy and not self._closed:
            batch = []
            while self._pending_destroy and len(batch) < 256:
                batch.append(self._pending_destroy.pop())
            try:
                await self._request("destroy_many", {"object_ids": batch})
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError):
                # Object GC cleanup is best effort. Runtime close clears all
                # remaining server objects even if this request fails.
                return

    async def _stop_destroy_worker(self) -> None:
        worker = self._destroy_worker
        self._destroy_worker = None
        self._pending_destroy.clear()
        if worker is not None and not worker.done():
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass

    def _require_loop(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError(
                f"Runtime {self.runtime_id!r} belongs to a different event loop; "
                "reconnect instead"
            )
        return loop

    async def _logged_request(
        self,
        operation: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        started_at = time.perf_counter()
        status = "Succeeded"
        try:
            return await self._request(operation, payload, timeout=timeout)
        except BaseException:
            status = "Failed"
            raise
        finally:
            elapsed = time.perf_counter() - started_at
            name = payload.get("method", operation)
            logger.info(
                "[_RPC %s_]: %s %s in %.3fs",
                operation.title(),
                name,
                status,
                elapsed,
            )

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return f"Runtime(runtime_id={self.runtime_id!r}, state={state!r})"
