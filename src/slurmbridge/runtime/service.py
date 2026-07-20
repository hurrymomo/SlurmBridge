from __future__ import annotations

import asyncio
import gc
import inspect
import re
from typing import Any, Awaitable, Callable

from aiohttp import web

from ..registry import REMOTE_CLASSES


class ComputeService:
    """Async HTTP JSON RPC service for remote objects."""

    def __init__(self, shutdown_event: asyncio.Event | None = None) -> None:
        self._objects: dict[str, Any] = {}
        self._creations: dict[str, asyncio.Task[Any]] = {}
        self._registry_lock = asyncio.Lock()
        self._shutdown_event = shutdown_event

    def application(self) -> web.Application:
        app = web.Application()
        app.router.add_post("/rpc/health", self._handle(self.health))
        app.router.add_post("/rpc/create", self._handle(self.create))
        app.router.add_post("/rpc/call", self._handle(self.call))
        app.router.add_post("/rpc/destroy", self._handle(self.destroy))
        app.router.add_post("/rpc/list_objects", self._handle(self.list_objects))
        app.router.add_post("/rpc/shutdown", self._handle(self.shutdown))
        return app

    def _handle(
        self,
        operation: Callable[[dict[str, Any]], Awaitable[Any]],
    ) -> Callable[[web.Request], Awaitable[web.Response]]:
        async def handler(request: web.Request) -> web.Response:
            try:
                payload = await request.json()
                if not isinstance(payload, dict):
                    raise ValueError("request body must be a JSON object")
                result = await operation(payload)
                return web.json_response({"ok": True, "result": result})
            except Exception as exc:
                return web.json_response(
                    {
                        "ok": False,
                        "error": {
                            "type": type(exc).__name__,
                            "message": str(exc),
                        },
                    },
                    status=400,
                )

        return handler

    async def health(self, _: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, "objects": len(self._objects)}

    async def create(self, payload: dict[str, Any]) -> dict[str, Any]:
        object_id = self._object_id(payload)
        class_path = payload.get("class_path")
        args, kwargs = self._arguments(payload)
        if not isinstance(class_path, str):
            raise ValueError("class_path must be a string")
        try:
            cls = REMOTE_CLASSES[class_path]
        except KeyError as exc:
            available = ", ".join(sorted(REMOTE_CLASSES)) or "(none)"
            raise KeyError(
                f"Unknown remote class {class_path!r}; available: {available}"
            ) from exc

        async with self._registry_lock:
            if object_id in self._objects:
                return {"object_id": object_id, "already_exists": True}
            creation = self._creations.get(object_id)
            created_here = creation is None
            if creation is None:
                creation = asyncio.create_task(
                    asyncio.to_thread(cls, *args, **kwargs)
                )
                self._creations[object_id] = creation

        try:
            obj = await creation
        except BaseException:
            async with self._registry_lock:
                if self._creations.get(object_id) is creation:
                    self._creations.pop(object_id)
            raise

        async with self._registry_lock:
            already_exists = object_id in self._objects or not created_here
            self._objects.setdefault(object_id, obj)
            if self._creations.get(object_id) is creation:
                self._creations.pop(object_id)
        return {"object_id": object_id, "already_exists": already_exists}

    async def call(self, payload: dict[str, Any]) -> Any:
        object_id = self._object_id(payload)
        method = payload.get("method")
        if not isinstance(method, str) or not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]*", method
        ) or method.startswith("_"):
            raise ValueError("method must be a public Python identifier")
        args, kwargs = self._arguments(payload)
        async with self._registry_lock:
            obj = self._objects.get(object_id)
        if obj is None:
            raise KeyError(f"Unknown remote object: {object_id}")
        candidate = getattr(obj, method, None)
        if candidate is None or not callable(candidate):
            raise AttributeError(
                f"{type(obj).__name__}.{method} is not a callable public method"
            )
        if inspect.iscoroutinefunction(candidate):
            return await candidate(*args, **kwargs)
        return await asyncio.to_thread(candidate, *args, **kwargs)

    async def destroy(self, payload: dict[str, Any]) -> bool:
        object_id = self._object_id(payload)
        async with self._registry_lock:
            obj = self._objects.pop(object_id, None)
        if obj is None:
            return False
        close = getattr(obj, "close", None)
        if close is not None:
            result = await asyncio.to_thread(close)
            if inspect.isawaitable(result):
                await result
        await asyncio.to_thread(gc.collect)
        return True

    async def list_objects(self, _: dict[str, Any]) -> list[str]:
        async with self._registry_lock:
            return list(self._objects)

    async def shutdown(self, _: dict[str, Any]) -> dict[str, Any]:
        """Release all objects and ask the worker process to exit normally."""
        async with self._registry_lock:
            object_ids = list(self._objects)
        await asyncio.gather(
            *(self.destroy({"object_id": object_id}) for object_id in object_ids),
            return_exceptions=True,
        )
        if self._shutdown_event is not None:
            asyncio.get_running_loop().call_later(0.1, self._shutdown_event.set)
        return {"shutting_down": True}

    @staticmethod
    def _arguments(payload: dict[str, Any]) -> tuple[list[Any], dict[str, Any]]:
        args, kwargs = payload.get("args"), payload.get("kwargs")
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise ValueError("request must contain JSON args and kwargs")
        return args, kwargs

    @staticmethod
    def _object_id(payload: dict[str, Any]) -> str:
        object_id = payload.get("object_id")
        if not isinstance(object_id, str) or not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_.-]{0,127}", object_id
        ):
            raise ValueError("object_id contains unsupported characters")
        return object_id
