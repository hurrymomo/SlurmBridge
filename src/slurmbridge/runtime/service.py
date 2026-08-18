from __future__ import annotations

import asyncio
import inspect
import json
import re
import secrets
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from aiohttp import web

from ..registry import REMOTE_CLASSES


_PERSISTENT_PREFIX = "@persistent:"


@dataclass
class _ObjectEntry:
    instance: Any
    class_path: str
    spec: str


class ComputeService:
    """Async HTTP JSON RPC service for remote objects."""

    def __init__(
        self,
        close_event: asyncio.Event | None = None,
        *,
        rpc_token: str,
    ) -> None:
        self._persistent_objects: dict[str, _ObjectEntry] = {}
        self._non_persistent_objects: dict[str, _ObjectEntry] = {}
        self._persistent_create_locks: dict[str, asyncio.Lock] = {}
        self._close_event = close_event
        self._rpc_token = rpc_token

    def application(self) -> web.Application:
        app = web.Application()
        app.router.add_post("/rpc/health", self._handle(self.health))
        app.router.add_post("/rpc/create", self._handle(self.create))
        app.router.add_post("/rpc/call", self._handle(self.call))
        app.router.add_post("/rpc/destroy_many", self._handle(self.destroy_many))
        app.router.add_post("/rpc/reconnect", self._handle(self.reconnect))
        app.router.add_post("/rpc/close", self._handle(self.close))
        return app

    def _handle(
        self,
        operation: Callable[[dict[str, Any]], Awaitable[Any]],
    ) -> Callable[[web.Request], Awaitable[web.Response]]:
        async def handler(request: web.Request) -> web.Response:
            supplied = request.headers.get("Authorization", "")
            expected = f"Bearer {self._rpc_token}"
            if not secrets.compare_digest(supplied, expected):
                return web.json_response(
                    {
                        "ok": False,
                        "error": {
                            "type": "Unauthorized",
                            "message": "Missing or invalid RPC token",
                        },
                    },
                    status=401,
                )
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
        return {
            "ok": True,
            "objects": len(self._persistent_objects)
            + len(self._non_persistent_objects),
        }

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

        spec = json.dumps(
            {"class_path": class_path, "args": args, "kwargs": kwargs},
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        objects = self._objects_for(object_id)
        if self._is_persistent(object_id):
            lock = self._persistent_create_locks.setdefault(
                object_id, asyncio.Lock()
            )
            async with lock:
                return await self._create_object(
                    objects, object_id, cls, class_path, spec, args, kwargs
                )
        return await self._create_object(
            objects, object_id, cls, class_path, spec, args, kwargs
        )

    async def _create_object(
        self,
        objects: dict[str, _ObjectEntry],
        object_id: str,
        cls: type[Any],
        class_path: str,
        spec: str,
        args: list[Any],
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        existing = objects.get(object_id)
        if existing is not None:
            if existing.class_path == class_path and existing.spec == spec:
                return {
                    "object_id": object_id,
                    "already_exists": True,
                    "replaced": False,
                }
            replaced = True
        else:
            replaced = False

        instance = await asyncio.to_thread(cls, *args, **kwargs)
        objects[object_id] = _ObjectEntry(instance, class_path, spec)
        return {
            "object_id": object_id,
            "already_exists": False,
            "replaced": replaced,
        }

    async def call(self, payload: dict[str, Any]) -> Any:
        object_id = self._object_id(payload)
        method = payload.get("method")
        if not isinstance(method, str) or not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]*", method
        ) or method.startswith("_"):
            raise ValueError("method must be a public Python identifier")
        args, kwargs = self._arguments(payload)
        entry = self._objects_for(object_id).get(object_id)
        if entry is None:
            raise KeyError(f"Unknown remote object: {object_id}")
        candidate = getattr(entry.instance, method, None)
        if candidate is None or not callable(candidate):
            raise AttributeError(
                f"{type(entry.instance).__name__}.{method} is not a callable "
                "public method"
            )
        if inspect.iscoroutinefunction(candidate):
            return await candidate(*args, **kwargs)
        return await asyncio.to_thread(candidate, *args, **kwargs)

    async def destroy_many(self, payload: dict[str, Any]) -> dict[str, int]:
        object_ids = payload.get("object_ids")
        if not isinstance(object_ids, list) or len(object_ids) > 1024:
            raise ValueError("object_ids must be a list of at most 1024 items")
        validated_ids = [
            self._object_id({"object_id": object_id})
            for object_id in object_ids
        ]
        destroyed = 0
        for object_id in validated_ids:
            objects = self._objects_for(object_id)
            destroyed += objects.pop(object_id, None) is not None
        return {"destroyed": destroyed}

    @staticmethod
    def _is_persistent(object_id: str) -> bool:
        return object_id.startswith(_PERSISTENT_PREFIX)

    def _objects_for(self, object_id: str) -> dict[str, _ObjectEntry]:
        if self._is_persistent(object_id):
            return self._persistent_objects
        return self._non_persistent_objects

    async def reconnect(self, _: dict[str, Any]) -> dict[str, int]:
        """Discard anonymous objects while preserving persistent object state."""
        destroyed = len(self._non_persistent_objects)
        self._non_persistent_objects.clear()
        return {"destroyed": destroyed, "preserved": len(self._persistent_objects)}

    async def close(self, _: dict[str, Any]) -> dict[str, Any]:
        """Release all objects and ask the worker process to exit normally."""
        self._persistent_objects.clear()
        self._non_persistent_objects.clear()
        if self._close_event is not None:
            asyncio.get_running_loop().call_later(0.1, self._close_event.set)
        return {"closing": True}

    @staticmethod
    def _arguments(payload: dict[str, Any]) -> tuple[list[Any], dict[str, Any]]:
        args, kwargs = payload.get("args"), payload.get("kwargs")
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise ValueError("request must contain JSON args and kwargs")
        return args, kwargs

    @staticmethod
    def _object_id(payload: dict[str, Any]) -> str:
        object_id = payload.get("object_id")
        if not isinstance(object_id, str):
            raise ValueError("object_id contains unsupported characters")
        if object_id.startswith(_PERSISTENT_PREFIX):
            persistent_id = object_id.removeprefix(_PERSISTENT_PREFIX)
            if (
                not re.fullmatch(r"[A-Za-z0-9_.-]+", persistent_id)
                or persistent_id in {".", ".."}
                or len(persistent_id) > 116
            ):
                raise ValueError("persistent object_id has an invalid suffix")
            return object_id
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", object_id):
            raise ValueError("object_id contains unsupported characters")
        return object_id
