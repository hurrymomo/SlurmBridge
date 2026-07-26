from __future__ import annotations

import asyncio
import inspect
import re
import time
import uuid
import warnings
import weakref
from typing import Any

import aiohttp

from .ComputeNode import ComputeNode
from .registry import REMOTE_CLASSES


async def _destroy_remote(node: ComputeNode, object_id: str) -> None:
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=5)
    ) as session:
        async with session.post(
            f"{node.endpoint}/rpc/destroy",
            json={"object_id": object_id},
            headers=node.rpc_headers,
        ):
            pass


def _schedule_destroy(
    loop: asyncio.AbstractEventLoop,
    node: ComputeNode,
    object_id: str,
) -> None:
    if loop.is_closed():
        return
    coroutine = _destroy_remote(node, object_id)
    try:
        asyncio.run_coroutine_threadsafe(coroutine, loop)
    except RuntimeError:
        # The event loop may close between is_closed() and submission.
        coroutine.close()


class RemoteObject:
    """Local async proxy for one remotely-created object."""

    def __init__(
        self,
        node: ComputeNode,
        object_id: str,
        *,
        class_path: str,
        constructor_args: tuple[Any, ...] = (),
        constructor_kwargs: dict[str, Any] | None = None,
        persistent_id: str | None = None,
    ) -> None:
        self._node = node
        self.object_id = object_id
        self._class_path = class_path
        self._constructor_args = constructor_args
        self._constructor_kwargs = constructor_kwargs or {}
        self._remote_class = REMOTE_CLASSES[class_path]
        self.persistent_id = persistent_id
        self._created = False
        self._finalizer: weakref.finalize | None = None

    def __getattr__(self, method: str) -> Any:
        if method.startswith("_"):
            raise AttributeError(method)
        try:
            member = getattr(self._remote_class, method)
        except AttributeError:
            member = None
        if not callable(member):
            class_name = self._class_path.rsplit(":", 1)[-1]
            raise AttributeError(f"{class_name!r} has no remote method {method!r}")

        async def invoke(
            *args: Any,
            _rpc_timeout: float | None = None,
            **kwargs: Any,
        ) -> Any:
            self._validate_method_call(method, args, kwargs)
            if not self._created:
                raise RuntimeError(
                    "Remote object has not been created; use await object.to(node)"
                )
            return await self._logged_request(
                "call",
                {
                    "object_id": self.object_id,
                    "method": method,
                    "args": list(args),
                    "kwargs": kwargs,
                },
                label=method,
                timeout=_rpc_timeout,
            )

        return invoke

    def _validate_method_call(
        self,
        method: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        descriptor = inspect.getattr_static(self._remote_class, method)
        member = getattr(self._remote_class, method)
        signature = inspect.signature(member)
        if isinstance(descriptor, (staticmethod, classmethod)):
            signature.bind(*args, **kwargs)
        else:
            signature.bind(None, *args, **kwargs)

    async def _create(self) -> None:
        if self._created:
            return
        result = await self._logged_request(
            "create",
            {
                "object_id": self.object_id,
                "class_path": self._class_path,
                "args": list(self._constructor_args),
                "kwargs": self._constructor_kwargs,
            },
            label="__init__",
        )
        if not isinstance(result, dict) or result.get("object_id") != self.object_id:
            raise RuntimeError(f"Invalid create response: {result!r}")
        if result.get("replaced"):
            warnings.warn(
                f"Remote object persistent_id {self.persistent_id!r} existed "
                "with a different "
                "class or constructor arguments; the old object was replaced",
                RuntimeWarning,
                stacklevel=3,
            )
        self._created = True
        if self.persistent_id is None:
            self._finalizer = weakref.finalize(
                self,
                _schedule_destroy,
                asyncio.get_running_loop(),
                self._node,
                self.object_id,
            )

    async def _logged_request(
        self,
        operation: str,
        payload: dict[str, Any],
        *,
        label: str,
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
            class_name = self._class_path.rsplit(":", 1)[-1].rsplit(".", 1)[-1]
            print(
                f"[_RPC {operation.title()}_]: "
                f"{class_name}.{label} {status} in {elapsed:.3f}s",
                flush=True,
            )

    async def _request(
        self,
        operation: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        client_timeout = aiohttp.ClientTimeout(total=timeout)
        async with aiohttp.ClientSession(timeout=client_timeout) as session:
            async with session.post(
                f"{self._node.endpoint}/rpc/{operation}",
                json=payload,
                headers=self._node.rpc_headers,
            ) as response:
                body = await response.json()
                if response.status >= 400 or not body.get("ok"):
                    error = body.get("error", {})
                    raise RuntimeError(
                        f"Remote {error.get('type', 'error')}: "
                        f"{error.get('message', response.reason)}"
                    )
                return body.get("result")

    def __repr__(self) -> str:
        state = "created" if self._created else "lazy"
        return f"RemoteObject(object_id={self.object_id!r}, state={state!r})"


def bind_remote_object(
    node: ComputeNode,
    class_path: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    persistent_id: str | None = None,
) -> RemoteObject:
    if not isinstance(node, ComputeNode):
        raise TypeError("node must be a ComputeNode")
    if persistent_id is not None and (
        not isinstance(persistent_id, str)
        or not re.fullmatch(r"[A-Za-z0-9_.-]+", persistent_id)
        or persistent_id in {".", ".."}
        or len(persistent_id) > 116
    ):
        raise ValueError(
            "persistent_id may contain only letters, digits, dots, underscores, "
            "and hyphens, cannot be '.' or '..', and must be at most 116 characters"
        )
    class_name = class_path.rsplit(":", 1)[-1].rsplit(".", 1)[-1]
    object_id = (
        f"@persistent:{persistent_id}"
        if persistent_id is not None
        else f"{class_name}-{uuid.uuid4().hex}"
    )
    return RemoteObject(
        node,
        object_id,
        class_path=class_path,
        constructor_args=args,
        constructor_kwargs=kwargs,
        persistent_id=persistent_id,
    )
