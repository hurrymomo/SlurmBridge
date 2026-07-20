from __future__ import annotations

import time
import uuid
from typing import Any

import aiohttp

from .ComputeNode import ComputeNode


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
    ) -> None:
        self._node = node
        self.object_id = object_id
        self._class_path = class_path
        self._constructor_args = constructor_args
        self._constructor_kwargs = constructor_kwargs or {}
        self._created = False
        self._closed = False

    def __getattr__(self, method: str) -> Any:
        if method.startswith("_"):
            raise AttributeError(method)

        async def invoke(
            *args: Any,
            _rpc_timeout: float | None = None,
            **kwargs: Any,
        ) -> Any:
            if self._closed:
                raise RuntimeError(f"Remote object {self.object_id!r} has been closed")
            if not self._created:
                raise RuntimeError(
                    "Remote object has not been created; use await object.to(node)"
                )
            started_at = time.perf_counter()
            status = "Succeeded"
            try:
                return await self._request(
                    "call",
                    {
                        "object_id": self.object_id,
                        "method": method,
                        "args": list(args),
                        "kwargs": kwargs,
                    },
                    timeout=_rpc_timeout,
                )
            except BaseException:
                status = "Failed"
                raise
            finally:
                elapsed = time.perf_counter() - started_at
                class_name = (
                    self._class_path.rsplit(":", 1)[-1].rsplit(".", 1)[-1]
                )
                print(
                    f"[_RPC Call_]: {class_name}.{method} {status} "
                    f"in {elapsed:.3f}s",
                    flush=True,
                )

        return invoke

    async def close(self) -> bool:
        if self._closed:
            return False
        self._closed = True
        if not self._created:
            return False
        return bool(
            await self._request(
                "destroy",
                {"object_id": self.object_id},
            )
        )

    async def _create(self) -> None:
        if self._closed:
            raise RuntimeError(f"Remote object {self.object_id!r} has been closed")
        if self._created:
            return
        result = await self._request(
            "create",
            {
                "object_id": self.object_id,
                "class_path": self._class_path,
                "args": list(self._constructor_args),
                "kwargs": self._constructor_kwargs,
            },
        )
        if not isinstance(result, dict) or result.get("object_id") != self.object_id:
            raise RuntimeError(f"Invalid create response: {result!r}")
        self._created = True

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
        state = "closed" if self._closed else ("created" if self._created else "lazy")
        return f"RemoteObject(object_id={self.object_id!r}, state={state!r})"


def bind_remote_object(
    node: ComputeNode,
    class_path: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> RemoteObject:
    if not isinstance(node, ComputeNode):
        raise TypeError("node must be a ComputeNode")
    class_name = class_path.rsplit(":", 1)[-1].rsplit(".", 1)[-1]
    return RemoteObject(
        node,
        f"{class_name}-{uuid.uuid4().hex}",
        class_path=class_path,
        constructor_args=args,
        constructor_kwargs=kwargs,
    )
