from __future__ import annotations

import inspect
import re
import uuid
import warnings
import weakref
from typing import Any

from .registry import REMOTE_CLASSES
from .runtime import Runtime


def _validate_persistent_id(value: object) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not re.fullmatch(r"[A-Za-z0-9_.-]+", value)
        or value in {".", ".."}
        or len(value) > 116
    ):
        raise ValueError(
            "persistent_id may contain only letters, digits, dots, underscores, "
            "and hyphens, cannot be '.' or '..', and must be at most 116 characters"
        )
    return value


def _validate_method_call(
    remote_class: type[Any],
    method: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> None:
    descriptor = inspect.getattr_static(remote_class, method)
    member = getattr(remote_class, method)
    signature = inspect.signature(member)
    if isinstance(descriptor, (staticmethod, classmethod)):
        signature.bind(*args, **kwargs)
    else:
        signature.bind(None, *args, **kwargs)


class RemoteObject:
    """Local async proxy for one remotely-created object."""

    def __init__(
        self,
        runtime: Runtime,
        object_id: str,
        *,
        class_path: str,
    ) -> None:
        self._runtime = runtime
        self.object_id = object_id
        self._class_path = class_path
        self._remote_class = REMOTE_CLASSES[class_path]
        self._finalizer: weakref.finalize | None = None
        if not self.object_id.startswith("@persistent:"):
            self._finalizer = weakref.finalize(
                self,
                self._runtime._schedule_destroy,
                self.object_id,
            )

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
            _validate_method_call(self._remote_class, method, args, kwargs)
            return await self._runtime.call(
                self.object_id,
                method,
                args,
                kwargs,
                timeout=_rpc_timeout,
            )

        return invoke

    def __repr__(self) -> str:
        return f"RemoteObject(object_id={self.object_id!r})"


async def _bind_remote_object(
    runtime: Runtime,
    class_path: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    persistent_id: str | None = None,
) -> RemoteObject:
    if not isinstance(runtime, Runtime):
        raise TypeError("runtime must be a Runtime")
    persistent_id = _validate_persistent_id(persistent_id)
    class_name = class_path.rsplit(":", 1)[-1].rsplit(".", 1)[-1]
    object_id = (
        f"@persistent:{persistent_id}"
        if persistent_id is not None
        else f"{class_name}-{uuid.uuid4().hex}"
    )
    result = await runtime.create(object_id, class_path, args, kwargs)
    if not isinstance(result, dict) or result.get("object_id") != object_id:
        raise RuntimeError(f"Invalid create response: {result!r}")
    if result.get("replaced"):
        warnings.warn(
            f"Remote object {object_id!r} existed with a different class or "
            "constructor arguments; the old object was replaced",
            RuntimeWarning,
            stacklevel=3,
        )
    return RemoteObject(runtime, object_id, class_path=class_path)
