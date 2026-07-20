from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, TypeVar, overload


REMOTE_CLASSES: dict[str, type[Any]] = {}
_REMOTE_ENVIRONMENT = "SLURMBRIDGE_REMOTE"
_Class = TypeVar("_Class", bound=type[Any])


@dataclass(frozen=True)
class RemoteObjectSpec:
    """Description of a constructor that will run remotely."""

    class_path: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    async def to(self, node: Any) -> Any:
        """Create this object on one ComputeNode and return its local proxy."""
        from .proxy import bind_remote_object

        proxy = bind_remote_object(node, self.class_path, self.args, self.kwargs)
        await proxy._create()
        return proxy


@overload
def remote(cls: _Class) -> _Class: ...


@overload
def remote(*, name: str) -> Any: ...


def remote(cls: _Class | None = None, *, name: str | None = None) -> Any:
    """Mark a module-level class as remotely constructible."""

    def decorate(candidate: _Class) -> _Class:
        class_path = name or f"{candidate.__module__}:{candidate.__qualname__}"
        if "<locals>" in candidate.__qualname__:
            raise TypeError("@remote classes must be defined at module scope")
        if not isinstance(class_path, str) or not class_path:
            raise ValueError("remote class name must be a non-empty string")
        existing = REMOTE_CLASSES.get(class_path)
        if existing is not None and existing is not candidate:
            raise ValueError(f"Duplicate remote class registration: {class_path}")

        original_new = candidate.__dict__.get("__new__", object.__new__)

        def remote_new(
            concrete_class: type[Any],
            *args: Any,
            **kwargs: Any,
        ) -> Any:
            if os.environ.get(_REMOTE_ENVIRONMENT) == "1":
                if original_new is object.__new__:
                    return object.__new__(concrete_class)
                return original_new(concrete_class, *args, **kwargs)

            concrete_path = concrete_class.__dict__.get("__remote_class_path__")
            if concrete_path is None:
                raise TypeError(
                    f"{concrete_class.__name__} inherits from a @remote class "
                    "but is not decorated with @remote"
                )
            return RemoteObjectSpec(concrete_path, tuple(args), dict(kwargs))

        candidate.__new__ = staticmethod(remote_new)
        candidate.__remote_class_path__ = class_path
        REMOTE_CLASSES[class_path] = candidate
        return candidate

    if cls is None:
        return decorate
    return decorate(cls)
