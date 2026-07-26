from __future__ import annotations

import inspect
import os
from dataclasses import dataclass
from typing import Any, TypeVar


REMOTE_CLASSES: dict[str, type[Any]] = {}
_REMOTE_ENVIRONMENT = "SLURMBRIDGE_REMOTE"
_Class = TypeVar("_Class", bound=type[Any])


@dataclass(frozen=True)
class RemoteObjectSpec:
    """Description of a constructor that will run remotely."""

    class_path: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    async def to(self, node: Any, id: str | None = None) -> Any:
        """Create or recover this object on one ComputeNode."""
        from .proxy import bind_remote_object

        proxy = bind_remote_object(
            node,
            self.class_path,
            self.args,
            self.kwargs,
            persistent_id=id,
        )
        await proxy._create()
        return proxy


def remote(cls: _Class) -> _Class:
    """Mark a module-level class as remotely constructible."""
    class_path = f"{cls.__module__}:{cls.__qualname__}"
    if "<locals>" in cls.__qualname__:
        raise TypeError("@remote classes must be defined at module scope")
    existing = REMOTE_CLASSES.get(class_path)
    if existing is not None and existing is not cls:
        raise ValueError(f"Duplicate remote class registration: {class_path}")

    original_new = cls.__dict__.get("__new__", object.__new__)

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
        inspect.signature(concrete_class.__init__).bind(
            None, *args, **kwargs
        )
        return RemoteObjectSpec(concrete_path, tuple(args), dict(kwargs))

    cls.__new__ = staticmethod(remote_new)
    cls.__remote_class_path__ = class_path
    REMOTE_CLASSES[class_path] = cls
    return cls
