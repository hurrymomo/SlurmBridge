"""Bridge local Python objects to remote runtimes."""

from .proxy import RemoteObject
from .remote import LocalBackend, SlurmBackend
from .registry import remote
from .runtime import Runtime

__all__ = [
    "LocalBackend",
    "SlurmBackend",
    "Runtime",
    "RemoteObject",
    "remote",
]
