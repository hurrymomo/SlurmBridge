"""Bridge local Python objects to remote runtimes."""

from .proxy import RemoteObject
from .remote import SlurmRemote
from .registry import remote
from .runtime import Runtime

__all__ = ["SlurmRemote", "Runtime", "RemoteObject", "remote"]
