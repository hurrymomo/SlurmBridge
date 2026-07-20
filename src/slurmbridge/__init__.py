"""Bridge local Python objects to Slurm compute nodes."""

from .ComputeNode import ComputeNode
from .SlurmNode import SlurmNode
from .proxy import RemoteObject
from .registry import remote

__all__ = ["SlurmNode", "ComputeNode", "RemoteObject", "remote"]
