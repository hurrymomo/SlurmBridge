from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class ComputeNode:
    """Address of an HTTP worker running inside a Slurm job."""

    job_id: str
    host: str
    port: int
    run_id: str | None = None
    rpc_token: str | None = field(default=None, repr=False)

    @property
    def endpoint(self) -> str:
        return f"http://{self.host}:{self.port}"

    @property
    def rpc_headers(self) -> dict[str, str]:
        if self.rpc_token is None:
            raise RuntimeError("ComputeNode is missing its RPC token")
        return {"Authorization": f"Bearer {self.rpc_token}"}
