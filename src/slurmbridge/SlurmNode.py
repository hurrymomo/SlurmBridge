from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import socket
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

import aiohttp

from .ComputeNode import ComputeNode


@dataclass
class _Job:
    remote_dir: str
    tunnel: asyncio.subprocess.Process | None = None


class SlurmNode:
    """Process-wide SSH and Slurm manager for one cluster account."""

    target: str | None = None
    remote_source = Path("./remote")
    ssh_options: tuple[str, ...] = ()
    nodes: dict[str, ComputeNode] = {}
    _jobs: dict[str, _Job] = {}
    _control_path: str | None = None
    _project_dir: str | None = None
    _connected = False
    _allocation_timeout = 1800.0
    _startup_timeout = 300.0

    def __new__(cls, *_: object, **__: object) -> SlurmNode:
        raise TypeError("SlurmNode is static; use SlurmNode.connect()")

    @classmethod
    async def connect(
        cls,
        target: str,
        *,
        remote_source: str | Path = "./remote",
        ssh_options: Sequence[str] = (),
        allocation_timeout: float = 1800,
        startup_timeout: float = 300,
    ) -> type[SlurmNode]:
        if cls._connected:
            if target != cls.target:
                raise RuntimeError(f"Already connected to {cls.target}")
            return cls
        if not re.fullmatch(r"[A-Za-z0-9_.-]+(?:@[A-Za-z0-9_.-]+)?", target):
            raise ValueError("target must be a hostname or username@hostname")
        source = Path(remote_source)
        if not source.is_dir():
            raise FileNotFoundError(f"Remote source directory not found: {source}")
        if not (source / "__init__.py").is_file():
            raise FileNotFoundError(
                f"remote source must be a Python package with __init__.py: {source}"
            )

        cls.target = target
        cls.remote_source = source
        cls.ssh_options = tuple(ssh_options)
        cls._allocation_timeout = allocation_timeout
        cls._startup_timeout = startup_timeout
        cls._control_path = str(
            Path(tempfile.gettempdir())
            / f"slurmbridge-{os.getuid()}-{uuid.uuid4().hex[:10]}.sock"
        )
        cls._project_dir = ".slurmbridge"
        try:
            await cls._run(
                [
                    "ssh",
                    "-M",
                    "-S",
                    cls._control_path,
                    "-o",
                    "ControlPersist=600",
                    "-N",
                    "-f",
                    *cls.ssh_options,
                    target,
                ]
            )
            cls._connected = True
            await cls._sync_project()
            return cls
        except BaseException:
            if cls._control_path and cls.target:
                await cls._run(
                    ["ssh", "-S", cls._control_path, "-O", "exit", cls.target],
                    check=False,
                )
            cls._reset()
            raise

    @classmethod
    async def sbatch(
        cls,
        script: str | Path,
        *,
        local_port: int | None = None,
    ) -> ComputeNode:
        """Submit a user script and return only its HTTP routing information."""
        cls._require_connected()
        script_path = Path(script)
        if not script_path.is_file():
            raise FileNotFoundError(f"Slurm script not found: {script_path}")

        assert cls._project_dir is not None
        tag = uuid.uuid4().hex[:10]
        remote_dir = f"{cls._project_dir}/jobs/{tag}"
        absolute_remote_dir = f"${{HOME}}/{remote_dir}"
        job_id: str | None = None
        try:
            remote_script = await cls._upload_script(script_path, remote_dir)
            output = (
                await cls._ssh(
                    "sbatch --parsable "
                    f'--chdir="{absolute_remote_dir}" '
                    f"{shlex.quote(remote_script)}"
                )
            ).strip()
            job_id = output.split(";", 1)[0]
            if not job_id.isdigit():
                raise RuntimeError(f"Unexpected sbatch output: {output!r}")
            print(f"[_Submit Job_]: Slurm job submitted with ID {output}", flush=True)

            cls._jobs[job_id] = _Job(remote_dir)
            compute_host, remote_port = await cls._wait_for_server_info(
                job_id, remote_dir
            )
            port, tunnel = await cls._start_tunnel(
                compute_host, remote_port, local_port
            )
            cls._jobs[job_id].tunnel = tunnel
            node = ComputeNode(job_id, "127.0.0.1", port)
            await cls._wait_until_healthy(node, tunnel)
            cls.nodes[job_id] = node
            print(
                f"[_Acquire Resources_]: Ready (tag: {tag}, job ID: {job_id})",
                flush=True,
            )
            return node
        except BaseException as error:
            job_label = job_id if job_id is not None else "not assigned"
            print(
                f"[_Acquire Resources_]: Failed (tag: {tag}, job ID: "
                f"{job_label}): {error}",
                flush=True,
            )
            if job_id is not None:
                await cls._close_job(job_id, cancel=True)
            raise

    @classmethod
    async def cancel(cls, node: ComputeNode) -> None:
        """Close one tunnel, cancel its Slurm job, and remove its records."""
        if not isinstance(node, ComputeNode):
            raise TypeError("node must be a ComputeNode")
        await cls._close_job(node.job_id, cancel=True)

    @classmethod
    async def close(cls) -> None:
        for job_id in list(cls._jobs):
            try:
                await cls._shutdown_job(job_id)
            except (
                OSError,
                RuntimeError,
                aiohttp.ClientError,
                asyncio.TimeoutError,
            ):
                await cls._close_job(job_id, cancel=True)
        if cls._connected and cls._control_path and cls.target:
            await cls._run(
                ["ssh", "-S", cls._control_path, "-O", "exit", cls.target],
                check=False,
            )
        cls._reset()

    @classmethod
    async def _close_job(cls, job_id: str, *, cancel: bool) -> None:
        job = cls._jobs.pop(job_id, None)
        cls.nodes.pop(job_id, None)
        if job:
            await cls._stop_tunnel(job.tunnel)
        if cancel and cls._connected:
            await cls._ssh(f"scancel {shlex.quote(job_id)}", check=False)

    @classmethod
    async def _shutdown_job(cls, job_id: str) -> None:
        """Stop a worker normally so its Slurm script can finish as COMPLETED."""
        node = cls.nodes.get(job_id)
        if node is None:
            await cls._close_job(job_id, cancel=True)
            return
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60)
        ) as session:
            async with session.post(
                f"{node.endpoint}/rpc/shutdown", json={}
            ) as response:
                body = await response.json()
                if response.status != 200 or not body.get("ok"):
                    raise RuntimeError(f"Worker shutdown failed: {body!r}")
        await cls._wait_for_job_exit(job_id, timeout=30)
        await cls._close_job(job_id, cancel=False)

    @classmethod
    async def _wait_for_job_exit(cls, job_id: str, *, timeout: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            state = (await cls._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
            if not state:
                return
            await asyncio.sleep(1)
        raise asyncio.TimeoutError(
            f"Slurm job {job_id} did not exit after worker shutdown"
        )

    @staticmethod
    async def _stop_tunnel(
        tunnel: asyncio.subprocess.Process | None,
    ) -> None:
        if tunnel is None or tunnel.returncode is not None:
            return
        tunnel.terminate()
        try:
            await asyncio.wait_for(tunnel.wait(), timeout=5)
        except asyncio.TimeoutError:
            tunnel.kill()
            await tunnel.wait()

    @classmethod
    async def _wait_for_server_info(
        cls, job_id: str, remote_dir: str
    ) -> tuple[str, int]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + cls._allocation_timeout + cls._startup_timeout
        info_file = f"{remote_dir}/server_info.json"
        while loop.time() < deadline:
            raw = (
                await cls._ssh(
                    f"if test -s {shlex.quote(info_file)}; "
                    f"then cat {shlex.quote(info_file)}; fi"
                )
            ).strip()
            if raw:
                return cls._parse_server_info(raw, job_id)

            state = (await cls._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
            if not state:
                accounting = (
                    await cls._ssh(
                        f"sacct -n -X -j {job_id} "
                        "--format=State --parsable2 | head -n 1"
                    )
                ).strip()
                state = accounting.split("|", 1)[0].rstrip("+")
            if state not in {"PENDING", "CONFIGURING", "RUNNING"}:
                if not state:
                    await asyncio.sleep(2)
                    continue
                details = await cls._slurm_failure_details(job_id, remote_dir)
                raise RuntimeError(
                    f"Slurm job {job_id} stopped before publishing server info "
                    f"(state: {state})\n{details}"
                )
            await asyncio.sleep(2)
        raise TimeoutError(f"Timed out waiting for {info_file}")

    @staticmethod
    def _parse_server_info(raw: str, job_id: str) -> tuple[str, int]:
        try:
            info = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid server info: {raw!r}") from exc
        hostname, port = info.get("hostname"), info.get("port")
        if not isinstance(hostname, str) or not re.fullmatch(
            r"[A-Za-z0-9_.-]+", hostname
        ):
            raise RuntimeError(f"Invalid server hostname: {hostname!r}")
        if not isinstance(port, int) or not 1 <= port <= 65535:
            raise RuntimeError(f"Invalid server port: {port!r}")
        if info.get("job_id") is not None and str(info["job_id"]) != job_id:
            raise RuntimeError("Worker published a different Slurm job ID")
        return hostname, port

    @classmethod
    async def _slurm_failure_details(cls, job_id: str, remote_dir: str) -> str:
        return (
            await cls._ssh(
                f"sacct -n -j {job_id} "
                "--format=JobID,State,ExitCode,Reason,NodeList --parsable2; "
                f"tail -n 40 {remote_dir}/slurm_{job_id}.out 2>/dev/null; "
                f"tail -n 40 {remote_dir}/slurm_{job_id}.err 2>/dev/null",
                check=False,
            )
        ).strip()

    @classmethod
    async def _start_tunnel(
        cls,
        compute_host: str,
        remote_port: int,
        local_port: int | None,
    ) -> tuple[int, asyncio.subprocess.Process]:
        port = local_port or cls._unused_local_port()
        assert cls._control_path is not None and cls.target is not None
        tunnel = await asyncio.create_subprocess_exec(
            "ssh",
            "-S",
            cls._control_path,
            "-o",
            "ExitOnForwardFailure=yes",
            "-N",
            "-L",
            f"{port}:{compute_host}:{remote_port}",
            *cls.ssh_options,
            cls.target,
        )
        await asyncio.sleep(0.5)
        if tunnel.returncode is not None:
            raise RuntimeError("SSH port forwarding failed")
        return port, tunnel

    @classmethod
    async def _wait_until_healthy(
        cls,
        node: ComputeNode,
        tunnel: asyncio.subprocess.Process,
    ) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + cls._startup_timeout
        while loop.time() < deadline:
            if tunnel.returncode is not None:
                raise RuntimeError("SSH tunnel closed while HTTP worker was starting")
            try:
                async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=3)
                ) as session:
                    async with session.post(
                        f"{node.endpoint}/rpc/health", json={}
                    ) as response:
                        body = await response.json()
                        if response.status == 200 and body.get("ok"):
                            return
            except (aiohttp.ClientError, asyncio.TimeoutError):
                pass
            await asyncio.sleep(2)
        raise TimeoutError(f"HTTP worker did not become ready at {node.endpoint}")

    @classmethod
    async def _sync_project(cls) -> None:
        """Upload user code and the installed SlurmBridge framework once."""
        assert cls._project_dir is not None
        user_dir = f"{cls._project_dir}/remote"
        framework_dir = f"{cls._project_dir}/framework/slurmbridge"
        await cls._ssh(
            f"mkdir -p {shlex.quote(user_dir)} {shlex.quote(framework_dir)}"
        )
        await cls._sync_directory(cls.remote_source, user_dir)
        await cls._sync_directory(Path(__file__).parent, framework_dir)

    @classmethod
    async def _sync_directory(cls, source: Path, destination: str) -> None:
        print(f"[_Sync Files_]: {source} -> {cls.target}:{destination}", flush=True)
        assert cls.target is not None and cls._control_path is not None
        ssh_command = " ".join(
            shlex.quote(part)
            for part in (
                "ssh",
                "-o",
                f"ControlPath={cls._control_path}",
                *cls.ssh_options,
            )
        )
        await cls._run(
            [
                "rsync",
                "-az",
                "--delete",
                "--exclude=__pycache__/",
                "--exclude=*.pyc",
                "-e",
                ssh_command,
                f"{source}/",
                f"{cls.target}:{destination}/",
            ]
        )

    @classmethod
    async def _upload_script(cls, script: Path, remote_dir: str) -> str:
        """Upload config script and append the framework-owned worker command."""
        await cls._ssh(f"mkdir -p {shlex.quote(remote_dir)}")
        assert cls.target is not None and cls._control_path is not None
        remote_script = f"{remote_dir}/job.sh"
        print(
            f"[_Upload Script_]: {script} -> {cls.target}:{remote_script}",
            flush=True,
        )
        await cls._run(
            [
                "scp",
                "-p",
                "-o",
                f"ControlPath={cls._control_path}",
                *cls.ssh_options,
                str(script),
                f"{cls.target}:{remote_script}",
            ]
        )
        assert cls._project_dir is not None
        framework_root = f"${{HOME}}/{cls._project_dir}/framework"
        project_root = f"${{HOME}}/{cls._project_dir}"
        launcher = (
            f'export PYTHONPATH="{framework_root}:{project_root}:'
            '${PYTHONPATH:-}"\n'
            "export SLURMBRIDGE_REMOTE=1\n"
            "python -m slurmbridge.runtime.worker"
        )
        await cls._ssh(
            f"printf '\\n%s\\n' {shlex.quote(launcher)} "
            f">> {shlex.quote(remote_script)}"
        )
        return remote_script

    @classmethod
    async def _ssh(cls, command: str, *, check: bool = True) -> str:
        cls._require_connected()
        assert cls.target is not None and cls._control_path is not None
        return await cls._run(
            [
                "ssh",
                "-S",
                cls._control_path,
                *cls.ssh_options,
                cls.target,
                f"bash -lc {shlex.quote(command)}",
            ],
            check=check,
        )

    @staticmethod
    async def _run(args: list[str], *, check: bool = True) -> str:
        process = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE
        )
        stdout, _ = await process.communicate()
        output = stdout.decode(errors="replace")
        if check and process.returncode:
            raise RuntimeError(
                f"Command failed with exit code {process.returncode}: {args[0]}"
            )
        return output

    @staticmethod
    def _unused_local_port() -> int:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @classmethod
    def _require_connected(cls) -> None:
        if not cls._connected:
            raise RuntimeError("Call SlurmNode.connect(...) first")

    @classmethod
    def _reset(cls) -> None:
        cls.target = None
        cls.remote_source = Path("./remote")
        cls.ssh_options = ()
        cls.nodes = {}
        cls._jobs = {}
        cls._control_path = None
        cls._project_dir = None
        cls._connected = False
