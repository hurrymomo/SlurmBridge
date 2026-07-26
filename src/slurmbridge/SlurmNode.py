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
    run_id: str
    tunnel: asyncio.subprocess.Process | None = None


class SlurmNode:
    """Process-wide SSH and Slurm manager for one cluster account."""

    target: str | None = None
    codebase: Path | None = None
    ssh_options: tuple[str, ...] = ()
    nodes: dict[str, ComputeNode] = {}
    _jobs: dict[str, _Job] = {}
    _control_path: str | None = None
    _remote_project_dir: str | None = None
    _job_index_dir: str | None = None
    _remote_dir_input: str | None = None
    _connected = False
    _allocation_timeout = 1800.0
    _startup_timeout = 300.0
    _run_id: str | None = None
    _reconnect_info: tuple[str, str, int, str] | None = None

    def __new__(cls, *_: object, **__: object) -> SlurmNode:
        raise TypeError("SlurmNode is static; use SlurmNode.connect()")

    @classmethod
    async def connect(
        cls,
        target: str,
        *,
        remote_dir: str = ".slurmBridge",
        codebase: str | Path | None = None,
        ssh_options: Sequence[str] = (),
        allocation_timeout: float = 1800,
        startup_timeout: float = 300,
    ) -> type[SlurmNode]:
        local_codebase = cls._validate_connect_args(
            target,
            remote_dir=remote_dir,
            codebase=codebase,
        )
        # Initialize class-level state for the connection
        cls.codebase = local_codebase
        cls.target = target
        cls.ssh_options = tuple(ssh_options)
        cls._allocation_timeout = allocation_timeout
        cls._startup_timeout = startup_timeout
        cls._control_path = str(
            Path(tempfile.gettempdir())
            / f"slurmbridge-{os.getuid()}-{uuid.uuid4().hex[:10]}.sock"
        )
        # Establish the SSH master connection and prepare the remote environment
        try:
            await cls._open_ssh_master()
            cls._remote_dir_input = remote_dir
            cls._remote_project_dir = await cls._resolve_remote_dir(remote_dir)
            if remote_dir in {".slurmBridge", "~/.slurmBridge"}:
                cls._job_index_dir = cls._remote_project_dir + "/jobs"
            else:
                index_root = await cls._resolve_remote_dir(".slurmBridge")
                cls._job_index_dir = index_root + "/jobs"
            await cls._prepare_new()
        except BaseException:
            await cls._cleanup_connection()
            raise

        print(
            "[_Connect_]: mode: new, "
            f"remote_dir: {cls._remote_project_dir}",
            flush=True,
        )
        return cls

    @classmethod
    def _validate_connect_args(
        cls,
        target: str,
        *,
        remote_dir: str,
        codebase: str | Path | None,
    ) -> Path:
        if cls._connected:
            raise RuntimeError(f"already connected to {cls.target}")
        if not isinstance(remote_dir, str) or not remote_dir.strip():
            raise ValueError("remote_dir is required")
        if "\0" in remote_dir or "\n" in remote_dir or "\r" in remote_dir:
            raise ValueError("remote_dir contains unsupported characters")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+(?:@[A-Za-z0-9_.-]+)?", target):
            raise ValueError("target must be a hostname or username@hostname")
        local_codebase = Path(codebase) if codebase is not None else None
        if local_codebase is None:
            raise ValueError("codebase is required when submitting a new job")
        cls._validate_codebase(local_codebase)
        return local_codebase


    @classmethod
    async def _open_ssh_master(cls) -> None:
        assert cls._control_path is not None and cls.target is not None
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
                cls.target,
            ]
        )
        cls._connected = True


    @classmethod
    async def _cleanup_connection(cls) -> None:
        if cls._control_path and cls.target:
            await cls._run(
                ["ssh", "-S", cls._control_path, "-O", "exit", cls.target],
                check=False,
            )
        cls._reset()

    @classmethod
    async def sbatch(
        cls,
        script: str | Path,
    ) -> ComputeNode:
        """Submit a new job after connect() and attach its worker."""
        cls._require_connected()

        script_path = Path(script)
        if not script_path.is_file():
            raise FileNotFoundError(f"Slurm script not found: {script_path}")

        run_id, remote_dir = await cls._reserve_run()
        job_id: str | None = None
        try:
            remote_script = await cls._upload_script(
                script_path, remote_dir, run_id
            )
            output = (
                await cls._ssh(
                    "sbatch --parsable "
                    f"--chdir={shlex.quote(remote_dir)} "
                    f"--output={shlex.quote(remote_dir + '/slurm.out')} "
                    f"--error={shlex.quote(remote_dir + '/slurm.err')} "
                    f"{shlex.quote(remote_script)}"
                )
            ).strip()
            job_id = output.split(";", 1)[0]
            if not job_id.isdigit():
                raise RuntimeError(f"Unexpected sbatch output: {output!r}")
            await cls._link_job(job_id, run_id)
            print(f"[_Submit Job_]: job_id: {job_id}", flush=True)
            cls._jobs[job_id] = _Job(run_id)
            compute_host, remote_port, rpc_token = await cls._wait_for_server_info(
                job_id, remote_dir
            )
            node = await cls._attach_worker(
                job_id,
                run_id,
                compute_host,
                remote_port,
                rpc_token,
            )
            print(
                f"[_Acquire Resources_]: Ready (job ID: {job_id})",
                flush=True,
            )
            return node
        except BaseException as error:
            job_label = job_id if job_id is not None else "not assigned"
            print(
                f"[_Acquire Resources_]: Failed (job ID: {job_label}): {error}",
                flush=True,
            )
            if job_id is not None:
                job = cls._jobs.pop(job_id, None)
                cls.nodes.pop(job_id, None)
                if job is not None:
                    await cls._stop_tunnel(job.tunnel)
            raise

    @classmethod
    async def reconnect(
        cls,
        target: str,
        job_id: str,
        *,
        ssh_options: Sequence[str] = (),
        startup_timeout: float = 300,
    ) -> ComputeNode:
        """Open SSH and attach an existing job from the global job index."""
        if cls._connected:
            raise RuntimeError(f"already connected to {cls.target}")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+(?:@[A-Za-z0-9_.-]+)?", target):
            raise ValueError("target must be a hostname or username@hostname")
        if not isinstance(job_id, str) or not job_id.isdigit():
            raise ValueError("job_id must contain only digits")
        cls.target = target
        cls.ssh_options = tuple(ssh_options)
        cls._startup_timeout = startup_timeout
        cls._control_path = str(
            Path(tempfile.gettempdir())
            / f"slurmbridge-{os.getuid()}-{uuid.uuid4().hex[:10]}.sock"
        )
        try:
            await cls._open_ssh_master()
            index_root = await cls._resolve_remote_dir(".slurmBridge")
            cls._job_index_dir = index_root + "/jobs"
            await cls._prepare_reconnect(job_id)
            return await cls._attach_reconnect()
        except BaseException:
            await cls._cleanup_connection()
            raise

    @classmethod
    async def _attach_reconnect(cls) -> ComputeNode:
        assert cls._run_id is not None and cls._reconnect_info is not None
        run_id = cls._run_id
        job_id, compute_host, remote_port, rpc_token = cls._reconnect_info
        if job_id in cls._jobs:
            raise RuntimeError(f"Slurm job {job_id} is already attached")
        state = (await cls._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
        if state != "RUNNING":
            state_label = state or "not found"
            raise RuntimeError(f"Slurm job {job_id} is not running (state: {state_label})")

        node = await cls._attach_worker(
            job_id,
            run_id,
            compute_host,
            remote_port,
            rpc_token,
        )
        try:
            await cls._notify_reconnect(node)
        except BaseException:
            job = cls._jobs.pop(job_id, None)
            cls.nodes.pop(job_id, None)
            if job is not None:
                await cls._stop_tunnel(job.tunnel)
            raise
        print(
            f"[_Reconnect Job_]: Ready (job ID: {job_id})",
            flush=True,
        )
        return node

    @staticmethod
    async def _notify_reconnect(node: ComputeNode) -> None:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60)
        ) as session:
            async with session.post(
                f"{node.endpoint}/rpc/reconnect",
                json={},
                headers=node.rpc_headers,
            ) as response:
                body = await response.json()
                if response.status != 200 or not body.get("ok"):
                    raise RuntimeError(f"Worker reconnect cleanup failed: {body!r}")

    @classmethod
    async def _prepare_new(cls) -> None:
        assert cls._remote_project_dir is not None and cls._job_index_dir is not None
        await cls._ssh(
            "mkdir -p "
            f"{shlex.quote(cls._job_index_dir)} "
            f"{shlex.quote(cls._remote_project_dir + '/runs')} "
            f"{shlex.quote(cls._remote_project_dir + '/codebase/remote')} "
            f"{shlex.quote(cls._remote_project_dir + '/framework/slurmbridge')}"
        )
        await cls._sync_project()

    @classmethod
    async def _prepare_reconnect(cls, job_id: str) -> None:
        assert cls._job_index_dir is not None
        remote_dir = f"{cls._job_index_dir}/{job_id}"
        resolved = (
            await cls._ssh(
                f"if test -d {shlex.quote(remote_dir)}; "
                f"then cd {shlex.quote(remote_dir)} && pwd -P; fi"
            )
        ).strip()
        if not resolved:
            raise RuntimeError(f"Job does not exist in remote_dir: {job_id}")
        if Path(resolved).parent.name != "runs":
            raise RuntimeError(f"Job link does not point to a run directory: {job_id}")
        raw = await cls._read_server_info(remote_dir)
        if not raw:
            raise RuntimeError(f"No server info found for Slurm job {job_id}")
        published_job_id, run_id, hostname, port, rpc_token = (
            cls._parse_server_info(raw)
        )
        if published_job_id != job_id:
            raise RuntimeError("Worker published a different Slurm job ID")
        if Path(resolved).name != run_id:
            raise RuntimeError("Worker published a different run ID")
        cls._run_id = run_id
        cls._reconnect_info = (published_job_id, hostname, port, rpc_token)

    @classmethod
    async def _resolve_remote_dir(cls, remote_dir: str) -> str:
        if remote_dir.startswith("~/"):
            remote_dir = remote_dir[2:]
        if remote_dir.startswith("/"):
            expression = shlex.quote(remote_dir)
        else:
            expression = f'"${{HOME}}"/{shlex.quote(remote_dir)}'
        resolved = (
            await cls._ssh(
                f"mkdir -p {expression} && cd {expression} && pwd -P"
            )
        ).strip()
        if not resolved.startswith("/"):
            raise RuntimeError(f"Unable to resolve remote_dir: {remote_dir!r}")
        return resolved

    @staticmethod
    def _validate_codebase(source: Path) -> None:
        if not source.is_dir():
            raise FileNotFoundError(f"Codebase directory not found: {source}")
        if not (source / "__init__.py").is_file():
            raise FileNotFoundError(
                f"codebase must be a Python package with __init__.py: {source}"
            )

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
    async def disconnect(cls) -> None:
        """Close local tunnels and SSH without stopping remote Slurm jobs."""
        for job in cls._jobs.values():
            await cls._stop_tunnel(job.tunnel)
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
        if cls._connected:
            await cls._unlink_job(job_id)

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
                f"{node.endpoint}/rpc/shutdown",
                json={},
                headers=node.rpc_headers,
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
    ) -> tuple[str, int, str]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + cls._allocation_timeout + cls._startup_timeout
        info_file = f"{remote_dir}/server_info.json"
        while loop.time() < deadline:
            raw = await cls._read_server_info(remote_dir)
            if raw:
                published_job_id, published_run_id, hostname, port, rpc_token = (
                    cls._parse_server_info(raw)
                )
                if published_job_id != job_id:
                    raise RuntimeError("Worker published a different Slurm job ID")
                if published_run_id != Path(remote_dir).name:
                    raise RuntimeError("Worker published a different run ID")
                return hostname, port, rpc_token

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

    @classmethod
    async def _read_server_info(cls, remote_dir: str) -> str:
        info_file = f"{remote_dir}/server_info.json"
        return (
            await cls._ssh(
                f"if test -s {shlex.quote(info_file)}; "
                f"then cat {shlex.quote(info_file)}; fi"
            )
        ).strip()

    @staticmethod
    def _parse_server_info(raw: str) -> tuple[str, str, str, int, str]:
        try:
            info = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError("Invalid server info JSON") from exc
        job_id, run_id, hostname, port, rpc_token = (
            info.get("job_id"),
            info.get("run_id"),
            info.get("hostname"),
            info.get("port"),
            info.get("rpc_token"),
        )
        if not isinstance(job_id, str) or not job_id.isdigit():
            raise RuntimeError(f"Invalid Slurm job ID: {job_id!r}")
        if not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{32}", run_id):
            raise RuntimeError(f"Invalid run ID: {run_id!r}")
        if not isinstance(hostname, str) or not re.fullmatch(
            r"[A-Za-z0-9_.-]+", hostname
        ):
            raise RuntimeError(f"Invalid server hostname: {hostname!r}")
        if not isinstance(port, int) or not 1 <= port <= 65535:
            raise RuntimeError(f"Invalid server port: {port!r}")
        if not isinstance(rpc_token, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{32,256}", rpc_token
        ):
            raise RuntimeError("Invalid or missing RPC token")
        return job_id, run_id, hostname, port, rpc_token

    @classmethod
    async def _slurm_failure_details(cls, job_id: str, remote_dir: str) -> str:
        return (
            await cls._ssh(
                f"sacct -n -j {job_id} "
                "--format=JobID,State,ExitCode,Reason,NodeList --parsable2; "
                f"tail -n 40 {shlex.quote(remote_dir + '/slurm.out')} 2>/dev/null; "
                f"tail -n 40 {shlex.quote(remote_dir + '/slurm.err')} 2>/dev/null",
                check=False,
            )
        ).strip()

    @classmethod
    async def _start_tunnel(
        cls,
        compute_host: str,
        remote_port: int,
    ) -> tuple[int, asyncio.subprocess.Process]:
        assert cls._control_path is not None and cls.target is not None
        for _ in range(5):
            port = cls._unused_local_port()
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
            if tunnel.returncode is None:
                return port, tunnel
        raise RuntimeError("SSH port forwarding failed after 5 attempts")

    @classmethod
    async def _attach_worker(
        cls,
        job_id: str,
        run_id: str,
        compute_host: str,
        remote_port: int,
        rpc_token: str,
    ) -> ComputeNode:
        tunnel: asyncio.subprocess.Process | None = None
        try:
            port, tunnel = await cls._start_tunnel(compute_host, remote_port)
            node = ComputeNode(job_id, "127.0.0.1", port, run_id, rpc_token)
            await cls._wait_until_healthy(node, tunnel)
        except BaseException:
            await cls._stop_tunnel(tunnel)
            raise
        cls._jobs[job_id] = _Job(run_id, tunnel)
        cls.nodes[job_id] = node
        return node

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
                        f"{node.endpoint}/rpc/health",
                        json={},
                        headers=node.rpc_headers,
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
        """Upload the shared framework and user codebase."""
        assert cls._remote_project_dir is not None
        assert cls.codebase is not None
        user_dir = f"{cls._remote_project_dir}/codebase/remote"
        framework_dir = f"{cls._remote_project_dir}/framework/slurmbridge"
        await cls._ssh(
            f"mkdir -p {shlex.quote(user_dir)} {shlex.quote(framework_dir)}"
        )
        await cls._sync_directory(cls.codebase, user_dir)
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
    async def _reserve_run(cls) -> tuple[str, str]:
        assert cls._remote_project_dir is not None
        for _ in range(20):
            run_id = uuid.uuid4().hex
            remote_dir = f"{cls._remote_project_dir}/runs/{run_id}"
            result = (
                await cls._ssh(
                    f"if mkdir {shlex.quote(remote_dir)} 2>/dev/null; "
                    "then printf CREATED; else printf EXISTS; fi"
                )
            ).strip()
            if result == "CREATED":
                await cls._ssh(f"chmod 700 {shlex.quote(remote_dir)}")
                return run_id, remote_dir
        raise RuntimeError("Unable to generate an unused run ID")

    @classmethod
    async def _link_job(cls, job_id: str, run_id: str) -> None:
        assert cls._remote_project_dir is not None and cls._job_index_dir is not None
        link = f"{cls._job_index_dir}/{job_id}"
        target = f"{cls._remote_project_dir}/runs/{run_id}"
        result = (
            await cls._ssh(
                f"if ln -s {shlex.quote(target)} {shlex.quote(link)} 2>/dev/null; "
                "then printf CREATED; else printf EXISTS; fi"
            )
        ).strip()
        if result != "CREATED":
            raise RuntimeError(f"Job path already exists: {link}")

    @classmethod
    async def _unlink_job(cls, job_id: str) -> None:
        assert cls._job_index_dir is not None
        link = f"{cls._job_index_dir}/{job_id}"
        await cls._ssh(
            f"if test -L {shlex.quote(link)}; then rm -- {shlex.quote(link)}; fi",
            check=False,
        )

    @classmethod
    async def _upload_script(
        cls, script: Path, remote_dir: str, run_id: str
    ) -> str:
        """Upload config script and append the framework-owned worker command."""
        assert cls.target is not None and cls._control_path is not None
        remote_script = f"{remote_dir}/submit.sh"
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
        assert cls._remote_project_dir is not None
        framework_root = f"{cls._remote_project_dir}/framework"
        codebase_root = f"{cls._remote_project_dir}/codebase"
        launcher = (
            f'export PYTHONPATH="{framework_root}:{codebase_root}:'
            '${PYTHONPATH:-}"\n'
            "export SLURMBRIDGE_REMOTE=1\n"
            f"export SLURMBRIDGE_RUN_ID={shlex.quote(run_id)}\n"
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
        cls.ssh_options = ()
        cls.codebase = None
        cls.nodes = {}
        cls._jobs = {}
        cls._control_path = None
        cls._remote_project_dir = None
        cls._job_index_dir = None
        cls._remote_dir_input = None
        cls._connected = False
        cls._run_id = None
        cls._reconnect_info = None
