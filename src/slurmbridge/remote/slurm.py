from __future__ import annotations

import asyncio
import json
import keyword
import logging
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

from ..runtime import Runtime


logger = logging.getLogger(__name__)


_ValidationError = type[ValueError] | type[RuntimeError]


def _validate_target(
    value: object, error: _ValidationError = ValueError
) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9_.-]+(?:@[A-Za-z0-9_.-]+)?", value
    ):
        raise error("target must be a hostname or username@hostname")
    return value


def _validate_job_id(
    value: object, error: _ValidationError = ValueError
) -> str:
    if not isinstance(value, str) or not value.isdigit():
        raise error(f"Invalid Slurm job ID: {value!r}")
    return value


def _validate_remote_dir(
    value: object,
    error: _ValidationError = ValueError,
    *,
    absolute: bool = False,
) -> str:
    if not isinstance(value, str) or not value.strip():
        raise error(f"Invalid remote directory: {value!r}")
    if "\0" in value or "\n" in value or "\r" in value:
        raise error(f"Invalid remote directory: {value!r}")
    if absolute and not value.startswith("/"):
        raise error(f"Invalid remote directory: {value!r}")
    return value


def _validate_package_name(
    value: object, error: _ValidationError = ValueError
) -> str:
    if (
        not isinstance(value, str)
        or not value.isidentifier()
        or keyword.iskeyword(value)
    ):
        raise error(f"Invalid package name: {value!r}")
    return value


def _validate_hostname(value: object, error: _ValidationError) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
        raise error(f"Invalid server hostname: {value!r}")
    return value


def _validate_port(value: object, error: _ValidationError) -> int:
    if (
        not isinstance(value, int)
        or isinstance(value, bool)
        or not 1 <= value <= 65535
    ):
        raise error(f"Invalid server port: {value!r}")
    return value


def _validate_rpc_token(value: object, error: _ValidationError) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{32,256}", value
    ):
        raise error("Invalid or missing RPC token")
    return value


@dataclass
class _Job:
    runtime: Runtime
    tunnel: asyncio.subprocess.Process


class SlurmRemote:
    """SSH connection and Runtime provider for one Slurm account."""

    def __init__(self) -> None:
        self.target: str | None = None
        self.package: Path | None = None
        self.ssh_options: tuple[str, ...] = ()
        self._jobs: dict[str, _Job] = {}
        self._control_path: str | None = None
        self._remote_project_dir: str | None = None
        self._job_index_dir: str | None = None
        self._connected = False
        self._allocation_timeout = 1800.0
        self._startup_timeout = 300.0
        self._package_name: str | None = None
        self._reconnect_info: tuple[str, str, int, str] | None = None

    @classmethod
    async def connect(
        cls,
        target: str,
        *,
        package: str | Path,
        remote_dir: str = ".slurmBridge",
        ssh_options: Sequence[str] = (),
        allocation_timeout: float = 1800,
        startup_timeout: float = 300,
    ) -> SlurmRemote:
        remote = cls()
        local_package = remote._validate_connect_args(
            target,
            remote_dir=remote_dir,
            package=package,
        )
        remote.target = target
        remote.package = local_package
        remote._package_name = local_package.name
        remote.ssh_options = tuple(ssh_options)
        remote._allocation_timeout = allocation_timeout
        remote._startup_timeout = startup_timeout
        remote._control_path = str(
            Path(tempfile.gettempdir())
            / f"slurmbridge-{os.getuid()}-{uuid.uuid4().hex[:10]}.sock"
        )
        try:
            await remote._open_ssh_master()
            remote._remote_project_dir = await remote._resolve_remote_dir(remote_dir)
            index_root = await remote._resolve_remote_dir(".slurmBridge")
            remote._job_index_dir = index_root + "/jobs"
            await remote._prepare_new(local_package)
        except BaseException:
            await remote._cleanup_connection()
            raise

        logger.info("[_Connect_]: mode: new")
        return remote

    @classmethod
    async def reconnect(
        cls,
        target: str,
        job_id: str,
        *,
        ssh_options: Sequence[str] = (),
        startup_timeout: float = 300,
    ) -> tuple[SlurmRemote, Runtime]:
        """Rebuild a Remote and Runtime for a server left by a local crash."""
        _validate_target(target)
        _validate_job_id(job_id)

        remote = cls()
        remote.target = target
        remote.ssh_options = tuple(ssh_options)
        remote._startup_timeout = startup_timeout
        remote._control_path = str(
            Path(tempfile.gettempdir())
            / f"slurmbridge-{os.getuid()}-{uuid.uuid4().hex[:10]}.sock"
        )
        try:
            await remote._open_ssh_master()
            index_root = await remote._resolve_remote_dir(".slurmBridge")
            remote._job_index_dir = index_root + "/jobs"
            await remote._prepare_reconnect(job_id)
            runtime = await remote._restore_runtime()
        except BaseException:
            await remote._cleanup_connection()
            raise

        return remote, runtime

    def _validate_connect_args(
        self,
        target: str,
        *,
        remote_dir: str,
        package: str | Path,
    ) -> Path:
        _validate_remote_dir(remote_dir)
        _validate_target(target)
        local_package = Path(package)
        if not local_package.is_dir():
            raise FileNotFoundError(
                f"Package directory not found: {local_package}"
            )
        if not (local_package / "__init__.py").is_file():
            raise FileNotFoundError(
                "package must contain __init__.py: "
                f"{local_package}"
            )
        _validate_package_name(local_package.name)
        return local_package

    async def _open_ssh_master(self) -> None:
        assert self._control_path is not None and self.target is not None
        await self._run(
            [
                "ssh",
                "-M",
                "-S",
                self._control_path,
                "-o",
                "ControlPersist=600",
                "-N",
                "-f",
                *self.ssh_options,
                self.target,
            ]
        )
        self._connected = True

    async def _cleanup_connection(self) -> None:
        if self._control_path and self.target:
            await self._run(
                ["ssh", "-S", self._control_path, "-O", "exit", self.target],
                check=False,
            )
        self._reset()

    async def acquire(
        self,
        script: str | Path,
    ) -> Runtime:
        """Submit a new job and return its connected Runtime."""
        self._require_connected()

        script_path = Path(script)
        if not script_path.is_file():
            raise FileNotFoundError(f"Slurm script not found: {script_path}")

        assert self._remote_project_dir is not None
        submission_id = uuid.uuid4().hex
        jobs_dir = f"{self._remote_project_dir}/jobs"
        remote_script = f"{jobs_dir}/submit-{submission_id}.sh"
        job_id: str | None = None
        try:
            await self._upload_script(script_path, remote_script)
            output = (
                await self._ssh(
                    "sbatch --parsable "
                    f"--chdir={shlex.quote(jobs_dir)} "
                    f"{shlex.quote(remote_script)}"
                )
            ).strip()
            job_id = output.split(";", 1)[0]
            if not job_id.isdigit():
                raise RuntimeError(f"Unexpected sbatch output: {output!r}")
            await self._ssh(
                f"rm -f -- {shlex.quote(remote_script)}", check=False
            )
            logger.info("[_Submit Job_]: job_id: %s", job_id)
            compute_host, remote_port, rpc_token = await self._wait_for_server_info(
                job_id
            )
            runtime = await self._attach_worker(
                job_id,
                compute_host,
                remote_port,
                rpc_token,
            )
            logger.info(
                "[_Acquire Resources_]: Ready (job ID: %s)",
                job_id,
            )
            return runtime
        except BaseException as error:
            job_label = job_id if job_id is not None else "not assigned"
            logger.error(
                "[_Acquire Resources_]: Failed (job ID: %s): %s",
                job_label,
                error,
            )
            if job_id is not None:
                await self._close_job(job_id, cancel=True)
            await self._ssh(
                f"rm -f -- {shlex.quote(remote_script)}", check=False
            )
            raise

    async def _restore_runtime(self) -> Runtime:
        assert self._reconnect_info is not None
        job_id, compute_host, remote_port, rpc_token = self._reconnect_info
        if job_id in self._jobs:
            raise RuntimeError(f"Slurm job {job_id} is already attached")
        state = (await self._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
        if state != "RUNNING":
            state_label = state or "not found"
            raise RuntimeError(f"Slurm job {job_id} is not running (state: {state_label})")

        runtime = await self._attach_worker(
            job_id,
            compute_host,
            remote_port,
            rpc_token,
        )
        try:
            await runtime.reconnect()
        except BaseException:
            job = self._jobs.pop(job_id, None)
            if job is not None:
                await self._stop_tunnel(job.tunnel)
            raise
        logger.info(
            "[_Reconnect Job_]: Ready (job ID: %s)",
            job_id,
        )
        return runtime

    async def _prepare_new(self, package: Path) -> None:
        assert self._remote_project_dir is not None and self._job_index_dir is not None
        package_root = self._remote_project_dir + "/packages"
        await self._ssh(
            "mkdir -p "
            f"{shlex.quote(self._job_index_dir)} "
            f"{shlex.quote(self._remote_project_dir + '/jobs')} "
            f"{shlex.quote(package_root)} "
            f"{shlex.quote(self._remote_project_dir + '/framework/slurmbridge')}"
        )
        await self._sync_project(package)

    async def _prepare_reconnect(self, job_id: str) -> None:
        assert self._job_index_dir is not None
        raw = await self._read_server_info(job_id)
        if not raw:
            raise RuntimeError(f"No server info found for Slurm job {job_id}")
        published_job_id, remote_dir, package_name, hostname, port, rpc_token = (
            self._parse_server_info(raw)
        )
        if published_job_id != job_id:
            raise RuntimeError("Worker published a different Slurm job ID")
        self._remote_project_dir = remote_dir
        self._package_name = package_name
        self._reconnect_info = (published_job_id, hostname, port, rpc_token)

    async def _resolve_remote_dir(self, remote_dir: str) -> str:
        if remote_dir.startswith("~/"):
            remote_dir = remote_dir[2:]
        if remote_dir.startswith("/"):
            expression = shlex.quote(remote_dir)
        else:
            expression = f'"${{HOME}}"/{shlex.quote(remote_dir)}'
        resolved = (
            await self._ssh(
                f"mkdir -p {expression} && cd {expression} && pwd -P"
            )
        ).strip()
        if not resolved.startswith("/"):
            raise RuntimeError(f"Unable to resolve remote_dir: {remote_dir!r}")
        return resolved

    async def release(self, runtime: Runtime) -> None:
        """Normally close one Runtime and release its Slurm resources."""
        if not isinstance(runtime, Runtime):
            raise TypeError("runtime must be a Runtime")
        job = self._jobs.get(runtime.runtime_id)
        if job is None or job.runtime is not runtime:
            raise ValueError("runtime does not belong to this SlurmRemote")
        try:
            await self._close_runtime(runtime.runtime_id)
        except (
            OSError,
            RuntimeError,
            aiohttp.ClientError,
            asyncio.TimeoutError,
        ):
            await self._close_job(runtime.runtime_id, cancel=True)

    async def close(self) -> None:
        for job in list(self._jobs.values()):
            await self.release(job.runtime)
        await self._close_connection()

    async def disconnect(self) -> None:
        """Close local tunnels and SSH without stopping remote jobs."""
        for job in list(self._jobs.values()):
            await job.runtime._close_session()
            await self._stop_tunnel(job.tunnel)
        await self._close_connection()

    async def _close_connection(self) -> None:
        if self._connected and self._control_path and self.target:
            await self._run(
                ["ssh", "-S", self._control_path, "-O", "exit", self.target],
                check=False,
            )
        self._reset()

    async def _close_job(self, job_id: str, *, cancel: bool) -> None:
        job = self._jobs.pop(job_id, None)
        if job:
            await self._stop_tunnel(job.tunnel)
        if cancel and self._connected:
            await self._ssh(f"scancel {shlex.quote(job_id)}", check=False)
        if self._connected and self._job_index_dir is not None:
            info_file = f"{self._job_index_dir}/{job_id}.json"
            await self._ssh(
                f"rm -f -- {shlex.quote(info_file)}", check=False
            )

    async def _close_runtime(self, job_id: str) -> None:
        """Stop a worker normally so its Slurm script can finish as COMPLETED."""
        job = self._jobs.get(job_id)
        if job is None:
            await self._close_job(job_id, cancel=True)
            return
        await job.runtime._close()
        await self._wait_for_job_exit(job_id, timeout=30)
        await self._close_job(job_id, cancel=False)

    async def _wait_for_job_exit(self, job_id: str, *, timeout: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            state = (await self._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
            if not state:
                return
            await asyncio.sleep(1)
        raise asyncio.TimeoutError(
            f"Slurm job {job_id} did not exit after worker close"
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

    async def _wait_for_server_info(self, job_id: str) -> tuple[str, int, str]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._allocation_timeout + self._startup_timeout
        assert self._job_index_dir is not None
        info_file = f"{self._job_index_dir}/{job_id}.json"
        while loop.time() < deadline:
            raw = await self._read_server_info(job_id)
            if raw:
                published_job_id, _, _, hostname, port, rpc_token = (
                    self._parse_server_info(raw)
                )
                if published_job_id != job_id:
                    raise RuntimeError("Worker published a different Slurm job ID")
                return hostname, port, rpc_token

            state = (await self._ssh(f"squeue -h -j {job_id} -o '%T'")).strip()
            if not state:
                accounting = (
                    await self._ssh(
                        f"sacct -n -X -j {job_id} "
                        "--format=State --parsable2 | head -n 1"
                    )
                ).strip()
                state = accounting.split("|", 1)[0].rstrip("+")
            if state not in {"PENDING", "CONFIGURING", "RUNNING"}:
                if not state:
                    await asyncio.sleep(2)
                    continue
                details = await self._slurm_failure_details(job_id)
                raise RuntimeError(
                    f"Slurm job {job_id} stopped before publishing server info "
                    f"(state: {state})\n{details}"
                )
            await asyncio.sleep(2)
        raise TimeoutError(f"Timed out waiting for {info_file}")

    async def _read_server_info(self, job_id: str) -> str:
        assert self._job_index_dir is not None
        info_file = f"{self._job_index_dir}/{job_id}.json"
        return (
            await self._ssh(
                f"if test -s {shlex.quote(info_file)}; "
                f"then cat {shlex.quote(info_file)}; fi"
            )
        ).strip()

    @staticmethod
    def _parse_server_info(
        raw: str,
    ) -> tuple[str, str, str, str, int, str]:
        try:
            info = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError("Invalid server info JSON") from exc
        job_id, remote_dir, package_name, hostname, port, rpc_token = (
            info.get("job_id"),
            info.get("remote_dir"),
            info.get("package_name"),
            info.get("hostname"),
            info.get("port"),
            info.get("rpc_token"),
        )
        return (
            _validate_job_id(job_id, RuntimeError),
            _validate_remote_dir(remote_dir, RuntimeError, absolute=True),
            _validate_package_name(package_name, RuntimeError),
            _validate_hostname(hostname, RuntimeError),
            _validate_port(port, RuntimeError),
            _validate_rpc_token(rpc_token, RuntimeError),
        )

    async def _slurm_failure_details(self, job_id: str) -> str:
        return (
            await self._ssh(
                f"sacct -n -j {job_id} "
                "--format=JobID,State,ExitCode,Reason,NodeList --parsable2",
                check=False,
            )
        ).strip()

    async def _start_tunnel(
        self,
        compute_host: str,
        remote_port: int,
    ) -> tuple[int, asyncio.subprocess.Process]:
        assert self._control_path is not None and self.target is not None
        for _ in range(5):
            port = self._unused_local_port()
            tunnel = await asyncio.create_subprocess_exec(
                "ssh",
                "-S",
                self._control_path,
                "-o",
                "ExitOnForwardFailure=yes",
                "-N",
                "-L",
                f"{port}:{compute_host}:{remote_port}",
                *self.ssh_options,
                self.target,
            )
            await asyncio.sleep(0.5)
            if tunnel.returncode is None:
                return port, tunnel
        raise RuntimeError("SSH port forwarding failed after 5 attempts")

    async def _attach_worker(
        self,
        job_id: str,
        compute_host: str,
        remote_port: int,
        rpc_token: str,
    ) -> Runtime:
        tunnel: asyncio.subprocess.Process | None = None
        runtime: Runtime | None = None
        try:
            port, tunnel = await self._start_tunnel(compute_host, remote_port)
            runtime = Runtime(
                f"http://127.0.0.1:{port}",
                rpc_token,
                runtime_id=job_id,
            )
            await self._wait_until_healthy(runtime, tunnel)
        except BaseException:
            if runtime is not None:
                await runtime._close_session()
            await self._stop_tunnel(tunnel)
            raise
        self._jobs[job_id] = _Job(runtime, tunnel)
        return runtime

    async def _wait_until_healthy(
        self,
        runtime: Runtime,
        tunnel: asyncio.subprocess.Process,
    ) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._startup_timeout
        while loop.time() < deadline:
            if tunnel.returncode is not None:
                raise RuntimeError("SSH tunnel closed while HTTP worker was starting")
            try:
                await asyncio.wait_for(runtime.health(), timeout=3)
                return
            except (aiohttp.ClientError, asyncio.TimeoutError):
                pass
            await asyncio.sleep(2)
        raise TimeoutError(
            f"HTTP worker did not become ready at {runtime.endpoint}"
        )

    async def _sync_project(self, package: Path) -> None:
        """Upload the framework and one user Python package."""
        assert self._remote_project_dir is not None
        package_root = f"{self._remote_project_dir}/packages"
        user_dir = f"{package_root}/{package.name}"
        framework_dir = f"{self._remote_project_dir}/framework/slurmbridge"
        await self._ssh(
            f"mkdir -p {shlex.quote(user_dir)} {shlex.quote(framework_dir)}"
        )
        await self._sync_directory(package, user_dir)
        await self._sync_directory(Path(__file__).parent.parent, framework_dir)

    async def _sync_directory(self, source: Path, destination: str) -> None:
        logger.info(
            "[_Sync Files_]: %s -> %s:%s",
            source,
            self.target,
            destination,
        )
        assert self.target is not None and self._control_path is not None
        ssh_command = " ".join(
            shlex.quote(part)
            for part in (
                "ssh",
                "-o",
                f"ControlPath={self._control_path}",
                *self.ssh_options,
            )
        )
        await self._run(
            [
                "rsync",
                "-az",
                "--delete",
                "--exclude=__pycache__/",
                "--exclude=*.pyc",
                "-e",
                ssh_command,
                f"{source}/",
                f"{self.target}:{destination}/",
            ]
        )

    async def _upload_script(
        self, script: Path, remote_script: str
    ) -> None:
        """Build a complete local script and upload it once."""
        assert self.target is not None and self._control_path is not None
        assert self._remote_project_dir is not None
        assert self._package_name is not None
        framework_root = f"{self._remote_project_dir}/framework"
        package_root = f"{self._remote_project_dir}/packages"
        launcher = (
            f'export PYTHONPATH="{framework_root}:{package_root}:'
            '${PYTHONPATH:-}"\n'
            "python -m slurmbridge.runtime.worker "
            f"--package {shlex.quote(self._package_name)} "
            f"--remote-dir {shlex.quote(self._remote_project_dir)}"
        )
        original = script.read_bytes()
        with tempfile.NamedTemporaryFile(
            prefix="slurmbridge-", suffix=".sh"
        ) as temporary:
            temporary.write(original)
            if original and not original.endswith(b"\n"):
                temporary.write(b"\n")
            temporary.write(b"\n")
            temporary.write(launcher.encode("utf-8"))
            temporary.write(b"\n")
            temporary.flush()

            logger.info(
                "[_Upload Script_]: %s -> %s:%s",
                script,
                self.target,
                remote_script,
            )
            await self._run(
                [
                    "scp",
                    "-p",
                    "-o",
                    f"ControlPath={self._control_path}",
                    *self.ssh_options,
                    temporary.name,
                    f"{self.target}:{remote_script}",
                ]
            )

    async def _ssh(self, command: str, *, check: bool = True) -> str:
        self._require_connected()
        assert self.target is not None and self._control_path is not None
        return await self._run(
            [
                "ssh",
                "-S",
                self._control_path,
                *self.ssh_options,
                self.target,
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

    def _require_connected(self) -> None:
        if not self._connected:
            raise RuntimeError("Call SlurmRemote.connect(...) first")

    def _reset(self) -> None:
        self.target = None
        self.package = None
        self.ssh_options = ()
        self._jobs = {}
        self._control_path = None
        self._remote_project_dir = None
        self._job_index_dir = None
        self._connected = False
        self._package_name = None
        self._reconnect_info = None
