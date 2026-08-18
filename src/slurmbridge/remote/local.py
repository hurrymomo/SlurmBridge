from __future__ import annotations

import asyncio
import json
import keyword
import os
import shlex
import signal
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import aiohttp

from ..runtime import Runtime


@dataclass
class _LocalJob:
    runtime: Runtime
    process: asyncio.subprocess.Process | None


class LocalBackend:
    """Start and manage Runtime workers in independent local processes."""

    def __init__(self) -> None:
        self.package: Path | None = None
        self._package_name: str | None = None
        self._index_dir: Path | None = None
        self._startup_timeout = 300.0
        self._jobs: dict[str, _LocalJob] = {}
        self._connected = False

    @classmethod
    async def connect(
        cls,
        *,
        index_dir: str | Path | None = None,
        startup_timeout: float = 300,
    ) -> LocalBackend:
        backend = cls()
        backend._index_dir = backend._resolve_index_dir(index_dir)
        backend._index_dir.mkdir(parents=True, exist_ok=True)
        backend._startup_timeout = startup_timeout
        backend._connected = True
        return backend

    async def sync(self, package: str | Path) -> None:
        """Validate and select one local Python package for new Runtimes."""
        self._require_connected()
        local_package = self._validate_package(package)
        self.package = local_package
        self._package_name = local_package.name

    async def attach_runtime(
        self,
        job_id: str,
    ) -> Runtime:
        """Attach to a Runtime left running by an existing local worker."""
        self._require_connected()
        self._validate_job_id(job_id)
        if job_id in self._jobs:
            raise RuntimeError(f"Local job {job_id} is already attached")
        try:
            info = self._read_server_info(job_id)
            self._validate_package_name(info.get("package_name"))
            self._validate_absolute_path(info.get("remote_dir"), "package directory")
            self._require_process(job_id)
            runtime = await self._attach_worker(job_id, info, process=None)
            await runtime.reconnect()
        except BaseException:
            job = self._jobs.pop(job_id, None)
            if job is not None:
                await job.runtime._close_session()
            raise
        return runtime

    async def acquire_runtime(self, script: str | Path) -> Runtime:
        """Run a script locally, append the worker, and return its Runtime."""
        self._require_connected()
        if self.package is None or self._package_name is None:
            raise RuntimeError(
                "No package is synchronized; call sync(package) before "
                "acquire_runtime()"
            )
        script_path = Path(script)
        if not script_path.is_file():
            raise FileNotFoundError(f"Local script not found: {script_path}")
        assert self.package is not None
        assert self._package_name is not None
        assert self._index_dir is not None

        framework_root = Path(__file__).resolve().parents[2]
        package_root = self.package.parent.resolve()
        worker_dir = package_root
        launcher = (
            f'export PYTHONPATH="{framework_root}:{package_root}:'
            '${PYTHONPATH:-}"\n'
            f"exec {shlex.quote(sys.executable)} -m slurmbridge.runtime.worker "
            f"--package {shlex.quote(self._package_name)} "
            f"--remote-dir {shlex.quote(str(worker_dir))} "
            f"--index-dir {shlex.quote(str(self._index_dir))} "
            "--host 127.0.0.1 "
            '--job-id "$$"'
        )
        temporary_path: Path | None = None
        process: asyncio.subprocess.Process | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb", prefix="slurmbridge-local-", suffix=".sh", delete=False
            ) as temporary:
                original = script_path.read_bytes()
                temporary.write(original)
                if original and not original.endswith(b"\n"):
                    temporary.write(b"\n")
                temporary.write(b"\n")
                temporary.write(launcher.encode("utf-8"))
                temporary.write(b"\n")
                temporary_path = Path(temporary.name)

            process = await asyncio.create_subprocess_exec("bash", str(temporary_path))
            job_id = str(process.pid)
            info = await self._wait_for_server_info(job_id, process)
            return await self._attach_worker(job_id, info, process=process)
        except BaseException:
            if process is not None and process.returncode is None:
                process.terminate()
                await process.wait()
            if process is not None:
                self._remove_server_info(str(process.pid))
            raise
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)

    async def release(self, runtime: Runtime) -> None:
        if not isinstance(runtime, Runtime):
            raise TypeError("runtime must be a Runtime")
        job = self._jobs.get(runtime.runtime_id)
        if job is None or job.runtime is not runtime:
            raise ValueError("runtime does not belong to this LocalBackend")
        try:
            await runtime._close()
            await self._wait_for_process_exit(runtime.runtime_id, job.process)
        except (OSError, RuntimeError, aiohttp.ClientError, asyncio.TimeoutError):
            await self._terminate_job(runtime.runtime_id, job.process)
        finally:
            self._jobs.pop(runtime.runtime_id, None)
            self._remove_server_info(runtime.runtime_id)

    async def close(self) -> None:
        for job in list(self._jobs.values()):
            await self.release(job.runtime)
        self._connected = False

    async def disconnect(self) -> None:
        """Detach locally without stopping worker processes."""
        for job in list(self._jobs.values()):
            await job.runtime._close_session()
        self._jobs.clear()
        self._connected = False

    async def _attach_worker(
        self,
        job_id: str,
        info: dict[str, object],
        *,
        process: asyncio.subprocess.Process | None,
    ) -> Runtime:
        if str(info.get("job_id")) != job_id:
            raise RuntimeError("Worker published a different local job ID")
        port = info.get("port")
        token = info.get("rpc_token")
        if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise RuntimeError("Worker published an invalid port")
        if not isinstance(token, str) or len(token) < 32:
            raise RuntimeError("Worker published an invalid RPC token")
        runtime = Runtime(
            f"http://127.0.0.1:{port}", token, runtime_id=job_id
        )
        try:
            await self._wait_until_healthy(runtime, process)
        except BaseException:
            await runtime._close_session()
            raise
        self._jobs[job_id] = _LocalJob(runtime, process)
        return runtime

    async def _wait_for_server_info(
        self, job_id: str, process: asyncio.subprocess.Process
    ) -> dict[str, object]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._startup_timeout
        while loop.time() < deadline:
            if process.returncode is not None:
                raise RuntimeError(
                    f"Local job {job_id} exited with code {process.returncode} "
                    "before publishing server info"
                )
            try:
                return self._read_server_info(job_id)
            except FileNotFoundError:
                await asyncio.sleep(0.05)
        raise TimeoutError(f"Timed out waiting for local job {job_id}")

    async def _wait_until_healthy(
        self,
        runtime: Runtime,
        process: asyncio.subprocess.Process | None,
    ) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._startup_timeout
        while loop.time() < deadline:
            if process is not None and process.returncode is not None:
                raise RuntimeError(
                    f"Local job {runtime.runtime_id} exited with code "
                    f"{process.returncode} while starting"
                )
            self._require_process(runtime.runtime_id)
            try:
                await asyncio.wait_for(runtime.health(), timeout=1)
                return
            except (aiohttp.ClientError, asyncio.TimeoutError):
                await asyncio.sleep(0.05)
        raise TimeoutError(f"Local worker did not become ready at {runtime.endpoint}")

    def _read_server_info(self, job_id: str) -> dict[str, object]:
        assert self._index_dir is not None
        path = self._index_dir / f"{job_id}.json"
        if not path.is_file():
            raise FileNotFoundError(f"No server info found for local job {job_id}")
        try:
            info = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            raise RuntimeError(f"Invalid server info for local job {job_id}") from exc
        if not isinstance(info, dict):
            raise RuntimeError(f"Invalid server info for local job {job_id}")
        return info

    async def _wait_for_process_exit(
        self,
        job_id: str,
        process: asyncio.subprocess.Process | None,
    ) -> None:
        if process is not None:
            await asyncio.wait_for(process.wait(), timeout=30)
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30
        while loop.time() < deadline:
            if not self._process_exists(job_id):
                return
            await asyncio.sleep(0.05)
        raise asyncio.TimeoutError(f"Local job {job_id} did not exit")

    async def _terminate_job(
        self,
        job_id: str,
        process: asyncio.subprocess.Process | None,
    ) -> None:
        if process is not None and process.returncode is None:
            process.terminate()
            try:
                await asyncio.wait_for(process.wait(), timeout=5)
            except asyncio.TimeoutError:
                process.kill()
                await process.wait()
        elif self._process_exists(job_id):
            os.kill(int(job_id), signal.SIGTERM)

    def _remove_server_info(self, job_id: str) -> None:
        if self._index_dir is not None:
            (self._index_dir / f"{job_id}.json").unlink(missing_ok=True)

    @staticmethod
    def _resolve_index_dir(index_dir: str | Path | None) -> Path:
        path = (
            Path(index_dir)
            if index_dir is not None
            else Path.home() / ".slurmBridge" / "local" / "runtimes"
        )
        return path.expanduser().resolve()

    @staticmethod
    def _validate_package(package: str | Path) -> Path:
        path = Path(package).expanduser().resolve()
        if not path.is_dir():
            raise FileNotFoundError(f"Package directory not found: {path}")
        if not (path / "__init__.py").is_file():
            raise FileNotFoundError(f"package must contain __init__.py: {path}")
        LocalBackend._validate_package_name(path.name)
        return path

    @staticmethod
    def _validate_package_name(value: object) -> str:
        if not isinstance(value, str) or not value.isidentifier() or keyword.iskeyword(value):
            raise RuntimeError(f"Invalid package name: {value!r}")
        return value

    @staticmethod
    def _validate_absolute_path(value: object, label: str) -> str:
        if not isinstance(value, str) or not Path(value).is_absolute():
            raise RuntimeError(f"Invalid {label}: {value!r}")
        return value

    @staticmethod
    def _validate_job_id(job_id: object) -> str:
        if not isinstance(job_id, str) or not job_id.isdigit():
            raise ValueError(f"Invalid local job ID: {job_id!r}")
        return job_id

    @staticmethod
    def _process_exists(job_id: str) -> bool:
        try:
            os.kill(int(job_id), 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    @classmethod
    def _require_process(cls, job_id: str) -> None:
        if not cls._process_exists(job_id):
            raise RuntimeError(f"Local job {job_id} is not running")

    def _require_connected(self) -> None:
        if not self._connected:
            raise RuntimeError("Call LocalBackend.connect(...) first")
