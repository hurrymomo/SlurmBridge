from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from slurmbridge import Runtime, SlurmRemote


class SlurmRemoteTest(unittest.IsolatedAsyncioTestCase):
    async def test_connections_have_independent_state(self) -> None:
        first = SlurmRemote()
        second = SlurmRemote()

        first.target = "first.example"
        first._jobs["123"] = object()

        self.assertIsNone(second.target)
        self.assertEqual(second._jobs, {})

    async def test_connect_syncs_package_and_returns_instance(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory) / "abc"
            package.mkdir()
            (package / "__init__.py").touch()
            with (
                patch.object(SlurmRemote, "_run", new=AsyncMock()),
                patch.object(
                    SlurmRemote,
                    "_resolve_remote_dir",
                    new=AsyncMock(return_value="/remote/project"),
                ),
                patch.object(
                    SlurmRemote, "_sync_project", new=AsyncMock()
                ) as sync_project,
            ):
                remote = await SlurmRemote.connect(
                    "login.example", package=package
                )

        self.assertIsInstance(remote, SlurmRemote)
        self.assertEqual(remote.target, "login.example")
        self.assertEqual(remote.package, package)
        self.assertEqual(remote._package_name, "abc")
        sync_project.assert_awaited_once_with(package)

    async def test_connect_requires_package(self) -> None:
        with self.assertRaises(TypeError):
            await SlurmRemote.connect("login.example")

    async def test_connect_validates_package(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(FileNotFoundError, "__init__.py"):
                await SlurmRemote.connect(
                    "login.example", package=directory
                )

    async def test_acquire_returns_runtime(self) -> None:
        remote = SlurmRemote()
        remote._connected = True
        remote._remote_project_dir = "/remote/project"
        remote._job_index_dir = "/home/user/.slurmBridge/jobs"
        remote._package_name = "abc"
        runtime = self._runtime("123")

        with (
            tempfile.NamedTemporaryFile() as script,
            patch.object(
                remote,
                "_upload_script",
                new=AsyncMock(),
            ) as upload,
            patch.object(
                remote, "_ssh", new=AsyncMock(return_value="123")
            ) as ssh,
            patch.object(
                remote,
                "_wait_for_server_info",
                new=AsyncMock(return_value=("gpu01", 8000, "a" * 32)),
            ),
            patch.object(
                remote, "_attach_worker", new=AsyncMock(return_value=runtime)
            ),
        ):
            result = await remote.acquire(script.name)

        self.assertIs(result, runtime)
        uploaded_path = upload.await_args.args[1]
        self.assertRegex(
            uploaded_path,
            r"^/remote/project/jobs/submit-[a-f0-9]{32}\.sh$",
        )
        submitted = ssh.await_args_list[0].args[0]
        self.assertIn("--chdir=/remote/project/jobs", submitted)
        self.assertNotIn("--output", submitted)
        self.assertNotIn("--error", submitted)

    async def test_reconnect_returns_remote_and_runtime(self) -> None:
        runtime = self._runtime("456")
        server_info = json.dumps(
            {
                "hostname": "gpu01",
                "port": 43123,
                "job_id": "456",
                "remote_dir": "/remote/project",
                "package_name": "abc",
                "rpc_token": "a" * 32,
            }
        )

        with (
            patch.object(
                SlurmRemote,
                "_run",
                new=AsyncMock(),
            ),
            patch.object(
                SlurmRemote,
                "_resolve_remote_dir",
                new=AsyncMock(return_value="/home/user/.slurmBridge"),
            ),
            patch.object(
                SlurmRemote,
                "_ssh",
                new=AsyncMock(return_value="RUNNING"),
            ),
            patch.object(
                SlurmRemote,
                "_read_server_info",
                new=AsyncMock(return_value=server_info),
            ),
            patch.object(
                SlurmRemote,
                "_attach_worker",
                new=AsyncMock(return_value=runtime),
            ),
            patch.object(runtime, "reconnect", new=AsyncMock()) as reconnect,
        ):
            remote, result = await SlurmRemote.reconnect(
                "login.example", "456"
            )

        self.assertIsInstance(remote, SlurmRemote)
        self.assertIs(result, runtime)
        self.assertEqual(remote._remote_project_dir, "/remote/project")
        self.assertEqual(remote._package_name, "abc")
        reconnect.assert_awaited_once_with()

    async def test_acquire_cancels_submitted_job_when_startup_fails(self) -> None:
        remote = SlurmRemote()
        remote._connected = True
        remote._remote_project_dir = "/remote/project"
        remote._job_index_dir = "/home/user/.slurmBridge/jobs"
        remote._package_name = "abc"

        with (
            tempfile.NamedTemporaryFile() as script,
            patch.object(remote, "_upload_script", new=AsyncMock()),
            patch.object(remote, "_ssh", new=AsyncMock(return_value="123")),
            patch.object(
                remote,
                "_wait_for_server_info",
                new=AsyncMock(side_effect=RuntimeError("worker failed")),
            ),
            patch.object(remote, "_close_job", new=AsyncMock()) as close_job,
        ):
            with self.assertRaisesRegex(RuntimeError, "worker failed"):
                await remote.acquire(script.name)

        close_job.assert_awaited_once_with("123", cancel=True)

    async def test_release_closes_runtime_and_slurm_job(self) -> None:
        remote = SlurmRemote()
        runtime = self._runtime("789")
        remote._jobs["789"] = SimpleNamespace(runtime=runtime, tunnel=None)

        with patch.object(remote, "_close_runtime", new=AsyncMock()) as close:
            await remote.release(runtime)

        close.assert_awaited_once_with("789")

    async def test_close_releases_every_runtime(self) -> None:
        remote = SlurmRemote()
        first = self._runtime("1")
        second = self._runtime("2")
        remote._jobs = {
            "1": SimpleNamespace(runtime=first, tunnel=None),
            "2": SimpleNamespace(runtime=second, tunnel=None),
        }

        with patch.object(remote, "release", new=AsyncMock()) as release:
            await remote.close()

        self.assertEqual(
            [call.args[0] for call in release.await_args_list],
            [first, second],
        )

    async def test_disconnect_closes_local_resources_without_remote_close(self) -> None:
        remote = SlurmRemote()
        remote._connected = True
        remote.target = "login.example"
        remote._control_path = "/tmp/control"
        runtime = self._runtime("123")
        tunnel = object()
        remote._jobs = {
            "123": SimpleNamespace(runtime=runtime, tunnel=tunnel),
        }

        with (
            patch.object(runtime, "_close_session", new=AsyncMock()) as close_session,
            patch.object(remote, "_stop_tunnel", new=AsyncMock()) as stop_tunnel,
            patch.object(remote, "_run", new=AsyncMock()) as run,
            patch.object(runtime, "_close", new=AsyncMock()) as close_runtime,
        ):
            await remote.disconnect()

        close_session.assert_awaited_once_with()
        stop_tunnel.assert_awaited_once_with(tunnel)
        close_runtime.assert_not_awaited()
        run.assert_awaited_once()
        self.assertFalse(remote._connected)

    async def test_attach_worker_closes_session_when_health_check_fails(self) -> None:
        remote = SlurmRemote()
        runtime = self._runtime("123")
        tunnel = object()

        with (
            patch.object(
                remote, "_start_tunnel", new=AsyncMock(return_value=(8000, tunnel))
            ),
            patch(
                "slurmbridge.remote.slurm.Runtime", return_value=runtime
            ),
            patch.object(
                remote,
                "_wait_until_healthy",
                new=AsyncMock(side_effect=TimeoutError("not healthy")),
            ),
            patch.object(runtime, "_close_session", new=AsyncMock()) as close_session,
            patch.object(remote, "_stop_tunnel", new=AsyncMock()) as stop_tunnel,
        ):
            with self.assertRaisesRegex(TimeoutError, "not healthy"):
                await remote._attach_worker("123", "gpu01", 9000, "token")

        close_session.assert_awaited_once_with()
        stop_tunnel.assert_awaited_once_with(tunnel)

    @staticmethod
    def _runtime(runtime_id: str) -> Runtime:
        return Runtime(
            "http://127.0.0.1:8000",
            "token",
            runtime_id=runtime_id,
        )
