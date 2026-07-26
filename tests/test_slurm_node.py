from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from slurmbridge import SlurmNode


class SlurmNodeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        SlurmNode._connected = True
        SlurmNode.target = "login.example"
        SlurmNode._remote_project_dir = "/remote/project"
        SlurmNode._job_index_dir = "/home/user/.slurmBridge/jobs"
        SlurmNode._remote_dir_input = "project"
        SlurmNode._control_path = "/tmp/control.sock"
        SlurmNode._jobs = {}
        SlurmNode.nodes = {}

    def tearDown(self) -> None:
        SlurmNode._reset()

    async def test_new_connect_requires_codebase(self) -> None:
        SlurmNode._reset()
        with self.assertRaisesRegex(ValueError, "codebase is required"):
            await SlurmNode.connect("login.example", remote_dir="project")

    async def test_connect_rejects_when_already_connected(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "already connected"):
            await SlurmNode.connect("ignored", remote_dir="ignored")

    async def test_reconnect_needs_target_and_job_id(self) -> None:
        SlurmNode._reset()
        server_info = json.dumps(
            {
                "hostname": "gpu01",
                "port": 43123,
                "job_id": "123456",
                "run_id": "b" * 32,
                "rpc_token": "a" * 32,
            }
        )
        run_id = "b" * 32
        with (
            patch.object(SlurmNode, "_run", new=AsyncMock()),
            patch.object(
                SlurmNode,
                "_resolve_remote_dir",
                new=AsyncMock(return_value="/remote/project"),
            ),
            patch.object(
                SlurmNode,
                "_ssh",
                new=AsyncMock(
                    return_value=f"/remote/project/runs/{run_id}"
                ),
            ),
            patch.object(
                SlurmNode,
                "_read_server_info",
                new=AsyncMock(return_value=server_info),
            ),
            patch.object(SlurmNode, "_attach_reconnect", new=AsyncMock()) as attach,
        ):
            await SlurmNode.reconnect("login.example", "123456")

        self.assertIsNone(SlurmNode.codebase)
        attach.assert_awaited_once_with()

    async def test_new_connect_prepares_random_run_and_syncs(self) -> None:
        SlurmNode._reset()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / "__init__.py").touch()
            with (
                patch.object(SlurmNode, "_run", new=AsyncMock()),
                patch.object(
                    SlurmNode,
                    "_resolve_remote_dir",
                    new=AsyncMock(return_value="/remote/project"),
                ) as resolve_remote_dir,
                patch.object(SlurmNode, "_ssh", new=AsyncMock()),
                patch.object(
                    SlurmNode, "_sync_project", new=AsyncMock()
                ) as sync_project,
            ):
                await SlurmNode.connect(
                    "login.example",
                    codebase=source,
                )

        self.assertIsNone(SlurmNode._run_id)
        resolve_remote_dir.assert_awaited_once_with(".slurmBridge")
        sync_project.assert_awaited_once_with()

    async def test_reconnect_resolves_job_link_and_reads_info(self) -> None:
        SlurmNode._reset()
        server_info = json.dumps(
            {
                "hostname": "gpu01",
                "port": 43123,
                "job_id": "123456",
                "run_id": "b" * 32,
                "rpc_token": "a" * 32,
            }
        )
        run_id = "b" * 32
        with (
            patch.object(SlurmNode, "_run", new=AsyncMock()),
            patch.object(
                SlurmNode,
                "_resolve_remote_dir",
                new=AsyncMock(return_value="/remote/project"),
            ),
            patch.object(
                SlurmNode,
                "_ssh",
                new=AsyncMock(
                    return_value=f"/remote/project/runs/{run_id}"
                ),
            ),
            patch.object(
                SlurmNode,
                "_read_server_info",
                new=AsyncMock(return_value=server_info),
            ),
        ):
            with patch.object(
                SlurmNode, "_attach_reconnect", new=AsyncMock()
            ):
                await SlurmNode.reconnect("login.example", "123456")

        self.assertEqual(SlurmNode._run_id, run_id)
        self.assertEqual(
            SlurmNode._reconnect_info,
            ("123456", "gpu01", 43123, "a" * 32),
        )

    async def test_missing_job_link_is_rejected(self) -> None:
        with patch.object(SlurmNode, "_ssh", new=AsyncMock(return_value="")):
            with self.assertRaisesRegex(RuntimeError, "Job does not exist"):
                await SlurmNode._prepare_reconnect("123456")

    async def test_disconnect_clears_connection_configuration(self) -> None:
        SlurmNode.codebase = Path("/local/remote")
        SlurmNode._jobs = {"123456": SimpleNamespace(tunnel=None)}
        SlurmNode.nodes = {"123456": object()}

        with (
            patch.object(SlurmNode, "_stop_tunnel", new=AsyncMock()),
            patch.object(SlurmNode, "_run", new=AsyncMock()),
        ):
            await SlurmNode.disconnect()

        self.assertIsNone(SlurmNode.target)
        self.assertIsNone(SlurmNode._remote_dir_input)
        self.assertIsNone(SlurmNode.codebase)
        self.assertEqual(SlurmNode._jobs, {})
        self.assertEqual(SlurmNode.nodes, {})
        self.assertFalse(SlurmNode._connected)

    async def test_submit_links_job_id_to_run(self) -> None:
        expected = object()
        with (
            patch.object(
                SlurmNode,
                "_reserve_run",
                new=AsyncMock(
                    return_value=(
                        "c" * 32,
                        "/remote/project/runs/" + "c" * 32,
                    )
                ),
            ),
            patch.object(
                SlurmNode,
                "_upload_script",
                new=AsyncMock(
                    return_value="/remote/project/runs/" + "c" * 32 + "/submit.sh"
                ),
            ),
            patch.object(SlurmNode, "_ssh", new=AsyncMock(return_value="123456")),
            patch.object(SlurmNode, "_link_job", new=AsyncMock()) as link_job,
            patch.object(
                SlurmNode,
                "_wait_for_server_info",
                new=AsyncMock(return_value=("gpu01", 43123, "a" * 32)),
            ),
            patch.object(
                SlurmNode, "_attach_worker", new=AsyncMock(return_value=expected)
            ),
        ):
            with tempfile.NamedTemporaryFile() as script:
                node = await SlurmNode.sbatch(script.name)

        self.assertIs(node, expected)
        link_job.assert_awaited_once_with("123456", "c" * 32)

    async def test_link_job_creates_global_index_symlink(self) -> None:
        ssh = AsyncMock(return_value="CREATED")
        with patch.object(SlurmNode, "_ssh", new=ssh):
            await SlurmNode._link_job("123456", "d" * 32)

        command = ssh.await_args.args[0]
        self.assertIn("/remote/project/runs/" + "d" * 32, command)
        self.assertIn("/home/user/.slurmBridge/jobs/123456", command)

    async def test_unlink_job_only_removes_global_index_symlink(self) -> None:
        ssh = AsyncMock()
        with patch.object(SlurmNode, "_ssh", new=ssh):
            await SlurmNode._unlink_job("123456")

        command = ssh.await_args.args[0]
        self.assertIn("test -L /home/user/.slurmBridge/jobs/123456", command)
        self.assertIn("rm -- /home/user/.slurmBridge/jobs/123456", command)
        self.assertNotIn("/remote/project/runs", command)

    async def test_custom_remote_dir_keeps_global_job_index(self) -> None:
        SlurmNode._reset()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / "__init__.py").touch()
            with (
                patch.object(SlurmNode, "_run", new=AsyncMock()),
                patch.object(
                    SlurmNode,
                    "_resolve_remote_dir",
                    new=AsyncMock(
                        side_effect=["/custom/project", "/home/user/.slurmBridge"]
                    ),
                ) as resolve_remote_dir,
                patch.object(SlurmNode, "_prepare_new", new=AsyncMock()),
            ):
                await SlurmNode.connect(
                    "login.example",
                    codebase=source,
                    remote_dir="custom/project",
                )

        self.assertEqual(
            resolve_remote_dir.await_args_list[0].args,
            ("custom/project",),
        )
        self.assertEqual(
            resolve_remote_dir.await_args_list[1].args,
            (".slurmBridge",),
        )
        self.assertEqual(
            SlurmNode._job_index_dir,
            "/home/user/.slurmBridge/jobs",
        )

    async def test_uploaded_script_exports_run_id(self) -> None:
        run_id = "e" * 32
        ssh = AsyncMock()
        with (
            patch.object(SlurmNode, "_run", new=AsyncMock()),
            patch.object(SlurmNode, "_ssh", new=ssh),
        ):
            await SlurmNode._upload_script(
                Path("job.sh"),
                f"/remote/project/runs/{run_id}",
                run_id,
            )

        command = ssh.await_args.args[0]
        self.assertIn(f"SLURMBRIDGE_RUN_ID={run_id}", command)

    async def test_sync_uses_shared_framework_and_codebase(self) -> None:
        SlurmNode.codebase = Path("/local/remote")
        with (
            patch.object(SlurmNode, "_ssh", new=AsyncMock()),
            patch.object(
                SlurmNode, "_sync_directory", new=AsyncMock()
            ) as sync_directory,
        ):
            await SlurmNode._sync_project()

        self.assertEqual(
            sync_directory.await_args_list[0].args,
            (Path("/local/remote"), "/remote/project/codebase/remote"),
        )
        self.assertEqual(
            sync_directory.await_args_list[1].args[1],
            "/remote/project/framework/slurmbridge",
        )

    async def test_start_tunnel_retries_when_local_port_is_taken(self) -> None:
        failed = SimpleNamespace(returncode=255)
        connected = SimpleNamespace(returncode=None)
        with (
            patch.object(
                SlurmNode,
                "_unused_local_port",
                side_effect=[41000, 41001],
            ),
            patch(
                "slurmbridge.SlurmNode.asyncio.create_subprocess_exec",
                new=AsyncMock(side_effect=[failed, connected]),
            ) as create_process,
            patch(
                "slurmbridge.SlurmNode.asyncio.sleep",
                new=AsyncMock(),
            ),
        ):
            port, tunnel = await SlurmNode._start_tunnel("gpu01", 43123)

        self.assertEqual(port, 41001)
        self.assertIs(tunnel, connected)
        self.assertEqual(create_process.await_count, 2)
        self.assertIn("41000:gpu01:43123", create_process.await_args_list[0].args)
        self.assertIn("41001:gpu01:43123", create_process.await_args_list[1].args)


if __name__ == "__main__":
    unittest.main()
