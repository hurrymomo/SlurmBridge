from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from slurmbridge import LocalBackend


PACKAGE_SOURCE = """\
from slurmbridge import remote

@remote
class Counter:
    def __init__(self, value=0):
        self.value = value

    def increment(self):
        self.value += 1
        return self.value
"""


class LocalBackendTest(unittest.IsolatedAsyncioTestCase):
    async def test_acquire_uses_pid_and_does_not_mark_client_remote(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "local_objects"
            package.mkdir()
            (package / "__init__.py").write_text(PACKAGE_SOURCE, encoding="utf-8")
            script = root / "job.sh"
            marker = root / "script-ran"
            script.write_text(
                f"#!/bin/bash\nprintf ran > {marker}\n", encoding="utf-8"
            )
            index_dir = root / "index"

            backend = await LocalBackend.connect(
                index_dir=index_dir, startup_timeout=5
            )
            await backend.sync(package)
            runtime = await backend.acquire_runtime(script)
            try:
                self.assertTrue(runtime.runtime_id.isdigit())
                process = next(iter(backend._jobs.values())).process
                self.assertIsNotNone(process)
                self.assertEqual(int(runtime.runtime_id), process.pid)
                self.assertTrue(marker.is_file())
                self.assertNotEqual(os.environ.get("SLURMBRIDGE_REMOTE"), "1")
                self.assertTrue((index_dir / f"{runtime.runtime_id}.json").is_file())
                await runtime.create(
                    "@persistent:counter",
                    "local_objects:Counter",
                    (4,),
                    {},
                )
                self.assertEqual(
                    await runtime.call("@persistent:counter", "increment", (), {}),
                    5,
                )
            finally:
                await backend.close()

            self.assertFalse((index_dir / f"{runtime.runtime_id}.json").exists())

    async def test_disconnect_and_reconnect_to_running_worker(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "local_objects"
            package.mkdir()
            (package / "__init__.py").write_text(PACKAGE_SOURCE, encoding="utf-8")
            script = root / "job.sh"
            script.write_text("#!/bin/bash\n", encoding="utf-8")
            index_dir = root / "index"

            backend = await LocalBackend.connect(
                index_dir=index_dir, startup_timeout=5
            )
            await backend.sync(package)
            runtime = await backend.acquire_runtime(script)
            job_id = runtime.runtime_id
            await runtime.create(
                "@persistent:counter",
                "local_objects:Counter",
                (10,),
                {},
            )
            await backend.disconnect()

            recovered_backend = await LocalBackend.connect(
                index_dir=index_dir, startup_timeout=5
            )
            recovered_runtime = await recovered_backend.attach_runtime(job_id)
            try:
                self.assertEqual(recovered_runtime.runtime_id, job_id)
                self.assertTrue((await recovered_runtime.health())["ok"])
                recovered = await recovered_runtime.create(
                    "@persistent:counter",
                    "local_objects:Counter",
                    (10,),
                    {},
                )
                self.assertTrue(recovered["already_exists"])
                self.assertEqual(
                    await recovered_runtime.call(
                        "@persistent:counter", "increment", (), {}
                    ),
                    11,
                )
            finally:
                await recovered_backend.close()

    async def test_sync_validates_package(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            backend = await LocalBackend.connect(index_dir=Path(directory) / "index")
            with self.assertRaisesRegex(FileNotFoundError, "__init__.py"):
                await backend.sync(directory)

    async def test_acquire_runtime_requires_sync(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            backend = await LocalBackend.connect(index_dir=Path(directory) / "index")
            with self.assertRaisesRegex(RuntimeError, "call sync"):
                await backend.acquire_runtime("job.sh")
