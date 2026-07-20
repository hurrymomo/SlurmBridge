from __future__ import annotations

import asyncio
import threading
import unittest

from slurmbridge.registry import REMOTE_CLASSES
from slurmbridge.runtime.service import ComputeService


class ConcurrentConstructor:
    barrier = threading.Barrier(2)

    def __init__(self, value: int) -> None:
        self.barrier.wait(timeout=2)
        self.value = value


class ComputeServiceTest(unittest.IsolatedAsyncioTestCase):
    async def test_different_objects_construct_concurrently(self) -> None:
        class_path = f"{__name__}:ConcurrentConstructor"
        REMOTE_CLASSES[class_path] = ConcurrentConstructor
        service = ComputeService()

        try:
            first, second = await asyncio.gather(
                service.create(
                    {
                        "object_id": "Counter-first",
                        "class_path": class_path,
                        "args": [1],
                        "kwargs": {},
                    }
                ),
                service.create(
                    {
                        "object_id": "Counter-second",
                        "class_path": class_path,
                        "args": [2],
                        "kwargs": {},
                    }
                ),
            )
        finally:
            REMOTE_CLASSES.pop(class_path, None)
            ConcurrentConstructor.barrier.reset()

        self.assertFalse(first["already_exists"])
        self.assertFalse(second["already_exists"])
        self.assertEqual(len(service._objects), 2)

    async def test_shutdown_signals_worker_exit(self) -> None:
        shutdown_event = asyncio.Event()
        service = ComputeService(shutdown_event)

        result = await service.shutdown({})
        await asyncio.wait_for(shutdown_event.wait(), timeout=1)

        self.assertEqual(result, {"shutting_down": True})


if __name__ == "__main__":
    unittest.main()
