from __future__ import annotations

import asyncio
import json
import threading
import unittest

from slurmbridge.registry import REMOTE_CLASSES
from slurmbridge.runtime.service import ComputeService


class ConcurrentConstructor:
    barrier = threading.Barrier(2)
    constructions = 0

    def __init__(self, value: int) -> None:
        self.barrier.wait(timeout=2)
        type(self).constructions += 1
        self.value = value


class StatefulObject:
    constructions = 0

    def __init__(self, value: int) -> None:
        type(self).constructions += 1
        self.value = value
        self.closed = False

    def close(self) -> None:
        self.closed = True


class FailingConstructor:
    def __init__(self) -> None:
        raise RuntimeError("construction failed")


class ComputeServiceTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        StatefulObject.constructions = 0
        ConcurrentConstructor.constructions = 0

    async def test_rpc_endpoints_require_bearer_token(self) -> None:
        service = ComputeService(rpc_token="secret-token")
        handler = service._handle(service.health)

        class Request:
            def __init__(self, authorization: str = "") -> None:
                self.headers = {"Authorization": authorization}

            async def json(self) -> dict[str, object]:
                return {}

        unauthorized = await handler(Request())
        authorized = await handler(Request("Bearer secret-token"))

        self.assertEqual(unauthorized.status, 401)
        self.assertEqual(authorized.status, 200)
        self.assertTrue(json.loads(authorized.text)["ok"])

    async def test_destroy_many_removes_objects_in_one_request(self) -> None:
        service = ComputeService(rpc_token="test-token")
        service._non_persistent_objects = {
            "Counter-1": object(),
            "Counter-2": object(),
            "Counter-3": object(),
        }

        result = await service.destroy_many(
            {"object_ids": ["Counter-1", "Counter-3", "Counter-missing"]}
        )

        self.assertEqual(result, {"destroyed": 2})
        self.assertEqual(list(service._non_persistent_objects), ["Counter-2"])

    async def test_reconnect_preserves_persistent_and_destroys_anonymous(self) -> None:
        class_path = f"{__name__}:StatefulObject"
        REMOTE_CLASSES[class_path] = StatefulObject
        service = ComputeService(rpc_token="test-token")
        try:
            await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [10],
                    "kwargs": {},
                }
            )
            await service.create(
                {
                    "object_id": "StatefulObject-random",
                    "class_path": class_path,
                    "args": [20],
                    "kwargs": {},
                }
            )
            service._persistent_objects["@persistent:model"].instance.value = 99

            result = await service.reconnect({})
            recovered = await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [10],
                    "kwargs": {},
                }
            )
        finally:
            REMOTE_CLASSES.pop(class_path, None)

        self.assertEqual(result, {"destroyed": 1, "preserved": 1})
        self.assertNotIn(
            "StatefulObject-random", service._non_persistent_objects
        )
        self.assertEqual(
            service._persistent_objects["@persistent:model"].instance.value, 99
        )
        self.assertTrue(recovered["already_exists"])

    async def test_same_persistent_id_concurrent_create_is_not_serialized(self) -> None:
        class_path = f"{__name__}:ConcurrentConstructor"
        REMOTE_CLASSES[class_path] = ConcurrentConstructor
        service = ComputeService(rpc_token="test-token")
        payload = {
            "object_id": "@persistent:model",
            "class_path": class_path,
            "args": [1],
            "kwargs": {},
        }
        try:
            first, second = await asyncio.gather(
                service.create(dict(payload)),
                service.create(dict(payload)),
            )
        finally:
            REMOTE_CLASSES.pop(class_path, None)
            ConcurrentConstructor.barrier.reset()

        self.assertEqual(ConcurrentConstructor.constructions, 2)
        self.assertFalse(first["already_exists"])
        self.assertFalse(second["already_exists"])
        self.assertIn("@persistent:model", service._persistent_objects)

    async def test_constructor_conflict_automatically_replaces_object(self) -> None:
        class_path = f"{__name__}:StatefulObject"
        REMOTE_CLASSES[class_path] = StatefulObject
        service = ComputeService(rpc_token="test-token")
        try:
            await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [1],
                    "kwargs": {},
                }
            )
            original = service._persistent_objects["@persistent:model"].instance
            result = await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [2],
                    "kwargs": {},
                }
            )
        finally:
            REMOTE_CLASSES.pop(class_path, None)

        self.assertTrue(result["replaced"])
        self.assertFalse(original.closed)
        self.assertEqual(
            service._persistent_objects["@persistent:model"].instance.value, 2
        )

    async def test_same_constructor_reuses_object_without_replacement(self) -> None:
        class_path = f"{__name__}:StatefulObject"
        REMOTE_CLASSES[class_path] = StatefulObject
        service = ComputeService(rpc_token="test-token")
        try:
            await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [1],
                    "kwargs": {},
                }
            )
            original = service._persistent_objects["@persistent:model"].instance
            result = await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": class_path,
                    "args": [1],
                    "kwargs": {},
                }
            )
        finally:
            REMOTE_CLASSES.pop(class_path, None)

        self.assertTrue(result["already_exists"])
        self.assertFalse(result["replaced"])
        self.assertFalse(original.closed)
        self.assertIs(
            service._persistent_objects["@persistent:model"].instance, original
        )
        self.assertEqual(StatefulObject.constructions, 1)

    async def test_failed_replacement_preserves_existing_object(self) -> None:
        stateful_path = f"{__name__}:StatefulObject"
        failing_path = f"{__name__}:FailingConstructor"
        REMOTE_CLASSES[stateful_path] = StatefulObject
        REMOTE_CLASSES[failing_path] = FailingConstructor
        service = ComputeService(rpc_token="test-token")
        try:
            await service.create(
                {
                    "object_id": "@persistent:model",
                    "class_path": stateful_path,
                    "args": [1],
                    "kwargs": {},
                }
            )
            original = service._persistent_objects["@persistent:model"]
            with self.assertRaisesRegex(RuntimeError, "construction failed"):
                await service.create(
                    {
                        "object_id": "@persistent:model",
                        "class_path": failing_path,
                        "args": [],
                        "kwargs": {},
                    }
                )
        finally:
            REMOTE_CLASSES.pop(stateful_path, None)
            REMOTE_CLASSES.pop(failing_path, None)

        self.assertIs(
            service._persistent_objects["@persistent:model"], original
        )

    async def test_different_objects_construct_concurrently(self) -> None:
        class_path = f"{__name__}:ConcurrentConstructor"
        REMOTE_CLASSES[class_path] = ConcurrentConstructor
        service = ComputeService(rpc_token="test-token")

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
        self.assertEqual(len(service._non_persistent_objects), 2)

    async def test_close_signals_worker_exit(self) -> None:
        close_event = asyncio.Event()
        service = ComputeService(close_event, rpc_token="test-token")

        result = await service.close({})
        await asyncio.wait_for(close_event.wait(), timeout=1)

        self.assertEqual(result, {"closing": True})

if __name__ == "__main__":
    unittest.main()
