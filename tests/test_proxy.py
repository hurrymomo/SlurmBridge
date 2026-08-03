from __future__ import annotations

import asyncio
import gc
import unittest
import weakref
from unittest.mock import AsyncMock, patch

from slurmbridge.proxy import RemoteObject
from slurmbridge.registry import REMOTE_CLASSES, RemoteObjectSpec
from slurmbridge.runtime import Runtime


class Counter:
    def run(self, timeout=None):
        pass

    def close(self):
        pass

    def increment(self):
        pass


REMOTE_CLASSES["remote.objects.counter:Counter"] = Counter
REMOTE_CLASSES["remote:Counter"] = Counter


class FakeRuntime(Runtime):
    def __init__(self) -> None:
        self.created = []
        self.called = []
        self.destroyed = []
        super().__init__(
            "http://127.0.0.1:8000",
            "token",
            runtime_id="123",
        )

    async def create(self, object_id, class_path, args, kwargs):
        self.created.append(
            {
                "object_id": object_id,
                "class_path": class_path,
                "args": list(args),
                "kwargs": kwargs,
            }
        )
        return {"object_id": object_id}

    async def call(self, object_id, method, args, kwargs, *, timeout=None):
        payload = {
            "object_id": object_id,
            "method": method,
            "args": list(args),
            "kwargs": kwargs,
        }
        self.called.append((payload, timeout))
        return "result"

    async def destroy(self, object_id):
        self.destroyed.append(object_id)
        return True


class FakeRemoteObject(RemoteObject):
    def __init__(self) -> None:
        self.runtime = FakeRuntime()
        super().__init__(
            self.runtime,
            "Counter-1",
            class_path="remote.objects.counter:Counter",
        )

        self.created = self.runtime.created
        self.called = self.runtime.called
        self.destroyed = self.runtime.destroyed


class RemoteObjectTest(unittest.IsolatedAsyncioTestCase):
    async def test_creation_and_timeout_passthrough(self):
        runtime = FakeRuntime()
        proxy = await RemoteObjectSpec(
            "remote.objects.counter:Counter", (10,), {}
        ).to(runtime)

        result = await proxy.run(
            timeout=20,
            _rpc_timeout=3,
        )

        self.assertEqual(result, "result")
        self.assertEqual(len(runtime.created), 1)
        self.assertEqual(
            runtime.called,
            [
                (
                    {
                        "object_id": proxy.object_id,
                        "method": "run",
                        "args": [],
                        "kwargs": {"timeout": 20},
                    },
                    3,
                )
            ],
        )

    async def test_unknown_method_is_rejected_before_rpc(self):
        proxy = FakeRemoteObject()

        with self.assertRaisesRegex(AttributeError, "no remote method"):
            proxy.missing()

        self.assertEqual(proxy.called, [])

    async def test_invalid_arguments_are_rejected_before_rpc(self):
        proxy = FakeRemoteObject()

        with self.assertRaises(TypeError):
            await proxy.increment(1, 2)

        self.assertEqual(proxy.called, [])

    async def test_private_method_is_rejected_by_getattr(self):
        proxy = FakeRemoteObject()

        with self.assertRaises(AttributeError):
            proxy._private

        self.assertEqual(proxy.called, [])

    async def test_persistent_objects_get_stable_ids(self):
        runtime = FakeRuntime()
        spec = RemoteObjectSpec("remote:Counter", (), {})
        first = await spec.to(runtime, "model")
        second = await spec.to(runtime, "model")
        anonymous = await spec.to(runtime)

        self.assertEqual(first.object_id, second.object_id)
        self.assertEqual(first.object_id, "@persistent:model")
        self.assertNotEqual(first.object_id, anonymous.object_id)

        assert anonymous._finalizer is not None
        anonymous._finalizer.detach()

    async def test_invalid_persistent_id_is_rejected_before_create(self):
        runtime = FakeRuntime()

        with self.assertRaises(ValueError):
            await RemoteObjectSpec("remote:Counter", (), {}).to(
                runtime, "../model"
            )

        self.assertEqual(runtime.created, [])

    async def test_replacement_response_emits_local_warning(self):
        runtime = FakeRuntime()
        runtime.create = AsyncMock(
            side_effect=lambda object_id, *_: {
                "object_id": object_id,
                "replaced": True,
            }
        )
        with self.assertWarnsRegex(RuntimeWarning, "old object was replaced"):
            proxy = await RemoteObjectSpec("remote:Counter", (), {}).to(runtime)
        assert proxy._finalizer is not None
        proxy._finalizer.detach()

    async def test_close_is_a_normal_remote_method(self):
        proxy = FakeRemoteObject()

        self.assertEqual(await proxy.close(), "result")
        self.assertEqual(proxy.destroyed, [])
        self.assertEqual(proxy.called[0][0]["method"], "close")
        assert proxy._finalizer is not None
        proxy._finalizer.detach()

    async def test_anonymous_proxy_gc_schedules_destroy(self):
        runtime = FakeRuntime()
        with patch.object(runtime, "_schedule_destroy") as schedule_destroy:
            proxy = await RemoteObjectSpec("remote:Counter", (), {}).to(runtime)
            object_id = proxy.object_id
            reference = weakref.ref(proxy)
            del proxy
            gc.collect()

        self.assertIsNone(reference())
        schedule_destroy.assert_called_once_with(object_id)

if __name__ == "__main__":
    unittest.main()
