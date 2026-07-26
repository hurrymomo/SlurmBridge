from __future__ import annotations

import asyncio
import gc
import unittest
import weakref
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import AsyncMock, patch

from slurmbridge.ComputeNode import ComputeNode
from slurmbridge.proxy import RemoteObject
from slurmbridge.registry import REMOTE_CLASSES


class Counter:
    def run(self, timeout=None):
        pass

    def close(self):
        pass

    def increment(self):
        pass


REMOTE_CLASSES["remote.objects.counter:Counter"] = Counter
REMOTE_CLASSES["remote:Counter"] = Counter


class FakeRemoteObject(RemoteObject):
    def __init__(self) -> None:
        self.created = []
        self.called = []
        self.destroyed = []
        super().__init__(
            ComputeNode("123", "127.0.0.1", 8000, "qwen-server"),
            "Counter-1",
            class_path="remote.objects.counter:Counter",
            constructor_args=(10,),
        )

    async def _request(self, operation, payload, *, timeout=None):
        if operation == "create":
            self.created.append(payload)
            return {"object_id": payload["object_id"]}
        if operation == "call":
            self.called.append((payload, timeout))
            return "result"
        self.destroyed.append(payload["object_id"])
        return True


class RemoteObjectTest(unittest.IsolatedAsyncioTestCase):
    async def test_creation_and_timeout_passthrough(self):
        proxy = FakeRemoteObject()
        await proxy._create()

        result = await proxy.run(
            timeout=20,
            _rpc_timeout=3,
        )

        self.assertEqual(result, "result")
        self.assertEqual(len(proxy.created), 1)
        self.assertEqual(
            proxy.called,
            [
                (
                    {
                        "object_id": "Counter-1",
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
        await proxy._create()

        with self.assertRaisesRegex(AttributeError, "no remote method"):
            proxy.missing()

        self.assertEqual(proxy.called, [])

    async def test_invalid_arguments_are_rejected_before_rpc(self):
        proxy = FakeRemoteObject()
        await proxy._create()

        with self.assertRaises(TypeError):
            await proxy.increment(1, 2)

        self.assertEqual(proxy.called, [])

    async def test_private_method_is_rejected_by_getattr(self):
        proxy = FakeRemoteObject()
        await proxy._create()

        with self.assertRaises(AttributeError):
            proxy._private

        self.assertEqual(proxy.called, [])

    async def test_persistent_objects_get_stable_ids(self):
        from slurmbridge.proxy import bind_remote_object

        node = ComputeNode("123", "127.0.0.1", 8000)
        first = bind_remote_object(
            node, "remote:Counter", (), {}, persistent_id="model"
        )
        second = bind_remote_object(
            node, "remote:Counter", (), {}, persistent_id="model"
        )
        anonymous = bind_remote_object(node, "remote:Counter", (), {})

        self.assertEqual(first.object_id, second.object_id)
        self.assertEqual(first.object_id, "@persistent:model")
        self.assertNotEqual(first.object_id, anonymous.object_id)
        self.assertEqual(first.persistent_id, "model")

        request = AsyncMock(
            return_value={"object_id": first.object_id, "replaced": False}
        )
        with patch.object(first, "_request", new=request):
            await first._create()
        self.assertNotIn("persistent_id", request.await_args.args[1])

    async def test_replacement_response_emits_local_warning(self):
        proxy = FakeRemoteObject()
        with patch.object(
            proxy,
            "_request",
            new=AsyncMock(
                return_value={"object_id": "Counter-1", "replaced": True}
            ),
        ):
            with self.assertWarnsRegex(RuntimeWarning, "old object was replaced"):
                await proxy._create()

    async def test_close_is_a_normal_remote_method(self):
        proxy = FakeRemoteObject()

        await proxy._create()
        self.assertEqual(await proxy.close(), "result")
        self.assertEqual(proxy.destroyed, [])
        self.assertEqual(proxy.called[0][0]["method"], "close")
        assert proxy._finalizer is not None
        proxy._finalizer.detach()

    async def test_anonymous_proxy_gc_schedules_destroy(self):
        proxy = FakeRemoteObject()
        await proxy._create()
        object_id = proxy.object_id
        reference = weakref.ref(proxy)

        with patch(
            "slurmbridge.proxy._destroy_remote",
            new=AsyncMock(),
        ) as destroy_remote:
            del proxy
            gc.collect()
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        self.assertIsNone(reference())
        destroy_remote.assert_awaited_once()
        self.assertEqual(destroy_remote.await_args.args[1], object_id)

    async def test_every_rpc_prints_name_status_and_elapsed_time(self):
        proxy = FakeRemoteObject()
        output = StringIO()

        with patch(
            "slurmbridge.proxy.time.perf_counter",
            side_effect=[10.0, 10.1, 20.0, 20.125, 30.0, 30.2],
        ), redirect_stdout(output):
            await proxy._create()
            await proxy.run()
            await proxy.close()

        assert proxy._finalizer is not None
        proxy._finalizer.detach()

        self.assertEqual(
            output.getvalue(),
            "[_RPC Create_]: Counter.__init__ "
            "Succeeded in 0.100s\n"
            "[_RPC Call_]: Counter.run Succeeded in 0.125s\n"
            "[_RPC Call_]: Counter.close "
            "Succeeded in 0.200s\n",
        )


if __name__ == "__main__":
    unittest.main()
