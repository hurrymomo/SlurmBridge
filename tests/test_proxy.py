from __future__ import annotations

import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

from slurmbridge.ComputeNode import ComputeNode
from slurmbridge.proxy import RemoteObject


class FakeRemoteObject(RemoteObject):
    def __init__(self) -> None:
        self.created = []
        self.called = []
        self.destroyed = []
        super().__init__(
            ComputeNode("123", "127.0.0.1", 8000),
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

    async def test_close_destroys_created_object(self):
        proxy = FakeRemoteObject()

        await proxy._create()
        self.assertTrue(await proxy.close())
        self.assertEqual(proxy.destroyed, ["Counter-1"])
        self.assertFalse(await proxy.close())

    async def test_call_prints_name_status_and_elapsed_time(self):
        proxy = FakeRemoteObject()
        await proxy._create()
        output = StringIO()

        with patch(
            "slurmbridge.proxy.time.perf_counter", side_effect=[10.0, 10.125]
        ), redirect_stdout(output):
            await proxy.run()

        self.assertEqual(
            output.getvalue(),
            "[_RPC Call_]: Counter.run Succeeded in 0.125s\n",
        )


if __name__ == "__main__":
    unittest.main()
