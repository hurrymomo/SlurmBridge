from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock
from unittest.mock import patch

from slurmbridge.runtime import Runtime


class _Response:
    def __init__(self, body=None, *, status=200, text="", error=None):
        self.body = body
        self.status = status
        self.reason = "reason"
        self._text = text
        self._error = error

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self):
        if self._error is not None:
            raise self._error
        return self.body

    async def text(self):
        return self._text


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.closed = False
        self.post_count = 0

    def post(self, *args, **kwargs):
        self.post_count += 1
        return self.responses.pop(0)

    async def close(self):
        self.closed = True


class RuntimeTest(unittest.IsolatedAsyncioTestCase):
    async def test_gc_cleanup_uses_one_worker_and_batches_objects(self) -> None:
        runtime = Runtime("http://worker", "token", runtime_id="123")
        runtime._request = AsyncMock(return_value={"destroyed": 0})
        runtime._loop = asyncio.get_running_loop()

        for index in range(300):
            runtime._schedule_destroy(f"Counter-{index}")
        await asyncio.sleep(0)
        worker = runtime._destroy_worker

        self.assertIsNotNone(worker)
        await worker
        self.assertEqual(runtime._request.await_count, 2)
        self.assertTrue(
            all(
                call.args[0] == "destroy_many"
                for call in runtime._request.await_args_list
            )
        )
        destroyed_ids = {
            object_id
            for call in runtime._request.await_args_list
            for object_id in call.args[1]["object_ids"]
        }
        self.assertEqual(
            destroyed_ids,
            {f"Counter-{index}" for index in range(300)},
        )

    async def test_requests_reuse_one_client_session(self) -> None:
        session = _Session(
            [
                _Response({"ok": True, "result": {"ok": True}}),
                _Response({"ok": True, "result": {"ok": True}}),
                _Response({"ok": True, "result": {"closing": True}}),
            ]
        )
        runtime = Runtime("http://worker", "token", runtime_id="123")
        with patch(
            "slurmbridge.runtime.client.aiohttp.ClientSession",
            return_value=session,
        ) as client_session:
            await runtime.health()
            await runtime.health()
            await runtime._close()

        client_session.assert_called_once()
        self.assertIs(runtime._session, session)
        self.assertEqual(session.post_count, 3)
        self.assertTrue(session.closed)

    async def test_non_json_response_has_protocol_error(self) -> None:
        session = _Session(
            [_Response(status=502, text="worker failed", error=ValueError())]
        )
        runtime = Runtime("http://worker", "token", runtime_id="123")
        with patch(
            "slurmbridge.runtime.client.aiohttp.ClientSession",
            return_value=session,
        ):
            with self.assertRaisesRegex(
                RuntimeError, "expected JSON object.*worker failed"
            ):
                await runtime.health()
        await runtime._close_session()

    async def test_success_response_requires_result(self) -> None:
        session = _Session([_Response({"ok": True})])
        runtime = Runtime("http://worker", "token", runtime_id="123")
        with patch(
            "slurmbridge.runtime.client.aiohttp.ClientSession",
            return_value=session,
        ):
            with self.assertRaisesRegex(RuntimeError, "missing result"):
                await runtime.health()
        await runtime._close_session()

    async def test_create_and_call_log_operation_name_and_elapsed_time(self) -> None:
        runtime = Runtime(
            "http://127.0.0.1:8000", "token", runtime_id="123"
        )
        runtime._request = AsyncMock(
            side_effect=[{"object_id": "object-1"}, "result"]
        )
        with patch(
            "slurmbridge.runtime.client.time.perf_counter",
            side_effect=[10.0, 10.1, 20.0, 20.125],
        ), self.assertLogs(
            "slurmbridge.runtime.client",
            level="INFO",
        ) as captured:
            await runtime.create("object-1", "package:Counter", (), {})
            await runtime.call("object-1", "increment", (), {})

        self.assertEqual(
            [record.getMessage() for record in captured.records],
            [
                "[_RPC Create_]: create Succeeded in 0.100s",
                "[_RPC Call_]: increment Succeeded in 0.125s",
            ],
        )

    async def test_private_close_requests_server_close_once(self) -> None:
        runtime = Runtime(
            "http://127.0.0.1:8000",
            "token",
            runtime_id="123",
        )
        runtime._request = AsyncMock(return_value={"closing": True})

        await runtime._close()
        await runtime._close()

        runtime._request.assert_awaited_once_with("close", {})
        self.assertTrue(runtime.closed)

    async def test_failed_close_can_be_retried(self) -> None:
        runtime = Runtime(
            "http://127.0.0.1:8000",
            "token",
            runtime_id="123",
        )
        runtime._request = AsyncMock(
            side_effect=[RuntimeError("failed"), {"closing": True}]
        )

        with self.assertRaisesRegex(RuntimeError, "failed"):
            await runtime._close()
        self.assertFalse(runtime.closed)

        await runtime._close()
        self.assertTrue(runtime.closed)
        self.assertEqual(runtime._request.await_count, 2)
