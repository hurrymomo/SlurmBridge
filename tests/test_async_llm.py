from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace


class FakeAsyncEngineArgs:
    def __init__(self, **options):
        self.options = options


class FakeSamplingParams:
    def __init__(self, **options):
        self.options = options


class FakeAsyncLLMEngine:
    active = 0
    max_active = 0
    lock = threading.Lock()

    @classmethod
    def from_engine_args(cls, engine_args):
        return cls()

    async def generate(self, prompt, sampling_params, request_id):
        with self.lock:
            type(self).active += 1
            type(self).max_active = max(type(self).max_active, type(self).active)
        try:
            await asyncio.sleep(0.05)
            yield SimpleNamespace(
                outputs=[SimpleNamespace(text=f"{request_id}:{prompt}")]
            )
        finally:
            with self.lock:
                type(self).active -= 1

    async def abort(self, request_id):
        return None

    async def shutdown(self):
        return None


def install_fake_vllm() -> None:
    modules = {
        "vllm": types.ModuleType("vllm"),
        "vllm.engine": types.ModuleType("vllm.engine"),
        "vllm.engine.arg_utils": types.ModuleType("vllm.engine.arg_utils"),
        "vllm.engine.async_llm_engine": types.ModuleType(
            "vllm.engine.async_llm_engine"
        ),
    }
    modules["vllm"].SamplingParams = FakeSamplingParams
    modules["vllm.engine.arg_utils"].AsyncEngineArgs = FakeAsyncEngineArgs
    modules[
        "vllm.engine.async_llm_engine"
    ].AsyncLLMEngine = FakeAsyncLLMEngine
    sys.modules.update(modules)


class RemoteLLMTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        install_fake_vllm()
        path = (
            Path(__file__).resolve().parents[1]
            / "examples"
            / "remote"
            / "llm.py"
        )
        spec = importlib.util.spec_from_file_location("test_remote_llm", path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cls.RemoteLLM = module.RemoteLLM

    def test_concurrent_requests_share_async_engine(self):
        previous = os.environ.get("SLURMBRIDGE_REMOTE")
        os.environ["SLURMBRIDGE_REMOTE"] = "1"
        llm = self.RemoteLLM("fake-model")
        try:
            results: list[str] = []

            def invoke(index: int) -> None:
                results.append(
                    llm.generate(
                        f"prompt-{index}",
                        request_id=f"request-{index}",
                    )
                )

            threads = [
                threading.Thread(target=invoke, args=(index,))
                for index in range(4)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            self.assertEqual(len(results), 4)
            self.assertGreater(FakeAsyncLLMEngine.max_active, 1)
            self.assertEqual(llm.status()["active_requests"], 0)
        finally:
            llm.close()
            if previous is None:
                os.environ.pop("SLURMBRIDGE_REMOTE", None)
            else:
                os.environ["SLURMBRIDGE_REMOTE"] = previous


if __name__ == "__main__":
    unittest.main()
