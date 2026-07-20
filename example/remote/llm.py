from __future__ import annotations

import asyncio
import gc
import inspect
import threading
import time
import uuid
from concurrent.futures import Future
from typing import Any, Coroutine

from slurmbridge import remote


@remote
class RemoteLLM:
    """A vLLM async engine hosted on one dedicated asyncio event loop."""

    def __init__(
        self,
        model_path: str,
        *,
        temperature: float = 1.0,
        max_tokens: int = 2048,
        top_p: float = 0.95,
        n: int = 1,
        local_rank: int = 0,
        seed: int | None = None,
        trust_remote_code: bool = True,
        max_model_len: int | None = None,
        **engine_options: Any,
    ) -> None:
        import os

        self._model_path = model_path
        self._seed = (
            seed
            if seed is not None
            else int(time.time()) % 1000 + local_rank * 1000
        )
        self._defaults = {
            "temperature": temperature,
            "max_tokens": max_tokens,
            "top_p": top_p,
            "n": n,
        }
        self._state_lock = threading.Lock()
        self._request_ids: set[str] = set()
        self._closed = False
        self._ready = False
        self._engine: Any = None

        os.environ["LOCAL_RANK"] = str(local_rank)
        os.environ["CUDA_VISIBLE_DEVICES"] = str(local_rank)

        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(
            target=self._run_event_loop,
            name=f"vllm-{uuid.uuid4().hex[:8]}",
            daemon=True,
        )
        self._loop_thread.start()

        options: dict[str, Any] = {
            "model": model_path,
            "trust_remote_code": trust_remote_code,
            "seed": self._seed,
            **engine_options,
        }
        if max_model_len is not None:
            options["max_model_len"] = max_model_len

        try:
            self._submit(self._initialize(options)).result()
        except BaseException:
            self._closed = True
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=5)
            raise

    def generate(
        self,
        prompt: str,
        *,
        request_id: str | None = None,
        **sampling_options: Any,
    ) -> str:
        """Submit one request and wait for its output in the HTTP worker thread."""
        if not isinstance(prompt, str):
            raise TypeError("prompt must be a string")
        request_id = request_id or uuid.uuid4().hex
        return self._submit(
            self._generate_async(prompt, request_id, sampling_options)
        ).result()

    def generate_many(
        self,
        prompts: list[str],
        **sampling_options: Any,
    ) -> list[str]:
        """Submit multiple independent requests to the same async scheduler."""
        if not isinstance(prompts, list) or not all(
            isinstance(prompt, str) for prompt in prompts
        ):
            raise TypeError("prompts must be a list of strings")
        if not prompts:
            return []
        return self._submit(
            self._generate_many_async(prompts, sampling_options)
        ).result()

    def abort(self, request_id: str) -> bool:
        """Abort an in-flight request by its explicit request ID."""
        if not isinstance(request_id, str) or not request_id:
            raise ValueError("request_id must be a non-empty string")
        with self._state_lock:
            exists = request_id in self._request_ids
        if not exists:
            return False
        self._submit(self._engine.abort(request_id)).result()
        return True

    def status(self) -> dict[str, Any]:
        with self._state_lock:
            active_request_ids = sorted(self._request_ids)
            ready = self._ready and not self._closed
        return {
            "ready": ready,
            "model_path": self._model_path,
            "seed": self._seed,
            "active_requests": len(active_request_ids),
            "active_request_ids": active_request_ids,
            "engine_type": (
                type(self._engine).__name__
                if self._engine is not None
                else None
            ),
        }

    def close(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
        try:
            self._submit(self._shutdown_async(), allow_closed=True).result(timeout=30)
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=10)
            self._engine = None
            self._ready = False
            gc.collect()
            try:
                import torch

                if torch.cuda.is_available():
                    torch.cuda.empty_cache()
            except ImportError:
                pass

    def _run_event_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()
        pending = asyncio.all_tasks(self._loop)
        for task in pending:
            task.cancel()
        if pending:
            self._loop.run_until_complete(
                asyncio.gather(*pending, return_exceptions=True)
            )
        self._loop.close()

    async def _initialize(self, options: dict[str, Any]) -> None:
        from vllm.engine.arg_utils import AsyncEngineArgs

        engine_args = AsyncEngineArgs(**options)
        try:
            # The public compatibility class selects the V1 implementation when
            # appropriate on vLLM releases that still provide it.
            from vllm.engine.async_llm_engine import AsyncLLMEngine
        except ImportError:
            from vllm.v1.engine.async_llm import AsyncLLM

            engine_class = AsyncLLM
        else:
            engine_class = AsyncLLMEngine

        self._engine = engine_class.from_engine_args(engine_args)
        with self._state_lock:
            self._ready = True

    async def _generate_many_async(
        self,
        prompts: list[str],
        sampling_options: dict[str, Any],
    ) -> list[str]:
        requests = [
            self._generate_async(
                prompt,
                uuid.uuid4().hex,
                sampling_options,
            )
            for prompt in prompts
        ]
        return list(await asyncio.gather(*requests))

    async def _generate_async(
        self,
        prompt: str,
        request_id: str,
        sampling_options: dict[str, Any],
    ) -> str:
        from vllm import SamplingParams

        with self._state_lock:
            if request_id in self._request_ids:
                raise ValueError(f"Duplicate request_id: {request_id}")
            self._request_ids.add(request_id)

        params = SamplingParams(
            **{
                **self._defaults,
                **sampling_options,
            }
        )
        final_output = None
        try:
            async for output in self._engine.generate(
                prompt,
                params,
                request_id,
            ):
                final_output = output
        except asyncio.CancelledError:
            await self._engine.abort(request_id)
            raise
        finally:
            with self._state_lock:
                self._request_ids.discard(request_id)

        if final_output is None:
            raise RuntimeError(f"vLLM returned no output for request {request_id}")
        return final_output.outputs[0].text

    async def _shutdown_async(self) -> None:
        with self._state_lock:
            request_ids = list(self._request_ids)
        for request_id in request_ids:
            try:
                await self._engine.abort(request_id)
            except Exception:
                pass

        shutdown = getattr(self._engine, "shutdown", None)
        if shutdown is not None:
            result = shutdown()
            if inspect.isawaitable(result):
                await result
            return

        shutdown_background_loop = getattr(
            self._engine,
            "shutdown_background_loop",
            None,
        )
        if shutdown_background_loop is not None:
            result = shutdown_background_loop()
            if inspect.isawaitable(result):
                await result

    def _submit(
        self,
        coroutine: Coroutine[Any, Any, Any],
        *,
        allow_closed: bool = False,
    ) -> Future[Any]:
        with self._state_lock:
            closed = self._closed
        if closed and not allow_closed:
            coroutine.close()
            raise RuntimeError("LLM has been closed")
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop)
