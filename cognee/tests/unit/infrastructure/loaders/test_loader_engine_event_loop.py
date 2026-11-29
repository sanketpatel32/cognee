import asyncio
import threading
import time
from typing import Any

import pytest

from cognee.infrastructure.loaders.LoaderEngine import LoaderEngine
from cognee.infrastructure.loaders.LoaderInterface import LoaderInterface


class BlockingLoader(LoaderInterface):
    loader_name = "blocking_loader"

    def __init__(self, thread_ids: list[int], started: threading.Event) -> None:
        self.thread_ids = thread_ids
        self.started = started

    @property
    def supported_extensions(self) -> list[str]:
        return ["txt"]

    @property
    def supported_mime_types(self) -> list[str]:
        return ["text/plain"]

    def can_handle(self, extension: str, mime_type: str) -> bool:
        return extension in self.supported_extensions and mime_type in self.supported_mime_types

    async def load(self, file_path: str, **kwargs: Any) -> str:
        self.thread_ids.append(threading.get_ident())
        self.started.set()
        time.sleep(0.12)
        return "loaded"


@pytest.mark.asyncio
async def test_loader_parsing_does_not_block_the_event_loop(tmp_path):
    document = tmp_path / "document.txt"
    document.write_text("plain text", encoding="utf-8")

    started = threading.Event()
    thread_ids: list[int] = []
    engine = LoaderEngine()
    engine.register_loader(BlockingLoader(thread_ids, started))

    ticks = 0
    stop_ticker = asyncio.Event()

    async def ticker() -> None:
        nonlocal ticks
        while not stop_ticker.is_set():
            ticks += 1
            await asyncio.sleep(0.005)

    ticker_task = asyncio.create_task(ticker())
    load_task = asyncio.create_task(
        engine.load_file(str(document), preferred_loaders={BlockingLoader.loader_name: {}})
    )

    assert await asyncio.to_thread(started.wait, 1)
    ticks = 0
    await asyncio.sleep(0.05)

    assert await load_task == "loaded"
    stop_ticker.set()
    await ticker_task

    assert thread_ids != [threading.get_ident()]
    assert ticks >= 3
