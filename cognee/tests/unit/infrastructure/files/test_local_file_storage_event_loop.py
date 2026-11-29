import asyncio
import threading
import time

import pytest

from cognee.infrastructure.files.storage.LocalFileStorage import LocalFileStorage


async def _run_while_counting_ticks(operation):
    ticks = 0
    stop_ticker = asyncio.Event()

    async def ticker() -> None:
        nonlocal ticks
        while not stop_ticker.is_set():
            ticks += 1
            await asyncio.sleep(0.005)

    ticker_task = asyncio.create_task(ticker())
    result = await operation
    stop_ticker.set()
    await ticker_task
    return result, ticks


@pytest.mark.asyncio
async def test_store_write_does_not_block_the_event_loop(tmp_path, monkeypatch):
    storage = LocalFileStorage(str(tmp_path))
    original_store = storage._store_sync
    started = threading.Event()
    thread_ids: list[int] = []

    def slow_store(*args):
        thread_ids.append(threading.get_ident())
        started.set()
        time.sleep(0.12)
        return original_store(*args)

    monkeypatch.setattr(storage, "_store_sync", slow_store)

    operation = asyncio.create_task(storage.store("doc.txt", "stored content", overwrite=True))
    assert await asyncio.to_thread(started.wait, 1)
    result, ticks = await _run_while_counting_ticks(operation)

    assert result.startswith("file://")
    assert (tmp_path / "doc.txt").read_text(encoding="utf-8") == "stored content"
    assert thread_ids != [threading.get_ident()]
    assert ticks >= 3


@pytest.mark.asyncio
async def test_open_read_io_does_not_block_the_event_loop(tmp_path, monkeypatch):
    storage = LocalFileStorage(str(tmp_path))
    await storage.store("doc.txt", "stored content", overwrite=True)
    original_open = storage._open_sync
    started = threading.Event()
    thread_ids: list[int] = []

    def slow_open(*args, **kwargs):
        thread_ids.append(threading.get_ident())
        started.set()
        time.sleep(0.12)
        return original_open(*args, **kwargs)

    monkeypatch.setattr(storage, "_open_sync", slow_open)

    async def open_file():
        async with storage.open("doc.txt", "rb") as file:
            return file.read()

    operation = asyncio.create_task(open_file())
    assert await asyncio.to_thread(started.wait, 1)
    result, ticks = await _run_while_counting_ticks(operation)

    assert result == b"stored content"
    assert thread_ids != [threading.get_ident()]
    assert ticks >= 3
