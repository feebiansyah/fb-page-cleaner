"""The same concurrency and per-request delay for Feed and Story deletions."""

import asyncio


class DeletePacer:
    def __init__(self, concurrency: int, delay_ms: int):
        self.concurrency = max(1, min(int(concurrency), 5))
        self.delay_seconds = max(0, min(int(delay_ms), 60000)) / 1000
        self.semaphore = asyncio.Semaphore(self.concurrency)

    async def __aenter__(self):
        await self.semaphore.acquire()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        try:
            if self.delay_seconds:
                await asyncio.sleep(self.delay_seconds)
        finally:
            self.semaphore.release()
