import asyncio
import aiohttp
from collections import deque
from typing import List, Dict, Optional
from models import AdaptiveStatsEntry, ResultEntry, Summary


class DynamicSemaphore:
    def __init__(self, initial_limit: int):
        self._limit = initial_limit
        self._counter = 0
        self._cond = asyncio.Condition()

    async def acquire(self):
        async with self._cond:
            while self._counter >= self._limit:
                await self._cond.wait()
            self._counter += 1

    def release(self):
        async def _release():
            async with self._cond:
                self._counter -= 1
                self._cond.notify()
        asyncio.create_task(_release())

    def set_limit(self, new_limit: int):
        async def _set():
            async with self._cond:
                self._limit = max(1, new_limit)
                self._cond.notify_all()
        asyncio.create_task(_set())


class URLStats:
    def __init__(self, window_size: int = 20, initial_limit: int = 3):
        self.window_size = window_size
        self.recent = deque(maxlen=window_size)
        self.total_requests = 0
        self.success_count = 0
        self.total_time_ms = 0.0
        self.current_limit = initial_limit
        self.semaphore: Optional[DynamicSemaphore] = None

    def add_result(self, success: bool, elapsed_ms: float):
        self.recent.append((success, elapsed_ms))
        self.total_requests += 1

        if success:
            self.success_count += 1

        self.total_time_ms += elapsed_ms

    @property
    def success_rate(self) -> float:
        if not self.recent:
            return 0.0
        
        return sum(1 for s, _ in self.recent if s) / len(self.recent)

    @property
    def avg_time_ms(self) -> float:
        if not self.recent:
            return 0.0
        
        return sum(t for _, t in self.recent) / len(self.recent)

    def get_adjusted_limit(self, global_max: int) -> int:
        rate = self.success_rate
        avg = self.avg_time_ms
        cur = self.current_limit

        if rate < 0.7 or avg > 2000:
            new = max(1, cur - 1)

        elif rate > 0.95 and avg < 500:
            new = min(global_max, cur + 1)

        else:
            new = cur

        self.current_limit = new

        if self.semaphore:
            self.semaphore.set_limit(new)

        return new


class AdaptiveController:
    def __init__(self, default_max_concurrent: int = 3):
        self._stats: Dict[str, URLStats] = {}
        self._default_max = default_max_concurrent
        self._lock = asyncio.Lock()

    async def get_semaphore(self, url: str, global_max: int) -> DynamicSemaphore:
        async with self._lock:

            if url not in self._stats:
                stats = URLStats(initial_limit=global_max)
                stats.semaphore = DynamicSemaphore(global_max)
                self._stats[url] = stats

            else:
                stats = self._stats[url]

                if stats.current_limit > global_max:
                    stats.current_limit = global_max
                    stats.semaphore.set_limit(global_max)

            return self._stats[url].semaphore

    async def record_result(self, url: str, success: bool, elapsed_ms: float, global_max: int):
        async with self._lock:

            if url not in self._stats:
                return
            
            stats = self._stats[url]
            stats.add_result(success, elapsed_ms)
            stats.get_adjusted_limit(global_max)

    def get_stats_for_urls(self, urls: List[str]) -> dict:
        result = {}

        for url in urls:
            stats = self._stats.get(url)

            if stats:
                result[url] = AdaptiveStatsEntry(
                    success_rate=round(stats.success_rate, 2),
                    avg_ms=round(stats.avg_time_ms, 2),
                    adjusted_concurrency=stats.current_limit,
                ).model_dump()

        return result

async def fetch_one(session: aiohttp.ClientSession, url: str, timeout: float) -> ResultEntry:
    start = asyncio.get_event_loop().time()

    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            elapsed = (asyncio.get_event_loop().time() - start) * 1000
            data = await resp.json() if resp.content_type == "application/json" else await resp.text()

            return ResultEntry(
                url=url,
                status=resp.status,
                data=data,
                elapsed_ms=round(elapsed, 2)
            )
        
    except asyncio.TimeoutError:
        elapsed = (asyncio.get_event_loop().time() - start) * 1000
        return ResultEntry(url=url, timeout=True, elapsed_ms=round(elapsed, 2))
    
    except Exception as e:
        elapsed = (asyncio.get_event_loop().time() - start) * 1000
        return ResultEntry(url=url, error=str(e), elapsed_ms=round(elapsed, 2))

def build_summary(results: List[ResultEntry], strategy_used: str, concurrent_used: int):

    total = len(results)
    successful = sum(1 for r in results if r.status in (200, 201) and not r.error and not r.timeout)
    failed = total - successful
    total_time_ms = max((r.elapsed_ms for r in results), default=0)

    return Summary(
        total=total,
        successful=successful,
        failed=failed,
        total_time_ms=round(total_time_ms, 2),
        strategy_used=strategy_used,
        concurrent_used=concurrent_used,
    )
