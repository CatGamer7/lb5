import asyncio
import aiohttp
from typing import List
from models import ResultEntry
from strategies.base import fetch_one


async def timeout_race_strategy(session: aiohttp.ClientSession, urls: List[str], timeout: float, max_concurrent: int) -> List[ResultEntry]:
    
    tasks = [asyncio.create_task(fetch_one(session, u, timeout)) for u in urls]
    done, pending = await asyncio.wait(tasks, timeout=timeout)

    for p in pending:
        p.cancel()

    results = [t.result() for t in done]

    for _ in pending:
        results.append(ResultEntry(url="cancelled", timeout=True, elapsed_ms=timeout * 1000))

    return results
