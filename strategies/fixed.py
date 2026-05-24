import asyncio
import aiohttp
from typing import List
from models import ResultEntry
from strategies.base import fetch_one


async def fixed_strategy(session: aiohttp.ClientSession, urls: List[str], timeout: float, max_concurrent: int) -> List[ResultEntry]:
    sem = asyncio.Semaphore(max_concurrent)

    async def bounded_fetch(url):
        async with sem:
            return await fetch_one(session, url, timeout)
        
    tasks = [bounded_fetch(u) for u in urls]
    return await asyncio.gather(*tasks)
