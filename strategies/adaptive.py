import asyncio
import aiohttp
from typing import List
from models import ResultEntry
from strategies.base import fetch_one, AdaptiveController


async def adaptive_strategy(
    session: aiohttp.ClientSession, urls: List[str], timeout: float,
    max_concurrent: int, controller: AdaptiveController
) -> List[ResultEntry]:
    
    url_to_sem = {}
    for u in urls:
        sem = await controller.get_semaphore(u, max_concurrent)
        url_to_sem[u] = sem

    async def fetch_with_adaptive(url):
        sem = url_to_sem[url]
        await sem.acquire()

        try:
            result = await fetch_one(session, url, timeout)
            success = result.status in (200, 201) and not result.error and not result.timeout
            await controller.record_result(url, success, result.elapsed_ms, max_concurrent)
            
            return result
        
        finally:
            sem.release()

    tasks = [fetch_with_adaptive(u) for u in urls]
    return await asyncio.gather(*tasks)
