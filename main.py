import uuid
from fastapi import FastAPI, HTTPException
import aiohttp
from models import AggregateRequest, AggregateResponse, ResultEntry, Summary, AdaptiveStatsEntry
from strategies import fixed_strategy, timeout_race_strategy, adaptive_strategy, build_summary, AdaptiveController


app = FastAPI(title="Async Aggregation Gateway")

@app.post("/aggregate", response_model=AggregateResponse)
async def aggregate(req: AggregateRequest):
    timeout = req.timeout_sec
    max_conc = req.max_concurrent
    strategy = req.strategy
    repeats = req.repeats

    expanded_urls = [url for url in req.urls for _ in range(repeats)]

    async with aiohttp.ClientSession() as session:
        if strategy == "fixed":
            results = await fixed_strategy(session, expanded_urls, timeout, max_conc)

        elif strategy == "timeout_race":
            results = await timeout_race_strategy(session, expanded_urls, timeout, max_conc)

        elif strategy == "adaptive":
            adaptive_controller = AdaptiveController()
            results = await adaptive_strategy(session, expanded_urls, timeout, max_conc, adaptive_controller)

        else:
            raise HTTPException(400, f"Unknown strategy: {strategy}")

    summary = build_summary(results, strategy, max_conc)
    adaptive_stats = None

    if strategy == "adaptive":
        adaptive_stats_raw = adaptive_controller.get_stats_for_urls(req.urls)
        adaptive_stats = {url: AdaptiveStatsEntry(**stats) for url, stats in adaptive_stats_raw.items()}

    return AggregateResponse(
        request_id=str(uuid.uuid4()),
        results=results,
        summary=summary,
        adaptive_stats=adaptive_stats,
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
