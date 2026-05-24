import uuid
from fastapi import FastAPI, HTTPException
import aiohttp
import uvicorn
from models import AggregateRequest, AggregateResponse, AdaptiveStatsEntry
from strategies import fixed_strategy, timeout_race_strategy, adaptive_strategy, build_summary, AdaptiveController


app = FastAPI(title="Async Aggregation Gateway")
adaptive_controller = AdaptiveController()

@app.post("/aggregate", response_model=AggregateResponse)
async def aggregate(req: AggregateRequest):
    timeout = req.timeout_sec
    max_conc = req.max_concurrent
    strategy = req.strategy

    async with aiohttp.ClientSession() as session:

        if strategy == "fixed":
            results = await fixed_strategy(session, req.urls, timeout, max_conc)

        elif strategy == "timeout_race":
            results = await timeout_race_strategy(session, req.urls, timeout)

        elif strategy == "adaptive":
            results = await adaptive_strategy(session, req.urls, timeout, max_conc, adaptive_controller)
            
        else:
            raise HTTPException(400, f"Unknown strategy: {strategy}")

    summary = build_summary(results, strategy, max_conc if strategy == "fixed" else len(req.urls))
    adaptive_stats = None

    if strategy == "adaptive":
        adaptive_stats = adaptive_controller.get_stats_for_urls(req.urls)
        adaptive_stats = {k: AdaptiveStatsEntry(**v) for k, v in adaptive_stats.items()} if adaptive_stats else None

    return AggregateResponse(
        request_id=str(uuid.uuid4()),
        results=results,
        summary=summary,
        adaptive_stats=adaptive_stats,
    )

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
