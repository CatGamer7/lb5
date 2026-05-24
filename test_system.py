import asyncio
import aiohttp
from aiohttp import web
import random
import click
import pandas as pd
from pathlib import Path
import uvicorn
import time
from main import app


async def emulator_app(delay_sec: float, error_rate: float, port: int):
    async def handle(request):
        await asyncio.sleep(delay_sec)
        if random.random() < error_rate:
            return web.Response(status=500, text="Simulated error")
        return web.json_response({"message": "ok", "path": request.path})
    
    runner = web.AppRunner(web.Application())
    await runner.setup()
    site = web.TCPSite(runner, "localhost", port)
    await site.start()

    return runner

async def call_gateway(urls, strategy, max_concurrent=3, timeout_sec=5.0, gateway_port=8000):
    async with aiohttp.ClientSession() as session:
        payload = {
            "urls": urls,
            "strategy": strategy,
            "max_concurrent": max_concurrent,
            "timeout_sec": timeout_sec,
        }
        start = time.time()

        async with session.post(f"http://localhost:{gateway_port}/aggregate", json=payload) as resp:
            data = await resp.json()
            total_time = (time.time() - start) * 1000

    summary = data.get("summary", {})
    success = summary.get("successful", 0)
    failed = summary.get("failed", 0)
    timeout_count = sum(1 for r in data.get("results", []) if r.get("timeout"))
    adaptive_stats = data.get("adaptive_stats")

    return {
        "total_time_ms": total_time,
        "success": success,
        "failed": failed,
        "timeout": timeout_count,
        "adaptive_stats": adaptive_stats,
    }

async def run_scenario(scenario_name, emulator_configs, repeats, strategies, gateway_port=8000):

    runners = []
    for delay, error_rate, port in emulator_configs:
        runner = await emulator_app(delay, error_rate, port)
        runners.append(runner)

    await asyncio.sleep(0.5)  # let them bind

    urls = [f"http://localhost:{port}/api/{i}" for i, (_, _, port) in enumerate(emulator_configs)]

    records = []
    for strategy in strategies:
        for rep in range(repeats):

            res = await call_gateway(urls, strategy, max_concurrent=3, timeout_sec=5.0, gateway_port=gateway_port)
            concurrency = None

            if strategy == "adaptive" and res["adaptive_stats"] and urls:
                first_url_stats = res["adaptive_stats"].get(urls[0], {})
                concurrency = first_url_stats.get("adjusted_concurrency")

            records.append({
                "scenario": scenario_name,
                "strategy": strategy,
                "repeat": rep,
                "total_time_ms": res["total_time_ms"],
                "success": res["success"],
                "timeout": res["timeout"],
                "failed": res["failed"],
                "adaptive_concurrency": concurrency,
            })

    for r in runners:
        await r.cleanup()

    return pd.DataFrame(records)

async def run_gateway(port=8000):
    config = uvicorn.Config(app, host="0.0.0.0", port=port, log_level="warning")

    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    await asyncio.sleep(1)

    return server, task

@click.group()
def cli():
    pass

@cli.command()
@click.option("--scenario", default="all", help="a, b, c, or all")
@click.option("--repeats", default=10, type=int)
@click.option("--output", default="./report", help="Output directory (CSV file)")
def test(scenario, repeats, output):
    scenarios = {
        "A": [(0.1, 0.0, 9001), (0.1, 0.0, 9002), (0.1, 0.0, 9003)],
        "B": [(0.1, 0.0, 9001), (0.1, 0.0, 9002), (4.0, 0.0, 9003)],
        "C": [(0.1, 0.0, 9001), (0.1, 0.0, 9002), (0.5, 0.4, 9003)],
    }

    if scenario.lower() == "all":
        selected = ["A", "B", "C"]
    else:
        selected = [scenario.upper()]

    strategies = ["fixed", "timeout_race", "adaptive"]

    async def runner():
        server, task = await run_gateway(8000)
        all_dfs = []
        
        for s in selected:
            print(f"Running scenario {s}...")
            df = await run_scenario(s, scenarios[s], repeats, strategies, gateway_port=8000)
            all_dfs.append(df)

        server.should_exit = True
        await task

        combined = pd.concat(all_dfs, ignore_index=True)
        out_path = Path(output) / "metrics.csv"
        out_path.parent.mkdir(exist_ok=True)
        combined.to_csv(out_path, index=False)
        
        print(f"CSV saved to {out_path}")

    asyncio.run(runner())

if __name__ == "__main__":
    cli()
