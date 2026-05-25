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
from collections import defaultdict


async def emulator_app(delay_sec: float, error_rate: float, port: int):
    async def handle(request):
        random_delay = random.random() * 2 - 1 + delay_sec
        await asyncio.sleep(max(0.1, random_delay))

        if random.random() < error_rate:
            return web.Response(status=500, text="Simulated error")
        
        return web.json_response({"message": "ok", "path": request.path})

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", handle)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "localhost", port)
    await site.start()
    return runner

async def call_gateway(urls, strategy, calls_per_url, max_concurrent=3, timeout_sec=5.0, gateway_port=8000):
    async with aiohttp.ClientSession() as session:
        payload = {
            "urls": urls,
            "repeats": calls_per_url,
            "strategy": strategy,
            "max_concurrent": max_concurrent,
            "timeout_sec": timeout_sec,
        }

        start = time.time()
        async with session.post(f"http://localhost:{gateway_port}/aggregate", json=payload) as resp:
            data = await resp.json()
            total_time = (time.time() - start) * 1000

    summary = data.get("summary", {})
    adaptive_stats = data.get("adaptive_stats", {})
    results = data.get("results", [])

    return total_time, summary, adaptive_stats, results

async def run_scenario(
    scenario_name, emulator_configs, calls_per_url, experiment_repeats, strategies,
    max_concurrent=3, timeout_sec=5.0, gateway_port=8000
):
    
    try:
        runners = []
        for delay, error_rate, port in emulator_configs:
            runner = await emulator_app(delay, error_rate, port)
            runners.append(runner)

        await asyncio.sleep(0.5)

        urls = [f"http://localhost:{port}/api/{i}" for i, (_, _, port) in enumerate(emulator_configs)]

        records = []
        for strategy in strategies:
            for exp_rep in range(experiment_repeats):
                total_time, summary, adaptive_stats, results = await call_gateway(
                    urls, strategy, calls_per_url,
                    max_concurrent=max_concurrent,
                    timeout_sec=timeout_sec,
                    gateway_port=gateway_port
                )

                url_metrics = defaultdict(lambda: {"success": 0, "failed": 0, "timeout": 0, "elapsed_sum": 0.0, "count": 0})
                for r in results:
                    url = r["url"]
                    url_metrics[url]["count"] += 1
                    url_metrics[url]["elapsed_sum"] += r["elapsed_ms"]
                    if r.get("timeout"):
                        url_metrics[url]["timeout"] += 1
                    elif r.get("status") in (200, 201) and not r.get("error"):
                        url_metrics[url]["success"] += 1
                    else:
                        url_metrics[url]["failed"] += 1

                for url in urls:
                    metrics = url_metrics[url]
                    avg_elapsed = metrics["elapsed_sum"] / metrics["count"] if metrics["count"] > 0 else 0.0
                    row = {
                        "scenario": scenario_name,
                        "strategy": strategy,
                        "experiment_repeat": exp_rep,
                        "url": url,
                        "total_time_ms": total_time,
                        "url_success_count": metrics["success"],
                        "url_failed_count": metrics["failed"],
                        "url_timeout_count": metrics["timeout"],
                        "url_avg_elapsed_ms": round(avg_elapsed, 2),
                    }

                    if strategy == "adaptive" and adaptive_stats:
                        stats = adaptive_stats.get(url, {})
                        row["adaptive_concurrency"] = stats.get("adjusted_concurrency")

                    else:
                        row["adaptive_concurrency"] = None

                    records.append(row)
    
    finally:

        for r in runners:
            try:
                await r.cleanup()

            except Exception:
                pass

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
@click.option("--calls-per-url", default=5, type=int, help="How many times each URL is called per request")
@click.option("--experiment-repeats", default=10, type=int, help="How many times the whole experiment is repeated")
@click.option("--max-concurrent", default=3, type=int, help="Maximum concurrent requests for fixed/adaptive strategies")
@click.option("--timeout-sec", default=5.0, type=float, help="Timeout per individual request")
@click.option("--output", default="./report", help="Output directory (CSV file)")
def test(scenario, calls_per_url, experiment_repeats, max_concurrent, timeout_sec, output):
    scenarios = {
        "A": [(0.1, 0.0, 16001), (0.1, 0.0, 16002), (0.1, 0.0, 16003)],
        "B": [(0.1, 0.0, 16001), (0.1, 0.0, 16002), (4.0, 0.0, 16003)],
        "C": [(0.1, 0.0, 16001), (0.1, 0.0, 16002), (0.5, 0.4, 16003)],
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
            print(f"Running scenario {s} (calls_per_url={calls_per_url}, exp_repeats={experiment_repeats}, max_concurrent={max_concurrent}, timeout_sec={timeout_sec})...")
            df = await run_scenario(
                s, scenarios[s], calls_per_url, experiment_repeats, strategies,
                max_concurrent=max_concurrent, timeout_sec=timeout_sec, gateway_port=8000
            )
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
