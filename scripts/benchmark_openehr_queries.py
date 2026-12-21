"""Isolate compiler cost, or compare ordinary/prepared HTTP with identical rows.

No-IO mode is a local microbenchmark, NOT a MongoDB throughput estimate.
HTTP mode needs an explicitly supplied URL, tenant, and bounded literal AQL file.
Credentials come from KEHRNEL_BENCHMARK_API_KEY, never command-line arguments.
"""

import argparse
import asyncio
import json
import os
import platform
from copy import deepcopy
from statistics import median
from time import perf_counter

from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.domains.openehr.query_cache.cache import artifacts_for, fingerprint
from kehrnel.engine.strategies.openehr.rps_dual.strategy import (
    MANIFEST,
    RPSDualStrategy,
)

AQL = "SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = $ehr LIMIT 100"


async def measure(fn, iterations):
    samples, expected = [], None
    for _ in range(iterations):
        started = perf_counter()
        rows = await fn()
        samples.append((perf_counter() - started) * 1000)
        digest = fingerprint(rows)
        if expected is None:
            expected = digest
        if digest != expected:
            raise RuntimeError(
                "Result changed during measurement; use a stable benchmark dataset"
            )
    ordered = sorted(samples)
    return {
        "iterations": iterations,
        "p50_ms": round(median(samples), 4),
        "p95_ms": round(ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))], 4),
        "p99_ms": round(ordered[min(len(ordered) - 1, int(0.99 * len(ordered)))], 4),
        "sequential_qps": round(iterations / (sum(samples) / 1000), 2),
        "rows_digest": expected,
    }


class NoIOStorage:
    async def find_one(self, *args, **kwargs):
        return None

    async def aggregate(self, collection, pipeline):
        return [{"uid": "synthetic-result"}]


async def local(iterations):
    storage = NoIOStorage()
    strategy = RPSDualStrategy()
    ctx = StrategyContext(
        environment_id="benchmark",
        config=deepcopy(MANIFEST.default_config),
        manifest=MANIFEST,
        adapters={"storage": storage},
        meta={},
    )
    query = {"raw_aql": AQL, "params": {"ehr": "benchmark-patient"}}

    async def ordinary():
        plan = await strategy.compile_query(ctx, "openehr", query)
        return (await strategy.execute_query(ctx, plan)).rows

    async def cold():
        artifacts_for(strategy).clear()
        strategy._query_compile_caches.clear()
        return await ordinary()

    reports = {"cold_strategy_no_io": await measure(cold, iterations)}
    await ordinary()
    reports["warm_strategy_no_io"] = await measure(ordinary, iterations)
    parameter_index = 0

    async def varying():
        nonlocal parameter_index
        parameter_index += 1
        plan = await strategy.compile_query(
            ctx,
            "openehr",
            {"raw_aql": AQL, "params": {"ehr": f"patient-{parameter_index}"}},
        )
        return (await strategy.execute_query(ctx, plan)).rows

    reports["varying_parameters_strategy_no_io"] = await measure(varying, iterations)
    prepared = await strategy.prepare_query(
        ctx, {"aql": AQL, "parameterTypes": {"ehr": "identifier"}}
    )

    async def execute_prepared():
        nonlocal parameter_index
        parameter_index += 1
        plan = await strategy.compile_prepared_query(
            ctx,
            {
                "preparedQueryId": prepared["preparedQueryId"],
                "parameters": {"ehr": f"patient-{parameter_index}"},
            },
        )
        return (await strategy.execute_query(ctx, plan)).rows

    reports["prepared_strategy_no_io"] = await measure(execute_prepared, iterations)
    return reports


async def http_benchmark(args):
    from pathlib import Path

    import httpx

    aql = Path(args.aql_file).read_text()
    headers = {"x-active-env": args.environment}
    if os.getenv("KEHRNEL_BENCHMARK_API_KEY"):
        headers["x-api-key"] = os.environ["KEHRNEL_BENCHMARK_API_KEY"]
    async with httpx.AsyncClient(
        base_url=args.url.rstrip("/") + "/", headers=headers, timeout=60
    ) as client:

        async def ordinary():
            response = await client.post(
                "query/aql", content=aql, headers={"content-type": "text/plain"}
            )
            response.raise_for_status()
            return response.json()["rows"]

        # A literal AQL query makes both paths execute exactly the same query.
        response = await client.post(
            "query/aql/prepare", json={"aql": aql, "parameterTypes": {}}
        )
        response.raise_for_status()
        token = response.json()["preparedQueryId"]

        async def prepared():
            response = await client.post(
                f"query/prepared/{token}/execute", json={"parameters": {}}
            )
            response.raise_for_status()
            return response.json()["rows"]

        if fingerprint(await ordinary()) != fingerprint(await prepared()):
            raise RuntimeError(
                "Ordinary/prepared results differ; refusing a misleading timing comparison"
            )
        return {
            "warm_http": await measure(ordinary, args.iterations),
            "prepared_http": await measure(prepared, args.iterations),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=200)
    parser.add_argument(
        "--url",
        help="Opt in to live HTTP reads: domain base URL ending /api/domains/openehr/",
    )
    parser.add_argument("--environment")
    parser.add_argument(
        "--aql-file",
        help="Bounded literal AQL, no parameters; use LIMIT and deterministic ORDER BY",
    )
    args = parser.parse_args()
    if not 1 <= args.iterations <= 10000:
        parser.error("iterations must be between 1 and 10000")
    if args.url and not (args.environment and args.aql_file):
        parser.error("HTTP mode requires --environment and --aql-file")
    reports = asyncio.run(http_benchmark(args) if args.url else local(args.iterations))
    if len({report["rows_digest"] for report in reports.values()}) != 1:
        raise RuntimeError("Benchmark lanes returned different results")
    print(
        json.dumps(
            {
                "python": platform.python_version(),
                "platform": platform.platform(),
                "mode": "live-http" if args.url else "synthetic-no-io",
                "results": reports,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
