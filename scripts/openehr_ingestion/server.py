"""Disposable installed-package HTTP server, shared by candidate and upgrade tests."""

import argparse
import asyncio
import os
import re
from pathlib import Path
from urllib.parse import urlsplit


def local_mongo_uri(uri):
    parsed = urlsplit(uri)
    if (
        parsed.scheme != "mongodb"
        or parsed.username
        or parsed.password
        or parsed.hostname not in ("localhost", "127.0.0.1", "::1")
    ):
        raise ValueError("Only an unauthenticated localhost test MongoDB is allowed")
    if "," in parsed.netloc:
        raise ValueError("Only one localhost MongoDB host is allowed")
    return uri


async def serve(args):
    local_mongo_uri(args.mongo)
    if not re.fullmatch(r"ingestion_gate_[a-z0-9_]+", args.database):
        raise ValueError("Database must have the disposable ingestion_gate_ prefix")
    # Never inherit deployment credentials, dotenv or a default environment.
    os.environ.update(
        KEHRNEL_SKIP_DOTENV="true",
        KEHRNEL_AUTH_ENABLED="false",
        KEHRNEL_RATE_LIMIT="0",
        KEHRNEL_DEFAULT_ENV_ID="ingestion-gate",
        MONGODB_URI=args.mongo,
    )
    args.state.mkdir(parents=True, exist_ok=True)
    os.chdir(args.state)
    import uvicorn

    from kehrnel.api.app import create_app
    from kehrnel.engine.core.store_setup import setup_step
    from kehrnel.strategy_sdk import StrategyBindings

    app = create_app(
        registry_path=str(args.state / "registry.json"),
        bundle_path=str(args.state / "bundles"),
    )
    runtime = app.state.strategy_runtime
    if not (args.state / "initialized").exists():
        manifest = runtime.registry.get_manifest("openehr.rps_dual")
        await runtime.activate(
            env_id="ingestion-gate",
            strategy_id=manifest.id,
            version=manifest.version,
            domain="openehr",
            config={
                "database": args.database,
                "collections": {"search": {"enabled": False}},
                "transform": {"apply_shortcuts": False},
            },
            bindings=StrategyBindings(
                db={"provider": "mongodb", "uri": args.mongo, "database": args.database}
            ),
            allow_plaintext_bindings=True,
        )
        stores = runtime.list_data_stores("ingestion-gate", "openehr")["data_stores"]
        if len(stores) != 1 or stores[0]["database"] != args.database:
            raise RuntimeError("Unexpected isolated store binding")
        for step in ("storage", "dictionaries", "verify"):
            result = await setup_step(
                runtime, "ingestion-gate", "openehr", stores[0]["id"], step
            )
            if not result.get("ok"):
                raise RuntimeError("Isolated setup failed at " + step)
        (args.state / "initialized").write_text(args.database)
    elif (args.state / "initialized").read_text() != args.database:
        raise ValueError("Cannot reuse state with a different test database")
    await uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=args.port, log_level="warning")
    ).serve()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mongo", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    args.state = args.state.resolve()
    asyncio.run(serve(args))
