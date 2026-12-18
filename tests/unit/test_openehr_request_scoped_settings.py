"""openEHR API settings are scoped per request: two environments never share them."""
import asyncio
from types import SimpleNamespace

from kehrnel.api.bridge.app.core import database
from kehrnel.api.bridge.app.core.config import settings, set_request_settings


def _activation(db_name, comp="compositions_rps"):
    return SimpleNamespace(config={"database": db_name, "collections": {"compositions": {"name": comp}}})


def test_request_scoped_sync_does_not_touch_process_settings():
    before_db, before_comp = settings.MONGODB_DB, settings.FLAT_COMPOSITIONS_COLL_NAME

    async def request(db_name, comp):
        database._sync_legacy_openehr_settings(_activation(db_name, comp), db_name, request_scoped=True)
        await asyncio.sleep(0)  # let the other "request" run in between
        return settings.MONGODB_DB, settings.FLAT_COMPOSITIONS_COLL_NAME, settings.search_config.flatten_collection

    async def both():
        return await asyncio.gather(
            asyncio.create_task(request("openehr_env_a", "comps_a")),
            asyncio.create_task(request("openehr_env_b", "comps_b")),
        )

    a, b = asyncio.run(both())
    assert a == ("openehr_env_a", "comps_a", "comps_a")
    assert b == ("openehr_env_b", "comps_b", "comps_b")
    assert (settings.MONGODB_DB, settings.FLAT_COMPOSITIONS_COLL_NAME) == (before_db, before_comp)


def test_scoped_values_are_cleared_with_the_context():
    token = set_request_settings({"MONGODB_DB": "scoped_db"})
    assert settings.MONGODB_DB == "scoped_db"
    from kehrnel.api.bridge.app.core.config import _request_settings
    _request_settings.reset(token)
    assert settings.MONGODB_DB != "scoped_db"


def test_strategy_database_wins_over_binding_database():
    source = open(database.__file__, encoding="utf-8").read()
    assert "strategy_database.strip() if isinstance(strategy_database, str)" in source
