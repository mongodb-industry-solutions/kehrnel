"""Factory databases and configuration releases (docs/strategy-factory-and-targets.md)."""
import copy
import textwrap

import pytest
from pymongo.errors import DuplicateKeyError

from kehrnel.engine.core import config_releases as releases
from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.manifest import AdapterRequirements, StrategyManifest
from kehrnel.engine.core.registry import FileActivationRegistry
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.strategy_sdk.plugin import StrategyBindings

STUB = textwrap.dedent(
    '''
    class StubStrategy:
        def __init__(self, manifest):
            self.manifest = manifest

        async def plan(self, ctx):
            return {"artifacts": {"collections": ["records"], "indexes": {"records": [{"keys": [("a", 1)], "options": {"name": "idx_a"}}]}}}

        async def compile_release(self, ctx):
            return {"rules": {"threshold": ctx.config.get("threshold")}, "role": ctx.meta.get("role")}

        async def run_op(self, ctx, op, payload):
            return {
                "database": ctx.config.get("database"),
                "threshold": ctx.config.get("threshold"),
                "release": (ctx.meta.get("release") or {}).get("digest"),
                "data_store": (ctx.meta.get("data_store") or {}).get("id"),
            }
    '''
)
BINDINGS = {"db": {"provider": "mongodb", "uri": "mongodb://127.0.0.1:1/unused"}}


class _Cursor:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, field, direction):
        self.rows.sort(key=lambda row: row.get(field), reverse=direction < 0)
        return self

    def limit(self, n):
        self.rows = self.rows[:n]
        return self

    async def to_list(self, n):
        return self.rows if n is None else self.rows[:n]


class _Collection:
    def __init__(self):
        self.docs = {}
        self.unique = []

    async def find_one(self, query):
        doc = self.docs.get(query.get("_id"))
        return copy.deepcopy(doc) if doc else None

    def find(self, query=None, projection=None):
        rows = []
        for doc in self.docs.values():
            row = copy.deepcopy(doc)
            for key, flag in (projection or {}).items():
                if flag == 0:
                    row.pop(key, None)
            rows.append(row)
        return _Cursor(rows)

    async def create_index(self, field, unique=False, name=None):
        if unique and field not in self.unique:
            self.unique.append(field)

    async def insert_one(self, doc):
        if doc["_id"] in self.docs or any(doc.get(f) == d.get(f) for f in self.unique for d in self.docs.values()):
            raise DuplicateKeyError("duplicate")
        self.docs[doc["_id"]] = copy.deepcopy(doc)

    async def replace_one(self, query, doc, upsert=False):
        self.docs[query["_id"]] = {**copy.deepcopy(doc), "_id": query["_id"]}


class _Client:
    def __init__(self):
        self.databases = {}

    def close(self):
        pass


class _Database:
    def __init__(self, client, name):
        self.client, self.name = client, name

    def __getitem__(self, collection):
        return self.client.databases.setdefault(self.name, {}).setdefault(collection, _Collection())


@pytest.fixture
def mongo():
    return _Client()


@pytest.fixture
def runtime(tmp_path, monkeypatch, mongo):
    (tmp_path / "stub_release_strategy.py").write_text(STUB)
    monkeypatch.syspath_prepend(str(tmp_path))
    manifest = StrategyManifest(
        id="test.releases",
        name="Releases",
        version="1.0.0",
        domain="test",
        entrypoint="stub_release_strategy:StubStrategy",
        adapters=AdapterRequirements(storage=["mongodb"]),
        ops=[{"name": "probe", "kind": "query"}],
    )
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "registry.json"))
    rt.register_manifest(manifest)

    async def open_database(env_id, activation, manifest, database, op):
        return _Database(mongo, database)

    monkeypatch.setattr(rt, "_open_database", open_database)
    return rt


async def _activate(rt, env_id="env-1", database="acme", threshold=1, **kwargs):
    return await rt.activate(
        env_id,
        "test.releases",
        "1.0.0",
        {"database": database, "threshold": threshold},
        StrategyBindings(**BINDINGS),
        allow_plaintext_bindings=True,
        **kwargs,
    )


async def _probe(rt, env_id="env-1", store=None):
    # These routing fixtures represent stores whose setup has already succeeded.
    # Unverified/failed setup is exercised independently in test_store_setup.py.
    from kehrnel.engine.core.store_setup import manifest_digest
    for activation in rt.registry.list_activations("env-1").values():
        manifest = rt.registry.get_manifest(activation.strategy_id)
        for fixture_store in activation.data_stores:
            fixture_store['setup'] = {'status': 'ready', 'config_hash': activation.config_hash,
                'manifest_digest': manifest_digest(manifest), 'release': fixture_store.get('release')}

    payload = {"domain": "test", "op": "probe", "payload": {}}
    if store:
        payload["data_store"] = store
    return await rt.dispatch(env_id, "op", payload)


def _store_db(mongo, database):
    return mongo.databases.get(database, {}).get(releases.STORE_RELEASE_COLLECTION)


@pytest.mark.asyncio
async def test_activation_records_a_factory_next_to_store_1(runtime):
    activation = await _activate(runtime)
    assert activation.factory_database == "acme_factory"
    assert [s["database"] for s in activation.data_stores] == ["acme"]


@pytest.mark.asyncio
async def test_the_factory_may_be_named_and_may_share_the_store_database(runtime):
    activation = await _activate(runtime, factory_database="acme")
    assert activation.factory_database == "acme"


@pytest.mark.asyncio
async def test_the_factory_cannot_be_the_core_database(runtime, monkeypatch):
    monkeypatch.setenv("CORE_DATABASE_NAME", "hdl_core")
    with pytest.raises(KehrnelError) as exc:
        await _activate(runtime, factory_database="hdl_core")
    assert exc.value.code == "FACTORY_IS_CORE_DATABASE"


def test_default_factory_names():
    assert releases.default_factory_database("acme_dicom") == "acme_dicom_factory"
    assert releases.default_factory_database("acme_dicom_store_1") == "acme_dicom_factory"
    assert len(releases.default_factory_database("x" * 80).encode()) == 63
    assert releases.default_factory_database("") is None


@pytest.mark.asyncio
async def test_compiling_creates_numbered_immutable_releases(runtime, mongo):
    await _activate(runtime)
    first = await runtime.compile_release("env-1", "test", note="baseline")
    assert first["created"] is True
    assert first["release"]["version"] == 1 and first["release"]["parent"] is None
    assert first["release"]["contributions"] == ["role", "rules"]
    stored = mongo.databases["acme_factory"][releases.RELEASES_COLLECTION].docs[first["release"]["digest"]]
    assert "database" not in stored["config"], "database names stay outside the release"
    assert stored["contributions"] == {"rules": {"threshold": 1}, "role": "factory"}
    assert stored["plan"]["indexes"]["records"][0]["keys"] == [["a", 1]]

    again = await runtime.compile_release("env-1", "test")
    assert again["created"] is False and again["release"]["digest"] == first["release"]["digest"]

    await _activate(runtime, threshold=2)
    second = await runtime.compile_release("env-1", "test")
    assert second["release"]["version"] == 2
    assert second["release"]["parent"] == first["release"]["digest"]

    listed = await runtime.list_releases("env-1", "test")
    assert [r["version"] for r in listed["releases"]] == [2, 1]


@pytest.mark.asyncio
async def test_the_same_configuration_has_the_same_digest_in_another_environment(runtime):
    await _activate(runtime, database="acme")
    await _activate(runtime, env_id="env-prod", database="acme_prod")
    test_release = await runtime.compile_release("env-1", "test")
    prod_release = await runtime.compile_release("env-prod", "test")
    assert test_release["release"]["digest"] == prod_release["release"]["digest"]
    assert test_release["factory_database"] == "acme_factory"
    assert prod_release["factory_database"] == "acme_prod_factory"


@pytest.mark.asyncio
async def test_a_pinned_store_runs_its_release_and_keeps_a_copy(runtime, mongo):
    await _activate(runtime)
    v1 = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    pinned = await runtime.pin_data_store("env-1", "test", "store-2", v1)
    assert pinned["changed"] is True and pinned["previous"] is None
    assert pinned["data_store"]["release_kind"] == releases.RELEASE_KIND
    assert pinned["data_store"]["release_version"] == 1
    copies = _store_db(mongo, "acme_store_2").docs
    assert copies["pin"]["release"] == v1 and v1 in copies

    # The activation moves on; the pinned store keeps its release.
    await _activate(runtime, threshold=5)
    on_release = await _probe(runtime, store="store-2")
    following = await _probe(runtime, store="store-1")
    assert (on_release["threshold"], on_release["database"], on_release["release"]) == (1, "acme_store_2", v1)
    assert (following["threshold"], following["database"], following["release"]) == (5, "acme", None)

    v2 = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    promoted = await runtime.pin_data_store("env-1", "test", "store-2", v2)
    assert promoted["previous"] == v1
    assert _store_db(mongo, "acme_store_2").docs["pin"]["previous"] == v1
    assert (await _probe(runtime, store="store-2"))["threshold"] == 5


@pytest.mark.asyncio
async def test_pinning_a_production_store_needs_its_id(runtime):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_live", purpose="production", store_id="live")
    v1 = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    with pytest.raises(KehrnelError) as exc:
        await runtime.pin_data_store("env-1", "test", "live", v1)
    assert exc.value.code == "DATA_STORE_CONFIRMATION_REQUIRED"
    assert (await runtime.pin_data_store("env-1", "test", "live", v1, confirm="live"))["changed"] is True


@pytest.mark.asyncio
async def test_unknown_and_malformed_releases_are_refused(runtime):
    await _activate(runtime)
    with pytest.raises(KehrnelError) as exc:
        await runtime.pin_data_store("env-1", "test", "store-1", "v1")
    assert exc.value.code == "RELEASE_DIGEST_INVALID"
    with pytest.raises(KehrnelError) as exc:
        await runtime.pin_data_store("env-1", "test", "store-1", "sha256:" + "0" * 64)
    assert exc.value.code == "RELEASE_NOT_FOUND"


@pytest.mark.asyncio
async def test_a_changed_release_document_is_refused(runtime, mongo):
    await _activate(runtime)
    digest = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    mongo.databases["acme_factory"][releases.RELEASES_COLLECTION].docs[digest]["config"]["threshold"] = 99
    with pytest.raises(KehrnelError) as exc:
        await runtime.pin_data_store("env-1", "test", "store-1", digest)
    assert exc.value.code == "RELEASE_TAMPERED"


@pytest.mark.asyncio
async def test_a_store_still_runs_from_its_own_copy_without_the_factory(runtime, mongo):
    await _activate(runtime)
    digest = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    await runtime.pin_data_store("env-1", "test", "store-1", digest)
    mongo.databases.pop("acme_factory")
    runtime.__dict__.pop("_release_cache", None)
    assert (await _probe(runtime))["release"] == digest


@pytest.mark.asyncio
async def test_a_recreated_store_gets_its_release_copy_back(runtime, mongo):
    await _activate(runtime)
    runtime.create_data_store("env-1", "test", database="acme_store_2")
    digest = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    await runtime.pin_data_store("env-1", "test", "store-2", digest)
    mongo.databases.pop("acme_store_2")  # what drop_data_store(recreate=True) does to the database
    runtime.invalidate_env_cache("env-1", dict_only=True)
    assert (await _probe(runtime, store="store-2"))["release"] == digest
    assert _store_db(mongo, "acme_store_2").docs["pin"]["release"] == digest


@pytest.mark.asyncio
async def test_a_new_store_copied_from_a_pinned_store_runs_the_same_release(runtime, mongo):
    await _activate(runtime)
    digest = (await runtime.compile_release("env-1", "test"))["release"]["digest"]
    await runtime.pin_data_store("env-1", "test", "store-1", digest)
    store = runtime.create_data_store("env-1", "test", copy_release_from="store-1")
    assert (store["release"], store["release_kind"]) == (digest, releases.RELEASE_KIND)
    assert (await _probe(runtime, store=store["id"]))["release"] == digest
    assert _store_db(mongo, store["database"]).docs["pin"]["release"] == digest


@pytest.mark.asyncio
async def test_older_activations_get_a_derived_factory_on_first_compile(runtime, tmp_path):
    activation = await _activate(runtime)
    runtime.registry.update_activation_fields("env-1", "test", factory_database=None)
    result = await runtime.compile_release("env-1", "test")
    assert result["factory_database"] == "acme_factory"
    assert runtime.registry.get_activation("env-1", "test").factory_database == "acme_factory"
    assert isinstance(activation, EnvironmentActivation)


def test_releases_never_carry_credentials():
    with pytest.raises(KehrnelError) as exc:
        releases.portable_config({"database": "x", "source": {"uri": "mongodb://u:p@h/db"}})
    assert exc.value.code == "RELEASE_SECRET_FORBIDDEN"
    assert releases.portable_config({"database": "x", "database_name": "y", "a": (1, 2)}) == {"a": [1, 2]}
