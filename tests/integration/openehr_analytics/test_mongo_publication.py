"""Opt-in synthetic integration tests. Never write to the configured source database."""

from copy import deepcopy
from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone
import json, os
import pytest
from kehrnel.engine.domains.openehr.analytics import (
    Converter,
    RuleSet,
    MongoProjectionStore,
    Backfill,
    run_backfill,
)
from kehrnel.engine.domains.openehr.analytics.connections import (
    read_environment,
    connect,
)
from kehrnel.engine.domains.openehr.analytics.stream import process_events
from kehrnel.analytics import AnalyticsClient

ROOT = Path(__file__).resolve().parents[3]
AT = datetime(2026, 11, 18, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def mongo():
    envfile = os.environ.get("ANALYTICS_TEST_ENV_FILE")
    if not envfile:
        pytest.skip(
            "Set ANALYTICS_TEST_ENV_FILE to run isolated synthetic MongoDB tests"
        )
    env = read_environment(envfile)
    # The configured target is the only writable database; the source is not read.
    source_client, target_client, source, _ = connect(env)
    prefix = "validation_" + uuid4().hex[:12] + "_"
    store = MongoProjectionStore(
        target_client[env["ANALYTICS_TARGET_DATABASE"]],
        source_namespace="synthetic-validation",
        prefix=prefix,
        sharding={"profile": os.environ.get("ANALYTICS_TEST_SHARDING_PROFILE", "none")},
    )
    rules = RuleSet.compile(
        json.loads(
            (ROOT / "examples/openehr_analytics/config.canonical.json").read_text()
        )["rules"]
    )
    created_source = prefix + "synthetic_source"
    try:
        store.prepare(rules.by_revision.values())
        # This source is synthetic and owned by the fixture in the test target.
        store.db[created_source].create_index([("template_name", 1), ("_id", 1)])
        yield store, rules, created_source
    finally:
        # Exact allowlist of this fixture's generated collections, never a database drop.
        for name in [*store.names.values(), created_source]:
            store.db.drop_collection(name)
        source_client.close()
        target_client.close()


@pytest.fixture
def specimen():
    return json.loads(
        (ROOT / "examples/openehr_analytics/composition.canonical.json").read_text()
    )


def converter(rules):
    return Converter(rules, source_namespace="synthetic-validation")


def projection(rules, doc):
    return converter(rules).convert(doc, accepted_at=AT)


def test_transaction_retry_update_removal_and_counts(mongo, specimen):
    store, rules, _ = mongo
    specimen["_id"] = "atomic-" + uuid4().hex
    p = projection(rules, specimen)
    assert store.write(p)["decision"] == "write"
    assert store.write(p)["decision"] == "unchanged"
    assert (
        store.collection("facts").count_documents(
            {"context.composition_id": p.composition_id}
        )
        == 4
    )
    before = sum(
        d["metrics"]["compositions"]
        for d in store.collection("activity_rollups").find({})
    )
    specimen["composition_version"] = "2"
    specimen["canonicalJSON"]["content"] = specimen["canonicalJSON"]["content"][:1]
    assert store.write(projection(rules, specimen))["decision"] == "write"
    assert (
        store.collection("facts").count_documents(
            {"context.composition_id": p.composition_id}
        )
        == 2
    )
    assert (
        sum(
            d["metrics"]["compositions"]
            for d in store.collection("activity_rollups").find({})
        )
        == before
    )
    specimen["composition_version"] = "3"
    tombstone = converter(rules).convert(specimen, accepted_at=AT, deleted=True)
    assert store.write(tombstone)["decision"] == "write"
    assert (
        store.collection("facts").count_documents(
            {"context.composition_id": p.composition_id}
        )
        == 0
    )
    assert store.collection("activity").find_one({"_id": p.composition_id}) is None
    assert (
        sum(
            d["metrics"]["compositions"]
            for d in store.collection("activity_rollups").find({})
        )
        == before - 1
    )
    assert store.write(p)["decision"] == "stale"


def test_mixed_batch_isolates_content_conflicts(mongo, specimen):
    store, rules, _ = mongo
    a = deepcopy(specimen)
    b = deepcopy(specimen)
    a["_id"] = "rollback-a-" + uuid4().hex
    b["_id"] = "rollback-b-" + uuid4().hex
    old = projection(rules, b)
    store.write(old)
    b["provider_id"] = "Changed without version"
    results = store.write_batch([projection(rules, a), projection(rules, b)])
    assert [r["decision"] for r in results] == ["write", "conflict"]
    assert store.collection("activity").find_one({"_id": a["_id"]}) is not None
    assert store.collection("projection_state").find_one({"_id": b["_id"]})["source_fingerprint"] == old.source_fingerprint


def test_historical_rule_removes_no_longer_selected_fact(mongo, specimen):
    store, rules, _ = mongo
    specimen["_id"] = "rules-" + uuid4().hex
    store.write(projection(rules, specimen))
    original = next(iter(rules.by_revision.values())).document()
    change = {
        k: deepcopy(v) for k, v in original.items() if k not in ("_id", "revision")
    }
    change["epoch"] = 2
    change["effective_at"] = "2027-01-01T00:00:00Z"
    change["catalog"]["templates"][0]["groups"] = []
    revised = RuleSet.compile([original, change])
    r = revised.by_template[specimen["template_name"]][-1]
    store.prepare([r])
    p = converter(revised).convert(specimen, accepted_at=AT, rule_revision=r.revision)
    store.write(p)
    assert (
        store.collection("facts").count_documents(
            {"context.composition_id": specimen["_id"]}
        )
        == 0
    )
    assert store.collection("activity").find_one({"_id": specimen["_id"]}) is not None


def test_keyset_resume_and_template_filter(mongo, specimen):
    store, rules, source_name = mongo
    source = store.db[source_name]
    prefix = uuid4().hex
    for n in range(5):
        doc = deepcopy(specimen)
        doc["_id"] = prefix + str(n)
        source.insert_one(doc)
    different = deepcopy(specimen)
    different.update(_id=prefix + "5", template_name="Another template")
    source.insert_one(different)
    revision = next(iter(rules.by_revision))
    job = Backfill(
        "backfill-" + prefix,
        specimen["template_name"],
        revision,
        AT,
        "synthetic-validation",
        lower_id=prefix,
        upper_id=prefix + "z",
        batch_size=2,
    )
    state = run_backfill(source, store, converter(rules), job, max_batches=1)
    assert state["processed"] == 2 and state["status"] == "ready"
    state = run_backfill(source, store, converter(rules), job)
    assert state["processed"] == 5 and state["status"] == "complete"
    assert store.collection("activity").find_one({"_id": different["_id"]}) is None
    assert run_backfill(source, store, converter(rules), job)["processed"] == 5


def test_stream_acknowledges_after_idempotent_publication(mongo, specimen):
    store, rules, _ = mongo
    specimen["_id"] = "stream-" + uuid4().hex
    event = {"token": {"offset": 1}, "document": specimen, "accepted_at": AT}
    stream_id = uuid4().hex
    process_events([event], store, converter(rules), stream_id=stream_id)
    result = process_events([event], store, converter(rules), stream_id=stream_id)
    assert result["state"]["token"] == event["token"]
    assert (
        store.collection("facts").count_documents(
            {"context.composition_id": specimen["_id"]}
        )
        == 4
    )
    malformed = {"token": {"offset": 2}, "accepted_at": AT}
    with pytest.raises(ValueError):
        process_events([malformed], store, converter(rules), stream_id=stream_id)
    assert (
        store.collection("streams").find_one({"_id": stream_id})["token"]
        == event["token"]
    )


def test_failure_after_fact_insert_rolls_back_every_collection(
    mongo, specimen, monkeypatch
):
    store, rules, _ = mongo
    specimen["_id"] = "abort-" + uuid4().hex
    original = store.collection

    class BrokenActivity:
        def bulk_write(self, *args, **kwargs):
            raise RuntimeError("Injected failure after inserting facts")

    with monkeypatch.context() as patch:
        patch.setattr(
            store,
            "collection",
            lambda key: BrokenActivity() if key == "activity" else original(key),
        )
        with pytest.raises(RuntimeError, match="Injected failure"):
            store.write(projection(rules, specimen))
    assert (
        original("facts").count_documents({"context.composition_id": specimen["_id"]})
        == 0
    )
    assert original("projection_state").find_one({"_id": specimen["_id"]}) is None


def test_crash_after_publication_replays_without_double_counting(
    mongo, specimen, monkeypatch
):
    from types import SimpleNamespace

    store, rules, source_name = mongo
    source = store.db[source_name]
    prefix = uuid4().hex
    for n in range(3):
        doc = deepcopy(specimen)
        doc["_id"] = prefix + str(n)
        source.insert_one(doc)
    job = Backfill(
        "crash-" + prefix,
        specimen["template_name"],
        next(iter(rules.by_revision)),
        AT,
        "synthetic-validation",
        lower_id=prefix,
        upper_id=prefix + "z",
        batch_size=3,
    )
    original = store.collection

    class LostCheckpoint:
        def __getattr__(self, key):
            return getattr(original("jobs"), key)

        def update_one(self, query, update, **kwargs):
            if "cursor" in update.get("$set", {}):
                return SimpleNamespace(matched_count=0)
            return original("jobs").update_one(query, update, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(
            store,
            "collection",
            lambda key: LostCheckpoint() if key == "jobs" else original(key),
        )
        with pytest.raises(RuntimeError, match="after write"):
            run_backfill(source, store, converter(rules), job)
    count_before = sum(
        d["metrics"]["compositions"] for d in original("activity_rollups").find({})
    )
    state = run_backfill(source, store, converter(rules), job)
    assert state["processed"] == 3 and state["status"] == "complete"
    assert (
        sum(d["metrics"]["compositions"] for d in original("activity_rollups").find({}))
        == count_before
    )


def test_sdk_ingest_uses_the_same_transaction_store(mongo, specimen):
    import asyncio
    from types import SimpleNamespace
    from kehrnel.engine.core.types import StrategyContext
    from kehrnel.engine.strategies.openehr.analytics.strategy import (
        OpenEHRAnalyticsStrategy,
    )

    store, rules, _ = mongo
    cfg = json.loads(
        (ROOT / "examples/openehr_analytics/config.canonical.json").read_text()
    )
    cfg.update(
        database=store.db.name,
        source_namespace=store.namespace,
        collection_prefix=store.names["facts"][: -len("facts")],
    )
    # The default runtime database may return naive BSON dates; the adapter must
    # normalize them or updates could decrement a different daily counter key.
    db = store.db.with_options(
        codec_options=store.db.codec_options.with_options(tz_aware=False)
    )
    ctx = StrategyContext(
        "analytics", cfg, adapters={"storage": SimpleNamespace(db=db)}
    )
    strategy = OpenEHRAnalyticsStrategy()
    specimen["_id"] = "sdk-" + uuid4().hex
    request = {"document": specimen, "accepted_at": AT.isoformat()}
    assert (
        asyncio.run(strategy.run_op(ctx, "analytics_ingest", request))["decision"]
        == "write"
    )
    before = sum(
        d["metrics"]["compositions"]
        for d in store.collection("activity_rollups").find({})
    )
    specimen["composition_version"] = "2"
    assert (
        asyncio.run(strategy.run_op(ctx, "analytics_ingest", request))["decision"]
        == "write"
    )
    assert (
        sum(
            d["metrics"]["compositions"]
            for d in store.collection("activity_rollups").find({})
        )
        == before
    )

def test_actual_atlas_search_definition_and_bounded_query(mongo, specimen):
    if os.environ.get('ANALYTICS_TEST_SEARCH') != '1':
        pytest.skip('Set ANALYTICS_TEST_SEARCH=1 on an Atlas test target')
    import time
    from kehrnel.engine.domains.openehr.analytics.search import prepare_search, inspect_search
    from kehrnel.engine.domains.openehr.analytics.serving import AnalyticalWorkspace
    store,rules,_=mongo
    config=json.loads((ROOT/'examples/openehr_analytics/config.canonical.json').read_text())
    config.update(database=store.db.name,source_namespace=store.namespace,
                  collection_prefix=store.names['facts'].removesuffix('facts'))
    specimen['_id']='atlas-search-'+uuid4().hex
    p=projection(rules,specimen)
    store.write(p)
    prepare_search(store.db,config)
    deadline=time.monotonic()+180
    while not inspect_search(store.db,config)['ready']:
        if time.monotonic()>=deadline:pytest.fail('Atlas Search did not become ready within 180 seconds')
        time.sleep(2)
    workspace=AnalyticalWorkspace(store.db,config)
    query={'view':'clinical','measure':'facts','kind':'blood_pressure','engine':'search',
           'filters':[{'field':'blood_pressure.systolic','op':'gte','value':0}]}
    result=workspace.query(query)
    assert result['selection']['engine']=='search'
    assert result['admission']['state']=='admitted'
    assert result['rows']


def test_same_version_minimal_delete_and_unversioned_delete(mongo, specimen):
    store, rules, _ = mongo
    specimen['_id'] = 'deletion-' + uuid4().hex
    c = converter(rules)
    live = c.convert(specimen, accepted_at=AT)
    store.write(live)
    tombstone = c.convert({'_id': specimen['_id'], 'composition_version': specimen['composition_version']},
                          accepted_at=AT, deleted=True)
    assert store.write(tombstone)['decision'] == 'write'
    assert store.write(tombstone)['decision'] == 'unchanged'
    assert store.write(live)['decision'] == 'stale'
    for key in ('facts', 'activity', 'source_refs'):
        query = {'context.composition_id': specimen['_id']} if key == 'facts' else {'_id': specimen['_id']}
        assert store.collection(key).count_documents(query) == 0
    assert store.collection('projection_state').find_one({'_id': specimen['_id']})['status'] == 'deleted'
    specimen['composition_version'] = 5
    assert store.write(c.convert(specimen, accepted_at=AT))['decision'] == 'write'
    unversioned = c.convert({'_id': specimen['_id']}, accepted_at=AT, deleted=True)
    assert store.write(unversioned)['decision'] == 'write'
    state = store.collection('projection_state').find_one({'_id': specimen['_id']})
    assert state['source_version'] == 5
    assert store.write(unversioned)['decision'] == 'unchanged'
    assert store.write(live)['decision'] == 'stale'
    empty = c.convert({'_id': 'absent-' + uuid4().hex}, accepted_at=AT, deleted=True)
    assert store.write(empty)['decision'] == 'write'
    assert store.collection('projection_state').find_one({'_id': empty.composition_id})['source_version'] == 0


def test_delete_activity_without_any_approved_rule(mongo, specimen):
    store, _, _ = mongo
    specimen['_id'] = 'no-rule-' + uuid4().hex
    c = converter(RuleSet.compile([]))
    p = c.convert(specimen, accepted_at=AT)
    assert p.status == 'needs_rules'
    store.write(p)
    assert store.write(c.convert({'_id': specimen['_id']}, accepted_at=AT, deleted=True))['decision'] == 'write'
    assert store.collection('activity').find_one({'_id': specimen['_id']}) is None


def test_merge_moves_owner_preserves_related_subject_and_metadata(mongo, specimen):
    store, rules, _ = mongo
    source, target, baby = ('patient-' + uuid4().hex for _ in range(3))
    specimen.update(_id='merge-' + uuid4().hex, ehr_id=source)
    c = converter(rules)
    p = c.convert(specimen, accepted_at=AT)
    p.facts[0]['context']['subject_id'] = baby
    store.write(p)
    target_metadata = {'_id': target, 'snapshot': {'as_of': AT, 'name': 'Synthetic survivor'}}
    store.upsert_patient(target_metadata)
    counts = list(store.collection('activity_rollups').find({}))
    refs = store.collection('source_refs').find_one({'_id': specimen['_id']})
    result = store.merge_patients(source, target, batch_size=1)
    assert result['facts'] == 4 and result['activity'] == result['compositions'] == 1
    assert store.collection('patients').find_one({'_id': source}) is None
    assert store.collection('patients').find_one({'_id': target}) == target_metadata
    assert list(store.collection('activity_rollups').find({})) == counts
    assert store.collection('source_refs').find_one({'_id': specimen['_id']}) == refs
    facts = list(store.collection('facts').find({'context.composition_id': specimen['_id']}))
    assert {f['context']['patient_id'] for f in facts} == {target}
    assert baby in {f['context']['subject_id'] for f in facts}
    assert source not in {f['context']['subject_id'] for f in facts}
    repeated = store.merge_patients(source, target)
    assert repeated['facts'] == repeated['activity'] == repeated['patients'] == 0
    specimen['ehr_id'] = target
    assert store.write(c.convert(specimen, accepted_at=AT))['decision'] == 'unchanged'
    assert store.write(c.convert({'_id': specimen['_id'], 'composition_version': specimen['composition_version']},
                                accepted_at=AT, deleted=True))['decision'] == 'write'


def test_merge_resumes_after_partial_failure(mongo, specimen, monkeypatch):
    store, rules, _ = mongo
    source, target = 'source-' + uuid4().hex, 'target-' + uuid4().hex
    specimen.update(_id='partial-' + uuid4().hex, ehr_id=source)
    store.write(projection(rules, specimen))
    original = store.collection
    class FailActivity:
        def __getattr__(self, name):
            return getattr(original('activity'), name)
        def update_many(self, *args, **kwargs):
            raise RuntimeError('crash after moving facts')
    with monkeypatch.context() as patch:
        patch.setattr(store, 'collection', lambda key: FailActivity() if key == 'activity' else original(key))
        with pytest.raises(RuntimeError, match='crash'):
            store.merge_patients(source, target, batch_size=1)
    assert original('facts').count_documents({'context.patient_id': source}) == 0
    resumed = store.merge_patients(source, target, batch_size=1)
    assert resumed['facts'] == 0 and resumed['activity'] == 1
    assert original('patients').find_one({'_id': target}) is not None
    assert original('projection_state').find_one({'_id': specimen['_id']})['patient_id'] == target


def test_legacy_receipt_migrates_on_exact_replay_before_merge(mongo, specimen):
    store, rules, _ = mongo
    specimen.update(_id='legacy-' + uuid4().hex, ehr_id='legacy-owner-' + uuid4().hex)
    c = converter(rules)
    p = c.convert(specimen, accepted_at=AT)
    store.write(p)
    store.collection('projection_state').update_one({'_id': p.composition_id}, {
        '$set': {'source_fingerprint': p.legacy_fingerprint},
        '$unset': {'fingerprint_version': '', 'patient_id': ''}})
    with pytest.raises(ValueError, match='Replay legacy'):
        store.merge_patients(specimen['ehr_id'], 'survivor')
    assert store.write(p)['decision'] == 'write'
    assert store.collection('projection_state').find_one({'_id': p.composition_id})['fingerprint_version'] == 2
    assert store.merge_patients(specimen['ehr_id'], 'survivor')['activity'] == 1
    specimen['ehr_id'] = 'survivor'
    assert store.write(c.convert(specimen, accepted_at=AT))['decision'] == 'unchanged'


def test_public_batch_keeps_successes_and_returns_per_composition_errors(mongo, specimen):
    store, rules, _ = mongo
    client = AnalyticsClient(converter(rules), store)
    doc = {**specimen, '_id': 'batch-' + uuid4().hex}
    good = {**specimen, '_id': 'batch-good-' + uuid4().hex}
    client.process_event({'method': 'CREATE', 'composition': doc, 'accepted_at': AT})
    results = client.process_batch([
        {'method': 'UPDATE', 'composition': {**doc, 'provider_id': 'changed'}, 'accepted_at': AT},
        {'method': 'CREATE', 'composition': good, 'accepted_at': AT},
        {'method': 'CREATE', 'composition': {'_id': 'broken'}, 'accepted_at': AT},
        {'method': 'HARD_DELETE', 'composition': {'_id': good['_id']}, 'accepted_at': AT},
        {'method': 'MERGE', 'ehrId': 'a', 'targetEhrId': 'b'},
    ])
    assert [r['decision'] for r in results] == ['conflict', 'write', 'error', 'write', 'error']
    assert [r['index'] for r in results] == list(range(5))
    assert store.collection('projection_state').find_one({'_id': good['_id']})['status'] == 'deleted'


def test_concurrent_workers_shared_patient_and_rollup(mongo, specimen):
    from concurrent.futures import ThreadPoolExecutor
    store, rules, _ = mongo
    patient = 'concurrent-' + uuid4().hex
    docs = [{**deepcopy(specimen), '_id': 'concurrent-' + uuid4().hex, 'ehr_id': patient} for _ in range(20)]
    before = sum(r['metrics']['compositions'] for r in store.collection('activity_rollups').find({}))
    def publish(doc):
        worker = MongoProjectionStore(store.db, source_namespace=store.namespace,
                                      prefix=store.names['facts'][:-len('facts')])
        return worker.write(projection(rules, doc))
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(publish, docs))
    assert all(r['decision'] == 'write' for r in results)
    assert store.collection('activity').count_documents({'context.patient_id': patient}) == 20
    after = sum(r['metrics']['compositions'] for r in store.collection('activity_rollups').find({}))
    assert after - before == 20


@pytest.mark.parametrize('reverse', [False, True])
def test_resolved_merge_chains_and_late_events(mongo, specimen, reverse):
    store, rules, _ = mongo
    a, b, c = ('chain-' + uuid4().hex for _ in range(3))
    doc_a = {**specimen, '_id': 'chain-doc-' + uuid4().hex, 'ehr_id': a}
    doc_b = {**specimen, '_id': 'chain-doc-' + uuid4().hex, 'ehr_id': b}
    convert = converter(rules)
    store.write_batch([convert.convert(doc, accepted_at=AT) for doc in (doc_a, doc_b)])
    if reverse:
        store.merge_patients(b, c)
        store.merge_patients(a, c)  # Integrator resolves A->B through its B->C map.
    else:
        store.merge_patients(a, b)
        store.merge_patients(b, c)
    for doc in (doc_a, doc_b):
        doc['ehr_id'] = c
        assert store.write(convert.convert(doc, accepted_at=AT))['decision'] == 'unchanged'
    assert store.collection('activity').count_documents({'context.patient_id': c}) == 2
    assert store.merge_patients(a, c)['compositions'] == 0
    absent = store.merge_patients('absent-' + uuid4().hex, c)
    assert absent['facts'] == absent['activity'] == absent['patients'] == 0


def test_conflicting_stream_event_does_not_advance_token(mongo, specimen):
    store, rules, _ = mongo
    doc = {**specimen, '_id': 'checkpoint-' + uuid4().hex}
    stream_id = uuid4().hex
    c = converter(rules)
    process_events([{'token': 1, 'document': doc, 'accepted_at': AT}], store, c, stream_id=stream_id)
    with pytest.raises(ValueError, match='content changed'):
        process_events([{'token': 2, 'document': {**doc, 'provider_id': 'changed'}, 'accepted_at': AT}],
                       store, c, stream_id=stream_id)
    assert store.collection('streams').find_one({'_id': stream_id})['token'] == 1


def test_public_client_constructed_from_worker_configuration(mongo, specimen):
    store, rules, _ = mongo
    config = json.loads((ROOT / 'examples/openehr_analytics/config.canonical.json').read_text())
    config.update(database=store.db.name, source_namespace=store.namespace,
                  collection_prefix=store.names['facts'][:-len('facts')])
    client = AnalyticsClient.from_config(config, store.db)
    doc = {**specimen, '_id': 'configured-' + uuid4().hex}
    result = client.process_event({'method': 'CREATE', 'composition': doc, 'accepted_at': AT},
                                  rule_revision=next(iter(rules.by_revision)))
    assert result['decision'] == 'write' and result['facts'] == 4
