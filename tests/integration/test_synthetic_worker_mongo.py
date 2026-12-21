"""Exercise the real RPS generator and MongoDB through a spawned worker."""
from copy import deepcopy
import os
import uuid

import pytest
from pymongo import MongoClient

from kehrnel.engine.core.activation import EnvironmentActivation
from kehrnel.engine.core import config_releases as releases
from kehrnel.engine.core.store_setup import manifest_digest
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.synthetic_jobs import SyntheticJobManager
from kehrnel.engine.core.synthetic_worker import _SnapshotRegistry
from kehrnel.engine.strategies.openehr.rps_dual.strategy import RPSDualStrategy, MANIFEST
from kehrnel.api.strategies.openehr.rps_dual.synthetic.routes import get_default_vaccination_composition


@pytest.mark.asyncio
async def test_rps_job_and_preview_use_isolated_workers_and_preserve_results(monkeypatch):
    uri = os.getenv('AQL_TEST_MONGO_URI')
    if not uri:
        pytest.skip('AQL_TEST_MONGO_URI is required for isolated MongoDB integration tests')
    client = MongoClient(uri, serverSelectionTimeoutMS=3000)
    database = 'synthetic_worker_test_' + uuid.uuid4().hex
    other_database, factory = database + '_other', database + '_factory'
    config = deepcopy(RPSDualStrategy().defaults)
    config['database'] = other_database
    config['collections']['compositions']['name'] = 'generated_rps'
    config['collections']['search']['enabled'] = False
    release_config = deepcopy(config)
    release = releases.release_document(
        releases.build_content(manifest=MANIFEST, config=release_config, plan_artifacts={}, contributions={}),
        version=1, parent=None, note=None, env_id='isolated-generation', slot='openehr')
    config['collections']['compositions']['name'] = 'unselected_rps'
    stores = [
        {'id': 'store-1', 'database': other_database, 'purpose': 'test', 'release_kind': 'activation-config', 'release': 'fixture'},
        {'id': 'store-2', 'database': database, 'purpose': 'test', 'release_kind': releases.RELEASE_KIND, 'release': release['digest']},
    ]
    for store in stores:
        store['setup'] = {'status': 'ready', 'config_hash': 'fixture', 'release': store['release'],
                          'manifest_digest': manifest_digest(MANIFEST)}
    activation = EnvironmentActivation(env_id='isolated-generation', domain='openehr', strategy_id=MANIFEST.id,
        version=MANIFEST.version, config=config, config_hash='fixture', factory_database=factory, data_stores=stores, bindings={'db': {'provider': 'mongodb', 'uri': uri, 'database': database}})
    runtime = StrategyRuntime(_SnapshotRegistry(activation, deepcopy(MANIFEST)))
    runtime._env_cache[activation.env_id] = {'dict_cache': {'stale': True}}
    manager = SyntheticJobManager(runtime)
    monkeypatch.setattr('kehrnel.engine.core.synthetic_jobs.available_memory_bytes', lambda: None)
    try:
        client[factory][releases.RELEASES_COLLECTION].insert_one(release)
        source = get_default_vaccination_composition()
        template = source['archetype_details']['template_id']['value']
        client[database].samples.insert_one({'template_id': template, 'canonicalJSON': source})
        payload = {'patient_count': 4, 'generation_mode': 'from_source', 'source_collection': 'samples',
            'source_templates': [template], 'source_sample_size': 1, 'source_min_per_patient': 1,
            'source_max_per_patient': 1, 'store_canonical': True, 'canonical_collection': 'generated_canonical'}
        job = await manager.create_job(env_id=activation.env_id, domain='openehr', op='synthetic_generate_batch', payload=payload, metadata={'data_store': 'store-2'})
        await manager._tasks[job['job_id']]
        final = await manager.get_job(job['job_id'])
        assert final['status'] == 'completed', final.get('error')
        assert final['result']['generated_docs'] == 4
        assert client[database].generated_rps.count_documents({}) == 4
        assert client[database].generated_canonical.count_documents({}) == 4
        assert runtime._env_cache[activation.env_id]['dict_cache'] == {}
        assert not manager._tasks and not manager._cancel_events
        assert client[other_database].unselected_rps.count_documents({}) == 0
        assert client[database][releases.STORE_RELEASE_COLLECTION].find_one({'_id': release['digest']})
        assert client[database].unselected_rps.count_documents({}) == 0
        plan = await runtime.dispatch(activation.env_id, 'op', {'domain': 'openehr', 'op': 'synthetic_generate_batch', 'data_store': 'store-2',
            'payload': {**payload, 'plan_only': True}})
        assert plan['plan_only'] is True
        assert plan['estimated_docs'] == 4
        assert client[database].generated_rps.count_documents({}) == 4
    finally:
        await manager.shutdown()
        for test_database in [database, other_database, factory]:
            client.drop_database(test_database)
        client.close()
