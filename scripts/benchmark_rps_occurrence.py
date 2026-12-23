"""Local-only, test-data benchmark of base+mirror inline occurrence encoding.

PYTHONPATH=src:. .venv/bin/python scripts/benchmark_rps_occurrence.py
No production encoding is changed. Each run drops only its unique test database.
"""
import asyncio
from copy import deepcopy
import json
import statistics
from time import perf_counter
from uuid import uuid4
from bson import BSON
from motor.motor_asyncio import AsyncIOMotorClient
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST, RPSDualStrategy
from kehrnel.engine.strategies.openehr.rps_dual.query.executor import _prepare_pipeline
from tests.fixtures.rps_occurrence_fixture import flattened, FROM, SYS, DIA
from tests.fixtures.rps_inline_path import pack_document, decode_stage


async def main():
    client = AsyncIOMotorClient('mongodb://127.0.0.1:27319', serverSelectionTimeoutMS=3000)
    db = client['rps_identity_benchmark_' + uuid4().hex]
    try:
        _, base, mirror, f = flattened(':')
        groups = {name: [] for name in ['compositions_rps', 'compositions_search', 'inline_base', 'inline_search']}
        for i in range(120):
            b, m = deepcopy(base), deepcopy(mirror)
            b['_id'] = m['_id'] = b['comp_id'] = f'benchmark-{i:04d}::test::1'
            b['ehr_id'] = m['ehr_id'] = f'ehr-{i:04d}'
            groups['compositions_rps'].append(b)
            groups['compositions_search'].append(m)
            groups['inline_base'].append(pack_document(b))
            groups['inline_search'].append(pack_document(m, nodes='sn'))
        for name, documents in groups.items():
            await db[name].insert_many(documents)
            await db[name].create_index('ehr_id')
        await db['_codes'].insert_one({'_id': 'ar_code', 'items': {**f.path_codec.ar_codes, **f.path_codec.at_codes}})
        await db['_shortcuts'].insert_one({'_id': 'shortcuts', 'keys': f.shortcut_keys, 'values': f.shortcut_vals})
        class Storage:
            async def find_one(self, name, match): return await db[name].find_one(match)
        storage = Storage(); storage.db = db
        config = deepcopy(MANIFEST.default_config)
        config.setdefault('paths', {})['separator'] = ':'
        ctx = StrategyContext(environment_id=db.name, config=config, adapters={'storage': storage}, manifest=MANIFEST, meta={})
        query = f"SELECT c/uid/value AS compositionId, r/name/value AS reading, {SYS} AS sys, {DIA} AS dia {FROM} WHERE {SYS}>140 AND {DIA}<80 AND r/name/value!='Protocol-only' ORDER BY c/uid/value, r/name/value LIMIT 100"
        plan = await RPSDualStrategy().compile_query(ctx, 'openehr', {'raw_aql': query})
        pipeline = _prepare_pipeline(plan.plan['pipeline'])
        queries = {
            'base': ('compositions_rps', pipeline),
            'inline_base': ('inline_base', [decode_stage()] + pipeline),
            'mirror_read': ('compositions_search', [{'$project': {'_id': 0, 'sn': 1}}]),
            'inline_mirror_read': ('inline_search', [decode_stage(nodes='sn'), {'$project': {'_id': 0, 'sn': 1}}]),
        }
        results, durations = {}, {name: [] for name in queries}
        # Alternate encodings per repetition to reduce temperature/order bias.
        for iteration in range(13):
            names = list(queries)
            if iteration % 2: names.reverse()
            for name in names:
                collection, stages = queries[name]
                started = perf_counter()
                rows = await db[collection].aggregate(stages, maxTimeMS=30000).to_list(None)
                elapsed = (perf_counter() - started) * 1000
                results[name] = rows
                if iteration >= 3: durations[name].append(elapsed)
        assert results['base'] == results['inline_base']
        assert len(results['base']) == 100
        assert [row['reading'] for row in results['base']] == (['C', 'D', 'E'] * 34)[:100]
        # Mongo decoder materializes omitted all--1 chains. Compare identities
        # semantically through the projected non-root nodes in this sparse mirror.
        assert results['mirror_read'] == results['inline_mirror_read']
        sizes = {name: sum(len(BSON.encode(doc)) for doc in documents) for name, documents in groups.items()}
        standard = sizes['compositions_rps'] + sizes['compositions_search']
        inline = sizes['inline_base'] + sizes['inline_search']
        print(json.dumps({
            'mongo_version': (await client.server_info())['version'],
            'compositions': 120, 'base_nodes_each': len(base['cn']), 'mirror_nodes_each': len(mirror['sn']),
            'query_rows': len(results['base']), 'repetitions': 10, 'warmups': 3,
            'bson_bytes': sizes, 'combined_bytes_saved_pct': round(100*(standard-inline)/standard, 2),
            'latency_ms': {name: {'median': round(statistics.median(values), 3), 'max': round(max(values), 3)} for name, values in durations.items()},
            'scope': 'Synthetic localhost, uncompressed BSON, native decode compatibility stage; excludes Atlas Search and production index/compression cost.'
        }, indent=2))
    finally:
        await client.drop_database(db.name)
        client.close()

if __name__ == '__main__': asyncio.run(main())
