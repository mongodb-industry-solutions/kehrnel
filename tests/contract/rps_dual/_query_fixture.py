"""Explicit AQL bindings and immutable Search coverage for compiler contracts."""
from copy import deepcopy
from types import SimpleNamespace
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.domains.openehr.query_cache.cache import fingerprint
from kehrnel.engine.strategies.openehr.rps_dual.config import normalize_config
from kehrnel.engine.strategies.openehr.rps_dual.strategy import MANIFEST, RPSDualStrategy

CENTRE = 'admin_salut/items[at0007]/items[at0014]/value/defining_code/code_string'
TIME = 'med_ac/time/value'
FROM = '''FROM EHR e CONTAINS COMPOSITION c[openEHR-EHR-COMPOSITION.vaccination_list.v0]
CONTAINS (CLUSTER admin_salut[openEHR-EHR-CLUSTER.health_care_provider.v1]
AND ACTION med_ac[openEHR-EHR-ACTION.medication.v1])'''
PREDICATE = f"{CENTRE} = 'VAL1' AND {TIME} > '2020-01-01T00:00:00Z'"
COVERED = [CENTRE.split('/', 1)[1], TIME.split('/', 1)[1]]
INDEX = {'mappings': {'dynamic': False, 'fields': {
    '_id': {'type': 'token'}, 'ehr_id': {'type': 'token'},
    'sn': {'type': 'embeddedDocuments', 'fields': {
        'p': {'type': 'string', 'analyzer': 'lucene.keyword'},
        'data': {'type': 'document', 'fields': {
            'v': {'type': 'document', 'fields': {'df': {'type': 'document', 'fields': {'cs': {'type': 'token'}}}}},
            'time': {'type': 'document', 'fields': {'v': {'type': 'date'}}},
        }},
    }},
}}}
CODES = {'_id': 'ar_code',
    'openEHR-EHR-COMPOSITION': {'vaccination_list': {'v0': 13}},
    'openEHR-EHR-CLUSTER': {'health_care_provider': {'v1': 14}},
    'openEHR-EHR-ACTION': {'medication': {'v1': 15}},
}
SHORTCUTS = {'_id': 'shortcuts', 'keys': {'value': 'v', 'defining_code': 'df', 'code_string': 'cs'}, 'values': {},
    'items': {'value': 'v', 'defining_code': 'df', 'code_string': 'cs', 'time': 'time'}}

class Collection:
    def __init__(self, doc=None): self.doc = doc
    async def find_one(self, *args, **kwargs): return deepcopy(self.doc)
    def list_search_indexes(self, name):
        class Cursor:
            async def to_list(self, length=None):
                return [{'queryable': True, 'status': 'READY', 'latestDefinition': INDEX}]
        return Cursor()

class Storage:
    def __init__(self, db): self.db = db
    async def find_one(self, name, *args, **kwargs): return await self.db[name].find_one(*args, **kwargs)


def context(*, indexed=False, covered=None):
    cfg = deepcopy(MANIFEST.default_config)
    cfg['collections']['search']['atlasIndex']['definition'] = INDEX
    db = {'_codes': Collection(CODES), '_shortcuts': Collection(SHORTCUTS),
          'compositions_search': Collection()}
    if indexed:
        cfg['collections']['search'].update(queryPolicy='indexed', coverageGeneration='contract-snapshot')
        db['_rps_search_coverage'] = Collection({
            '_id': 'contract-snapshot', 'state': 'ready', 'immutable': True, 'complete_inventory': True,
            'config_digest': fingerprint(normalize_config(cfg).model_dump()),
            'index_digest': fingerprint(INDEX), 'paths': COVERED if covered is None else covered,
        })
    return StrategyContext(environment_id='contract', config=cfg, adapters={'storage': Storage(db)},
                           manifest=MANIFEST.model_copy(deep=True), meta={})

async def compile_query(query, *, indexed=False, covered=None):
    return await RPSDualStrategy().compile_query(context(indexed=indexed, covered=covered), 'openehr',
                                                {'raw_aql': query, 'debug': True})

def find_parts(value, name):
    if isinstance(value, dict):
        if name in value: yield value[name]
        for child in value.values(): yield from find_parts(child, name)
    elif isinstance(value, list):
        for child in value: yield from find_parts(child, name)
