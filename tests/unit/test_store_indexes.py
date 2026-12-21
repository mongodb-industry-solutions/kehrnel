from types import SimpleNamespace
import pytest
from kehrnel.persistence.mongodb.index_admin import MongoIndexAdminAdapter, index_satisfies
from kehrnel.engine.core.store_setup import verify_artifacts
from kehrnel.engine.core.errors import KehrnelError

class Cursor:
    def __init__(self, rows): self.rows = rows
    async def to_list(self, _): return self.rows

class Collection:
    def __init__(self, indexes, search=None): self.indexes, self.search, self.created = indexes, search or [], []
    def list_indexes(self): return Cursor(self.indexes)
    def aggregate(self, _): return Cursor(self.search)
    async def create_index(self, keys, **options): self.created.append((keys, options)); return options.get('name', 'created')

class Database:
    def __init__(self, collection): self.collection = collection; self.closed = False; self.client = SimpleNamespace(close=self.close)
    def __getitem__(self, _): return self.collection
    async def list_collection_names(self): return ['records']
    def close(self): self.closed = True

@pytest.mark.asyncio
async def test_existing_equivalent_index_is_reused_without_creating_or_dropping():
    collection = Collection([{'name':'legacy_name', 'key': {'uid': 1}}])
    result = await MongoIndexAdminAdapter(Database(collection)).ensure_indexes('records', [{'keys':[('uid',1)], 'options':{'name':'new_name'}}])
    assert result == {'created':['legacy_name'], 'warnings':[]}
    assert collection.created == []

@pytest.mark.parametrize('options', [{'unique':True}, {'sparse':True}, {'partialFilterExpression':{'active':True}}, {'expireAfterSeconds':60}])
def test_name_alias_does_not_hide_semantic_index_conflicts(options):
    assert not index_satisfies({'name':'legacy','key':{'uid':1}, **options}, [('uid',1)], {'name':'required'})

@pytest.mark.asyncio
async def test_search_indexes_must_finish_building_before_store_is_ready():
    db = Database(Collection([{'name':'old','key':{'uid':1}}], [{'status':'BUILDING','queryable':False}]))
    async def open_db(*_): return db
    rt = SimpleNamespace(_open_database=open_db)
    plan = {'artifacts':{'collections':['records'], 'indexes':[{'collection':'records','keys':[('uid',1)],'options':{'name':'new'}}], 'search_indexes':[{'collection':'records','name':'search'}]}}
    with pytest.raises(KehrnelError) as error:
        await verify_artifacts(rt,'env',None,None,{'database':'ehr'},plan)
    assert error.value.code == 'DATA_STORE_INDEX_BUILDING'
    assert db.closed
    db.collection.search = [{'status':'READY','queryable':True}]
    await verify_artifacts(rt,'env',None,None,{'database':'ehr'},plan)


def test_a_pack_plan_error_cannot_be_treated_as_an_empty_successful_plan():
    from kehrnel.engine.core.store_setup import checked
    with pytest.raises(KehrnelError) as error:
        checked({'artifacts': {'resource_types': [], 'plan_error': 'invalid configuration'}})
    assert error.value.code == 'DATA_STORE_SETUP_INCOMPLETE'
