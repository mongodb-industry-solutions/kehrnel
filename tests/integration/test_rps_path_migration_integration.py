"""Shadow migration acceptance using only unique disposable namespaces."""
import os
from datetime import datetime
from uuid import uuid4
import pytest
from bson import BSON, Int64, Decimal128, ObjectId
from pymongo import MongoClient
from kehrnel.engine.strategies.openehr.rps_dual.migration import (
    MigrationError, migrate_collection, verify_collection, recode_document,
)
URI = os.getenv("OPENEHR_REST_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(not URI, reason="Set a disposable MongoDB URI")

def test_shadow_migration_is_lossless_resumable_and_rejects_stale_data():
    client = MongoClient(URI, serverSelectionTimeoutMS=3000)
    db = client['path_migration_test_' + uuid4().hex]
    source, shadow = db.source, db.shadow
    def transform(doc):
        return recode_document(doc, nodes_field='cn', source_separator='.',
                               code_map={'1':1,'3':21,'-1':-1})
    try:
        docs = [{'_id':ObjectId(), 'comp_id':f'example-{i}::server::1',
                 'clinical_time':'2026-01-02T03:04:05.123456789+02:00',
                 'created':datetime(2026,1,2), 'long':Int64(2**54), 'decimal':Decimal128('2.10'),
                 'cn':[{'p':'-1.3.1','pi':[0,i], 'kp':['content','items'],
                        'data':{'ani':-1, 'value':{'magnitude':12.3}}}]} for i in range(4)]
        source.insert_many(docs)
        source.create_index('comp_id', unique=True)
        baseline = [BSON.encode(doc) for doc in source.find().sort('_id',1)]
        report = migrate_collection(source, shadow, transform=transform, batch_size=2, max_batch_bytes=600)
        assert report['count'] == 4
        assert migrate_collection(source, shadow, transform=transform) == report
        assert [BSON.encode(doc) for doc in source.find().sort('_id',1)] == baseline
        assert shadow.index_information()['comp_id_1']['unique']
        assert shadow.find_one()['cn'][0]['p'] == '-1:21:1'
        source.update_one({'_id':docs[0]['_id']}, {'$set':{'clinical_time':'changed'}})
        with pytest.raises(MigrationError): verify_collection(source, shadow, transform=transform)
        migrate_collection(source, shadow, transform=transform)
        shadow.insert_one({'_id':'unexpected','cn':[]})
        with pytest.raises(MigrationError): verify_collection(source, shadow, transform=transform)
        with pytest.raises(MigrationError): migrate_collection(source, source, transform=transform)
    finally:
        client.drop_database(db.name)
        client.close()


@pytest.mark.asyncio
async def test_ehr_and_contribution_collections_remain_bound_to_their_request():
    import asyncio
    from motor.motor_asyncio import AsyncIOMotorClient
    from kehrnel.api.bridge.app.core.scoped_database import ScopedOpenEhrDatabase
    from kehrnel.api.domains.openehr.ehr.service import create_ehr
    from kehrnel.api.domains.openehr.ehr.repository import find_ehr_by_id
    from kehrnel.api.domains.openehr.contribution.repository import find_contribution_by_id
    client = AsyncIOMotorClient(URI, serverSelectionTimeoutMS=3000)
    native = client['scoped_collections_test_' + uuid4().hex]
    a = ScopedOpenEhrDatabase(native, {'ehr_collection':'ehr_a','contributions_collection':'contrib_a'})
    b = ScopedOpenEhrDatabase(native, {'ehr_collection':'ehr_b','contributions_collection':'contrib_b'})
    try:
        first, second = await asyncio.gather(create_ehr(a),create_ehr(b))
        assert await find_ehr_by_id(first.ehr_id.value,a)
        assert await find_ehr_by_id(first.ehr_id.value,b) is None
        assert await find_ehr_by_id(second.ehr_id.value,b)
        contribution = await native.contrib_a.find_one()
        assert await find_contribution_by_id(contribution['_id'],a)
        assert await find_contribution_by_id(contribution['_id'],b) is None
        assert await native.ehr.count_documents({}) == 0
        assert await native.contributions.count_documents({}) == 0
    finally:
        await client.drop_database(native.name)
        client.close()


def test_temporal_shadow_migration_preserves_wire_values_and_source():
    from kehrnel.engine.domains.openehr.temporal import to_bson, from_bson

    client = MongoClient(URI, serverSelectionTimeoutMS=3000)
    db = client["path_migration_test_" + uuid4().hex]
    source, shadow = db.canonical, db.canonical_dates
    try:
        document = {
            "_id": "example::server::1",
            "data": {
                "context": {
                    "start_time": {
                        "_type": "DV_DATE_TIME",
                        "value": "2026-10-14T09:20:10.904016839+05:30",
                    }
                },
                "partial": {"_type": "DV_DATE", "value": "2026-10"},
            },
        }
        source.insert_one(document)
        original = BSON.encode(source.find_one())
        report = migrate_collection(source, shadow, transform=to_bson)
        assert report["count"] == 1
        stored = shadow.find_one()
        assert isinstance(stored["data"]["context"]["start_time"]["value"], datetime)
        assert stored["data"]["context"]["start_time"]["value"].microsecond == 904000
        assert from_bson(stored) == document
        assert BSON.encode(source.find_one()) == original
        assert migrate_collection(source, shadow, transform=to_bson) == report
    finally:
        client.drop_database(db.name)
        client.close()
