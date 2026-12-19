"""DICOMweb backing operations against a disposable localhost MongoDB.

Opt-in: set KEHRNEL_DICOM_TEST_MONGODB_URI. Each test uses its own database and drops it.
"""
import os
import uuid
from urllib.parse import urlparse

import pytest
import pytest_asyncio
from motor.motor_asyncio import AsyncIOMotorClient

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.domains.dicom.synthetic import SOP_CLASSES
from kehrnel.engine.strategies.dicom.tiered_store.strategy import DICOMTieredStoreStrategy
from kehrnel.engine.strategies.dicom.tiered_store.synthetic import generate
from kehrnel.persistence.artifacts.filesystem import FileSystemArtifactStore
from kehrnel.persistence.mongodb.index_admin import MongoIndexAdminAdapter
from kehrnel.persistence.mongodb.storage import MongoStorageAdapter


@pytest_asyncio.fixture
async def loaded(tmp_path):
    uri = os.environ.get("KEHRNEL_DICOM_TEST_MONGODB_URI")
    if not uri:
        pytest.skip("Set KEHRNEL_DICOM_TEST_MONGODB_URI to a disposable localhost MongoDB.")
    assert urlparse(uri).hostname in {"localhost", "127.0.0.1", "::1"}, "DICOM integration tests require localhost."
    client = AsyncIOMotorClient(uri, serverSelectionTimeoutMS=5000)
    name = "kehrnel_dicomweb_test_" + uuid.uuid4().hex
    db = client[name]
    ctx = StrategyContext(environment_id="dicomweb-test", config={"database": name, "headers": {"mode": "bundle"}},
                          adapters={"storage": MongoStorageAdapter(db), "index_admin": MongoIndexAdminAdapter(db),
                                    "artifact": FileSystemArtifactStore(tmp_path / "metadata")})
    strategy = DICOMTieredStoreStrategy()
    demo = generate({"instances": 4, "seriesPerStudy": 2, "modalities": ["CT", "MR"], "day": "2026-03-10"})
    try:
        await strategy.apply(ctx, await strategy.plan(ctx))
        await strategy.ingest(ctx, {"studies": demo["studies"]})
        await strategy.ingest(ctx, {"instances": demo["instances"]})
        yield strategy, ctx, demo
    finally:
        await client.drop_database(name)
        client.close()


async def search(strategy, ctx, level, **payload):
    return await strategy.run_op(ctx, "dicomweb_search", {"level": level, **payload})


@pytest.mark.asyncio
async def test_qido_levels_return_scoped_records(loaded):
    strategy, ctx, demo = loaded
    studies = await search(strategy, ctx, "studies", criteria={"modality": "CT"})
    assert [r["studyUid"] for r in studies["records"]] == ["2.25.1001"]
    assert studies["records"][0]["studyDate"] == "20260310"
    assert studies["records"][0]["studyDescription"] == "SYNTHETIC CT STUDY"
    assert studies["records"][0]["instanceCount"] == 8

    series = await search(strategy, ctx, "series", criteria={"studyUid": "2.25.1002"})
    assert {r["modality"] for r in series["records"]} == {"MR"} and len(series["records"]) == 2

    instances = await search(strategy, ctx, "instances", criteria={"seriesUid": "2.25.2001"}, limit=3)
    assert [r["instanceNumber"] for r in instances["records"]] == [1, 2, 3] and instances["more"] is True
    assert instances["records"][0]["sopClassUid"] == SOP_CLASSES["CT"]


@pytest.mark.asyncio
async def test_qido_filters_dates_descriptions_and_headers(loaded):
    strategy, ctx, demo = loaded
    none = await search(strategy, ctx, "studies", criteria={"dateFrom": "2026-03-11"})
    assert none["records"] == []
    prefix = await search(strategy, ctx, "studies", criteria={"studyDescription": "synthetic mr*"})
    assert [r["studyUid"] for r in prefix["records"]] == ["2.25.1002"]
    mr_class = "1.2.840.10008.5.1.4.1.1.4"
    rows = await search(strategy, ctx, "instances", criteria={"sopClassUid": mr_class, "instanceNumber": 2},
                        includeHeaders=True)
    assert len(rows["records"]) == 2
    header = rows["records"][0]["header"]
    assert header["00080016"]["Value"] == [mr_class] and "00180087" in header  # MagneticFieldStrength


@pytest.mark.asyncio
async def test_wado_metadata_and_binary_absence(loaded):
    strategy, ctx, demo = loaded
    result = await strategy.run_op(ctx, "dicomweb_metadata", {"studyUid": "2.25.1001", "seriesUid": "2.25.2001"})
    assert len(result["headers"]) == 4
    assert result["headers"][0]["00200013"]["Value"] == ["1"]
    with pytest.raises(KehrnelError) as error:
        await strategy.run_op(ctx, "dicomweb_binaries", {"studyUid": "2.25.1001"})
    assert error.value.code == "DICOMWEB_BINARY_NOT_RETAINED"
    with pytest.raises(KehrnelError) as missing:
        await strategy.run_op(ctx, "dicomweb_metadata", {"studyUid": "2.25.9999"})
    assert missing.value.code == "DICOMWEB_NOT_FOUND"


@pytest.mark.asyncio
async def test_center_scope_is_enforced(loaded):
    strategy, ctx, demo = loaded
    narrowed = StrategyContext(environment_id=ctx.environment_id, config=ctx.config, adapters=ctx.adapters,
                               meta={"authorized_centers": ["DEMO_A"]})
    studies = await search(strategy, narrowed, "studies")
    assert [r["studyUid"] for r in studies["records"]] == ["2.25.1001"]
    with pytest.raises(KehrnelError):
        await strategy.run_op(narrowed, "dicomweb_metadata", {"studyUid": "2.25.1002"})


@pytest.mark.asyncio
async def test_uid_list_matching_at_every_level(loaded):
    strategy, ctx, demo = loaded
    studies = await search(strategy, ctx, "studies", criteria={"studyUid": ["2.25.1001", "2.25.1002", "2.25.9"]})
    assert [r["studyUid"] for r in studies["records"]] == ["2.25.1001", "2.25.1002"]
    series = await search(strategy, ctx, "series", criteria={"seriesUid": ["2.25.2001", "2.25.2002.1"]})
    assert sorted(r["seriesUid"] for r in series["records"]) == ["2.25.2001", "2.25.2002.1"]
    sops = [demo["instances"][0]["_id"], demo["instances"][-1]["_id"]]
    instances = await search(strategy, ctx, "instances", criteria={"sopUid": sops})
    assert sorted(r["sopUid"] for r in instances["records"]) == sorted(sops)
