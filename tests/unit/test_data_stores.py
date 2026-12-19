"""Data store rules (engine/core/data_stores.py)."""
import pytest

from kehrnel.engine.core import data_stores as ds
from kehrnel.engine.core.errors import KehrnelError


def _store(store_id="store-1", purpose="test", database="acme_store_1"):
    return ds.new_store(store_id, database=database, purpose=purpose, config_hash="abc")


def test_new_store_records_the_activation_config_as_placeholder_release():
    store = _store()
    assert store["id"] == "store-1"
    assert store["purpose"] == "test"
    assert store["release"] == "sha256:abc"
    assert store["release_kind"] == ds.RELEASE_KIND_ACTIVATION_CONFIG
    assert store["adopted"] is False


@pytest.mark.parametrize("bad", ["", "Store 1", "-x", "a" * 41, "a/b"])
def test_store_ids_are_validated(bad):
    with pytest.raises(KehrnelError) as exc:
        ds.validate_store_id(bad)
    assert exc.value.code == "DATA_STORE_ID_INVALID"


def test_purpose_is_test_or_production():
    assert ds.validate_purpose("Production") == "production"
    with pytest.raises(KehrnelError) as exc:
        ds.validate_purpose("staging")
    assert exc.value.code == "DATA_STORE_PURPOSE_INVALID"


@pytest.mark.parametrize("bad", ["", "bad.name", "bad/name", "x" * 64, "has space"])
def test_database_names_are_validated(bad):
    with pytest.raises(KehrnelError):
        ds.validate_database(bad)


def test_a_data_store_never_uses_the_core_database(monkeypatch):
    monkeypatch.setenv("CORE_DATABASE_NAME", "hdl_core")
    with pytest.raises(KehrnelError) as exc:
        ds.validate_database("hdl_core")
    assert exc.value.code == "DATA_STORE_IS_CORE_DATABASE"


def test_select_uses_the_only_store_and_requires_a_choice_among_several():
    one = [_store()]
    assert ds.select(one, None)["id"] == "store-1"
    two = [_store(), _store("store-2", database="acme_store_2")]
    with pytest.raises(KehrnelError) as exc:
        ds.select(two, None)
    assert exc.value.code == "DATA_STORE_REQUIRED"
    assert exc.value.status == 400
    assert ds.select(two, "STORE-2")["database"] == "acme_store_2"
    with pytest.raises(KehrnelError) as missing:
        ds.select(two, "store-9")
    assert missing.value.code == "DATA_STORE_NOT_FOUND"
    assert ds.select([], "store-1") is None


def test_production_needs_the_typed_store_id():
    prod = _store(purpose="production")
    with pytest.raises(KehrnelError) as exc:
        ds.require_confirmation(prod, None, "drop it")
    assert exc.value.code == "DATA_STORE_CONFIRMATION_REQUIRED"
    with pytest.raises(KehrnelError):
        ds.require_confirmation(prod, "store-2", "drop it")
    ds.require_confirmation(prod, "store-1", "drop it")
    ds.require_confirmation(_store(), None, "drop it")


def test_synthetic_operations_are_refused_on_production_stores():
    assert ds.is_synthetic_op("synthetic_generate_batch", "utility")
    assert ds.is_synthetic_op("dicom_generate_synthetic", "synthetic")
    assert ds.is_synthetic_op("anything", "synthetic")
    assert not ds.is_synthetic_op("fhir_synthetic_source_list", "inspect")
    with pytest.raises(KehrnelError) as exc:
        ds.refuse_synthetic_on_production(_store(purpose="production"), "synthetic_generate_batch")
    assert exc.value.code == "DATA_STORE_PRODUCTION_SYNTHETIC_REFUSED"
    ds.refuse_synthetic_on_production(_store(), "synthetic_generate_batch")
    ds.refuse_synthetic_on_production(None, "synthetic_generate_batch")


def test_requested_stores_reject_duplicates():
    with pytest.raises(KehrnelError) as exc:
        ds.normalize_requested_stores(
            [{"id": "a", "database": "db1"}, {"id": "a", "database": "db2"}], config_hash="h"
        )
    assert exc.value.code == "DATA_STORE_EXISTS"
    with pytest.raises(KehrnelError) as dup_db:
        ds.normalize_requested_stores(
            [{"id": "a", "database": "db1"}, {"id": "b", "database": "db1"}], config_hash="h"
        )
    assert dup_db.value.code == "DATA_STORE_DATABASE_IN_USE"
    stores = ds.normalize_requested_stores([{"database": "db1"}, {"database": "db2", "purpose": "production"}], config_hash="h")
    assert [s["id"] for s in stores] == ["store-1", "store-2"]
    assert stores[1]["purpose"] == "production"


def test_carry_over_moves_the_activation_database_and_keeps_real_release_pins():
    placeholder = _store()
    pinned = {**_store("store-2", database="acme_store_2"), "release": "sha256:real", "release_kind": "configuration-release"}
    kept = ds.carry_over([placeholder, pinned], previous_database="acme_store_1", new_database="acme_v2", config_hash="new")
    assert kept[0]["database"] == "acme_v2"
    assert kept[0]["release"] == "sha256:new"
    assert kept[1]["database"] == "acme_store_2"
    assert kept[1]["release"] == "sha256:real"


def test_next_store_id_fills_the_first_gap():
    assert ds.next_store_id([]) == "store-1"
    assert ds.next_store_id([_store(), _store("store-3", database="d3")]) == "store-2"


def test_default_database_derives_from_the_first_store():
    assert ds.default_database([{"id": "store-1", "database": "ehr"}], "store-2") == "ehr_store_2"
    assert ds.default_database([{"id": "store-1", "database": "acme_store_1"}], "store-3") == "acme_store_3"
    assert ds.default_database([], "store-2") is None
    long_name = ds.default_database([{"id": "store-1", "database": "x" * 63}], "store-12")
    assert len(long_name.encode("utf-8")) <= 63 and long_name.endswith("_store_12")
