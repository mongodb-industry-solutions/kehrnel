"""Source-set staging and source-driven synthetic FHIR generation.

A *source set* is a bounded collection of FHIR resources (a curated Data Lab dataset
or a user's own upload) staged in the tenant FHIR database. ``synthetic_generate_batch``
with ``generation_mode="from_source"`` turns a source set into any number of synthetic
patients: each synthetic patient is a clone of one source patient's resource graph with

* fresh logical ids and every relative / ``urn:uuid`` reference rewritten,
* a re-identified Patient (new name, identifiers, telecom, address; no photo/contacts),
* all full dates shifted by one per-patient offset that never moves data into the future.

Resources not linked to any patient (Organization, Practitioner, Medication, …) are
cloned once per job and shared. Staged payloads live in the tenant database rather than
in Kehrnel's transversal job store, matching the migration-run design.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import random
import re
import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from typing import Any

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.types import StrategyContext
from kehrnel.engine.strategies.fhir.resource_store.scripts import bridge
from kehrnel.engine.strategies.fhir.resource_store.scripts.import_resources import (
    parse_import_payload,
)

SOURCES_COLLECTION = "_kehrnel_fhir_synthetic_sources"
SOURCE_SETS_COLLECTION = "_kehrnel_fhir_synthetic_source_sets"
MAX_SOURCE_RESOURCES = 2000
MAX_GENERATED_RESOURCES = 50000
MAX_PATIENT_COUNT = 10000
MAX_DATE_SHIFT_DAYS = 730
SYNTHETIC_TAG = {
    "system": "http://kehrnel.io/fhir/CodeSystem/synthetic-origin",
    "code": "from-source",
    "display": "Synthetic clone of a staged source resource graph",
}
_SOURCE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
_RELATIVE_REF = re.compile(r"^([A-Z][A-Za-z0-9]{0,63})/([A-Za-z0-9\-.]{1,64})$")
_FULL_DATE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})(T.*)?$")
_NO_SHIFT_KEYS = frozenset(
    {"id", "reference", "system", "url", "code", "version", "display", "value", "fullUrl"}
)


def _now() -> datetime:
    return datetime.now(UTC)


def _database(ctx: StrategyContext) -> Any:
    uri, database, _prefix = bridge.resolve_mongo(ctx)
    return bridge.get_mongo_client(uri)[database]


def _ensure_indexes(db: Any) -> None:
    db[SOURCE_SETS_COLLECTION].create_index(
        [("environment_id", 1), ("source_id", 1)], unique=True, name="env_source_unique"
    )
    db[SOURCES_COLLECTION].create_index(
        [("environment_id", 1), ("source_id", 1), ("ordinal", 1)], name="env_source_ordinal"
    )


def _require_source_id(value: Any) -> str:
    source_id = str(value or "").strip()
    if not _SOURCE_ID.match(source_id):
        raise KehrnelError(
            code="INVALID_INPUT",
            status=400,
            message="source_id must be 1-80 characters of letters, digits, '.', '_' or '-'",
            details={"source_id": value},
        )
    return source_id


# ── reference graph ─────────────────────────────────────────────────────────


def _walk_reference_values(node: Any):
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "reference" and isinstance(value, str):
                yield value
            else:
                yield from _walk_reference_values(value)
    elif isinstance(node, list):
        for item in node:
            yield from _walk_reference_values(item)


def _resource_key(resource: dict[str, Any]) -> str:
    return f"{resource.get('resourceType')}/{resource.get('id')}"


def _patient_of(resource: dict[str, Any], patient_ids: set[str]) -> str | None:
    if resource.get("resourceType") == "Patient":
        return str(resource.get("id"))
    for ref in _walk_reference_values(resource):
        if ref.startswith("urn:uuid:"):
            candidate = ref[len("urn:uuid:"):]
            if candidate in patient_ids:
                return candidate
            continue
        match = _RELATIVE_REF.match(ref)
        if match and match.group(1) == "Patient" and match.group(2) in patient_ids:
            return match.group(2)
    return None


def summarize_source(resources: list[dict[str, Any]]) -> dict[str, Any]:
    """Counts and patient-graph shape of a source set (no clinical values)."""
    patient_ids = {str(r.get("id")) for r in resources if r.get("resourceType") == "Patient"}
    per_patient: Counter[str] = Counter()
    shared = 0
    for resource in resources:
        owner = _patient_of(resource, patient_ids)
        if owner is None:
            shared += 1
        else:
            per_patient[owner] += 1
    return {
        "total": len(resources),
        "by_resource_type": dict(sorted(Counter(r.get("resourceType") for r in resources).items())),
        "patients": len(patient_ids),
        "shared_resources": shared,
        "resources_per_patient": (
            round(sum(per_patient.values()) / len(patient_ids), 2) if patient_ids else 0
        ),
    }


# ── cloning ────────────────────────────────────────────────────────────────


def _new_id(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _rewrite_references(node: Any, id_map: dict[str, str]) -> Any:
    """Rewrite ``Type/old`` and ``urn:uuid:old`` references using ``id_map``."""
    if isinstance(node, dict):
        out: dict[str, Any] = {}
        for key, value in node.items():
            if key == "reference" and isinstance(value, str):
                if value.startswith("urn:uuid:"):
                    target = id_map.get(value[len("urn:uuid:"):])
                    out[key] = target or value
                else:
                    out[key] = id_map.get(value, value)
            else:
                out[key] = _rewrite_references(value, id_map)
        return out
    if isinstance(node, list):
        return [_rewrite_references(item, id_map) for item in node]
    return node


def _shift_dates(node: Any, offset: timedelta, parent_key: str | None = None) -> Any:
    if isinstance(node, dict):
        return {key: _shift_dates(value, offset, key) for key, value in node.items()}
    if isinstance(node, list):
        return [_shift_dates(item, offset, parent_key) for item in node]
    if isinstance(node, str) and parent_key not in _NO_SHIFT_KEYS:
        match = _FULL_DATE.match(node)
        if match:
            try:
                original = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
            except ValueError:
                return node
            shifted = (original + offset).isoformat()
            return shifted + (match.group(4) or "")
    return node


def _latest_date(node: Any) -> date | None:
    latest: date | None = None
    stack = [node]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
        elif isinstance(item, str):
            match = _FULL_DATE.match(item)
            if match:
                try:
                    value = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
                except ValueError:
                    continue
                latest = value if latest is None or value > latest else latest
    return latest


def _faker(seed: int):
    try:
        from faker import Faker
    except ImportError:  # pragma: no cover - fhir-gen installs Faker
        return None
    fake = Faker("en_US")
    fake.seed_instance(seed)
    return fake


def _reidentify_patient(patient: dict[str, Any], rng: random.Random, fake: Any) -> None:
    gender = patient.get("gender")
    if gender not in {"male", "female"}:
        gender = rng.choice(["male", "female"])
        patient["gender"] = gender
    if fake is not None:
        given = fake.first_name_male() if gender == "male" else fake.first_name_female()
        family = fake.last_name()
        line, city, state, postal = fake.street_address(), fake.city(), fake.state_abbr(), fake.postcode()
        phone = fake.numerify("555-###-####")
    else:
        given = rng.choice(["Alex", "Sam", "Jordan", "Taylor", "Morgan"])
        family = rng.choice(["Rivera", "Chen", "Patel", "Novak", "Okafor"])
        line, city, state, postal = f"{rng.randint(1, 999)} Main St", "Springfield", "IL", "62701"
        phone = f"555-{rng.randint(100, 999)}-{rng.randint(1000, 9999)}"
    patient["name"] = [{"use": "official", "family": family, "given": [given]}]
    patient["identifier"] = [{
        "system": "urn:oid:2.16.840.1.113883.19.5.99999.1",
        "value": f"SYN-{rng.randint(10_000_000, 99_999_999)}",
    }]
    patient["telecom"] = [{"system": "phone", "value": phone, "use": "home"}]
    patient["address"] = [{"use": "home", "line": [line], "city": city, "state": state, "postalCode": postal}]
    for key in ("photo", "contact", "link"):
        patient.pop(key, None)
    patient.pop("text", None)


def _stamp_meta(resource: dict[str, Any]) -> None:
    meta = dict(resource.get("meta") or {})
    for key in ("versionId", "lastUpdated", "source"):
        meta.pop(key, None)
    tags = [t for t in meta.get("tag") or [] if t.get("system") != SYNTHETIC_TAG["system"]]
    meta["tag"] = [*tags, dict(SYNTHETIC_TAG)]
    resource["meta"] = meta
    resource.pop("text", None)


def generate_from_source(
    resources: list[dict[str, Any]],
    patient_count: int,
    *,
    seed: int | None = None,
    today: date | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Clone source patient graphs into ``patient_count`` synthetic patients.

    Deterministic for a given ``seed``. Returns ``(resources, evidence)``.
    """
    if not isinstance(patient_count, int) or isinstance(patient_count, bool) or not 1 <= patient_count <= MAX_PATIENT_COUNT:
        raise KehrnelError(
            code="INVALID_INPUT",
            status=400,
            message=f"patient_count must be an integer between 1 and {MAX_PATIENT_COUNT}",
            details={"patient_count": patient_count},
        )
    patient_ids = [str(r.get("id")) for r in resources if r.get("resourceType") == "Patient"]
    if not patient_ids:
        raise KehrnelError(
            code="FHIR_SOURCE_HAS_NO_PATIENTS",
            status=400,
            message="The source set contains no Patient resource to use as a template",
        )
    patient_set = set(patient_ids)
    groups: dict[str, list[dict[str, Any]]] = {pid: [] for pid in patient_ids}
    shared: list[dict[str, Any]] = []
    for resource in resources:
        owner = _patient_of(resource, patient_set)
        (groups[owner] if owner is not None else shared).append(resource)

    per_patient_sizes = [len(groups[pid]) for pid in patient_ids]
    projected = len(shared) + max(per_patient_sizes) * patient_count
    if projected > MAX_GENERATED_RESOURCES:
        raise KehrnelError(
            code="FHIR_SOURCE_GENERATION_TOO_LARGE",
            status=400,
            message=(
                f"Generating {patient_count} patients from this source could produce up to "
                f"{projected} resources (limit {MAX_GENERATED_RESOURCES})"
            ),
            details={"projected_resources": projected, "limit": MAX_GENERATED_RESOURCES},
        )

    rng = random.Random(seed)
    fake = _faker(rng.randint(0, 2**31 - 1))
    today = today or datetime.now(UTC).date()

    shared_map: dict[str, str] = {}
    out: list[dict[str, Any]] = []
    for resource in shared:
        new = _new_id(rng)
        shared_map[_resource_key(resource)] = f"{resource.get('resourceType')}/{new}"
        shared_map[str(resource.get("id"))] = f"{resource.get('resourceType')}/{new}"
    for resource in shared:
        clone = _rewrite_references(copy.deepcopy(resource), shared_map)
        clone["id"] = shared_map[_resource_key(resource)].split("/", 1)[1]
        _stamp_meta(clone)
        out.append(clone)

    order = list(patient_ids)
    rng.shuffle(order)
    template_use: Counter[str] = Counter()
    for index in range(patient_count):
        template_id = order[index % len(order)]
        template_use[template_id] += 1
        group = groups[template_id]
        id_map = dict(shared_map)
        for resource in group:
            new = _new_id(rng)
            id_map[_resource_key(resource)] = f"{resource.get('resourceType')}/{new}"
            id_map[str(resource.get("id"))] = f"{resource.get('resourceType')}/{new}"
        latest = _latest_date(group)
        max_forward = (today - latest).days if latest else MAX_DATE_SHIFT_DAYS
        offset_days = rng.randint(-MAX_DATE_SHIFT_DAYS, max(-MAX_DATE_SHIFT_DAYS, min(MAX_DATE_SHIFT_DAYS, max_forward)))
        offset = timedelta(days=offset_days)
        for resource in group:
            clone = _rewrite_references(copy.deepcopy(resource), id_map)
            clone = _shift_dates(clone, offset)
            clone["id"] = id_map[_resource_key(resource)].split("/", 1)[1]
            if clone.get("resourceType") == "Patient":
                _reidentify_patient(clone, rng, fake)
            _stamp_meta(clone)
            out.append(clone)

    evidence = {
        "mode": "from_source",
        "patients_generated": patient_count,
        "source_patients": len(patient_ids),
        "shared_resources_cloned": len(shared),
        "template_usage": dict(sorted(template_use.items())),
        "max_date_shift_days": MAX_DATE_SHIFT_DAYS,
        "deidentification": [
            "new logical ids for every resource",
            "Patient name, identifier, telecom and address replaced",
            "Patient photo, contact, link and all narratives removed",
            "all full dates shifted by one per-patient offset, never past today",
        ],
    }
    return out, evidence


# ── staging operations ─────────────────────────────────────────────────────


def _source_set_view(record: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in record.items() if key != "_id"}


async def fhir_synthetic_source_stage(ctx: StrategyContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Stage (replace) a bounded source set in the tenant FHIR database."""
    payload = dict(payload or {})
    source_id = _require_source_id(payload.pop("source_id", None))
    label = str(payload.pop("label", "") or source_id)[:200]
    kind = str(payload.pop("kind", "import") or "import").lower()
    if kind not in {"datalab", "import"}:
        raise KehrnelError(code="INVALID_INPUT", status=400, message="kind must be 'datalab' or 'import'")
    description = str(payload.pop("description", "") or "")[:1000]
    raw, input_format, findings = parse_import_payload(payload)
    errors = [f for f in findings if f.get("severity") == "error"]
    resources = [r for r in raw if isinstance(r, dict) and r.get("resourceType") and r.get("id")]
    if errors or len(resources) != len(raw):
        raise KehrnelError(
            code="FHIR_SOURCE_INVALID",
            status=400,
            message="Every source item must be a FHIR resource with resourceType and id",
            details={"findings": errors[:25], "items": len(raw), "valid": len(resources)},
        )
    if not resources:
        raise KehrnelError(code="FHIR_SOURCE_EMPTY", status=400, message="The source set is empty")
    if len(resources) > MAX_SOURCE_RESOURCES:
        raise KehrnelError(
            code="FHIR_SOURCE_TOO_LARGE",
            status=413,
            message=f"A source set may contain at most {MAX_SOURCE_RESOURCES} resources",
            details={"resources": len(resources)},
        )
    summary = summarize_source(resources)
    digest = hashlib.sha256(json.dumps(resources, sort_keys=True, default=str).encode()).hexdigest()
    cfg = bridge.resolve_strategy_config(ctx)
    record = {
        "environment_id": ctx.environment_id,
        "source_id": source_id,
        "label": label,
        "kind": kind,
        "description": description,
        "input_format": input_format,
        "fhir_release": str(cfg.get("schema_version") or "R5").upper(),
        "summary": summary,
        "sha256": digest,
        "staged_at": _now(),
    }

    def _write() -> None:
        db = _database(ctx)
        _ensure_indexes(db)
        db[SOURCES_COLLECTION].delete_many({"environment_id": ctx.environment_id, "source_id": source_id})
        db[SOURCES_COLLECTION].insert_many([
            {
                "environment_id": ctx.environment_id,
                "source_id": source_id,
                "ordinal": ordinal,
                "resource_type": resource["resourceType"],
                "resource": resource,
            }
            for ordinal, resource in enumerate(resources)
        ])
        db[SOURCE_SETS_COLLECTION].replace_one(
            {"environment_id": ctx.environment_id, "source_id": source_id}, record, upsert=True
        )

    await asyncio.to_thread(_write)
    return {"ok": True, "source_set": _source_set_view(record)}


async def fhir_synthetic_source_list(ctx: StrategyContext, payload: dict[str, Any]) -> dict[str, Any]:
    kind = (payload or {}).get("kind")

    def _read() -> list[dict[str, Any]]:
        query: dict[str, Any] = {"environment_id": ctx.environment_id}
        if kind:
            query["kind"] = str(kind)
        return [
            _source_set_view(item)
            for item in _database(ctx)[SOURCE_SETS_COLLECTION].find(query).sort("staged_at", -1).limit(100)
        ]

    items = await asyncio.to_thread(_read)
    return {"ok": True, "items": items, "limits": {
        "max_source_resources": MAX_SOURCE_RESOURCES,
        "max_patient_count": MAX_PATIENT_COUNT,
        "max_generated_resources": MAX_GENERATED_RESOURCES,
    }}


async def fhir_synthetic_source_delete(ctx: StrategyContext, payload: dict[str, Any]) -> dict[str, Any]:
    source_id = _require_source_id((payload or {}).get("source_id"))

    def _delete() -> int:
        db = _database(ctx)
        db[SOURCES_COLLECTION].delete_many({"environment_id": ctx.environment_id, "source_id": source_id})
        return db[SOURCE_SETS_COLLECTION].delete_one(
            {"environment_id": ctx.environment_id, "source_id": source_id}
        ).deleted_count

    deleted = await asyncio.to_thread(_delete)
    if not deleted:
        raise KehrnelError(code="FHIR_SOURCE_NOT_FOUND", status=404, message=f"Unknown source set {source_id!r}")
    return {"ok": True, "deleted": source_id}


async def load_source_resources(ctx: StrategyContext, source_id: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    source_id = _require_source_id(source_id)

    def _read() -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        db = _database(ctx)
        record = db[SOURCE_SETS_COLLECTION].find_one({"environment_id": ctx.environment_id, "source_id": source_id})
        docs = list(
            db[SOURCES_COLLECTION]
            .find({"environment_id": ctx.environment_id, "source_id": source_id}, {"resource": 1})
            .sort("ordinal", 1)
            .limit(MAX_SOURCE_RESOURCES)
        )
        return record, [doc["resource"] for doc in docs]

    record, resources = await asyncio.to_thread(_read)
    if not record:
        raise KehrnelError(
            code="FHIR_SOURCE_NOT_FOUND",
            status=404,
            message=f"Source set {source_id!r} is not staged in this environment",
        )
    return resources, _source_set_view(record)
