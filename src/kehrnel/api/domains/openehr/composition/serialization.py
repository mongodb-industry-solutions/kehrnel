"""Composition representation negotiation before canonical write operations."""

from __future__ import annotations

from functools import lru_cache
import json
from hashlib import sha256

from fastapi import HTTPException
from pydantic import ValidationError

from kehrnel.api.domains.openehr.composition.models import CompositionCreate
from kehrnel.api.domains.openehr.template.models import TemplateFormat
from kehrnel.api.domains.openehr.template.service import (
    retrieve_template_by_id_and_format,
)
from kehrnel.engine.domains.openehr.simplified import (
    FLAT,
    STRUCTURED,
    SimplifiedCompositionCodec,
    SimplifiedFormatError,
)

MEDIA_TYPES = {"CANONICAL": "application/json", "STRUCTURED": STRUCTURED, "FLAT": FLAT}
INPUT_OPENAPI = {
    "requestBody": {
        "content": {
            STRUCTURED: {"schema": {"type": "object", "additionalProperties": True}},
            FLAT: {"schema": {"type": "object", "additionalProperties": True}},
        }
    }
}


def _format(value):
    result = value.upper() if isinstance(value, str) else ""
    if result not in MEDIA_TYPES:
        raise HTTPException(400, "format must be CANONICAL, STRUCTURED, or FLAT")
    return result


def input_format(content_type: str | None, requested: str | None = None) -> str:
    media = (content_type or "application/json").split(";", 1)[0].strip().lower()
    formats = {v: k for k, v in MEDIA_TYPES.items()}
    if media not in formats:
        raise HTTPException(415, "Unsupported composition Content-Type")
    chosen = _format(requested) if requested else formats[media]
    if media != "application/json" and chosen != formats[media]:
        raise HTTPException(400, "format conflicts with Content-Type")
    return chosen


def output_format(accept: str | None, requested: str | None = None) -> str:
    """Honor q=0 exclusions and prefer canonical JSON for an unqualified wildcard."""
    entries = []
    for index, entry in enumerate((accept or "*/*").split(",")):
        parts = [part.strip().lower() for part in entry.split(";")]
        quality = 1.0
        for parameter in parts[1:]:
            if parameter.startswith("q="):
                try:
                    quality = float(parameter[2:])
                except ValueError:
                    raise HTTPException(400, "Invalid Accept quality")
                if not 0 <= quality <= 1:
                    raise HTTPException(400, "Invalid Accept quality")
        entries.append((parts[0], quality, index))
    candidates = []
    for preference, (fmt, media) in enumerate(MEDIA_TYPES.items()):
        matches = [
            (
                2 if pattern == media else 1 if pattern == "application/*" else 0,
                q,
                -order,
            )
            for pattern, q, order in entries
            if pattern in {media, "application/*", "*/*"}
        ]
        if matches:
            specificity, quality, order = max(matches)
            if quality > 0:
                candidates.append((quality, specificity, order, -preference, fmt))
    if requested:
        fmt = _format(requested)
        if any(item[-1] == fmt for item in candidates):
            return fmt
        raise HTTPException(406, "Requested format is excluded by Accept")
    if not candidates:
        raise HTTPException(406, "No supported composition representation in Accept")
    return max(candidates)[-1]


@lru_cache(maxsize=8)
def _codec(xml: str) -> SimplifiedCompositionCodec:
    # Cache by exact content, not template ID: replacing an OPT cannot reuse
    # another revision's aliases, constraints, or terminology.
    return SimplifiedCompositionCodec.from_opt(xml)


async def load_codec(db, template_id: str) -> SimplifiedCompositionCodec:
    result = await retrieve_template_by_id_and_format(
        db=db,
        template_format=TemplateFormat.ADL_1_4,
        template_id=template_id,
    )
    template = result["template"]
    try:
        codec = _codec(template.content)
    except ValueError as exc:
        raise HTTPException(
            422, {"code": "OPENEHR_TEMPLATE_INVALID", "message": str(exc)}
        ) from exc
    if codec.template.template_id != template_id:
        raise HTTPException(
            409, "Stored OPT identifier does not match the requested template"
        )
    return codec


async def canonicalize(
    payload, *, db, format="CANONICAL", template_id=None, default_time=None
):
    format = _format(format)
    metadata = None
    codec = None
    if format != "CANONICAL":
        if not template_id and isinstance(payload, dict):
            template_id = payload.get("ctx/template_id")
            if not template_id and isinstance(payload.get("ctx"), dict):
                template_id = payload["ctx"].get("template_id")
        if not isinstance(template_id, str) or not template_id.strip():
            raise HTTPException(
                422,
                {
                    "code": "OPENEHR_TEMPLATE_ID_REQUIRED",
                    "message": "templateId is required for Simplified Formats",
                },
            )
        try:
            codec = await load_codec(db, template_id)
        except HTTPException as exc:
            if exc.status_code == 404:
                raise HTTPException(
                    422, "The composition template is not registered"
                ) from exc
            raise
        metadata = {}
        try:
            payload = codec.decode(
                payload,
                format=format,
                default_time=default_time,
                metadata=metadata,
                validate=False,
            )
        except SimplifiedFormatError as exc:
            raise HTTPException(422, exc.as_dict()) from exc
    # The root type is unambiguous in the COMPOSITION endpoint. The published
    # JSON contract permits omitting it; nested polymorphic types remain required.
    if isinstance(payload, dict) and "_type" not in payload:
        payload = {"_type": "COMPOSITION", **payload}
    try:
        model = CompositionCreate.model_validate(payload)
    except ValidationError as exc:
        raise HTTPException(422, json.loads(exc.json(include_url=False))) from exc
    if template_id and model.template_id != template_id:
        raise HTTPException(422, "templateId conflicts with the composition template")
    await validate_composition_model(model, db, codec=codec)
    model._source_metadata = metadata
    return model


async def validate_composition_model(model, db, *, codec=None):
    """Apply the same RM and registered OPT checks to every composition write."""
    from ..validation import validate_rm

    try:
        digest = sha256(
            json.dumps(model.content, sort_keys=True, allow_nan=False).encode()
        ).digest()
    except (TypeError, ValueError):
        digest = None
    receipt = model._validation_receipt
    if (
        digest is not None
        and receipt is not None
        and receipt[0] is db
        and receipt[1] == digest
    ):
        return
    validate_rm(model.content, "Composition")
    try:
        codec = codec or await load_codec(db, model.template_id)
        codec.validate(model.content)
        model._validation_receipt = (db, digest)
    except HTTPException as exc:
        if exc.status_code == 404:
            raise HTTPException(
                422, "The composition template is not registered"
            ) from exc
        raise
    except SimplifiedFormatError as exc:
        raise HTTPException(422, exc.as_dict()) from exc


async def prepare_representation(db, canonical, format, metadata=None, *, validate=True):
    """Resolve the OPT; preflight writes, but serialize stored reads only once."""
    if format == "CANONICAL":
        return None
    template_id = (
        canonical.get("archetype_details", {}).get("template_id", {}).get("value")
    )
    if not template_id:
        raise HTTPException(422, "Canonical composition has no template ID")
    codec = await load_codec(db, template_id)
    if (
        metadata
        and metadata.get("template_source_digest")
        and metadata["template_source_digest"] != codec.template.source_digest
    ):
        raise HTTPException(
            409,
            "The registered OPT differs from the one used to normalize this version",
        )
    if validate:
        render_representation(codec, canonical, format, metadata)
    return codec


def render_representation(codec, canonical, format, metadata=None, *, validate=True):
    if codec is None:
        return canonical
    try:
        return codec.encode(canonical, format=format, metadata=metadata, validate=validate)
    except SimplifiedFormatError as exc:
        raise HTTPException(422, exc.as_dict()) from exc


async def normalize_ingest_envelope(document, *, db):
    """Normalize the legacy ingest envelope before preview, file, or DB writes."""
    format = _format(document.get("format", "CANONICAL"))
    if format == "CANONICAL":
        return document
    if db is None:
        raise HTTPException(
            503, "Simplified Formats require the active environment's registered OPT"
        )
    model = await canonicalize(
        document.get("canonicalJSON"),
        db=db,
        format=format,
        template_id=document.get("templateId"),
    )
    normalized = dict(document)
    normalized.pop("format", None)
    normalized.pop("templateId", None)
    normalized["canonicalJSON"] = model.content
    normalized["source_metadata"] = model.source_metadata
    return normalized


def composition_responses(responses, success_status):
    """Advertise negotiated response bodies without changing canonical schemas."""
    from copy import deepcopy

    result = deepcopy(responses)
    content = result.setdefault(success_status, {}).setdefault("content", {})
    for media in (STRUCTURED, FLAT):
        content[media] = {"schema": {"type": "object", "additionalProperties": True}}
    result.setdefault(406, {"description": "No acceptable composition representation"})
    result.setdefault(
        409, {"description": "OPT revision conflict or composition version conflict"}
    )
    result.setdefault(415, {"description": "Unsupported composition Content-Type"})
    return result
