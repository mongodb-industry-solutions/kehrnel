"""Canonical JSON contracts from the pinned, unmodified openEHR specification.

Validation errors describe paths and constraints, never submitted clinical values.
The specification is local: validating a request cannot fetch remote references.
"""

from functools import lru_cache
from copy import deepcopy
from itertools import islice
from pathlib import Path
import re
import math

from fastapi import HTTPException
from jsonschema import Draft4Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT4
import yaml

SPECIFICATION_URI = "urn:kehrnel:openehr:ehr-rest"


@lru_cache(maxsize=1)
def specification():
    path = Path(__file__).with_name("specification") / "ehr.openapi.yaml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@lru_cache(maxsize=128)
def schema_validator(name):
    document = validation_specification()
    resource = Resource.from_contents(document, default_specification=DRAFT4)
    registry = Registry().with_resource(SPECIFICATION_URI, resource)
    return Draft4Validator(
        {"$ref": SPECIFICATION_URI + "#/components/schemas/" + name},
        registry=registry,
    )


@lru_cache(maxsize=1)
def validation_specification():
    """Correct a pinned REST schema omission without changing the source file.

    UDataValue declares DV_TIME in its discriminator and defines UMDvTime, but
    omits that reference from oneOf. RM DV_TIME is a concrete DATA_VALUE.
    Keep this correction local to validation; all other constraints are retained.
    """
    document = deepcopy(specification())
    data_value = document["components"]["schemas"]["UDataValue"]
    reference = {"$ref": "#/components/schemas/UMDvTime"}
    if reference not in data_value["oneOf"]:
        data_value["oneOf"].append(reference)
    return document


def validate_rm(value, name, *, status_code=422):
    from kehrnel.engine.domains.openehr.temporal import has_storage_marker

    if has_storage_marker(value):
        raise HTTPException(
            status_code, "Internal storage metadata is not a canonical RM attribute"
        )
    validate_values(value, status_code=status_code)
    errors = list(islice(schema_validator(name).iter_errors(value), 20))
    if errors:
        raise HTTPException(
            status_code,
            {
                "code": "OPENEHR_RM_VALIDATION_FAILED",
                "message": "Resource does not satisfy the openEHR JSON contract",
                "issues": [
                    {
                        "path": "/"
                        + "/".join(
                            str(p).replace("~", "~0").replace("/", "~1")
                            for p in e.absolute_path
                        ),
                        "constraint": e.validator,
                        "expected": (
                            e.validator_value if e.validator == "required" else None
                        ),
                    }
                    for e in errors
                ],
            },
        )


def _path_key(path):
    return re.sub(r"\{[^}]+\}", "{}", path)


@lru_cache(maxsize=256)
def operation_contract(method, relative_path):
    for path, methods in specification()["paths"].items():
        if _path_key(path) == _path_key(relative_path):
            return methods.get(method.lower())
    return None


def request_schema(method, relative_path):
    operation = operation_contract(method, relative_path)
    if not operation:
        return None
    body = operation.get("requestBody", {})
    schema = body.get("content", {}).get("application/json", {}).get("schema", {})
    reference = schema.get("$ref")
    return reference.rsplit("/", 1)[-1] if reference else None


def validate_values(value, *, status_code=422, path="", attribute=None):
    from kehrnel.engine.domains.openehr.temporal import (
        INSTANT_ATTRIBUTES,
        valid_temporal_value,
    )

    if isinstance(value, float) and not math.isfinite(value):
        raise HTTPException(status_code, {"code": "INVALID_JSON_NUMBER", "path": path})
    if isinstance(value, dict):
        kind = value.get("_type") or (
            "DV_DATE_TIME" if attribute in INSTANT_ATTRIBUTES else None
        )
        if (
            isinstance(kind, str)
            and kind
            in {
                "DV_DATE",
                "DV_DATE_TIME",
                "DV_TIME",
                "DV_DURATION",
            }
            and not valid_temporal_value(kind, value.get("value"))
        ):
            raise HTTPException(
                status_code, {"code": "INVALID_TEMPORAL_VALUE", "path": path + "/value"}
            )
        for key, item in value.items():
            validate_values(
                item, status_code=status_code, path=path + "/" + key, attribute=key
            )
    elif isinstance(value, list):
        for i, item in enumerate(value):
            validate_values(
                item, status_code=status_code, path=f"{path}/{i}", attribute=attribute
            )
