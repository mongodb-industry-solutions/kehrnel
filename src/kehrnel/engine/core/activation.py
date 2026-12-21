"""EnvironmentActivation scaffold."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class EnvironmentActivation:
    """
    Represents a strategy activation for an environment (no tenancy at this layer).
    """
    env_id: str
    domain: str
    strategy_id: str
    version: str
    manifest_digest: str | None = None
    config: Dict[str, Any] = field(default_factory=dict)
    bindings_meta: Dict[str, Any] = field(default_factory=dict)
    activation_id: str | None = None
    activated_at: str | None = None
    updated_at: str | None = None
    config_hash: str | None = None
    bindings_hash: str | None = None
    bindings: Optional[Dict[str, Any]] = None
    bindings_ref: Optional[str] = None
    replaced: bool = False
    previous_activation_id: Optional[str] = None
    bundle_refs: Dict[str, str] = field(default_factory=dict)
    store_profiles: Dict[str, Any] = field(default_factory=dict)
    already_active: bool = False
    replaced_from: Optional[Dict[str, Any]] = None
    # Data stores of this activation (see engine/core/data_stores.py). Empty for
    # strategies without MongoDB storage.
    data_stores: List[Dict[str, Any]] = field(default_factory=list)
    # Factory database for configuration authoring; None until the
    # configuration-release runtime creates one.
    factory_database: Optional[str] = None
    condition_acceptances: list[Dict[str, Any]] = field(default_factory=list)
    seed: Optional[Dict[str, Any]] = None

    def snapshot(self) -> Dict[str, Any]:
        return {
            "env_id": self.env_id,
            "domain": self.domain,
            "strategy_id": self.strategy_id,
            "version": self.version,
            "manifest_digest": self.manifest_digest,
            "config": self.config,
            "bindings_meta": self.bindings_meta,
            "activation_id": self.activation_id,
            "activated_at": self.activated_at,
            "updated_at": self.updated_at,
            "config_hash": self.config_hash,
            "bindings_hash": self.bindings_hash,
            "bindings": self.bindings,
            "bindings_ref": self.bindings_ref,
            "replaced": self.replaced,
            "previous_activation_id": self.previous_activation_id,
            "bundle_refs": self.bundle_refs,
            "store_profiles": self.store_profiles,
            "already_active": self.already_active,
            "replaced_from": self.replaced_from,
            "data_stores": [dict(store) for store in self.data_stores or []],
            "factory_database": self.factory_database,
            "condition_acceptances": self.condition_acceptances,
            "seed": self.seed,
        }


# ---------------------------------------------------------------------------
# Activation slots: several activations of one domain per environment.
#
# A slot key is the domain ("fhir") for the default activation, or
# "<domain>:<variant>" (e.g. "fhir:r4-us-core") for additional ones. The registry
# stores activations by slot key, so every existing single-activation
# environment keeps working unchanged.
# ---------------------------------------------------------------------------
import re as _re

VARIANT_PATTERN = _re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")


def activation_slot(domain: str, variant: str | None = None) -> str:
    base = str(domain or "").strip().lower()
    name = str(variant or "").strip().lower()
    if not name or name == "default":
        return base
    if not VARIANT_PATTERN.match(name):
        raise ValueError(
            f"Invalid activation variant {variant!r}: use 1-40 lowercase letters, digits or '-'"
        )
    return f"{base}:{name}"


def parse_slot(slot: str) -> tuple[str, str | None]:
    """Split a slot key into (domain, variant); variant is None for the default slot."""
    text = str(slot or "").strip().lower()
    domain, _, variant = text.partition(":")
    return domain, (variant or None)
