"""Minimal environment record for Kehrnel-owned runtime state."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

# Terminology strategies an environment of another domain may still activate
# (e.g. SNOMED CT behind a FHIR environment's terminology operations).
DEFAULT_SUPPORTING_DOMAINS = ("snomedct",)


@dataclass
class EnvironmentRecord:
    env_id: str
    name: Optional[str] = None
    description: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    bindings_ref: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    # Domain-scoped environment: every activation must belong to `domain`
    # (any number of strategies / variants), or to a supporting domain.
    domain: Optional[str] = None
    supporting_domains: List[str] = field(default_factory=list)
    # Domain workspaces of the environment: when set, activations are allowed
    # only in these domains (one workspace per domain, many strategies each).
    domains: List[str] = field(default_factory=list)

    def allows_domain(self, domain: str | None) -> bool:
        base = str(domain or "").strip().lower().partition(":")[0]
        if self.domains:
            return base in {d.lower() for d in self.domains}
        if not self.domain:
            return True
        allowed = {self.domain.lower(), *(d.lower() for d in (self.supporting_domains or DEFAULT_SUPPORTING_DOMAINS))}
        return base in allowed

    def snapshot(self) -> Dict[str, Any]:
        return {
            "env_id": self.env_id,
            "name": self.name,
            "description": self.description,
            "metadata": self.metadata,
            "bindings_ref": self.bindings_ref,
            "domain": self.domain,
            "supporting_domains": list(self.supporting_domains or []),
            "domains": list(self.domains or []),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }
