"""Per-request strategy selection carried to the runtime without threading it
through every call site.

The HTTP layer (``kehrnel.api.core.request_context``) binds the activation slot
and the data store named by the request headers. ``StrategyRuntime.dispatch``
reads them when the operation payload does not name them itself. Background
jobs run outside the request task, so job submission copies the data store into
the payload explicitly.
"""
from __future__ import annotations

import contextvars
from dataclasses import dataclass

from .activation import activation_slot, parse_slot


@dataclass(frozen=True)
class RequestScope:
    """Selection named by the request.

    ``slot`` is a full activation slot (``fhir`` or ``fhir:r4``) from
    ``x-kehrnel-strategy``. ``variant`` is the legacy ``x-kehrnel-variant``
    value, which names a variant without its domain. ``data_store`` is the id
    from ``x-kehrnel-data-store``.
    """

    slot: str | None = None
    variant: str | None = None
    data_store: str | None = None

    def slot_for(self, domain: str) -> str:
        """Activation slot to use for ``domain``.

        An explicit strategy slot wins when it belongs to ``domain``. A slot for
        another domain does not apply here, so the domain's default slot is
        used. The legacy variant applies to whichever domain the call targets.
        """
        base = str(domain or "").strip().lower()
        if self.slot:
            slot_domain, _ = parse_slot(self.slot)
            if slot_domain == base:
                return self.slot
            return base
        if self.variant:
            return activation_slot(base, self.variant)
        return base

    def data_store_for(self, slot: str) -> str | None:
        """Data store named for the activation in ``slot``.

        With ``x-kehrnel-strategy``, the data store belongs to that slot only:
        a FHIR request that also reads SNOMED CT uses SNOMED CT's default
        store. Without it, the data store applies to whichever activation the
        call reaches.
        """
        if self.slot and str(slot or "").strip().lower() != self.slot:
            return None
        return self.data_store


_SCOPE: contextvars.ContextVar[RequestScope] = contextvars.ContextVar("kehrnel_request_scope", default=RequestScope())


def bind(scope: RequestScope) -> contextvars.Token:
    return _SCOPE.set(scope)


def reset(token: contextvars.Token) -> None:
    _SCOPE.reset(token)


def current() -> RequestScope:
    return _SCOPE.get()
