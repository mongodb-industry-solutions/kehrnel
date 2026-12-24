"""Suite discovery: built-in conformance suites and strategy-pack operation packs.

Built-in suites live in ``kehrnel/acceptance/suites/<suite id>/<version>/suite.json``
(installed with the wheel). A strategy pack contributes operation packs from
``<pack_root>/acceptance/*.json``. A suite applies to an activation when the
activation's manifest declares at least one of the suite's ``contract_ids``.
"""
from __future__ import annotations

import json
from importlib import resources
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from ..errors import KehrnelError
from ..manifest import StrategyManifest
from .models import Suite

BUILTIN_PACKAGE = "kehrnel.acceptance.suites"


def _load_suite_file(path: Path) -> Suite:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message=f"Acceptance suite {path.name} is not readable: {exc}")
    try:
        suite = Suite.model_validate(payload)
    except Exception as exc:  # pydantic ValidationError
        raise KehrnelError(code="ACCEPTANCE_SUITE_INVALID", status=500, message=f"Acceptance suite {path.name} is invalid: {exc}")
    suite.source = str(path)
    return suite


def _builtin_suite_files() -> Iterable[Path]:
    try:
        root = resources.files(BUILTIN_PACKAGE)
    except (ModuleNotFoundError, TypeError):
        return []
    base = Path(str(root))
    if not base.is_dir():
        return []
    return sorted(base.glob("*/*/suite.json"))


def _pack_suite_files(manifest: StrategyManifest) -> Iterable[Path]:
    root = getattr(manifest, "pack_root", None)
    if not root:
        return []
    folder = Path(root) / "acceptance"
    if not folder.is_dir():
        return []
    return sorted(folder.glob("*.json"))


class SuiteRegistry:
    """Loads suites lazily and resolves which apply to a manifest."""

    def __init__(self, extra_roots: Optional[List[Path]] = None):
        self._extra_roots = [Path(p) for p in (extra_roots or [])]
        self._builtin: Optional[Dict[str, Suite]] = None

    def _load_builtin(self) -> Dict[str, Suite]:
        if self._builtin is None:
            suites: Dict[str, Suite] = {}
            files = list(_builtin_suite_files())
            for root in self._extra_roots:
                files.extend(sorted(Path(root).glob("*/*/suite.json")))
            for path in files:
                suite = _load_suite_file(path)
                suites[f"{suite.id}@{suite.version}"] = suite
            self._builtin = suites
        return self._builtin

    def reload(self) -> None:
        self._builtin = None

    def all_builtin(self) -> List[Suite]:
        return list(self._load_builtin().values())

    def for_manifest(self, manifest: StrategyManifest | None) -> List[Suite]:
        """Suites whose contracts the manifest declares, built-in first, then the pack's own."""
        if manifest is None:
            return []
        declared = {contract.id for contract in (manifest.interaction_contracts or [])}
        applicable: List[Suite] = []
        for suite in self.all_builtin():
            if declared.intersection(suite.contract_ids):
                applicable.append(suite)
        for path in _pack_suite_files(manifest):
            suite = _load_suite_file(path)
            if declared.intersection(suite.contract_ids):
                applicable.append(suite)
        return applicable

    def get(self, manifest: StrategyManifest | None, suite_id: str, version: Optional[str] = None) -> Suite:
        matches = [s for s in self.for_manifest(manifest) if s.id == suite_id and (version is None or s.version == version)]
        if not matches:
            raise KehrnelError(
                code="ACCEPTANCE_SUITE_NOT_FOUND",
                status=404,
                message=f"No acceptance suite {suite_id!r}{f' version {version}' if version else ''} applies to this strategy.",
                details={"suite_id": suite_id, "version": version},
            )
        # Newest version wins when unspecified.
        return sorted(matches, key=lambda s: _version_key(s.version))[-1]


def _version_key(version: str) -> tuple:
    parts: List[Any] = []
    for piece in str(version).split("."):
        parts.append((0, int(piece)) if piece.isdigit() else (1, piece))
    return tuple(parts)
