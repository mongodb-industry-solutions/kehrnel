"""Composition flattener for the rps_dual persistence strategy."""
from copy import deepcopy

from copy import deepcopy

from .exceptions_g import UnknownCodeError

from kehrnel.engine.strategies.openehr.rps_dual.id_encoding import encode_id


from copy import deepcopy, copy
import asyncio
from pymongo.errors import DuplicateKeyError
import json
import logging
import re
from pathlib import Path
from datetime import timezone
from typing import Any, Dict, List, Tuple, Optional, Union

from dateutil import parser
from motor.motor_asyncio import AsyncIOMotorDatabase
from .exceptions_g import FlattenerError, UnknownCodeError
import hashlib


def derive_composition_id(canonical: Any, ehr_id: Optional[str] = None) -> str:
    """Deterministic composition id for payloads that carry none.

    Two ingests of the same composition for the same EHR yield the same id, so
    re-running a batch is idempotent; different compositions never collide on a
    shared sentinel such as ``comp-1``.
    """
    material = json.dumps({"ehr_id": ehr_id, "composition": canonical}, sort_keys=True, default=str)
    return "comp-" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]
from .encoding import PathCodec
from .identity import index_nodes, node_identity
import jsonschema
from bson import Binary, ObjectId
import uuid

# Constants from original ingestionOptimized.py
LOCATABLE = {
    "COMPOSITION", "SECTION", "ADMIN_ENTRY", "OBSERVATION", "EVALUATION",
    "INSTRUCTION", "ACTION", "CLUSTER", "ITEM_TREE", "ITEM_LIST", "ITEM_SINGLE",
    "ITEM_TABLE", "ELEMENT", "HISTORY", "EVENT", "POINT_EVENT", "INTERVAL_EVENT",
    "ACTIVITY", "ISM_TRANSITION", "INSTRUCTION_DETAILS", "CARE_ENTRY",
    "PARTY_PROXY", "EVENT_CONTEXT"
}

NON_ARCHETYPED_RM = {"HISTORY", "ISM_TRANSITION", "EVENT_CONTEXT"}
LOC_HINT = {"archetype_node_id", "archetype_details"}
SKIP_ATTRS = {}
_AT_ROOT = re.compile(r"^at([0-9]+)$", re.I)
_AT_DOTTED = re.compile(r"^at[0-9]+(?:\.[0-9]{1,4})+$", re.I)
_START_DOTTED = -10_000

logger = logging.getLogger(__name__)

class DictionaryConflictError(RuntimeError):
    """A concurrent dictionary registration won; regenerate before persistence."""


async def prepare_persistence(flattener, raw_doc):
    """Register codes before any document using those codes can be stored."""
    method = getattr(flattener, "transform_for_storage", None)
    if callable(method):
        return await method(raw_doc)
    # Adapter compatibility for stateless/literal transformers.
    result = flattener.transform_composition(raw_doc)
    flush = getattr(flattener, "flush_codes_to_db", None)
    if callable(flush):
        await flush()
    return result


class CompositionFlattener:
    """
    Encapsulates the logic for transforming and flattening OpenEHR compositions.
    """
    def __init__(
        self,
        db: AsyncIOMotorDatabase,
        config: dict,
        mappings_path: str,
        mappings_content: Optional[Union[str, Dict[str, Any]]] = None,
        field_map: Optional[Dict[str, Dict[str, str]]] = None,
        coding_opts: Optional[Dict[str, Any]] = None,
    ):
        self.db = db
        self.config = config
        self.role = config.get("role", "primary").lower()
        self.apply_shortcuts = config.get("apply_shortcuts", True)
        self.field_map = field_map or self._default_field_map()
        self.coding_opts = coding_opts or {}
        self.codes_document_id = (
            self.coding_opts.get("dictionary")
            or self.config.get("coding_dictionary")
            or "ar_code"
        )
        self.at_strategy = (self.coding_opts.get("atcodes") or {}).get("strategy", "negative_int")
        self.compact_prefix_convention = (self.coding_opts.get("atcodes") or {}).get("compact_prefix_convention", "legacy")
        self.ar_strategy = (self.coding_opts.get("arcodes") or {}).get("strategy", "sequential")
        pr = (self.coding_opts.get("arcodes") or {}).get("prefix_replace")
        if isinstance(pr, dict):
            self.ar_prefix_replace: list[dict] = [pr]
        elif isinstance(pr, list):
            self.ar_prefix_replace = [r for r in pr if isinstance(r, dict)]
        else:
            self.ar_prefix_replace = []
        self.store_original_at = (self.coding_opts.get("atcodes") or {}).get("store_original", False)
        self.use_codes_db = not (self.ar_strategy == "literal" and self.at_strategy == "literal")
        self._codes_dirty = False
        self._codes_snapshot = {}

        # 1. Composition Fields (Source / Intermediate)
        # UPDATED: Matches the key used in main.py ("composition_fields")
        c_fields = config.get("composition_fields", {})

        self.cf_nodes = c_fields.get("nodes", "cn")
        self.cf_data  = c_fields.get("data", "data")
        self.cf_path  = c_fields.get("path", "p")
        self.cf_pi    = c_fields.get("path_instance", "pi")
        self.cf_ap    = c_fields.get("archetype_path")
        self.cf_anc   = c_fields.get("ancestors", "anc")
        self.cf_ehr   = c_fields.get("ehr_id", "ehr_id")
        self.cf_tmpl  = c_fields.get("template_id", "tid")
        self.cf_ver   = c_fields.get("version", "v")
        self.cf_time_committed = c_fields.get("time_committed", "time_c")
        self.cf_cid   = c_fields.get("comp_id", "comp_id")

        # 2. Search Fields (Target)
        s_fields = config.get("search_fields", {})

        self.sf_nodes = s_fields.get("nodes", "sn")
        self.sf_data  = s_fields.get("data", "data")
        self.sf_path  = s_fields.get("path", "p")
        self.sf_pi = s_fields.get("path_instance", self.cf_pi)
        self.sf_kp = s_fields.get("keyPath") or s_fields.get("key_path") or "kp"
        self.sf_ap    = s_fields.get("archetype_path")
        self.sf_anc   = s_fields.get("ancestors", "anc")
        self.sf_ehr   = s_fields.get("ehr_id", "ehr_id")
        self.sf_cid   = s_fields.get("comp_id", "comp_id")
        self.sf_tmpl  = s_fields.get("template_id", "tid")
        self.sf_sort_time = s_fields.get("sort_time", "sort_time")
        self.sf_score = s_fields.get("score", "score")

        # Encapsulate state previously stored in globals
        self.code_book: Dict[str, Dict[str, int]] = {"ar_code": {}, "at": {}}
        self.seq: Dict[str, int] = {"ar_code": 0, "at": -1}
        self.active_rules: Dict[int, List[dict]] = {}
        self.raw_rules: Dict[str, Any] = {}
        self.shortcut_keys: Dict[str, str] = {}
        self.shortcut_vals: Dict[str, str] = {}
        self.simple_fields: Dict[str, List[dict]] = {}
        self.path_separator = (config.get("paths") or {}).get("separator", ":")
        collections_cfg = config.get("collections", {}) or {}
        self.search_encoding_profile = collections_cfg.get("search", {}).get("encodingProfile")
        self.composition_encoding_profile = collections_cfg.get("compositions", {}).get("encodingProfile")
        self.id_encoding = (config.get("ids") or {}) if isinstance(config.get("ids"), dict) else {}
        self.path_codec = PathCodec(separator=self.path_separator)
        self.template_fields: Dict[str, List[dict]] = {}
        self.template_provenance: Dict[str, Dict[str, str]] = {}
        self.compiled_template_rules: Dict[str, List[dict]] = {}
        self.catalog_mappings_spec: Optional[Dict[str, Any]] = None
        envelope_cfg = config.get("envelope_fields", {}) if isinstance(config, dict) else {}
        envelope_cfg = envelope_cfg if isinstance(envelope_cfg, dict) else {}
        self.base_envelope_fields = (
            envelope_cfg.get("base") if isinstance(envelope_cfg.get("base"), dict) else {}
        ) or {}
        self.search_envelope_fields = (
            envelope_cfg.get("search") if isinstance(envelope_cfg.get("search"), dict) else {}
        ) or {}

        # Load mappings synchronously from file or inline content
        self._load_mappings(mappings_path, mappings_content)
        self._refresh_codec()

    @classmethod
    async def create(
        cls,
        db: AsyncIOMotorDatabase,
        config: dict,
        mappings_path: str,
        mappings_content: Optional[Union[str, Dict[str, Any]]] = None,
        field_map: Optional[Dict[str, Dict[str, str]]] = None,
        coding_opts: Optional[Dict[str, Any]] = None,
    ):
        """Asynchronous factory to create and initialize an instance."""
        instance = cls(
            db,
            config,
            mappings_path,
            mappings_content,
            field_map=field_map,
            coding_opts=coding_opts,
        )
        if instance.use_codes_db:
            await instance._load_codes_from_db()
        if instance.apply_shortcuts:
            await instance._load_shortcuts_from_db()
        if instance.catalog_mappings_spec:
            await instance._load_mappings_from_catalog(instance.catalog_mappings_spec)
        instance._refresh_codec()
        return instance

    # --- Public API Method (Remains Synchronous) ---
    def transform_composition(self, raw_doc: dict) -> tuple[dict, Optional[dict]]:
        """
        Takes a raw composition document from the source collection and returns
        the flattened base document and the search document using dynamic keys.
        """
        comp = raw_doc.get("canonicalJSON")
        if not isinstance(comp, dict) or comp.get("_type") != "COMPOSITION":
            raise FlattenerError(
                "RPS Dual requires a canonical COMPOSITION. Convert FLAT or "
                "STRUCTURED input with its registered OPT before projection."
            )
        if not isinstance(comp.get("archetype_node_id"), str) or not comp["archetype_node_id"].strip():
            raise FlattenerError("Canonical COMPOSITION requires a nonempty archetype_node_id; validate the source before ingestion")
        root_aid = self._archetype_id(comp)
        template_name = self._template_id(comp) or root_aid
        template_id = template_name

        # STEP 1: Complete flattening regardless of mapping rules
        cn: List[dict] = []
        self._walk(comp, anc_codes=(), anc_pi=(), cn=cn, kp_chain=[], list_index=None)

        # Full occurrence identities must be unique before any projection/persistence.
        ancestors = self._projection_ancestor_index(cn)

        # STEP 2: Apply mapping rules only for search document generation.
        # Important: if no analytics/mappings exist for this template, do not produce a search document.
        collections_cfg = (self.config.get("collections") or {}) if isinstance(self.config, dict) else {}
        search_enabled = bool((collections_cfg.get("search") or {}).get("enabled", True))
        rules = self._compiled_rules_for_template(template_name)
        sn: List[dict] = []
        if search_enabled and rules:
            for node in cn:
                path_val = node.get(self.cf_path)
                dblock = node.get(self.cf_data, {})
                if not path_val:
                    continue
                parts = str(path_val).split(self.path_separator)
                if self.cf_pi.lower() == "li":
                    ancestors[str(path_val)] = node
                pc_set = {self.path_separator.join(parts[:i]) for i in range(1, len(parts) + 1)}

                for rule in rules:
                    if self._rule_matches(rule, pc_set, parts, dblock, ancestors=ancestors, node=node):
                        slim = self._apply_rule(rule, node, dblock)
                        if slim:
                            sn.append(slim)

        # STEP 3: Clean up ancestry markers (used only during processing)
        for node in cn:
            node.pop("_anc", None)

        # STEP 4: Build final documents
        commit_time = self._normalize_top_level_datetime(
            raw_doc.get("time_committed", raw_doc.get("time_created"))
        )
        base_doc = {
            self.cf_ehr: self._encode_id(raw_doc["ehr_id"], "ehr_id"),
            self.cf_cid: self._encode_id(raw_doc["_id"], "composition_id"),
            self.cf_ver: raw_doc.get("composition_version"),
        }
        if commit_time is not None:
            base_doc[self.cf_time_committed] = commit_time
        base_doc[self.cf_tmpl] = template_id
        base_doc[self.cf_nodes] = cn

        search_doc: Optional[dict] = None
        if search_enabled and sn:
            search_doc = {
                "_id": self._encode_id(raw_doc["_id"], "composition_id"),
                self.sf_ehr: self._encode_id(raw_doc["ehr_id"], "ehr_id"),
                self.sf_cid: self._encode_id(raw_doc["_id"], "composition_id"),
                self.sf_tmpl: template_id,
            }
            if commit_time is not None:
                search_doc[self.sf_sort_time] = commit_time
            search_doc[self.sf_nodes] = sn

        # STEP 5: Apply shortcuts if enabled
        if self.apply_shortcuts:
            base_doc = self._apply_sc_deep(base_doc)
            if search_doc is not None:
                search_doc = self._apply_sc_deep(search_doc)

        # STEP 6: Apply field renaming map for output
        base_doc = self._apply_field_map_to_doc(
            base_doc,
            root_map=self.field_map.get("compositions", {}),
            node_map=self.field_map.get("composition_nodes", {}),
        )
        if search_doc is not None:
            search_doc = self._apply_field_map_to_doc(
                search_doc,
                root_map=self.field_map.get("search", {}),
                node_map=self.field_map.get("search_nodes", {}),
            )

        source_envelope = raw_doc.get("_source_envelope") if isinstance(raw_doc, dict) else None
        if not isinstance(source_envelope, dict):
            source_envelope = raw_doc if isinstance(raw_doc, dict) else {}
        self._apply_envelope_fields(base_doc, source_envelope, self.base_envelope_fields)
        if search_doc is not None:
            self._apply_envelope_fields(search_doc, source_envelope, self.search_envelope_fields)

        # Keep vendor context and OPT provenance outside the clinical node
        # tree and outside shortcut/field rewriting. Search/AQL sees RM data.
        if raw_doc.get("source_metadata") is not None:
            if "source_metadata" in base_doc:
                raise FlattenerError("Configured storage fields conflict with source_metadata")
            base_doc["source_metadata"] = deepcopy(raw_doc["source_metadata"])
        return base_doc, search_doc

    def project_search_from_flattened(self, base_doc: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Use the same typed projection engine as normal ingestion/rebuilding."""
        if not isinstance(base_doc, dict):
            return None
        return self.project_search_document(base_doc)


    async def transform_for_storage(self, raw_doc):
        if not self.use_codes_db or self.db is None:
            return self.transform_composition(raw_doc)
        # Append-only registered mappings can be reused without a database
        # round trip. Preview-only allocations are deliberately excluded.
        if not self._codes_dirty:
            known = copy(self)
            known.code_book = deepcopy(self.code_book)
            known.seq = deepcopy(self.seq)
            known.path_codec = PathCodec(separator=self.path_separator, shortcuts=self.shortcut_keys)
            known._refresh_codec()
            result = known.transform_composition(raw_doc)
            if not known._codes_dirty:
                return result
        # Each attempt owns its dictionaries and codec; API requests can share
        # the parent flattener without sharing mutable allocation state.
        for attempt in range(16):
            worker = copy(self)
            worker.code_book = deepcopy(self.code_book)
            worker.seq = deepcopy(self.seq)
            worker.path_codec = PathCodec(separator=self.path_separator, shortcuts=self.shortcut_keys)
            await worker._load_codes_from_db()
            result = worker.transform_composition(raw_doc)
            try:
                await worker.flush_codes_to_db()
            except DictionaryConflictError:
                await asyncio.sleep(min(0.002 * (attempt + 1), 0.03))
                continue
            self.code_book, self.seq = worker.code_book, worker.seq
            self._codes_snapshot = worker._codes_snapshot
            self._codes_dirty = False
            self._refresh_codec()
            return result
        raise DictionaryConflictError("Dictionary registration remained busy; retry ingestion. No composition was stored.")

    async def _load_codes_from_db(self):
        if not self.use_codes_db:
            return
        # Get codes collection name with fallback
        codes_collection = (
            self.config.get("target", {}).get("codes_collection")
            or self.config.get("codes_collection")
            or "dictionaries"
        )
        codes_col = self.db[codes_collection]
        doc = await codes_col.find_one({"_id": self.codes_document_id}) or {}
        self._codes_snapshot = deepcopy(doc)

        ar_book: dict[str, Any] = {}
        for rm, subtree in doc.items():
            if rm in ("_id", "_max", "_min", "unknown", "at"): continue
            if isinstance(subtree, dict):
                for name, vers in subtree.items():
                    if isinstance(vers, dict):
                        for ver, code in vers.items():
                            ar_book[f"{rm}.{name}.{ver}"] = code

        at_book = {}
        for k, v in (doc.get("at") or {}).items():
            at_book[k] = v

        self.code_book["ar_code"] = ar_book
        self.code_book["at"] = at_book
        if isinstance(doc.get("_max"), int):
            self.seq["ar_code"] = doc.get("_max", self.seq["ar_code"])
        if isinstance(doc.get("_min"), int):
            self.seq["at"] = doc.get("_min", self.seq.get("at", -1))
        # Older dictionaries did not always carry counters. Never allocate a
        # code already present in those snapshots.
        self.seq["ar_code"] = max([self.seq["ar_code"], *[int(c) for c in ar_book.values() if str(c).isdigit()]])
        self.seq["at"] = min([self.seq["at"], *[c for c in at_book.values() if isinstance(c, int)]])
        reverse = {}
        for kind, book in (("archetype", ar_book), ("at-code", at_book)):
            for name, code in book.items():
                if str(code) in reverse and reverse[str(code)] != name:
                    raise ValueError(f"Non-unique {kind} dictionary; audit existing mappings before ingestion")
                reverse[str(code)] = name
        self._codes_dirty = False
        logger.info(
            "Loaded %s ar_codes and %s at_codes from DB.",
            len(ar_book),
            len(at_book),
        )
        self._refresh_codec()

    async def flush_codes_to_db(self):
        """Persists the current in-memory codebook back to the database."""
        if not self.use_codes_db:
            return
        if not self._codes_dirty:
            return
        codes_collection = (
            self.config.get("target", {}).get("codes_collection")
            or self.config.get("codes_collection")
            or "dictionaries"
        )
        codes_col = self.db[codes_collection]
        nested: Dict[str, Any] = {
            **deepcopy(self._codes_snapshot),
            "at": self.code_book.get("at", {}),
            "_revision": int(self._codes_snapshot.get("_revision", 0)) + 1,
        }
        if isinstance(self.seq.get("at"), int):
            nested["_min"] = self.seq.get("at", -1)
        book = self.code_book.get("ar_code", {})
        max_code = max((code for code in book.values() if isinstance(code, int)), default=0)

        for sid, code in book.items():
            parts = sid.split(".")
            rm, name, ver = parts[0], parts[1] if len(parts) > 1 else "", ".".join(parts[2:])
            nested.setdefault(rm, {}).setdefault(name, {})[ver] = code

        if isinstance(self.seq.get("ar_code"), int):
            nested["_max"] = max(max_code, self.seq.get("ar_code", 0))

        previous_revision = self._codes_snapshot.get("_revision")
        selector = {"_id": self.codes_document_id, "_revision":
                    previous_revision if previous_revision is not None else {"$exists": False}}
        try:
            written = await codes_col.replace_one(
                selector, {"_id": self.codes_document_id, **nested},
                upsert=not bool(self._codes_snapshot),
            )
        except DuplicateKeyError as exc:
            raise DictionaryConflictError("Dictionary changed; regenerate before storing compositions") from exc
        if written is not None and not written.matched_count and written.upserted_id is None:
            raise DictionaryConflictError("Dictionary changed; regenerate before storing compositions")
        self._codes_snapshot = {"_id": self.codes_document_id, **deepcopy(nested)}
        self._codes_dirty = False
        from kehrnel.engine.domains.openehr.query_cache.cache import invalidate_query_metadata
        invalidate_query_metadata()
        logger.info("Flushed codes to DB.")

    async def _load_shortcuts_from_db(self):
        if self.db is None:
            return
        target = self.config.get("target") if isinstance(self.config, dict) else {}
        target = target if isinstance(target, dict) else {}
        sc_collection = (
            target.get("shortcuts_collection")
            or target.get("shortcutsCollection")
            or "_shortcuts"
        )
        if not sc_collection:
            return
        sc_col = self.db[sc_collection]
        sc_doc = await sc_col.find_one({"_id": "shortcuts"}) or {}

        # Support both shapes:
        # - preferred: {"keys": {...}, "values": {...}}
        # - legacy/alternate: {"items": {...}} (key shortcuts only)
        items = sc_doc.get("items") or {}
        keys = sc_doc.get("keys") or {}
        values = sc_doc.get("values") or {}
        if isinstance(items, dict):
            self.shortcut_keys.update(items)
        if isinstance(keys, dict):
            self.shortcut_keys.update(keys)
        if isinstance(values, dict):
            self.shortcut_vals.update(values)
        self._refresh_codec()

    def _load_mappings(
        self,
        path: str,
        content: Optional[Union[str, Dict[str, Any]]] = None,
    ):
        """
        Load simplified mapping rules either from inline content (preferred) or from a file path.
        Expected shape:
        {
          "templates": [
            { "templateId": "...", "fields": [ { "path": "..." }, ... ] }
          ]
        }
        """
        if content is not None:
            data = content if isinstance(content, (dict, list)) else json.loads(content)
        else:
            with open(path, encoding="utf-8") as f:
                txt = f.read()
            txt = re.sub(r"//.*?$|/\*.*?\*/", "", txt, flags=re.M | re.S)
            data = json.loads(txt)

        self.raw_rules = {}
        self.simple_fields = {}
        self.template_fields = {}
        self.template_provenance = {}
        self.compiled_template_rules = {}
        self.catalog_mappings_spec = None

        mapping_docs: List[Any] = []
        if isinstance(data, list):
            mapping_docs = list(data)
        elif isinstance(data, dict):
            templates = data.get("templates")
            if isinstance(templates, list):
                mapping_docs = list(templates)
            else:
                single = self._coerce_template_mapping_doc(data)
                if single:
                    mapping_docs = [single]
                else:
                    self.catalog_mappings_spec = self._extract_catalog_mappings_spec(data)

        for doc in mapping_docs:
            tmpl = self._coerce_template_mapping_doc(doc)
            if tmpl:
                self._register_template_fields(tmpl)


    def _register_template_fields(self, template_doc: Dict[str, Any]) -> None:
        tid = str(template_doc.get("templateId") or "").strip()
        fields = [
            fld for fld in (template_doc.get("fields") or [])
            if isinstance(fld, dict) and fld.get("path")
        ]
        if not tid or not fields:
            return
        if tid in self.template_fields and (self.template_fields[tid] != fields or self.template_provenance.get(tid, {}) != template_doc.get("provenance", {})):
            raise FlattenerError(f"Conflicting mappings for template {tid!r}; register one immutable mapping per template identity")
        self.template_fields[tid] = fields
        self.simple_fields[tid] = fields
        provenance = template_doc.get("provenance")
        if isinstance(provenance, dict) and provenance:
            self.template_provenance[tid] = {
                str(key): str(value)
                for key, value in provenance.items()
                if value is not None
            }


    def _coerce_template_mapping_doc(self, doc: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(doc, dict):
            return None

        analytics = doc.get("analyticsTemplate")
        candidate = analytics if isinstance(analytics, dict) else doc
        if not isinstance(candidate, dict):
            return None

        fields = candidate.get("fields")
        if not isinstance(fields, list):
            return None

        template_id = (
            candidate.get("templateId")
            or candidate.get("template_id")
            or candidate.get("id")
            or doc.get("templateId")
            or doc.get("template_id")
            or doc.get("name")
            or ((doc.get("metadata") or {}).get("templateId") if isinstance(doc.get("metadata"), dict) else None)
        )
        if not template_id:
            return None

        metadata = doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {}
        provenance = (
            candidate.get("provenance")
            if isinstance(candidate.get("provenance"), dict)
            else doc.get("provenance")
            if isinstance(doc.get("provenance"), dict)
            else metadata.get("provenance")
            if isinstance(metadata.get("provenance"), dict)
            else {}
        )
        source_digest = (
            provenance.get("templateSourceDigest")
            or provenance.get("sourceDigest")
            or candidate.get("templateSourceDigest")
            or candidate.get("sourceDigest")
            or metadata.get("templateSourceDigest")
            or metadata.get("sourceDigest")
        )
        catalog_digest = (
            provenance.get("catalogDigest")
            or candidate.get("catalogDigest")
            or metadata.get("catalogDigest")
        )
        normalized_provenance = {}
        if isinstance(source_digest, str) and source_digest.strip():
            normalized_provenance["templateSourceDigest"] = source_digest.strip()
        if isinstance(catalog_digest, str) and catalog_digest.strip():
            normalized_provenance["catalogDigest"] = catalog_digest.strip()

        result = {
            "templateId": str(template_id).strip(),
            "fields": fields,
        }
        if normalized_provenance:
            result["provenance"] = normalized_provenance
        return result


    def _extract_catalog_mappings_spec(self, data: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(data, dict):
            return None
        if isinstance(data.get("templates"), list):
            return None

        candidate = data.get("catalog") if isinstance(data.get("catalog"), dict) else data
        source = str(candidate.get("source") or "").strip().lower()
        collection = (
            candidate.get("catalog_collection")
            or candidate.get("catalogCollection")
            or candidate.get("collection")
        )
        if source not in {"catalog", "db", "database", "model_catalog"} and not collection:
            return None

        return {
            "collection": str(collection or "user-data-models").strip() or "user-data-models",
            "database_name": candidate.get("database_name") or candidate.get("database"),
            "domain": candidate.get("domain"),
        }

    def _resolve_catalog_db(self, spec: Dict[str, Any]) -> Optional[AsyncIOMotorDatabase]:
        if self.db is None:
            return None
        database_name = spec.get("database_name")
        if database_name:
            client = getattr(self.db, "client", None)
            if client is None:
                return None
            return client[str(database_name)]
        return self.db

    async def _load_mappings_from_catalog(self, spec: Dict[str, Any]) -> None:
        catalog_db = self._resolve_catalog_db(spec)
        if catalog_db is None:
            return

        collection_name = str(spec.get("collection") or "user-data-models").strip() or "user-data-models"
        query: Dict[str, Any] = {"analyticsTemplate.fields.0": {"$exists": True}}
        domain = spec.get("domain")
        if domain:
            query["domain"] = str(domain)

        projection = {
            "name": 1,
            "templateId": 1,
            "template_id": 1,
            "metadata.templateId": 1,
            "analyticsTemplate": 1,
        }

        try:
            cursor = catalog_db[collection_name].find(query, projection=projection)
            async for doc in cursor:
                tmpl = self._coerce_template_mapping_doc(doc)
                if tmpl:
                    self._register_template_fields(tmpl)
        except Exception as exc:
            logger.warning(
                "Failed to preload analytics mappings from %s: %s",
                collection_name,
                exc,
            )

    def _validate_mapping_schema(self, data: Dict[str, Any]) -> None:
        """Validate mapping v2 payload against the bundled schema (best effort)."""
        try:
            schema_path = Path(__file__).resolve().parents[5] / "docs" / "mappings-v2" / "schema.json"
            schema = json.loads(schema_path.read_text(encoding="utf-8"))
            jsonschema.Draft7Validator(schema).validate(data)
        except FileNotFoundError:
            return
        except jsonschema.ValidationError as exc:
            path = "/".join([str(x) for x in exc.absolute_path])
            raise ValueError(f"Mappings validation error at '{path}': {exc.message}") from exc
        except Exception:
            # Defensive: do not block runtime on schema load failures
            return

    def _default_field_map(self) -> Dict[str, Dict[str, str]]:
        return {
            "compositions": {
                "ehr_id": "ehr_id",
                "composition_id": "comp_id",
                "template_id": "tid",
                "version": "v",
                "time_committed": "time_c",
                "composition_nodes": "cn",
            },
            "composition_nodes": {
                "path": "p",
                "keyPath": "kp",
                "path_instance": "pi",   # <--- NEW
                "data": "data",
            },
            "search": {
                "ehr_id": "ehr_id",
                "composition_id": "comp_id",
                "template_id": "tid",
                "sort_time": "sort_time",
                "search_nodes": "sn",
            },
            "search_nodes": {
                "path": "p",
                "keyPath": "kp",
                "path_instance": "pi",
                "data": "data"
            },
        }

    def _apply_field_map_to_doc(
        self,
        doc: Dict[str, Any],
        root_map: Dict[str, str],
        node_map: Dict[str, str],
    ) -> Dict[str, Any]:
        """Return a shallow copy of the document with keys renamed per map."""
        if not doc:
            return doc

        def rename(value, mapping):
            result = {}
            for key, item in value.items():
                destination = mapping.get(key, key)
                if destination in result and (type(result[destination]) is not type(item) or result[destination] != item):
                    raise ValueError(f"Field mapping overwrites {destination!r}")
                result[destination] = item
            return result
        renamed = rename(doc, root_map)
        for source, semantic in ((self.cf_nodes, "composition_nodes"), (self.sf_nodes, "search_nodes")):
            if source not in doc:
                continue
            destination = root_map.get(source, root_map.get(semantic, source))
            current = root_map.get(source, source)
            if destination != current:
                renamed[destination] = renamed.pop(current)
            nodes = renamed.get(destination)
            if isinstance(nodes, list):
                renamed[destination] = [
                    rename(node, node_map) for node in nodes
                ]
        return renamed

    @staticmethod
    def _lookup_envelope_value(source: Dict[str, Any], dotted_path: str) -> tuple[bool, Any]:
        if not isinstance(source, dict) or not isinstance(dotted_path, str) or not dotted_path:
            return False, None

        current: Any = source
        for part in dotted_path.split("."):
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                return False, None
        return True, current

    @staticmethod
    def _assign_envelope_value(target: Dict[str, Any], dotted_path: str, value: Any) -> None:
        if not isinstance(target, dict) or not isinstance(dotted_path, str) or not dotted_path:
            return

        parts = dotted_path.split(".")
        cursor = target
        for part in parts[:-1]:
            next_value = cursor.get(part)
            if not isinstance(next_value, dict):
                next_value = {}
                cursor[part] = next_value
            cursor = next_value
        cursor[parts[-1]] = deepcopy(value)

    def _apply_envelope_fields(
        self,
        target: Dict[str, Any],
        source_envelope: Dict[str, Any],
        mapping: Dict[str, str],
    ) -> None:
        if not isinstance(target, dict) or not isinstance(source_envelope, dict) or not isinstance(mapping, dict):
            return

        for source_path, target_path in mapping.items():
            found, value = self._lookup_envelope_value(source_envelope, source_path)
            if found:
                self._assign_envelope_value(target, target_path, value)

    def _copy_search_envelope_fields_from_base(
        self,
        base_doc: Dict[str, Any],
        search_doc: Dict[str, Any],
    ) -> None:
        seen: set[str] = set()
        for target_path in (self.search_envelope_fields or {}).values():
            if not isinstance(target_path, str) or not target_path or target_path in seen:
                continue
            seen.add(target_path)
            found, value = self._lookup_envelope_value(base_doc, target_path)
            if found:
                self._assign_envelope_value(search_doc, target_path, deepcopy(value))

    def _at_code_to_int(self, at: str) -> Any:
        from .at_codes import LOCAL_ID
        s = at.lower()
        if not LOCAL_ID.fullmatch(s):
            raise ValueError(f"Invalid openEHR local identifier: {at!r}")
        if s in self.code_book["at"]:
            return self.code_book["at"][s]
        if self.role != "primary":
            if self.at_strategy == "literal":
                code = s
            elif self.at_strategy == "compact_prefix":
                code = self._encode_at_compact(s)
            elif self.at_strategy == "negative_int" and _AT_ROOT.match(s):
                code = -int(_AT_ROOT.match(s).group(1))
            else:
                raise UnknownCodeError("at", s)
            if any(str(existing) == str(code) and name.lower() != s
                for book in (self.code_book["at"], self.code_book["ar_code"])
                for name, existing in book.items()):
                raise ValueError("At-code encoding collision; use an unambiguous encoding for a new store")
            return code

        strategy = self.at_strategy

        if strategy == "literal":
            code: Any = s
        elif strategy == "compact_prefix":
            code = self._encode_at_compact(s)
        elif strategy == "sequential":
            self.seq["at"] = self.seq.get("at", 0) + 1
            code = self.seq["at"]
        else:  # negative_int (default)
            m_root = _AT_ROOT.match(s)
            if m_root:
                code = -int(m_root.group(1))
                self.seq["at"] = min(self.seq["at"], code)
            elif _AT_DOTTED.match(s):
                self.seq["at"] = self.seq["at"] - 1 if self.seq["at"] <= _START_DOTTED else _START_DOTTED
                code = self.seq["at"]
            else:
                raise ValueError(f"Could not parse at-code: {at}")

        if self.path_separator in str(code):
            raise ValueError("Encoded local identifier contains the path delimiter; use a new store with an unambiguous separator")
        if any(str(existing) == str(code) and name != s
               for book in (self.code_book["at"], self.code_book["ar_code"])
               for name, existing in book.items()):
            raise ValueError("At-code encoding collision; preserve the existing dictionary and choose an unambiguous encoding for a new collection")
        self.code_book["at"][s] = code
        self._codes_dirty = True
        if self.store_original_at:
            self.code_book.setdefault("at_orig", {})[code] = s
        return code

    def _encode_at_compact(self, s: str) -> str:
        from .at_codes import encode_compact
        return encode_compact(s, self.compact_prefix_convention, self.path_separator)

    def _alloc_code(self, key: str, sid: str) -> Any:
        sid_lower = sid.lower()
        if key == "ar_code" and sid_lower.startswith("at"):
            return self._at_code_to_int(sid)

        book = self.code_book.setdefault(key, {})
        if sid in book:
            return book[sid]

        if self.role != "primary":
            raise UnknownCodeError(key, sid)

        if key == "ar_code":
            if self.ar_strategy == "short_prefix":
                code = self._encode_ar_short(sid)
            elif self.ar_strategy == "literal":
                code = self._apply_ar_prefix_replace(sid)
            else:
                self.seq.setdefault(key, 0)
                self.seq[key] += 1
                code = self.seq[key]
        else:
            self.seq.setdefault(key, 0)
            self.seq[key] += 1
            code = self.seq[key]

        if any(str(existing) == str(code) and name != sid
               for entries in (book, self.code_book.get("at", {})) for name, existing in entries.items()):
            raise ValueError("Archetype encoding collision; preserve the existing dictionary and choose an unambiguous encoding for a new collection")
        book[sid] = code
        if key == "ar_code":
            self._codes_dirty = True
        return code

    def _encode_ar_short(self, sid: str) -> str:
        """
        Shorten archetype ids: openEHR-EHR-OBSERVATION.height.v2 -> O-height.v2
        """
        base = sid
        if sid.lower().startswith("openehr-ehr-"):
            base = sid[len("openehr-ehr-") :]
        parts = base.split(".", 1)
        rm = parts[0]
        suffix = parts[1] if len(parts) > 1 else ""
        rm_map = {
            "COMPOSITION": "C",
            "SECTION": "S",
            "OBSERVATION": "O",
            "EVALUATION": "E",
            "INSTRUCTION": "I",
            "ACTION": "A",
            "ADMIN_ENTRY": "D",
            "CLUSTER": "K",
            "ITEM_TREE": "T",
            "ITEM_LIST": "L",
            "ITEM_SINGLE": "U",
            "ITEM_TABLE": "B",
            "HISTORY": "H",
        }
        abbr = rm_map.get(rm.upper(), rm[:1].upper() or "X")
        return f"{abbr}-{suffix}" if suffix else abbr

    def _apply_ar_prefix_replace(self, sid: str) -> str:
        """
        Apply first matching prefix replacement for literal archetype ids.
        """
        for rule in self.ar_prefix_replace:
            src = rule.get("from") or ""
            dst = rule.get("to") or ""
            if src and sid.startswith(src):
                return dst + sid[len(src):]
        return sid

    def _walk(
        self,
        node: dict,
        anc_codes: Tuple[int, ...],
        anc_pi: Tuple[int, ...],
        cn: List[dict],
        *,
        kp_chain: List[str],
        list_index: Optional[int],
    ):
        """Flatten node into cn[]. Emits path p plus path-instance chain pi (replaces li)."""

        # ── 0. numeric code of this node ─────────────────────────────
        aid = self._archetype_id(node)
        if aid:
            code = self._at_code_to_int(aid) if aid.lower().startswith("at") \
                   else self._alloc_code("ar_code", aid)
        else:
            code = 0

        if self.path_separator in str(code):
            raise ValueError("Encoded selector contains the path delimiter; select an unambiguous encoding for a new store")
        is_root = not anc_codes
        emit = (list_index is not None or is_root or self._split_me_as_a_new_node(node)) and code is not None

        # current node's instance index (aligned with p segments)
        cur_pi = list_index if list_index is not None else -1

        scalars: Dict[str, Any] = {}
        for k, v in node.items():

            if k in SKIP_ATTRS:
                continue

            if isinstance(v, dict) and self._is_locatable(v) and self._split_me_as_a_new_node(v):
                continue

            if isinstance(v, dict) and self._is_locatable(v) and v.get("_type") in NON_ARCHETYPED_RM:
                scalars[k] = self._strip_locatables(v)
                continue

            if isinstance(v, list) and any(self._is_locatable(x) and self._split_me_as_a_new_node(x) for x in v):
                continue

            scalars[k] = v

        # ── 2. date coercion + archetype_node_id ─────────────────────
        scalars = self._to_bson_dates(scalars)
        scalars["archetype_node_id"] = code

        # ── 2b. shrink archetype_details.archetype_id / ai ───────────
        ad = scalars.get("archetype_details") or scalars.get("ad")
        if isinstance(ad, dict):
            ai_obj = ad.get("archetype_id") or ad.get("ai")
            if isinstance(ai_obj, dict):
                sid = ai_obj.get("value") or ai_obj.get("v")
                if isinstance(sid, str):
                    num = self._alloc_code("ar_code", sid)
                    if num is not None:
                        # Keep authored wrapper fields, including _type. Only
                        # the identifier value uses the dictionary encoding.
                        ai_obj["value"] = num

        payload = scalars

        # ── 3. emit the node ─────────────────────────────────────────
        if emit:
            # p is leaf-to-root numeric path: "<leaf>.<parent>.<root>"
            leaf_path = self.path_separator.join([str(code)] + [str(a) for a in reversed(anc_codes)])

            cn_node: Dict[str, Any] = {
                self.cf_data: payload,
                self.cf_path: leaf_path,
                "_anc": anc_codes,   # keep as before (root->parent codes)
            }

            if self.cf_ap and aid:
                cn_node[self.cf_ap] = aid

            if kp_chain:
                cn_node["kp"] = kp_chain[:]

            # pi aligns 1:1 with p segments (including -1 for non-list nodes)
            pi_list = [cur_pi] + [int(x) for x in reversed(anc_pi)]

            # store pi only if it actually adds information (any repetition on the chain)
            if any(x != -1 for x in pi_list):
                cn_node[self.cf_pi] = pi_list

            cn.append(cn_node)

        # ── 4. recurse into children ──────────────────────────────────
        new_anc_codes = anc_codes + ((code,) if emit else ())
        new_anc_pi = anc_pi + ((cur_pi,) if emit else ())
        base_kp = [] if emit else kp_chain

        for k, v in node.items():
            k_long = self._sc_key(k)

            if isinstance(v, dict) and self._is_locatable(v):
                self._walk(v, new_anc_codes, new_anc_pi, cn, kp_chain=base_kp + [k_long], list_index=None)

            elif isinstance(v, list):
                for idx, itm in enumerate(v):
                    if self._is_locatable(itm):
                        self._walk(itm, new_anc_codes, new_anc_pi, cn, kp_chain=base_kp + [k_long], list_index=idx)

    # --- Utility functions converted to private methods ---

    @staticmethod
    def _archetype_id(obj: dict) -> str | None:
        # The LOCATABLE selector owns the structural path. Archetype details
        # are independent authored metadata and must not replace that selector.
        ani = obj.get("archetype_node_id")
        if isinstance(ani, str) and ani.strip():
            return ani.strip()
        ai = (obj.get("archetype_details") or {}).get("archetype_id")
        if isinstance(ai, dict) and isinstance(ai.get("value"), str):
            return ai["value"].strip()
        return ai.strip() if isinstance(ai, str) else None

    @staticmethod
    def _template_id(obj: dict) -> str | None:
        ad = obj.get("archetype_details", {})
        tid = ad.get("template_id")
        if isinstance(tid, dict):
            val = tid.get("value") or tid.get("v")
            if isinstance(val, str):
                return val.strip()
        if isinstance(tid, str):
            return tid.strip()
        return None

    @staticmethod
    def _is_locatable(obj: Any) -> bool:
        if not isinstance(obj, dict): return False
        t = obj.get("_type")
        if isinstance(t, str) and t in LOCATABLE: return True
        return any(k in obj for k in LOC_HINT)

    def _split_me_as_a_new_node(self, obj: dict) -> bool:
        """
        Keep the current flattening granularity: emit a separate cn[ ] entry
        **only** for dictionaries that already carry an 'archetype_node_id'.
        Everything else stays embedded in its parent.
        """
        return isinstance(obj, dict) and "archetype_node_id" in obj

    def _sc_key(self, key: str) -> str:
        """Return shortcut key if available, otherwise return original key."""
        return self.shortcut_keys.get(key, key)

    def _strip_locatables(self, d: dict) -> dict:
        return {k: v for k, v in d.items() if not (
            (isinstance(v, dict) and self._is_locatable(v)) or
            (isinstance(v, list) and any(self._is_locatable(x) for x in v))
        )}

    def _get_rules_for(self, template: int, original_num: str) -> list[dict]:
        if template in self.active_rules:
            return self.active_rules[template]

        raw_block = self.raw_rules.get(original_num, {})
        compiled: list[dict] = []
        for r in raw_block.get("rules", []):
            w = r["when"]
            p_raw = w.get("pathChain", [])
            c_raw = w.get("contains", [])
            extra = [(k, v) for k, v in w.items() if k not in ("pathChain", "contains")]

            try:
                compiled_rule = {
                    "_path": tuple(self._seg_to_int(x) for x in p_raw),
                    "_cont": tuple(self._seg_to_int(x) for x in reversed(c_raw)),
                    "_extra": extra,
                    "copy": r["copy"],
                }
                if "label" in r:
                    compiled_rule["label"] = r["label"]
                if "rmType" in r:
                    compiled_rule["rmType"] = r["rmType"]
                if "index" in r:
                    compiled_rule["index"] = r["index"]
                compiled.append(compiled_rule)
            except (ValueError, UnknownCodeError) as e:
                logger.warning("Skipping rule due to code error: %s", e)

        self.active_rules[template] = compiled
        return compiled

    def _compiled_rules_for_template(self, template_name: str) -> List[dict]:
        """
        Compile and cache rules for a given template name (templateId).
        """
        if template_name in self.compiled_template_rules:
            return self.compiled_template_rules[template_name]
        compiled: List[dict] = []
        for fld in self._get_simple_fields_for(template_name) or []:
            rule = self._compile_field_rule(fld, infer_extract=True)
            if rule:
                compiled.append(rule)
        self.compiled_template_rules[template_name] = compiled
        return compiled

    def _compile_field_rule(self, field: dict, *, infer_extract: bool = False) -> Optional[dict]:
        """
        Compile a single field definition (path + extract) into the internal rule shape used by _get_rules_for.
        """
        path = field.get("path")
        if not path:
            return None
        extract = field.get("extract") or field.get("valuePath") or ""
        selectors = self._parse_path_selectors(path)

        if infer_extract and not extract:
            extract = self._infer_extract_from_path(path, field.get("rmType"))
        if not extract:
            return None

        path_chain = [sel["selector"] for sel in reversed(selectors)]
        contains: list[str] = []

        copy_fields = ["p"]
        copy_fields.append(f"data.{extract}" if extract else "data")

        try:
            compiled_rule = {
                "_path": tuple(self._seg_to_int(x) for x in path_chain),
                "_cont": tuple(self._seg_to_int(x) for x in contains),
                "_extra": [],
                "copy": copy_fields,
                "_root_only": not selectors,
            }
            labels = []
            for index, selector in enumerate(selectors):
                if selector.get("name") is not None:
                    labels.append({"path": [self._seg_to_int(item["selector"]) for item in reversed(selectors[:index + 1])], "name": selector["name"]})
            if labels:
                compiled_rule["_labels"] = labels
            return compiled_rule
        except (ValueError, UnknownCodeError):
            return None

    @staticmethod
    def _path_segments(path: str) -> List[str]:
        # AQL predicates can contain both name/value and quoted labels with '/'.
        segments = []
        start = depth = 0
        quote = None
        escaped = False
        for index, char in enumerate(path):
            if quote:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
            elif char in "'\"" and depth:
                quote = char
            elif char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
            elif char == "/" and depth == 0:
                if index > start:
                    segments.append(path[start:index])
                start = index + 1
        if quote or depth:
            raise ValueError("Unclosed analytics path predicate")
        if start < len(path):
            segments.append(path[start:])
        return segments

    def _infer_extract_from_path(self, path: str, rm_type: Optional[str] = None) -> str:
        """
        Derive the relative data path (post-leaf archetype) from an openEHR path.
        """
        segments = self._path_segments(path)
        last_bracket_idx = -1
        for idx, seg in enumerate(segments):
            if "[" in seg and "]" in seg:
                last_bracket_idx = idx
        if last_bracket_idx == -1:
            tail = segments
        elif last_bracket_idx + 1 >= len(segments):
            return ""
        else:
            tail = segments[last_bracket_idx + 1 :]
        pieces: List[str] = []
        for seg in tail:
            base, _ = self._split_segment(seg)
            if base:
                pieces.append(base)
        extract = ".".join(pieces)
        # Older HDL selections identify the DV object at /value, rather than
        # its scalar leaf. Resolve that object using its declared RM type.
        if extract == "value":
            suffix = {"DV_QUANTITY": "magnitude", "DV_COUNT": "magnitude", "DV_CODED_TEXT": "defining_code.code_string", "DV_IDENTIFIER": "id"}.get(str(rm_type or "").upper())
            if not suffix and str(rm_type or "").upper() in {"DV_DATE", "DV_DATE_TIME", "DV_TIME", "DV_DURATION", "DV_TEXT", "DV_PARAGRAPH", "DV_BOOLEAN", "DV_ORDINAL", "DV_URI", "DV_EHR_URI"}:
                suffix = "value"
            if suffix:
                extract += "." + suffix
        return extract

    def _parse_path_selectors(self, path: str) -> List[dict]:
        """
        Parse a canonical openEHR path into selector tokens with archetype hints.
        """
        selectors: List[dict] = []
        segments = self._path_segments(path)
        for seg in segments:
            _, selector = self._split_segment(seg)
            if selector:
                item = {"selector": selector, "is_archetype": selector.upper().startswith("OPENEHR-EHR-")}
                named = re.search(r'''(?:,\s*|\band\s+name/value\s*=\s*)(?:'((?:\\.|[^'])*)'|"((?:\\.|[^"])*)")''', seg)
                if named:
                    item["name"] = re.sub(r"\\(['\"\\])", r"\1", named.group(1) if named.group(1) is not None else named.group(2))
                selectors.append(item)
        return selectors

    def _seg_to_int(self, seg: str | int) -> Any:
        if isinstance(seg, int): return seg
        if isinstance(seg, str):
            if seg.lower().startswith("at"): return self._at_code_to_int(seg)
            return self._alloc_code("ar_code", seg)
        raise TypeError("Segment must be str or int")

    def _apply_sc_deep(self, obj, *, _payload=False):
        """Shorten RM types only in _type and reject ambiguous key encodings."""
        inverse = set(self.shortcut_keys.values())
        if len(inverse) != len(self.shortcut_keys):
            raise ValueError("Configured shortcut keys must have unique encoded names")
        data_fields = {self.cf_data, self.sf_data}
        def encode(item, payload):
            if isinstance(item, dict):
                payload = payload or "_type" in item
                result = {}
                for key, value in item.items():
                    encoded = self.shortcut_keys.get(key, key)
                    if encoded in result or (payload and key in inverse and key not in self.shortcut_keys):
                        raise ValueError(f"Application key {key!r} conflicts with a configured shortcut; disable key shortcuts for this input")
                    result[encoded] = (self.shortcut_vals.get(value, value)
                        if key == "_type" and isinstance(value, str)
                        else encode(value, payload or key in data_fields))
                return result
            if isinstance(item, list):
                return [encode(value, payload) for value in item]
            return item
        return encode(obj, _payload)

    @staticmethod
    def _dpath_get(obj: Any, path: str) -> Any | None:
        parts = path.split(".")
        def walk(cur, idx):
            if idx == len(parts): return cur
            part = parts[idx]
            if isinstance(cur, dict): return walk(cur.get(part), idx + 1)
            if isinstance(cur, list):
                if part.isdigit() and 0 <= int(part) < len(cur): return walk(cur[int(part)], idx + 1)
                if len(cur) == 1: return walk(cur[0], idx)
                coll = [v for v in [walk(item, idx) for item in cur] if v is not None]
                if not coll: return None
                return coll[0] if len(coll) == 1 else coll
            return None
        return walk(obj, 0)

    def _shortcut_path(self, path: str) -> str:
        if not path or not self.apply_shortcuts or not self.shortcut_keys:
            return path
        return ".".join(self.shortcut_keys.get(part, part) for part in path.split(".") if part)

    @staticmethod
    def _assign_nested_value(target: Dict[str, Any], dotted_path: str, value: Any) -> None:
        cur = target
        parts = [part for part in dotted_path.split(".") if part]
        if not parts:
            return
        for part in parts[:-1]:
            cur = cur.setdefault(part, {})
        cur[parts[-1]] = value
        
    def _projection_ancestor_index(self, nodes):
        if self.cf_pi.lower() == "li":
            # Legacy local-index profiles lack full ancestry. Retain their
            # existing compatibility behavior; they are not exact-chain stores.
            return {}
        return index_nodes(nodes, separator=self.path_separator, path_field=self.cf_path, pi_field=self.cf_pi)

    def _rule_matches(self, rule, pc_set, parts, dblock, *, ancestors=None, node=None) -> bool:
        if rule.get("_root_only") and len(parts) != 1:
            return False
        if rule["_path"] and self.path_separator.join(str(x) for x in rule["_path"]) not in pc_set:
            return False
        if rule["_cont"]:
            j = 0
            for code in reversed(parts[1:]):
                if code == str(rule["_cont"][j]):
                    j += 1
                    if j == len(rule["_cont"]): break
            if j != len(rule["_cont"]): return False

        for label in rule.get("_labels", []):
            pattern = [str(code) for code in label["path"]]
            matches = False
            for index in range(len(parts) - len(pattern) + 1):
                if parts[index:index + len(pattern)] != pattern:
                    continue
                if self.cf_pi.lower() != "li" and node is not None:
                    _, instances = node_identity(node, separator=self.path_separator, path_field=self.cf_path, pi_field=self.cf_pi)
                    ancestor = (ancestors or {}).get((tuple(parts[index:]), instances[index:]))
                else:
                    ancestor = (ancestors or {}).get(self.path_separator.join(parts[index:]))
                data = dblock if index == 0 else (ancestor or {}).get(self.cf_data, {})
                name = self._dpath_get(data, "name.value")
                if name is None:
                    name = self._dpath_get(data, self._shortcut_path("name.value"))
                if name == label["name"]:
                    matches = True
                    break
            if not matches:
                return False

        # Wrap dblock to match "data.value" expectation in rules
        if any(self._dpath_get({"data": dblock}, path) != val_req for path, val_req in rule["_extra"]):
            return False
        return True

    def _get_simple_fields_for(self, template_name: str) -> Optional[List[dict]]:
        if template_name in self.simple_fields:
            return self.simple_fields[template_name]
        return None

    def _extract_by_openehr_path(self, comp: dict, path: str) -> Any:
        """
        Minimal path evaluator for openEHR-like paths with selectors:
        /content[openEHR-EHR-...,'optional name']/items[at0001]/value
        """
        if not path:
            return None
        segments = [seg for seg in path.split("/") if seg]
        current: List[Any] = [comp]

        for seg in segments:
            next_items: List[Any] = []
            key, selector = self._split_segment(seg)
            for item in current:
                if not isinstance(item, dict):
                    continue
                child = item.get(key)
                if child is None:
                    continue
                candidates = []
                if isinstance(child, list):
                    candidates = child
                elif isinstance(child, dict):
                    candidates = [child]
                else:
                    candidates = [child]

                if selector:
                    selector_id = selector
                    filtered = []
                    for cand in candidates:
                        if isinstance(cand, dict) and cand.get("archetype_node_id") == selector_id:
                            filtered.append(cand)
                    candidates = filtered
                next_items.extend(candidates)
            current = next_items
            if not current:
                return None

        if not current:
            return None
        if len(current) == 1:
            return current[0]
        return current

    def _split_segment(self, seg: str) -> tuple[str, Optional[str]]:
        """
        Parse a path segment like "content[openEHR-EHR-SECTION.diagnostic_reports.v0,'Label']"
        into ("content", "openEHR-EHR-SECTION.diagnostic_reports.v0")
        or "items[at0001]" -> ("items", "at0001")
        or "value" -> ("value", None)
        """
        if "[" not in seg:
            return seg, None
        base, rest = seg.split("[", 1)
        sel = rest.split("]", 1)[0]
        if "," in sel:
            sel = sel.split(",", 1)[0]
        if " and " in sel:
            sel = sel.split(" and ", 1)[0]
        sel = sel.strip().strip("'\"")
        return base, sel

    def _apply_rule(self, rule, node, dblock) -> dict:
        """
        Creates a 'slim' search node.
        Reads from 'node' using Composition Keys (cf_*).
        Writes to 'slim' using Search Keys (sf_*).
        """
        slim: dict = {}

        # 1. Path
        if self.sf_path and "p" in rule["copy"]: 
            slim[self.sf_path] = self._encode_path_for_profile(
                node.get(self.cf_path), self.search_encoding_profile
            )

        # 2. Archetype Path
        if self.sf_ap and self.cf_ap and self.cf_ap in node:
            slim[self.sf_ap] = node[self.cf_ap]

        # 3. Ancestors
        if self.sf_anc and "_anc" in node:
            slim[self.sf_anc] = list(node["_anc"])

        # Retain exact post-search correlation metadata from live ingestion.
        if self.sf_kp and "kp" in node:
            slim[self.sf_kp] = node["kp"]
        if self.cf_pi in node:
            slim[self.sf_pi] = node[self.cf_pi]

        # 4. Data
        for expr in rule["copy"]:
            if expr.startswith("data."):
                sub = expr[5:] # Remove "data."
                val = self._dpath_get(dblock, sub)

                if val is None: continue

                cur = slim.setdefault(self.sf_data, {})
                path_parts = sub.split(".")
                for part in path_parts[:-1]:
                    cur = cur.setdefault(part, {})
                cur[path_parts[-1]] = val

        # 5. Labels / RM type (if provided on rule)
        if rule.get("label"):
            slim["label"] = rule["label"]
        if rule.get("rmType"):
            slim["rmType"] = rule["rmType"]
        if rule.get("index"):
            slim["index"] = rule["index"]

        return slim

    def _apply_rule_to_flattened_node(self, rule, node, dblock) -> dict:
        """
        Creates a slim search node from a stored flattened node.

        Stored flattened documents may already have shortcuted data keys, so we
        resolve analytics extracts against the persisted shortcut shape and write
        the shortcuted keys directly into the rebuilt search document.
        """
        slim: dict = {}

        if self.sf_path and "p" in rule["copy"]:
            slim[self.sf_path] = self._encode_path_for_profile(node.get(self.cf_path), self.search_encoding_profile)

        if self.sf_ap and self.cf_ap and self.cf_ap in node:
            slim[self.sf_ap] = node[self.cf_ap]

        if self.sf_anc:
            if "_anc" in node:
                slim[self.sf_anc] = list(node["_anc"])
            else:
                # Ingest removes its temporary lineage after building the sidecar.
                # Persisted reversed paths retain the root-to-parent code sequence.
                ancestors = list(reversed(str(node.get(self.cf_path) or "").split(self.path_separator)[1:]))
                archetype_value = dblock.get(self._shortcut_path("archetype_node_id"), dblock.get("archetype_node_id"))
                if isinstance(archetype_value, int):
                    ancestors = [int(code) if code.lstrip("-").isdigit() else code for code in ancestors]
                slim[self.sf_anc] = ancestors

        if self.sf_kp and "kp" in node:
            slim[self.sf_kp] = node["kp"]
        if self.cf_pi in node:
            slim[self.sf_pi] = node[self.cf_pi]

        for expr in rule["copy"]:
            if not expr.startswith("data."):
                continue

            sub = expr[5:]
            stored_sub = self._shortcut_path(sub)
            val = self._dpath_get(dblock, stored_sub)
            if val is None and stored_sub != sub:
                val = self._dpath_get(dblock, sub)
            if val is None:
                continue

            cur = slim.setdefault(self.sf_data, {})
            self._assign_nested_value(cur, stored_sub, val)

        if rule.get("label"):
            slim["label"] = rule["label"]
        if rule.get("rmType"):
            slim["rmType"] = rule["rmType"]
        if rule.get("index"):
            slim["index"] = rule["index"]

        return slim

    def get_index_hints(self) -> Dict[str, List[dict]]:
        """
        Return index hints aggregated from mapping rules (label + index spec).
        Useful for driving index creation (Atlas Search/B-tree) downstream.
        """
        hints: Dict[str, List[dict]] = {}
        for tid, block in self.raw_rules.items():
            for rule in block.get("rules", []):
                if not isinstance(rule, dict):
                    continue
                idx = rule.get("index")
                if not idx:
                    continue
                name = rule.get("label") or ".".join(rule.get("when", {}).get("pathChain", []))
                hints.setdefault(tid, []).append({"name": name, "index": idx, "pathChain": rule.get("when", {}).get("pathChain")})
        return hints

    def _encode_path_for_profile(self, path: Optional[str], profile: Optional[str]) -> Optional[str]:
        if not path:
            return path
        return self.path_codec.encode_path_from_string(str(path), profile)

    def _encode_id(self, value: Any, field: str) -> Any:
        return encode_id(
            value,
            self.id_encoding.get(field),
            field_name=field,
        )


    def _refresh_codec(self):
        """Refresh path codec with current dictionaries and shortcuts."""
        # Keep the codec and its dictionaries live for cached unflatteners.
        # Copying an initially empty dictionary loses codes allocated on the
        # first write, producing numeric IDs in reconstructed RM JSON.
        self.path_codec.ar_codes = self.code_book.setdefault("ar_code", {})
        self.path_codec.at_codes = self.code_book.setdefault("at", {})
        self.path_codec.separator = self.path_separator
        self.path_codec.shortcuts = self.shortcut_keys

    def _normalize_top_level_datetime(self, value: Any) -> Any:
        from kehrnel.engine.domains.openehr.temporal import milliseconds

        if value is None:
            return None
        if isinstance(value, str):
            try:
                return milliseconds(parser.isoparse(value))
            except Exception:
                return value
        return value

    def _to_bson_dates(self, obj):
        from kehrnel.engine.domains.openehr.temporal import to_bson

        return to_bson(obj)


    def _expand_sc_deep(self, value: Any) -> Any:
        """Expand keys and RM types, preserving arbitrary business strings."""
        inverse_keys = {short: original for original, short in self.shortcut_keys.items()}
        inverse_values = {short: original for original, short in self.shortcut_vals.items()}
        def expand(item):
            if isinstance(item, dict):
                result = {}
                for key, child in item.items():
                    original = inverse_keys.get(key, key)
                    if original in result:
                        raise ValueError("Stored shortcut keys overwrite a canonical attribute")
                    result[original] = inverse_values.get(child, child) if original == "_type" and isinstance(child, str) else expand(child)
                return result
            if isinstance(item, list):
                return [expand(child) for child in item]
            return item
        return expand(value)


    def _project_search_nodes(self, template_name: str, nodes: List[dict]) -> List[dict]:
        """Project flattened composition nodes through the active mapping rules."""
        rules = self._compiled_rules_for_template(template_name)
        if not rules:
            return []

        search_nodes: List[dict] = []
        ancestors = self._projection_ancestor_index(nodes)
        for node in nodes:
            if not isinstance(node, dict):
                continue
            path_val = node.get(self.cf_path)
            dblock = node.get(self.cf_data, {})
            if not path_val or not isinstance(dblock, dict):
                continue
            parts = str(path_val).split(self.path_separator)
            if self.cf_pi.lower() == "li":
                ancestors[str(path_val)] = node
            pc_set = {
                self.path_separator.join(parts[:i])
                for i in range(1, len(parts) + 1)
            }

            for rule in rules:
                if self._rule_matches(rule, pc_set, parts, dblock, ancestors=ancestors, node=node):
                    slim = self._apply_rule(rule, node, dblock)
                    if slim:
                        search_nodes.append(slim)
        return search_nodes


    def project_search_document(self, base_doc: dict) -> Optional[dict]:
        """Rebuild one slim-search document from an already flattened base document.

        Persisted base documents have already passed through key/value shortcut
        encoding.  The projection rules are expressed against canonical openEHR
        field names, so this method reverses those shortcuts before running the
        same rule engine used during normal ingest, then reapplies the configured
        search encoding to produce byte-for-byte compatible sidecars.
        """
        if not isinstance(base_doc, dict):
            raise ValueError("Flattened composition must be a document")

        collections = self.config.get("collections") or {}
        if not (collections.get("search") or {}).get("enabled", True):
            return None
        stored_base = base_doc
        root_map = self.field_map.get("compositions", {})
        node_map = self.field_map.get("composition_nodes", {})
        primary_fields = {self.cf_ehr, self.cf_cid, self.cf_tmpl, self.cf_ver,
                          self.cf_time_committed, self.cf_nodes}
        inverse_root = {value: key for key, value in root_map.items() if key in primary_fields}
        if "composition_nodes" in root_map:
            inverse_root[root_map["composition_nodes"]] = self.cf_nodes
        base_doc = {inverse_root.get(key, key): deepcopy(value) for key, value in base_doc.items()}
        template_name = base_doc.get(self.cf_tmpl)
        composition_id = base_doc.get(self.cf_cid, base_doc.get("_id"))
        ehr_id = base_doc.get(self.cf_ehr)
        stored_nodes = base_doc.get(self.cf_nodes)

        if not isinstance(template_name, str) or not template_name.strip():
            raise ValueError(f"Flattened composition {composition_id!r} has no template id")
        if composition_id is None:
            raise ValueError("Flattened composition has no composition id")
        if ehr_id is None:
            raise ValueError(f"Flattened composition {composition_id!r} has no EHR id")
        if not isinstance(stored_nodes, list):
            raise ValueError(f"Flattened composition {composition_id!r} has no node array")

        nodes = []
        node_fields = {self.cf_path, self.cf_pi, self.cf_data, "kp", self.cf_ap, self.cf_anc}
        inverse_node = {value: key for key, value in node_map.items() if key in node_fields}
        typed_codes = {str(code): code for book in (self.code_book["ar_code"], self.code_book["at"]) for code in book.values()}
        for stored_node in stored_nodes:
            stored_node = {inverse_node.get(key, key): value for key, value in stored_node.items()}
            node = (
                self._expand_sc_deep(stored_node)
                if self.apply_shortcuts
                else deepcopy(stored_node)
            )
            if isinstance(node, dict) and "_anc" not in node:
                path_value = node.get(self.cf_path)
                if path_value is not None:
                    parts = str(path_value).split(self.path_separator)
                    ancestors: list[Any] = []
                    for part in reversed(parts[1:]):
                        if part in typed_codes:
                            ancestors.append(typed_codes[part])
                        else:
                            try:
                                ancestors.append(int(part))
                            except (TypeError, ValueError):
                                ancestors.append(part)
                    node["_anc"] = tuple(ancestors)
            nodes.append(node)
        search_nodes = self._project_search_nodes(template_name, nodes)
        if not search_nodes:
            return None

        search_doc = {
            "_id": composition_id,
            self.sf_ehr: ehr_id,
            self.sf_cid: composition_id,
            self.sf_tmpl: template_name,
            self.sf_nodes: search_nodes,
        }
        committed = base_doc.get(self.cf_time_committed)
        if committed is not None:
            search_doc[self.sf_sort_time] = committed

        if self.apply_shortcuts:
            search_doc = self._apply_sc_deep(search_doc)
        search_doc = self._apply_field_map_to_doc(
            search_doc,
            root_map=self.field_map.get("search", {}),
            node_map=self.field_map.get("search_nodes", {}),
        )
        self._copy_search_envelope_fields_from_base(stored_base, search_doc)
        # Envelope destinations can differ between primary and mirror records.
        for source, destination in self.search_envelope_fields.items():
            primary_destination = self.base_envelope_fields.get(source)
            if primary_destination:
                found, value = self._lookup_envelope_value(stored_base, primary_destination)
                if found:
                    self._assign_envelope_value(search_doc, destination, value)
        return search_doc
