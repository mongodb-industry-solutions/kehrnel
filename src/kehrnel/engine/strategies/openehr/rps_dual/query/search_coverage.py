"""Admission for explicitly selected, immutable Search projection snapshots.

Live clinical reads use the exact base-store route. A Search snapshot is a
separate eventual-consistency contract, never inferred from an index existing.
"""
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.domains.openehr.query_cache.cache import fingerprint
from .scalar_functions import is_function_condition

COVERAGE_COLLECTION = "_rps_search_coverage"

def reject(message):
    raise KehrnelError(code="AQL_SEARCH_COVERAGE_UNVERIFIED", status=409, message=message)

async def require_search_coverage(db, cfg, ast):
    generation = cfg.collections.search.coverageGeneration
    if db is None or not generation:
        reject("Indexed AQL requires a verified immutable projection generation; use exact queryPolicy.")
    record = await db[COVERAGE_COLLECTION].find_one({"_id": generation})
    expected = fingerprint(cfg.model_dump())
    if not record or record.get("state") != "ready" or record.get("config_digest") != expected or not record.get("immutable") or not record.get("complete_inventory"):
        reject("The selected Search projection is incomplete, mutable, or belongs to another configuration.")
    index_cfg = cfg.collections.search.atlasIndex
    if not index_cfg:
        reject("No Search index is configured.")
    indexes = await db[cfg.collections.search.name].list_search_indexes(index_cfg.name).to_list(length=None)
    index = next((i for i in indexes if i.get("queryable") and i.get("status") == "READY"), None)
    if not index or fingerprint(index.get("latestDefinition") or index.get("definition")) != record.get("index_digest"):
        reject("The actual Search index is not ready with the verified definition.")
    # Certificates contain exact AQL leaf paths, without aliases. Uncovered
    # clauses cannot be used to exclude candidates.
    covered = set(record.get("paths") or [])
    from .transformers.ast_validator import ASTValidator
    ehr_alias, comp_alias = ASTValidator.detect_key_aliases(ast) if ast.get("from") else ("e", "c")
    version_alias = ASTValidator.detect_version_alias(ast) or "v"
    metadata = {f"{ehr_alias}/ehr_id/value", f"{comp_alias}/uid/value",
                f"{comp_alias}/archetype_details/template_id/value",
                f"{version_alias}/commit_audit/time_committed/value", "ehr_id"}
    def check(node):
        if not isinstance(node, dict):
            return
        if is_function_condition(node) or node.get("operator") == "NOT":
            return  # No candidate exclusion; evaluated only after base-store hydration.
        path = node.get("path")
        if isinstance(path, str) and path not in metadata and path.split("/", 1)[-1] not in covered:
            reject("The Search snapshot does not cover every clinical predicate; use exact queryPolicy.")
        for value in node.values():
            if isinstance(value, dict):
                check(value)
            elif isinstance(value, list):
                for item in value:
                    check(item)
    check(ast.get("where"))
