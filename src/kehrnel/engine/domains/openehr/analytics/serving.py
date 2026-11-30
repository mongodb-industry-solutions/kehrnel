"""Bounded analytical access to the same clinical documents as the analytics lab.

Caller owns the service and authentication. Database/collection routing is taken
only from its approved environment configuration, never from a query payload.
"""
from copy import deepcopy
from .projection import Catalog, utc
from .rules import RuleSet
from .source import digest
from .store import MongoProjectionStore
from .queries import validate_query, pipeline, rollup_pipeline, patient_match
from .query_budget import QueryBudget
from .search_planner import plan_selection
from .concepts import ConceptRegistry, resolve_query


PATIENT_VARIABLES = [
    {"key": "patient.sex", "label": "Sex", "type": "text", "metadata_field": "demographics.sex"},
    {"key": "patient.age_years", "label": "Age at snapshot", "type": "number", "metadata_field": "demographics.age_years"},
    {"key": "patient.birth_date", "label": "Birth date", "type": "date", "metadata_field": "demographics.birth_date"},
    {"key": "patient.condition", "label": "Declared condition", "type": "coded", "metadata_field": "conditions", "multivalued": True},
    {"key": "patient.population_tag", "label": "Population tag", "type": "text", "metadata_field": "population.tags", "multivalued": True},
]


def query_catalog(rules):
    compiled = RuleSet.compile(rules)
    variables, templates = {}, {}
    for r in compiled.by_revision.values():
        variables.update(deepcopy(r.catalog.variables))
        source = r.catalog.templates[r.template]
        target = templates.setdefault(r.template, {**deepcopy(source), "groups": [], "activity_fields": []})
        # Query applicability covers retained epochs; execution continues to use
        # each immutable clinical rule. This union is never an executable rule.
        target.pop("model_contract", None)
        for key in ("groups", "activity_fields"):
            for item in source.get(key, []):
                if item not in target[key]:
                    target[key].append(deepcopy(item))
    for value in PATIENT_VARIABLES:
        if value["key"] not in variables:
            variables[value["key"]] = {**value, "source": "patient_metadata", "rm_types": []}
    return Catalog({"variables": list(variables.values()), "templates": list(templates.values())})


def _fields(predicate):
    found = set()
    for key, value in predicate.items():
        if key == "$and":
            for child in value:
                found.update(_fields(child))
        elif not key.startswith("$"):
            if not isinstance(value, dict) or any(op in value for op in ("$eq", "$in", "$gt", "$gte", "$lt", "$lte")):
                found.add(key)
    return found


def require_indexed_scope(collection, predicate, dataset):
    fields = _fields(predicate)
    indexes = [index for index in collection.list_indexes() if index.get("key") and not index.get("hidden") and not index.get("partialFilterExpression")]
    usable = [index for index in indexes if next(iter(index["key"])) in fields]
    # A leading declared index field is necessary, not proof of cheap execution;
    # the candidate/time budget is also mandatory before downstream work.
    if not usable:
        raise ValueError(f"{dataset} requires a predicate on an indexed leading field; narrow the scope or use prepared activity summaries")
    # Hint the actual native read as well as its probe. Prefer the index with
    # the longest constrained prefix; never rely on a matching field name alone.
    def score(index):
        n = 0
        for key in index["key"]:
            if key not in fields:
                break
            n += 1
        return n
    return max(usable, key=score)["name"]


class AnalyticalWorkspace:
    def __init__(self, database, config, *, concept_bundles=()):
        if database.name != config["database"]:
            raise ValueError("Queries must use the linked analytics database")
        self.db = database
        self.strategy_config = deepcopy(config)
        self.catalog = query_catalog(config["rules"])
        self.published_catalog = self.catalog.value
        self.selected = list(self.catalog.variables)
        self.concept_registry = ConceptRegistry(concept_bundles)
        self.config = {"QUERY_MAX_CANDIDATES": 100000, "QUERY_TEMPORAL_MAX_CANDIDATES": 10000,
                       **config.get("query_limits", {})}
        self.query_budget = QueryBudget.from_config(self.config)
        names = MongoProjectionStore(None, source_namespace=config["source_namespace"], prefix=config["collection_prefix"]).names
        self.publication = {"collections": names, "stored_in_mongodb": True,
                            "generation": digest(config), "dataset": "external"}

    def query(self, value, *, execute=True):
        expanded, semantics = resolve_query(self, value)
        q = validate_query(expanded, self.catalog)
        if q["engine"] in ("auto", "native"):
            try:
                q = validate_query({**q, "engine": "rollup"}, self.catalog)
            except ValueError:
                pass
        names = self.publication["collections"]
        key = "patients" if q["view"] == "patients" else "activity_rollups" if q["engine"] == "rollup" else "activity" if q["view"] == "activity" else "facts"
        stages = rollup_pipeline(q) if key == "activity_rollups" else pipeline(q, self.catalog, names["patients"])
        if key == "activity_rollups":
            # Production partitions store UTC day; the demo uses event_at.
            def day_paths(value):
                if isinstance(value, str):
                    return value.replace("context.event_at", "context.day")
                if isinstance(value, list):
                    return [day_paths(v) for v in value]
                if isinstance(value, dict):
                    return {day_paths(k): day_paths(v) for k, v in value.items()}
                return value
            stages = day_paths(stages)
            selection = {"engine": "rollup", "routing": "Additive composition counts over maintained daily partitions"}
        else:
            leading, selection = plan_selection(self, key, stages[0]["$match"],
                patient_match(q, self.catalog) if key in ("facts", "activity") else {},
                engine=q["engine"], text=q.get("text", ""), text_fields=q.get("text_fields"))
            stages = leading + stages[1:]
        return self._run(key, stages, execute=execute, extra={"selection": selection, "semantics": semantics})

    def sequence(self, value, *, execute=True):
        from . import temporal
        q = temporal.validate(value, self)
        stages = temporal.pipeline(q, self)
        # Every join selects the same EHR owner/subject, kind and bounded time.
        return self._run("facts", stages, execute=execute, temporal=True,
                         extra={"semantics": q["semantic"], "counting_unit": "clinical_subject"})

    def _run(self, key, stages, *, execute, temporal=False, extra=None):
        collection = self.db[self.publication["collections"][key]]
        hint = None
        if not stages:
            raise ValueError("An analytical query needs a bounded selection")
        if "$search" not in stages[0]:
            hint = require_indexed_scope(collection, stages[0].get("$match", {}), key)
        result = {"collection": collection.name, "pipeline": stages, "read_only": True,
                  "rules_revision": RuleSet.compile(self.strategy_config["rules"]).revision,
                  "limits": self.query_budget.public(), **(extra or {})}
        if not execute:
            return {**result, "executed": False}
        admission = self.query_budget.admit(collection, stages, temporal=temporal, hint=hint)
        # No spill-based fallback disguising a broad sort/group as interactive.
        from bson import BSON
        rows, size = [], 0
        cursor = collection.aggregate(stages, maxTimeMS=self.query_budget.execution_ms,
                                      allowDiskUse=False, **({"hint": hint} if hint else {}))
        try:
            for row in cursor:
                size += len(BSON.encode(row)) + 16
                if size > 4 * 1024 * 1024:
                    raise ValueError("Analytical response exceeds 4 MiB; narrow the selection")
                rows.append(row)
        finally:
            cursor.close()
        return {**result, "executed": True, "rows": rows, "admission": admission}

    def timeline(self, *, patient_id, start, end, limit=25):
        if not isinstance(patient_id, str) or not patient_id or type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Timeline requires a patient ID and 1–100 rows")
        start, end = utc(start), utc(end)
        if start >= end:
            raise ValueError("Timeline requires a bounded non-empty time window")
        rows = []
        for key in ("facts", "activity"):
            coll = self.db[self.publication["collections"][key]]
            predicate = {"context.patient_id": patient_id, "context.event_at": {"$gte": start, "$lt": end}}
            require_indexed_scope(coll, predicate, key)
            for row in coll.find(predicate).hint("patient_timeline").sort([("context.event_at", 1), ("_id", 1)]).limit(limit + 1).max_time_ms(self.query_budget.execution_ms):
                rows.append({"dataset": key, **row})
        rows.sort(key=lambda r: (r["context"]["event_at"], r["dataset"], str(r["_id"])))
        return {"rows": rows[:limit], "has_more": len(rows) > limit,
                "semantics": "Compositions and clinical occurrences have different counting units"}
