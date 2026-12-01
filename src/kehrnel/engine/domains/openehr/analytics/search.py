"""Reviewed business-field Atlas Search plan and explicit destination provisioning.

Matches the analytics lab's business_facts contract. No template paths, dynamic
mapping, source writes or automatic index deletion. Builds are asynchronous.
"""
from copy import deepcopy
from .rules import RuleSet
from .source import digest


def search_plan(config):
    settings = config.get("search", {})
    if not settings.get("enabled", True):
        return []
    rules = RuleSet.compile(config["rules"])
    variables = {}
    for rule in rules.by_revision.values():
        for group in rule.catalog.templates[rule.template]["groups"]:
            for binding in group["fields"]:
                key = binding["key"]
                variables[key] = rules.business_variables[key]
    all_variables = dict(variables)
    selected = settings.get("variables")
    if selected is not None:
        if not isinstance(selected, list) or any(not isinstance(k, str) for k in selected) or len(set(selected)) != len(selected) or set(selected) - variables.keys():
            raise ValueError("Search profiles select unique approved clinical business variables")
        if any(variables[k]["type"] == "raw" for k in selected):
            raise ValueError("Raw values need a reviewed typed binding before Search indexing")
        variables = {k: variables[k] for k in selected}
    indexable = {k: v for k, v in variables.items() if v["type"] != "raw"}
    cap = settings.get("max_variables", 256)
    if type(cap) is not int or not 1 <= cap <= 256 or len(indexable) > cap:
        raise ValueError("Select a curated Search profile of at most 256 business variables")
    partitions = settings.get("num_partitions", 1)
    if type(partitions) is not int or partitions not in (1, 2, 4):
        raise ValueError("Search partitions must be 1, 2 or 4; multiple partitions require Search Nodes")
    context = {key: {"type": "token"} for key in (
        "provider_id", "provider_role", "kind", "template_name", "patient_id",
        "subject_id", "subject_type", "composition_id", "family", "phase", "time_basis")}
    context["event_at"] = {"type": "date"}
    doc = lambda fields: {"type": "document", "dynamic": False, "fields": fields}
    text = [{"type": "token"}, {"type": "string"}]
    fields = {"_id": {"type": "token"}, "context": doc(context),
              "lineage": doc({"anchor_key": {"type": "token"}}), "clinical": doc({})}
    for key, value in sorted(indexable.items()):
        kind = value["type"]
        if kind in ("number", "quantity"):
            mapping = {"type": "number"}
        elif kind in ("date", "boolean"):
            mapping = {"type": kind}
        elif kind == "coded":
            mapping = doc({**{k: {"type": "token"} for k in ("system", "code", "scope", "version", "language")},
                           "label": [{"type": "string"}, {"type": "token"}]})
        elif kind == "measurement":
            mapping = doc({"kind": {"type": "token"}, "value": {"type": "number"},
                           "unit": {"type": "token"}, "text": [{"type": "string"}, {"type": "token"}]})
        else:
            mapping = deepcopy(text)
        target = fields["clinical"]["fields"]
        parts = key.split(".")
        for part in parts[:-1]:
            current = target.setdefault(part, doc({}))
            if not isinstance(current, dict) or current.get("type") != "document":
                raise ValueError("Search business variables cannot overlap object and scalar paths")
            target = current["fields"]
        if parts[-1] in target:
            raise ValueError("Search business variables cannot overlap object and scalar paths")
        target[parts[-1]] = mapping
    definition = {"mappings": {"dynamic": False, "fields": fields}}
    if partitions != 1:
        definition["numPartitions"] = partitions
    return [{"collection": config["collection_prefix"] + "facts", "name": "business_facts",
             "type": "search", "definition": definition, "digest": digest(definition),
             "variables": sorted(indexable),
             "selection_mode": "legacy_all_typed" if selected is None else "explicit",
             "available_variables": [{"key": k, "type": v["type"], "indexable": v["type"] != "raw"} for k, v in sorted(all_variables.items())],
             "unindexed_raw_variables": sorted(k for k, v in all_variables.items() if v["type"] == "raw")}]


def inspect_search(database, config):
    result = []
    for desired in search_plan(config):
        existing = next(iter(database[desired["collection"]].list_search_indexes(desired["name"])), None)
        actual = (existing or {}).get("latestDefinition") or (existing or {}).get("definition")
        matches = actual == desired["definition"]
        result.append({"collection": desired["collection"], "name": desired["name"],
                       "desired_digest": desired["digest"], "definition_matches": matches,
                       "status": (existing or {}).get("status", "MISSING"),
                       "queryable": bool(matches and existing.get("queryable") and existing.get("status") == "READY") if existing else False})
    return {"indexes": result, "ready": all(r["queryable"] for r in result),
            "enabled": bool(result), "asynchronous": True}


def prepare_search(database, config):
    from pymongo.operations import SearchIndexModel
    actions = []
    for desired in search_plan(config):
        collection = database[desired["collection"]]
        existing = next(iter(collection.list_search_indexes(desired["name"])), None)
        if existing is None:
            collection.create_search_index(SearchIndexModel(name=desired["name"], definition=desired["definition"]))
            action = "created"
        else:
            actual = existing.get("latestDefinition") or existing.get("definition") or {}
            if actual.get("numPartitions", 1) != desired["definition"].get("numPartitions", 1):
                raise ValueError("Search partition changes require an explicitly planned rebuild; no index was dropped")
            action = "unchanged"
            if actual != desired["definition"]:
                collection.update_search_index(desired["name"], desired["definition"])
                action = "updated"
        actions.append({"collection": desired["collection"], "name": desired["name"], "action": action})
    return {"actions": actions, **inspect_search(database, config)}
