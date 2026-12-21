"""Optional composition-routed layout. No online resharding or source writes."""

PROFILE = "composition_hashed_v1"
KEYS = {"facts": {"context.composition_id": "hashed"},
        **{name: {"_id": "hashed"} for name in (
            "activity", "source_refs", "projection_state", "patients", "activity_rollups")}}


def sharding_plan(database, names, settings=None):
    settings = settings or {}
    if not isinstance(settings, dict) or set(settings) - {"profile"}:
        raise ValueError("Choose a supported analytics sharding profile")
    profile = settings.get("profile", "none")
    if profile not in ("none", PROFILE):
        raise ValueError("Choose none or composition_hashed_v1")
    return {"profile": profile, "requires_mongos": profile != "none",
            "existing_data_policy": "refuse_automatic_resharding",
            "collections": [{"collection": names[name], "key": key,
                             "command": {"shardCollection": f"{database}.{names[name]}", "key": key}}
                            for name, key in KEYS.items()] if profile != "none" else []}


def inspect_sharding(database, plan, *, preparing=False):
    if not plan["collections"]:
        return {"profile": "none", "ready": True, "collections": []}
    if database.client.admin.command("hello").get("msg") != "isdbgrid":
        raise ValueError("The selected sharding profile requires a mongos connection")
    result = []
    for desired in plan["collections"]:
        namespace = f"{database.name}.{desired['collection']}"
        actual = database.client["config"]["collections"].find_one({"_id": namespace, "dropped": {"$ne": True}})
        key = (actual or {}).get("key")
        if key is not None and key != desired["key"]:
            raise ValueError(f"{namespace} has a different shard key; plan an operator-led migration")
        if key is None and preparing and database[desired["collection"]].find_one({}, {"_id": 1}) is not None:
            raise ValueError(f"{namespace} is populated and unsharded; automatic sharding is refused")
        result.append({"collection": desired["collection"], "key": desired["key"], "ready": key == desired["key"]})
    return {"profile": plan["profile"], "ready": all(r["ready"] for r in result), "collections": result}


def prepare_sharding(database, plan):
    status = inspect_sharding(database, plan, preparing=True)
    for desired, actual in zip(plan["collections"], status["collections"]):
        if not actual["ready"]:
            # Recheck just before the DDL. Provision before starting any writers.
            if database[desired["collection"]].find_one({}, {"_id": 1}) is not None:
                raise ValueError("Stop writers before provisioning the sharding profile")
            database.client.admin.command(desired["command"])
    return inspect_sharding(database, plan)
