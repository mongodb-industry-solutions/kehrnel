"""Nullable predicate expressions shared by exact AQL row evaluation.

Unknown is represented by null. WHERE retains only true, including after NOT.
Temporal coercion is contextual: a BSON date or a date/datetime function supplies
the type context. Complete ISO datetimes and dates are supported at BSON
millisecond precision; zone-less values use UTC, as in existing BSON ingestion.
Partial lexical values remain unknown.
"""


def logical(operator, expressions):
    if operator == "NOT":
        return {"$let": {"vars": {"truth": expressions[0]}, "in": {
            "$cond": [{"$eq": ["$$truth", None]}, None, {"$not": ["$$truth"]}],
        }}}
    decisive = operator == "OR"
    return {"$let": {"vars": {"truth_values": expressions}, "in": {"$cond": [
        {"$in": [decisive, "$$truth_values"]}, decisive,
        {"$cond": [{"$in": [None, "$$truth_values"]}, None, not decisive]},
    ]}}}


def any_truth(expressions):
    """Existential path comparison; an absent path yields unknown, not false."""
    return {"$let": {"vars": {"truth_values": expressions}, "in": {"$cond": [
        {"$in": [True, "$$truth_values"]}, True,
        {"$cond": [{"$or": [
            {"$eq": [{"$size": "$$truth_values"}, 0]},
            {"$in": [None, "$$truth_values"]},
        ]}, None, False]},
    ]}}}


def has_value(expression):
    return {"$ne": [{"$ifNull": [expression, None]}, None]}


def _as_date(expression):
    lexical = r"^(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,3})?(?:Z|[+-][0-9]{2}:[0-9]{2})?)$"
    return {"$switch": {"branches": [
        {"case": {"$eq": [{"$type": expression}, "date"]}, "then": expression},
        {"case": {"$eq": [{"$type": expression}, "string"]}, "then": {"$cond": [
            {"$regexMatch": {"input": expression, "regex": lexical}},
            {"$convert": {"input": expression, "to": "date", "onError": None, "onNull": None}},
            None,
        ]}},
    ], "default": None}}


def compare(left, right, operator, *, temporal=False):
    mongo = {"=": "$eq", "!=": "$ne", "<>": "$ne", ">": "$gt", ">=": "$gte", "<": "$lt", "<=": "$lte"}.get(operator)
    if mongo is None:
        raise NotImplementedError("Unsupported scalar comparison")
    temporal_context = {"$or": [temporal,
        {"$eq": [{"$type": "$$cmp_lhs"}, "date"]},
        {"$eq": [{"$type": "$$cmp_rhs"}, "date"]},
    ]}
    comparable = {"$and": [has_value("$$cmp_left"), has_value("$$cmp_right"), {"$or": [
        {"$and": [{"$isNumber": "$$cmp_left"}, {"$isNumber": "$$cmp_right"}]},
        {"$and": [
            {"$eq": [{"$type": "$$cmp_left"}, {"$type": "$$cmp_right"}]},
            {"$in": [{"$type": "$$cmp_left"}, ["string", "bool", "date", "objectId", "binData"]]},
        ]},
    ]}]}
    return {"$let": {"vars": {"cmp_lhs": {"$ifNull": [left, None]}, "cmp_rhs": {"$ifNull": [right, None]}}, "in": {
        "$let": {"vars": {
            "cmp_left": {"$cond": [temporal_context, _as_date("$$cmp_lhs"), "$$cmp_lhs"]},
            "cmp_right": {"$cond": [temporal_context, _as_date("$$cmp_rhs"), "$$cmp_rhs"]},
        }, "in": {"$cond": [comparable, {mongo: ["$$cmp_left", "$$cmp_right"]}, None]}},
    }}}


def is_temporal_function(value):
    return isinstance(value, dict) and value.get("type") == "functionCall" and str(
        (value.get("function") or {}).get("name", "")
    ).upper() in {"CURRENT_DATE", "CURRENT_DATE_TIME", "NOW"}
