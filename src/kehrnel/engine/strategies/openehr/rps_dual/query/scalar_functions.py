"""Core AQL 1.1 scalar functions and expression-predicate admission."""
import re


def is_function_path(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[A-Za-z_]\w*\s*\(.*\)", value, re.DOTALL))


def is_function_condition(condition):
    return is_function_path(condition.get("path")) or (
        isinstance(condition.get("value"), dict)
        and condition["value"].get("type") == "functionCall"
    )


def scalar_function(name, arguments):
    """Build functions without freezing the current time into cached plans.

    Invalid numeric operands/domain values yield null. ROUND uses MongoDB's
    ties-to-even rule; its precision range is -19..99. Clock functions use UTC.
    """
    clocks = {
        "CURRENT_DATE": "%Y-%m-%d", "CURRENT_TIME": "%H:%M:%S",
        "CURRENT_DATE_TIME": "%Y-%m-%dT%H:%M:%S.%L", "NOW": "%Y-%m-%dT%H:%M:%S.%L",
        "CURRENT_TIMEZONE": None,
    }
    if name in clocks:
        if arguments:
            raise ValueError(f"{name} expects no arguments.")
        if name == "CURRENT_TIMEZONE":
            return {"$literal": "+00:00"}
        value = {"$dateToString": {"date": "$$NOW", "format": clocks[name], "timezone": "UTC"}}
        return {"$concat": [value, "+00:00"]} if name in {"NOW", "CURRENT_DATE_TIME"} else value

    arities = {"ABS": {1}, "MOD": {2}, "CEIL": {1}, "FLOOR": {1}, "ROUND": {1, 2}}
    if name not in arities:
        raise NotImplementedError(f"Function '{name or 'UNKNOWN'}' is not supported yet.")
    if len(arguments) not in arities[name]:
        raise ValueError(f"{name} expects {' or '.join(map(str, sorted(arities[name])))} arguments.")
    variables = {f"arg{i}": argument for i, argument in enumerate(arguments)}
    refs = [f"$$arg{i}" for i in range(len(arguments))]
    valid = []
    for ref in refs:
        valid.extend([
            {"$isNumber": ref},
            {"$not": [{"$in": [
                {"$convert": {"input": ref, "to": "string", "onError": None, "onNull": None}},
                ["NaN", "Infinity", "-Infinity"],
            ]}]},
        ])

    def guarded_operand(ref, fallback=None):
        # Keep domain-invalid constants out of operators during optimization.
        return {"$cond": [{"$and": valid}, ref, fallback]}

    if name == "MOD":
        valid.append({"$ne": [refs[1], 0]})
        result = {"$mod": [guarded_operand(refs[0]), guarded_operand(refs[1], 1)]}
    elif name == "ROUND":
        precision = refs[1] if len(refs) == 2 else 0
        valid.extend([
            {"$in": [{"$type": precision}, ["int", "long"]]},
            {"$gte": [precision, -19]}, {"$lte": [precision, 99]},
        ])
        result = {"$round": [guarded_operand(refs[0]), guarded_operand(precision, 0)]}
    elif name in {"CEIL", "FLOOR"}:
        result = {"$convert": {"input": {"$" + name.lower(): guarded_operand(refs[0])}, "to": "long", "onError": None}}
    else:
        # abs(min_int64) cannot be represented as a BSON int64.
        valid.append({"$not": [{"$and": [
            {"$eq": [{"$type": refs[0]}, "long"]}, {"$eq": [refs[0], -(2 ** 63)]},
        ]}]})
        result = {"$abs": guarded_operand(refs[0])}
    return {"$let": {"vars": variables, "in": {"$cond": [{"$and": valid}, result, None]}}}
