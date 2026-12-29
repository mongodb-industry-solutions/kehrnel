"""Cross-datatype empty-form policy with independently retained sibling values."""
from copy import deepcopy
from .structured import datatype_cases, datatype_template, datatype_payload, datatype_expected


VALUE_ATTRIBUTES = {
    "DV_TEXT": ("value",), "DV_BOOLEAN": ("value",), "DV_COUNT": ("magnitude",),
    "DV_QUANTITY": ("magnitude",), "DV_PROPORTION": ("numerator", "denominator"),
    "DV_DATE": ("value",), "DV_DATE_TIME": ("value",), "DV_TIME": ("value",),
    "DV_DURATION": ("day", "hour", "second"), "DV_URI": ("value",), "DV_EHR_URI": ("value",),
    "DV_IDENTIFIER": ("id",), "DV_CODED_TEXT": ("code", "value"),
    "DV_ORDINAL": ("code", "value", "ordinal"), "DV_PARSABLE": ("value",), "DV_MULTIMEDIA": ("",), "DV_INTERVAL": (),
}


def empty_value_cases():
    for case in datatype_cases():
        if case["mode"] != "native":
            continue
        for state in ("omitted", "empty-list", "null", "empty-object", "empty-scalar",
                      "empty-value", "plain-empty-value", "empty-native", "null-native", "choice-empty"):
            yield {"id": case["id"] + "/" + state, "case": case, "state": state}


def empty_value_payload(row):
    case, state = row["case"], row["state"]
    # Keeping a different populated leaf proves that omission cannot accidentally
    # discard the containing entry or its authored siblings.
    sibling = next(c for c in datatype_cases() if c["rmType"] ==
                   ("DV_BOOLEAN" if case["rmType"] == "DV_TEXT" else "DV_TEXT"))
    payload = datatype_payload(sibling)
    fields = payload["structured_contract"]["values"][0]
    if state == "omitted":
        return payload, datatype_expected(sibling)
    if state in {"empty-native", "null-native"}:
        value = deepcopy(case["input"])
        for key in VALUE_ATTRIBUTES[case["rmType"]]:
            value.pop(key, None)
            value["|" + key] = "" if state == "empty-native" else None
        if case["rmType"] == "DV_INTERVAL":
            value = {"lower": ["" if state == "empty-native" else None], "upper": ["" if state == "empty-native" else None]}
        values = [value]
    else:
        values = {"empty-list": [], "null": [None], "empty-object": [{}],
                  "empty-scalar": [""], "empty-value": [{"|value": ""}],
                  "plain-empty-value": [{"value": ""}],
                  "choice-empty": [{case.get("constraintType", case["rmType"]).replace("DV_", "").lower().replace("<", "_of_").replace(">", "") + "_value": [{"|value": ""}]}]}[state]
    fields[case["alias"]] = values
    return payload, datatype_expected(sibling)


def run_empty_values():
    from kehrnel.engine.domains.openehr.simplified import SimplifiedCompositionCodec
    from kehrnel.engine.domains.openehr.simplified.codec import structured_to_flat
    from kehrnel.api.domains.openehr.validation import validate_rm
    codec = SimplifiedCompositionCodec.from_opt(datatype_template())
    results = []
    for row in empty_value_cases():
        for format in (("STRUCTURED",) if row["state"] == "plain-empty-value" else ("STRUCTURED", "FLAT")):
            result = {"id": "empty/" + row["id"] + "/" + format, "rmType": row["case"]["rmType"], "mode": "compatibility"}
            try:
                payload, expected = empty_value_payload(row)
                wire = structured_to_flat(payload, codec.template) if format == "FLAT" else payload
                original = deepcopy(wire)
                actual = codec.decode(wire, format=format)
                if actual != expected or wire != original:
                    raise AssertionError("Empty-field omission changed authored sibling content or input")
                validate_rm(actual, "Composition")
                if codec.decode(codec.encode(actual, format=format), format=format) != expected:
                    raise AssertionError("Empty-field roundtrip changed canonical content")
                result["status"] = "passed"
            except Exception as exc:
                result.update(status="failed", error=type(exc).__name__, message=str(exc))
            results.append(result)
    return results
