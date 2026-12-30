"""Lift independently authored datatype/shape/empty fixtures through real HTTP."""

from copy import deepcopy

from .corpus import Case, digest, template_id


def cases(*, include_empty=True):
    from kehrnel.engine.domains.openehr.testing import data_root
    from kehrnel.engine.domains.openehr.testing.structured import (
        datatype_cases,
        datatype_expected,
        datatype_payload,
        datatype_template,
        extension_cases,
        structure_cases,
    )

    opt = datatype_template().encode()
    tid = template_id(opt)
    for row in datatype_cases():
        # Raw-only RM types have no portable native simplified representation.
        expected = datatype_expected(row)
        yield Case(
            "datatype/" + row["id"], tid, opt, datatype_payload(row), expected=expected
        )
        yield Case(
            "canonical/" + row["id"],
            tid,
            opt,
            deepcopy(expected),
            format="CANONICAL",
            expected=expected,
        )
        yield Case(
            "unknown/" + row["id"],
            tid,
            opt,
            datatype_payload(row, {**row["input"], "|unexpected": "must fail"}),
            expected_error={"status": 422, "code": "OPENEHR_SIMPLIFIED_INVALID"},
        )
        invalid = deepcopy(expected)
        invalid["content"][0]["data"]["items"][0]["value"] = {"_type": row["rmType"]}
        yield Case(
            "invalid-canonical/" + row["id"],
            tid,
            opt,
            invalid,
            format="CANONICAL",
            expected_error={
                "status": 422,
                "code": (
                    "INVALID_TEMPORAL_VALUE"
                    if row["rmType"]
                    in ("DV_DATE", "DV_DATE_TIME", "DV_TIME", "DV_DURATION")
                    else "OPENEHR_RM_VALIDATION_FAILED"
                ),
            },
        )
    for row in structure_cases() + extension_cases():
        shape_opt = data_root().joinpath("structured", row["template"]).read_bytes()
        # Offline shape fixtures intentionally share an ID. Give each distinct
        # synthetic definition its own ID for immutable HTTP template storage.
        old_id = template_id(shape_opt)
        new_id = old_id + "." + digest(shape_opt)[:12]
        shape_opt = shape_opt.replace(
            ("<value>" + old_id + "</value>").encode(),
            ("<value>" + new_id + "</value>").encode(),
        )
        expected = deepcopy(row["canonical"])
        expected["archetype_details"]["template_id"]["value"] = new_id
        payload = deepcopy(row["payload"])
        if "template_id" in payload.get("ctx", {}):
            payload["ctx"]["template_id"] = new_id
        yield Case("shape/" + row["id"], new_id, shape_opt, payload, expected=expected)
        if row["id"].startswith("abstract-event-"):
            from kehrnel.engine.domains.openehr.simplified.codec import (
                structured_to_flat,
            )
            from kehrnel.engine.domains.openehr.simplified.template import (
                SimplifiedTemplate,
            )

            yield Case(
                "shape-flat/" + row["id"],
                new_id,
                shape_opt,
                structured_to_flat(payload, SimplifiedTemplate.compile(shape_opt.decode())),
                format="FLAT",
                expected=expected,
            )
            yield Case(
                "shape-canonical/" + row["id"],
                new_id,
                shape_opt,
                deepcopy(expected),
                format="CANONICAL",
                expected=expected,
            )
    from kehrnel.engine.domains.openehr.testing.derived_values import proportion_fixture

    for integral in (True, False):
        row, derived_opt = proportion_fixture(integral)
        old_id = template_id(derived_opt)
        new_id = old_id + ".derived-" + str(integral).lower()
        # XML is serialized with namespace prefixes, so change its ID via XML.
        from xml.etree import ElementTree as ET

        tree = ET.fromstring(derived_opt)
        tree.find(
            "{http://schemas.openehr.org/v1}template_id/{http://schemas.openehr.org/v1}value"
        ).text = new_id
        derived_opt = ET.tostring(tree, encoding="utf-8")
        for matching in (True, False):
            numerator = 25 if integral == matching else 25.5
            row["input"]["|numerator"] = row["canonical"]["numerator"] = numerator
            expected = datatype_expected(row)
            expected["archetype_details"]["template_id"]["value"] = new_id
            for format in ("CANONICAL", "STRUCTURED"):
                yield Case(
                    f"derived-proportion/{integral}/{matching}/{format}",
                    new_id,
                    derived_opt,
                    deepcopy(expected)
                    if format == "CANONICAL"
                    else datatype_payload(row),
                    format=format,
                    expected=expected if matching else None,
                    expected_error=None
                    if matching
                    else {"status": 422, "code": "OPENEHR_TEMPLATE_VALIDATION_FAILED"},
                )
    if include_empty:
        from kehrnel.engine.domains.openehr.testing.empty_values import (
            empty_value_cases,
            empty_value_payload,
        )

        for row in empty_value_cases():
            payload, expected = empty_value_payload(row)
            yield Case(
                "empty/" + row["id"],
                tid,
                opt,
                payload,
                expected=expected,
                source="explicit blank-field compatibility policy",
            )
