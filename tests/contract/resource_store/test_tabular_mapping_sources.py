"""HL7 v2 and C-CDA/XML sources for fhir_map_tabular (Mapping Studio pattern)."""

from __future__ import annotations

import pytest

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.fhir.resource_store.scripts.tabular_mapping import (
    detect_format,
    map_rows,
    parse_rows,
)

HL7 = "\r".join([
    "MSH|^~\\&|LAB|HOSP|HDL|HDL|202502140930||ADT^A04|MSG0001|P|2.5.1",
    "PID|1||MRN-77^^^HOSP^MR||Lopez^Ana^M||19700304|F|||1 Main St^^Springfield^IL^62701",
    "PV1|1|O",
]) + "\r" + "\r".join([
    "MSH|^~\\&|LAB|HOSP|HDL|HDL|202505030800||ADT^A04|MSG0002|P|2.5.1",
    "PID|1||MRN-78^^^HOSP^MR||Okafor^Ben||19710923|M",
])

CCDA = """<?xml version="1.0"?>
<ClinicalDocument xmlns="urn:hl7-org:v3">
  <recordTarget>
    <patientRole>
      <id extension="CCDA-1" root="2.16.840.1.113883.19.5"/>
      <patient>
        <name><given>Ana</given><family>Lopez</family></name>
        <administrativeGenderCode code="F"/>
        <birthTime value="19700304"/>
      </patient>
    </patientRole>
  </recordTarget>
</ClinicalDocument>"""

PATIENT_FROM_HL7 = {
    "resources": [{
        "resourceType": "Patient",
        "id": "{PID-3-1}",
        "fields": {
            "name.0.family": "{PID-5-1}",
            "name.0.given.0": "{PID-5-2}",
            "gender": "{PID-8|gender}",
            "birthDate": "{PID-7|date}",
            "address.0.city": "{PID-11-3}",
        },
    }]
}


def test_hl7v2_is_detected_and_flattened_per_message():
    assert detect_format({"text": HL7}) == "hl7v2"
    rows = parse_rows({"hl7v2": HL7})
    assert len(rows) == 2
    assert rows[0]["MSH-9-2"] == "A04" and rows[0]["MSH-10"] == "MSG0001"
    assert rows[0]["PID-5-1"] == "Lopez" and rows[0]["PID-5-2"] == "Ana"
    assert rows[1]["PID-3-1"] == "MRN-78"


def test_hl7v2_rows_map_to_patients():
    resources, findings = map_rows(parse_rows({"hl7v2": HL7}), PATIENT_FROM_HL7)
    assert findings == []
    assert [r["id"] for r in resources] == ["MRN-77", "MRN-78"]
    assert resources[0]["birthDate"] == "1970-03-04" and resources[0]["gender"] == "female"
    assert resources[0]["address"] == [{"city": "Springfield"}]


def test_hl7v2_requires_msh():
    with pytest.raises(KehrnelError):
        parse_rows({"hl7v2": "PID|1||X"})


def test_ccda_is_flattened_without_namespaces():
    assert detect_format({"text": CCDA}) == "ccda"
    row = parse_rows({"xml": CCDA})[0]
    assert row["recordTarget/patientRole/patient/name/family"] == "Lopez"
    assert row["recordTarget/patientRole/patient/administrativeGenderCode@code"] == "F"
    assert row["recordTarget/patientRole/id@extension"] == "CCDA-1"
    resources, _ = map_rows([row], {"resources": [{
        "resourceType": "Patient",
        "id": "{recordTarget/patientRole/id@extension}",
        "fields": {
            "name.0.family": "{recordTarget/patientRole/patient/name/family}",
            "birthDate": "{recordTarget/patientRole/patient/birthTime@value|date}",
        },
    }]})
    assert resources == [{"resourceType": "Patient", "id": "CCDA-1", "name": [{"family": "Lopez"}], "birthDate": "1970-03-04"}]


def test_xml_entity_declarations_are_rejected():
    with pytest.raises(KehrnelError) as exc:
        parse_rows({"xml": '<!DOCTYPE x [<!ENTITY e "boom">]><x>&e;</x>'})
    assert exc.value.code == "FHIR_MAPPING_INVALID"


def test_identify_only_reports_fields_without_a_mapping():
    import asyncio

    from kehrnel.engine.strategies.fhir.resource_store.scripts.tabular_mapping import fhir_map_tabular

    result = asyncio.run(fhir_map_tabular(None, {"text": CCDA, "identify_only": True}))
    assert result["source_format"] == "ccda" and result["rows"] == 1
    assert "recordTarget/patientRole/patient/name/family" in result["columns"]


ORU = "\r".join([
    "MSH|^~\\&|LAB|HOSP|HDL|HDL|202502141000||ORU^R01|MSG9|P|2.5.1",
    "PID|1||MRN-77^^^HOSP^MR||Lopez^Ana||19700304|F",
    "OBR|1||ORD-1|4548-4^HbA1c^LN",
    "OBX|1|NM|4548-4^Hemoglobin A1c^LN||7.9|%|||||F|||20250214",
    "OBX|2|NM|2339-0^Glucose^LN||162|mg/dL|||||F|||20250214",
])

OBSERVATION_FROM_OBX = {"resources": [{
    "resourceType": "Observation",
    "id": "{PID-3-1}-{OBX-occurrence}",
    "fields": {
        "status": "final",
        "code.coding.0.system": "http://loinc.org",
        "code.coding.0.code": "{OBX-3-1}",
        "code.coding.0.display": "{OBX-3-2}",
        "subject.reference": "Patient/{PID-3-1}",
        "valueQuantity.value": "{OBX-5|number}",
        "valueQuantity.unit": "{OBX-6}",
        "effectiveDateTime": "{OBX-14|date}",
    },
}]}


def test_oru_row_per_obx_yields_one_observation_per_result():
    rows = parse_rows({"hl7v2": ORU, "row_per": "OBX"})
    assert len(rows) == 2 and rows[0]["PID-5-1"] == "Lopez" and rows[1]["OBX-3-1"] == "2339-0"
    resources, findings = map_rows(rows, OBSERVATION_FROM_OBX)
    assert findings == []
    assert [r["id"] for r in resources] == ["MRN-77-1", "MRN-77-2"]
    assert resources[0]["valueQuantity"] == {"value": 7.9, "unit": "%"}
    assert resources[1]["code"]["coding"][0]["code"] == "2339-0"
    assert resources[1]["effectiveDateTime"] == "2025-02-14"


def test_without_row_per_the_first_obx_wins():
    rows = parse_rows({"hl7v2": ORU})
    assert len(rows) == 1 and rows[0]["OBX-3-1"] == "4548-4"
