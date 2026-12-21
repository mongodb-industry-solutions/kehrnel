"""Normalize existing patient packages without inventing record identities."""
from copy import deepcopy
from .converter import SourceFields


def composition_envelopes(value, fields=None, *, limit=25):
    fields = fields or SourceFields()
    items = value if isinstance(value, list) else [value]
    output = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("Use canonical composition envelopes or an ehr_id/compositions patient package")
        if "compositions" in item:
            patient = item.get("ehr_id")
            if not patient or not isinstance(item["compositions"], list) or not item["compositions"]:
                raise ValueError("A patient package requires ehr_id and a non-empty compositions array")
            children = item["compositions"]
        else:
            patient, children = None, [item]
        for child in children:
            if not isinstance(child, dict) or "compositions" in child:
                raise ValueError("Patient packages contain composition envelopes, not nested packages")
            row = deepcopy(child)
            if patient is not None:
                if row.get(fields.patient_id) not in (None, patient):
                    raise ValueError("Composition EHR identity conflicts with its patient package")
                row[fields.patient_id] = patient
            if any(row.get(k) is None for k in (fields.composition_id, fields.patient_id, fields.version, fields.canonical)):
                raise ValueError("Preserve composition ID, EHR ID, source version and canonicalJSON")
            if not isinstance(row[fields.canonical], dict) or row[fields.canonical].get("_type") != "COMPOSITION":
                raise ValueError("canonicalJSON must contain an openEHR COMPOSITION")
            output.append(row)
            if len(output) > limit:
                raise ValueError(f"Process at most {limit} compositions per bounded request")
    if not output:
        raise ValueError("Provide at least one composition")
    return output
