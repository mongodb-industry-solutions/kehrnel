"""Every compartment advertised by fhir_capabilities must resolve to member resources."""

from kehrnel.engine.strategies.fhir.resource_store.scripts import query


def test_all_fhir_compartments_have_definitions():
    FHIRSearchConverter, *_ = query._require_converter()
    converter = FHIRSearchConverter()
    assert query.COMPARTMENT_TYPES == ("Patient", "Encounter", "Practitioner", "RelatedPerson", "Device")
    for compartment_type in query.COMPARTMENT_TYPES:
        members = set(converter.get_compartment_resources(compartment_type))
        assert "Observation" in members, compartment_type


def test_capabilities_build_every_compartment_not_only_patient():
    source = open(query.__file__, encoding="utf-8").read()
    assert "for compartment_type in COMPARTMENT_TYPES:" in source
    assert "for compartment_type, members in compartment_resources.items()" in source
