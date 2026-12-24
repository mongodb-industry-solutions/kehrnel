"""Distribution data stays complete, attributed and independently valid."""
import hashlib
from pathlib import Path
import pytest
from kehrnel.engine.domains.openehr.testing import data_root,load_json,query_cases
from kehrnel.api.domains.openehr.validation import validate_rm
from kehrnel.engine.domains.openehr.templates import TemplateParser,kehrnelValidator


def test_every_public_fixture_retains_its_source_digest():
    root=data_root().joinpath('public');manifest=load_json('public/manifest.json')
    for record in [*manifest['compositions'],*manifest['templates']]:
        assert hashlib.sha256(root.joinpath(record['file']).read_bytes()).hexdigest()==record['sha256']
        assert record.get('source')


@pytest.mark.parametrize('record',load_json('queries/catalog.json')['syntheticFixtures'])
def test_synthetic_canonical_compositions_match_their_opt(record):
    original=load_json(record['composition']);validate_rm(original,'Composition')
    validator=kehrnelValidator(TemplateParser(Path(str(data_root().joinpath(record['template'])))))
    assert not [issue for issue in validator.validate(original) if issue.severity.value=='error']


def test_queries_cover_both_scopes_and_all_declared_features():
    cases=query_cases();assert len(cases)==147
    assert len({case['id'] for case in cases})==len(cases)
    for feature in load_json('queries/catalog.json')['coverageMatrix']:
        assert feature['caseIds']
    for scope in ['patient','multi-patient']:
        scoped=[case for case in cases if case['id'].startswith(scope+'-')]
        assert any(case.get('prepared') for case in scoped)
        assert any(case.get('expectedError') for case in scoped)
        assert any('rm-objects' in case['features'] for case in scoped)
        assert any('clock-functions' in case['features'] for case in scoped)
    for case in cases:
        assert data_root().joinpath('queries',case['id']+'.aql').read_text().strip()==case['aql'].strip()
