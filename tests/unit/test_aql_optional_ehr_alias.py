from copy import deepcopy
from kehrnel.engine.domains.openehr.aql.aliases import with_ehr_alias
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser


def test_optional_ehr_alias_does_not_collide_or_change_input():
    ast = AQLToASTParser("SELECT __kehrnel_ehr/uid/value FROM EHR[ehr_id/value=$ehrId] CONTAINS COMPOSITION __kehrnel_ehr").parse()
    before = deepcopy(ast)
    normalized = with_ehr_alias(ast)
    assert normalized["from"]["alias"] == "__kehrnel_ehr_"
    assert normalized["from"]["predicate"] == ast["from"]["predicate"]
    assert ast == before
    assert normalized["contains"] == ast["contains"]


def test_explicit_ehr_alias_is_preserved():
    ast = AQLToASTParser("SELECT c/uid/value FROM EHR person CONTAINS COMPOSITION c").parse()
    assert with_ehr_alias(ast) is ast
    assert ast["from"]["alias"] == "person"
