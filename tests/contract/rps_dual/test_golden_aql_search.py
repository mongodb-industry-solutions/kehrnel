import pytest
from ._query_fixture import CENTRE, FROM, PREDICATE, compile_query


@pytest.mark.asyncio
@pytest.mark.parametrize("indexed", [False, True])
async def test_cross_patient_policy_selects_exact_base_or_verified_search(indexed):
    plan = await compile_query(f"SELECT {CENTRE} AS Centro {FROM} WHERE {PREDICATE}", indexed=indexed)
    pipeline = plan.plan["pipeline"]
    assert ("$search" in pipeline[0]) == indexed
    assert plan.plan["collection"] == ("compositions_search" if indexed else "compositions_rps")
    assert plan.explain["builder"]["search_policy"] == ("indexed" if indexed else "exact")
    if not indexed:
        assert "$match" in pipeline[0]
        assert not any("$lookup" in stage for stage in pipeline)
