import pytest
from ._query_fixture import CENTRE, FROM, PREDICATE, compile_query, find_parts


@pytest.mark.asyncio
async def test_cross_patient_search_and_automatic_lookup():
    plan = await compile_query(f"SELECT {CENTRE} AS Centro {FROM} WHERE {PREDICATE}", indexed=True)
    pipeline = plan.plan["pipeline"]
    clauses = list(find_parts(pipeline[0]["$search"], "embeddedDocument"))
    assert len(clauses) == 2
    for clause in clauses:
        parts = clause["operator"]["compound"]["must"]
        assert parts[0]["regex"]["path"] == "sn.p"
        assert len(parts) == 2  # path and value stay in the same embedded node
    assert clauses[0]["operator"]["compound"]["must"][1]["equals"]["path"] == "sn.data.v.df.cs"
    assert clauses[1]["operator"]["compound"]["must"][1]["range"]["path"] == "sn.data.time.v"
    assert any("$lookup" in stage for stage in pipeline)
    assert "Centro" in pipeline[-1]["$project"]
