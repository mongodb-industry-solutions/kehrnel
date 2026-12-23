import re
import pytest
from ._query_fixture import compile_query, find_parts


@pytest.mark.asyncio
async def test_patient_root_path_uses_single_elem_match():
    plan = await compile_query("SELECT c/name/value AS name FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = 'p1' AND c/name/value = 'Visit'")
    match = plan.plan["pipeline"][0]["$match"]
    assert list(find_parts(match, "ehr_id")) == ["p1", "p1"]
    nodes = list(find_parts(match, "$elemMatch"))
    assert len(nodes) == 1
    # This fixture explicitly maps canonical value to the stored key v.
    assert nodes[0]["data.name.v"] == "Visit"
    pattern = nodes[0]["p"]["$regex"]
    assert pattern == "^[^:]+$"
    assert re.fullmatch(pattern, "13")
    assert not re.fullmatch(pattern, "14:13")
