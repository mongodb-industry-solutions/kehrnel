import json
import pytest
from ._query_fixture import CENTRE, TIME, FROM, compile_query


@pytest.mark.asyncio
async def test_vaccination_patient_projection_shape():
    plan = await compile_query(f"SELECT {CENTRE} AS Centro, {TIME} AS FechaAdmin {FROM} WHERE e/ehr_id/value = 'p1'")
    pipeline = plan.plan["pipeline"]
    assert "$match" in pipeline[0]
    assert not any("$search" in stage or "$lookup" in stage for stage in pipeline)
    projection = pipeline[-1]["$project"]
    assert set(projection) == {"_id", "Centro", "FechaAdmin"}
    assert '"$__descendant_nodes.d0.data.v.df.cs"' in json.dumps(projection["Centro"])
    assert '"$__binding_nodes.b1.pi"' in json.dumps(pipeline,default=str)
    assert '"$__binding_nodes.b2.data.time.v"' in json.dumps(pipeline,default=str)
