import json
import pytest
from ._query_fixture import CENTRE, FROM, PREDICATE, compile_query


@pytest.mark.asyncio
async def test_vaccination_cross_patient_projection_lookup():
    plan = await compile_query(f"SELECT {CENTRE} AS Centro {FROM} WHERE {PREDICATE}", indexed=True)
    pipeline = plan.plan["pipeline"]
    assert "$search" in pipeline[0]
    assert any("$lookup" in stage for stage in pipeline)
    projection = pipeline[-1]["$project"]["Centro"]
    # Resolve the requested path from hydrated base nodes, not an arbitrary
    # value from the Search candidate document.
    serialized = json.dumps(projection)
    assert '"$cn"' in json.dumps(pipeline,default=str)
    assert '"$__descendant_nodes.d0.data.v.df.cs"' in serialized
    assert '"$__binding_nodes.b1.pi"' in json.dumps(pipeline,default=str)
    assert '"$data.v.df.cs"' not in serialized
