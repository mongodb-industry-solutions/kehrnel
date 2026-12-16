"""Reuse an initialized StrategyRuntime and its connection pools.

See runtime_embed_example.py for registry, activation and adapter setup.
The caller still owns authorization before invoking the embedded runtime.
"""

from kehrnel.engine.core.errors import KehrnelError

AQL = """SELECT c/uid/value AS uid FROM EHR e CONTAINS COMPOSITION c
WHERE e/ehr_id/value = $ehr LIMIT 100"""


async def patient_compositions(runtime, environment_id, patient_ids):
    async def prepare():
        return await runtime.dispatch(
            environment_id,
            "prepare_query",
            {
                "domain": "openehr",
                "aql": AQL,
                "parameterTypes": {"ehr": "identifier"},
            },
        )

    prepared = await prepare()
    for patient_id in patient_ids:
        for attempt in range(2):
            try:
                result = await runtime.dispatch(
                    environment_id,
                    "query",
                    {
                        "domain": "openehr",
                        "preparedQueryId": prepared["preparedQueryId"],
                        "parameters": {"ehr": patient_id},
                    },
                )
                yield (
                    patient_id,
                    result["rows"],
                    result.get("explain", {}).get("timings", {}),
                )
                break
            except KehrnelError as exc:
                if attempt or exc.code not in {
                    "PREPARED_QUERY_NOT_FOUND",
                    "PREPARED_QUERY_STALE",
                }:
                    raise
                prepared = await prepare()
