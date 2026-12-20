"""Call once per partition from foreachPartition; do not collect clinical records.

Driver: distribute immutable JSON configuration and disjoint Backfill job specs.
Executor: obtain credentials from the organization's secret provider. Never
broadcast a MongoClient, open cursor, password, or connection string in notebooks.
"""

from kehrnel.engine.domains.openehr.analytics import Backfill, run_backfill
from kehrnel.engine.domains.openehr.analytics.connections import (
    connect,
    create_converter,
)
from kehrnel.engine.domains.openehr.analytics.projection import utc


def process_partition(job_specs, environment, config):
    """environment is resolved locally on the executor, not stored in rule JSON."""
    source_client, target_client, source, store = connect(environment, settings=config)
    try:
        converter = create_converter(
            environment, source, config["rules"], config["source"]
        )
        # The deployment's prepare step creates indexes/collections once, before
        # launching workers. Each worker only reads source and writes projections.
        for spec in job_specs:
            # Spark DataFrame partitions yield Rows; an RDD may yield dictionaries.
            spec = spec.asDict(recursive=True) if hasattr(spec, "asDict") else dict(spec)
            spec["accepted_at"] = utc(spec["accepted_at"])
            for name in ("committed_from", "committed_until"):
                if spec.get(name):
                    spec[name] = utc(spec[name])
            run_backfill(source, store, converter, Backfill(**spec))
    finally:
        source_client.close()
        target_client.close()


def process_composition(document, accepted_at, converter, store):
    """The identical converter handles one new versioned composition."""
    return store.write(converter.convert(document, accepted_at=accepted_at))
