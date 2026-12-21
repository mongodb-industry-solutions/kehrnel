"""Supported Python boundary for analytics workers; no Kafka, Spark or HTTP runtime.

Construct one client per worker from an approved, immutable configuration and its
MongoDB handles. Callers own durable capture, checkpoints and patient merge maps.
"""

from kehrnel.engine.domains.openehr.analytics.converter import Converter, SourceFields, source_id
from kehrnel.engine.domains.openehr.analytics.rules import RuleSet
from kehrnel.engine.domains.openehr.analytics.store import MongoProjectionStore
from kehrnel.engine.domains.openehr.analytics.source import SourceError

__all__ = ["AnalyticsClient"]


class AnalyticsClient:
    def __init__(self, converter, store):
        if converter.namespace != store.namespace:
            raise ValueError("Converter and target must have the same source namespace")
        self.converter, self.store = converter, store

    @classmethod
    def from_config(cls, config, database, *, source_database=None):
        """Build from the HDL worker configuration; credentials remain caller-owned.

        IBM dictionaries must be pinned in config.source, or loaded once from the
        supplied source_database. Pin them before retaining a replayable release.
        This constructor never provisions indexes or mutates either database.
        """
        from kehrnel.engine.domains.openehr.analytics.profiles import load_ibm_decoder, pinned_decoder

        if database.name != config["database"]:
            raise ValueError("Bind the configured analytics database")
        source = config["source"]
        if source.get("database") == database.name:
            raise ValueError("Use a separate analytics database")
        decoder = None
        if source["format"] == "ibm":
            if "codes" in source or "shortcuts" in source:
                decoder = pinned_decoder(source)
            elif source_database is not None:
                if source.get("database") and source_database.name != source["database"]:
                    raise ValueError("Bind the configured source database")
                decoder = load_ibm_decoder(source_database, {}, source)
            else:
                raise ValueError("Pin IBM dictionaries or provide the source database")
        elif source["format"] != "canonical":
            raise ValueError("Unsupported configured source format")
        return cls(
            Converter(RuleSet.compile(config["rules"]),
                      source_namespace=config["source_namespace"],
                      fields=SourceFields(**source.get("fields", {})), decoder=decoder),
            MongoProjectionStore(database, source_namespace=config["source_namespace"],
                                 prefix=config.get("collection_prefix", "analytics_"),
                                 max_facts=config.get("max_transaction_facts", 50000),
                                 max_bytes=config.get("max_transaction_bytes", 33554432),
                                 rollup_partitions=config.get("rollup_partitions", 64),
                                 sharding=config.get("sharding")),
        )

    def process_event(self, event, *, rule_revision=None):
        """Process a composition event, or a separately serialized resolved MERGE."""
        if event.get("method") == "MERGE":
            return self.merge_patients(event["ehrId"], event["targetEhrId"])
        return self.process_batch([event], rule_revision=rule_revision)[0]

    def process_batch(self, events, *, rule_revision=None):
        """Process composition events in bounded transactions, preserving result order.

        Each event contains method, composition and stable accepted_at from the
        durable event log. BSON UUIDs/dates must already be decoded. An individual
        source error or content conflict is returned; infrastructure failures raise
        so the caller cannot accidentally acknowledge uncommitted data. MERGEs must
        run separately, after the caller has drained ALL composition writers.
        """
        results, batch, positions = [], [], []
        size, facts = 0, 0

        def flush():
            if batch:
                for position, result in zip(positions, self.store.write_batch(batch)):
                    results[position].update(result)
                batch.clear()
                positions.clear()

        for event in events:
            position = len(results)
            result = {"index": position, "composition_id": None}
            results.append(result)
            try:
                method = event.get("method")
                if method not in ("CREATE", "UPDATE", "DELETE", "HARD_DELETE"):
                    raise SourceError("Expected CREATE, UPDATE, DELETE or HARD_DELETE; run MERGE separately")
                document = event["composition"]
                result["composition_id"] = source_id(document.get(self.converter.fields.composition_id))
                projection = self.converter.convert(document, accepted_at=event["accepted_at"],
                                                    rule_revision=rule_revision,
                                                    deleted=method in ("DELETE", "HARD_DELETE"))
                length = self.store.projection_bytes(projection)
                count = len(projection.facts)
                if length > self.store.max_bytes or count > self.store.max_facts:
                    raise SourceError("One composition exceeds the transaction budget")
            except (SourceError, ValueError, KeyError, TypeError) as exc:
                result.update(decision="error", status="rejected", facts=0,
                              error=str(exc), error_type=type(exc).__name__)
                continue
            if batch and (len(batch) >= 128 or size + length > self.store.max_bytes
                          or facts + count > self.store.max_facts
                          or any(p.composition_id == projection.composition_id for p in batch)):
                flush()
                size, facts = 0, 0
            batch.append(projection)
            positions.append(position)
            size += length
            facts += count
        flush()
        return results

    def merge_patients(self, source_id, target_id, *, batch_size=500):
        return self.store.merge_patients(source_id, target_id, batch_size=batch_size)

    def upsert_patient(self, document):
        return self.store.upsert_patient(document)
