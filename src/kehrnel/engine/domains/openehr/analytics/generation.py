"""Use the existing OPT generator and the analytical projector in one job."""
import asyncio
import inspect
from datetime import datetime, timezone
from uuid import uuid4
from .converter import Converter
from .rules import RuleSet
from kehrnel.engine.core.synthetic_model_catalog import resolve_model_specs


async def generate(ctx, payload, store_factory):
    from kehrnel.engine.strategies.openehr.rps_dual.strategy import _build_canonical_generator_from_model
    if payload.get("generation_mode", "from_models") not in ("auto", "from_models") or payload.get("links"):
        raise ValueError("Analytics synthetic generation uses canonical OPT models without synthetic link rules")
    specs = await resolve_model_specs(ctx.adapters["storage"],
        model_source=payload.get("model_source", {}), requested_models=payload["models"], domain="openehr")
    rules = RuleSet.compile(ctx.config["rules"])
    accepted = datetime.now(timezone.utc)
    converter = Converter(rules, source_namespace=ctx.config["source_namespace"])
    generators = []
    estimated = payload["patient_count"] * sum(spec["max"] for spec in specs)
    if estimated > 10000:
        raise ValueError("Use at most 10,000 generated compositions per interactive job")
    for spec in specs:
        if spec["min"] != spec["max"] or not 1 <= spec["max"] <= 10:
            raise ValueError("Analytics models use a fixed 1–10 compositions per patient")
        rule = rules.select(spec["template_id"], accepted)
        if rule is None:
            raise ValueError("Every generated template requires an effective approved fact rule: " + spec["template_id"])
        generator = _build_canonical_generator_from_model(spec["catalog"])
        if generator is None:
            raise ValueError("The selected model needs its exact OPT")
        generators.append((spec, rule, generator))
    if payload.get("plan_only"):
        return {"ok": True, "estimated_documents": estimated, "database_writes": False}
    store = None if payload.get("dry_run") else store_factory()
    count = facts = 0
    progress = (ctx.meta or {}).get("progress_cb")
    cancel = (ctx.meta or {}).get("should_cancel")
    for patient in range(payload["patient_count"]):
        owner = "synthetic:" + str(uuid4())
        for spec, rule, generator in generators:
            for _ in range(spec["max"]):
                if cancel and cancel():
                    return {"ok": False, "canceled": True, "documents": count, "facts": facts}
                canonical = await asyncio.to_thread(generator)
                template = canonical.get("archetype_details", {}).get("template_id", {}).get("value")
                if template != spec["template_id"]:
                    raise ValueError("Generated canonical template does not match the selected approved OPT")
                source_ids = rule.catalog.templates[template].get("source_template_ids", [])
                document = {"_id": "synthetic:" + str(uuid4()), "ehr_id": owner,
                    "template_name": template, "template_id": source_ids[0] if source_ids else template,
                    "composition_version": 1, "composition_date": accepted,
                    "provider_id": "synthetic", "canonicalJSON": canonical}
                projection = converter.convert(document, accepted_at=accepted)
                if projection.status != "projected":
                    raise ValueError("Generated composition did not satisfy the approved clinical rule; review the OPT/rule preview")
                if store is not None:
                    await asyncio.to_thread(store.write, projection)
                count += 1
                facts += len(projection.facts)
        if progress:
            value = progress(progress=round(100 * (patient + 1) / payload["patient_count"]), phase="generating",
                stats={"patients_created": patient + 1, "documents_created": count, "facts_created": facts})
            if inspect.isawaitable(value):
                await value
    return {"ok": True, "patients_created": payload["patient_count"], "documents_created": count,
            "facts_created": facts, "database_writes": store is not None, "source_writes": False}
