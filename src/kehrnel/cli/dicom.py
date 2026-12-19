"""``kehrnel dicom``: DICOMweb and the dicom.tiered_store strategy API.

``capabilities``, ``search`` and ``metadata`` mirror ``/api/domains/dicom/dicomweb``
(QIDO-RS search, WADO-RS metadata). ``ingest``, ``synthetic``, ``rules`` and
``summaries`` are thin wrappers over ``/api/strategies/dicom/tiered_store``. Any
other operation runs through ``kehrnel run <op> --domain dicom``.
"""
from __future__ import annotations

import json
import urllib.parse
from pathlib import Path
from typing import List, Optional

import typer

DICOM_HELP = """DICOMweb (PS3.18) search and metadata for the active environment.

[bold]Examples[/bold]
  kehrnel dicom capabilities --env dev
  kehrnel dicom search studies -q StudyDate=20260301-20260331 -q ModalitiesInStudy=MR
  kehrnel dicom search instances --study 2.25.1 --include ImageLaterality
  kehrnel dicom metadata 2.25.1 --series 2.25.1.1
  kehrnel dicom synthetic --modality CT --modality MR --out batch.json
  kehrnel dicom ingest batch.json
  kehrnel dicom rules preview profile.json
  kehrnel dicom summaries query request.json
"""

dicom_app = typer.Typer(help=DICOM_HELP, rich_markup_mode="rich")

LEVELS = ("studies", "series", "instances")


DICOMWEB = "/api/domains/dicom/dicomweb"
STRATEGY = "/api/strategies/dicom/tiered_store"


def _request(method: str, path: str, environment: Optional[str], runtime_url: Optional[str],
             api_key: Optional[str], *, params: list[tuple[str, str]] = (), payload: Optional[dict] = None,
             accept: str = "application/json") -> tuple[int, object, str]:
    from kehrnel.cli import unified as cli

    base = cli._resolve_runtime_url(runtime_url)
    if not base:
        raise typer.BadParameter("No runtime URL configured. Set it with `kehrnel setup` or pass --runtime-url.")
    env_id = cli._require_env(environment)
    query = urllib.parse.urlencode(list(params))
    url = f"{base.rstrip('/')}{path}" + (f"?{query}" if query else "")
    status, body, content_type = cli._http_raw(
        method, url, cli._resolve_api_key(api_key), accept=accept, headers={"x-active-env": env_id},
        body=None if payload is None else json.dumps(payload).encode("utf-8"),
        content_type=None if payload is None else "application/json",
    )
    return status, cli._decode_response_body(body, content_type), env_id


def _emit(status: int, response: object, env_id: str, out: Optional[Path] = None) -> None:
    from kehrnel.cli import unified as cli

    result = {"status": status, "environment": env_id, "response": response}
    if out is not None and status < 400:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(response, indent=2, default=str) + "\n", encoding="utf-8")
        result = {"status": status, "environment": env_id, "output": str(out)}
    cli._emit_json(result)
    raise typer.Exit(0 if status < 400 else 1)


def _call(path: str, params: list[tuple[str, str]], environment: Optional[str],
          runtime_url: Optional[str], api_key: Optional[str]) -> None:
    status, response, env_id = _request("GET", f"{DICOMWEB}/{path.lstrip('/')}", environment, runtime_url,
                                        api_key, params=params, accept="application/dicom+json")
    _emit(status, response, env_id)


def _payload(source: Optional[Path]) -> dict:
    if source is None:
        return {}
    try:
        data = json.loads(source.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise typer.BadParameter(f"{source} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise typer.BadParameter(f"{source} must contain a JSON object.")
    return data


def _strategy(method: str, path: str, payload: Optional[dict], environment, runtime_url, api_key,
              out: Optional[Path] = None) -> None:
    status, response, env_id = _request(method, STRATEGY + path, environment, runtime_url, api_key, payload=payload)
    _emit(status, response, env_id, out)


def search_path(level: str, study: Optional[str], series: Optional[str]) -> str:
    """Return the QIDO-RS path for a level, scoped by study and series."""
    if level not in LEVELS:
        raise typer.BadParameter(f"level must be one of {', '.join(LEVELS)}")
    if series and not study:
        raise typer.BadParameter("--series needs --study")
    if level == "studies":
        if study:
            raise typer.BadParameter("search studies takes filters, not --study; use -q StudyInstanceUID=...")
        return "studies"
    if level == "series":
        if series:
            raise typer.BadParameter("search series takes --study only")
        return f"studies/{study}/series" if study else "series"
    if series:
        return f"studies/{study}/series/{series}/instances"
    return f"studies/{study}/instances" if study else "instances"


def search_params(filters: List[str], include: List[str], limit: Optional[int],
                  offset: Optional[int]) -> list[tuple[str, str]]:
    """Turn ``-q key=value`` filters and paging options into query parameters."""
    params: list[tuple[str, str]] = []
    for item in filters:
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise typer.BadParameter(f"filter {item!r} must look like Keyword=value")
        params.append((key.strip(), value))
    if include:
        params.append(("includefield", ",".join(include)))
    if limit is not None:
        params.append(("limit", str(limit)))
    if offset is not None:
        params.append(("offset", str(offset)))
    return params


def metadata_path(study: str, series: Optional[str], instance: Optional[str]) -> str:
    if instance and not series:
        raise typer.BadParameter("--instance needs --series")
    path = f"studies/{study}"
    if series:
        path += f"/series/{series}"
    if instance:
        path += f"/instances/{instance}"
    return path + "/metadata"


@dicom_app.command("capabilities")
def capabilities(
    environment: Optional[str] = typer.Option(None, "--env"),
    runtime_url: Optional[str] = typer.Option(None, "--runtime-url"),
    api_key: Optional[str] = typer.Option(None, "--api-key"),
):
    """Show the supported DICOMweb services, query keys and limits."""
    _call("capabilities", [], environment, runtime_url, api_key)


@dicom_app.command("search")
def search(
    level: str = typer.Argument(..., help="studies, series or instances"),
    study: Optional[str] = typer.Option(None, "--study", help="StudyInstanceUID scope"),
    series: Optional[str] = typer.Option(None, "--series", help="SeriesInstanceUID scope"),
    filters: List[str] = typer.Option([], "-q", "--filter", help="Keyword=value, repeatable"),
    include: List[str] = typer.Option([], "--include", help="includefield keyword or tag, or 'all'"),
    limit: Optional[int] = typer.Option(None, "--limit"),
    offset: Optional[int] = typer.Option(None, "--offset"),
    environment: Optional[str] = typer.Option(None, "--env"),
    runtime_url: Optional[str] = typer.Option(None, "--runtime-url"),
    api_key: Optional[str] = typer.Option(None, "--api-key"),
):
    """QIDO-RS search at the studies, series or instances level."""
    _call(search_path(level, study, series), search_params(filters, include, limit, offset),
          environment, runtime_url, api_key)


@dicom_app.command("metadata")
def metadata(
    study: str = typer.Argument(..., help="StudyInstanceUID"),
    series: Optional[str] = typer.Option(None, "--series"),
    instance: Optional[str] = typer.Option(None, "--instance", help="SOPInstanceUID"),
    environment: Optional[str] = typer.Option(None, "--env"),
    runtime_url: Optional[str] = typer.Option(None, "--runtime-url"),
    api_key: Optional[str] = typer.Option(None, "--api-key"),
):
    """WADO-RS metadata (DICOM JSON) for a study, series or instance."""
    _call(metadata_path(study, series, instance), [], environment, runtime_url, api_key)


# Strategy API wrappers ----------------------------------------------------------

ENV = typer.Option(None, "--env")
RUNTIME = typer.Option(None, "--runtime-url")
KEY = typer.Option(None, "--api-key")
PAYLOAD = typer.Argument(..., exists=True, dir_okay=False, help="JSON request body")


def ingest_batches(data: dict, size: int) -> list[dict]:
    """Studies first, then instances in batches of at most ``size`` documents.

    Other keys (for example the metadata in a ``kehrnel dicom synthetic`` file)
    are ignored, so generated output can be ingested as is.
    """
    if not 1 <= size <= 500:
        raise typer.BadParameter("--batch-size must be between 1 and 500")
    studies, instances = data.get("studies") or [], data.get("instances") or []
    if not studies and not instances:
        raise typer.BadParameter("The file has no studies or instances.")
    batches = [{"studies": studies[i:i + size]} for i in range(0, len(studies), size)]
    return batches + [{"instances": instances[i:i + size]} for i in range(0, len(instances), size)]


@dicom_app.command("ingest")
def ingest(source: Path = PAYLOAD,
           batch_size: int = typer.Option(500, "--batch-size", help="Documents per request (1-500)"),
           environment: Optional[str] = ENV, runtime_url: Optional[str] = RUNTIME, api_key: Optional[str] = KEY):
    """Ingest studies and instances from a JSON file, studies first (dicom_ingest)."""
    results, env_id = [], None
    for batch in ingest_batches(_payload(source), batch_size):
        status, response, env_id = _request("POST", STRATEGY + "/ingest", environment, runtime_url, api_key,
                                            payload=batch)
        if status >= 400:
            _emit(status, {"failedBatch": len(results) + 1, "completedBatches": results, "error": response}, env_id)
        results.append(response)
    _emit(200, {"batches": len(results), "results": results}, env_id)


@dicom_app.command("synthetic")
def synthetic(
    modality: List[str] = typer.Option([], "--modality", help="Repeatable; one study per modality"),
    instances: Optional[int] = typer.Option(None, "--instances", help="Instances per series"),
    series: Optional[int] = typer.Option(None, "--series", help="Series per study"),
    day: Optional[str] = typer.Option(None, "--day", help="Study day, YYYY-MM-DD"),
    persist: bool = typer.Option(False, "--persist", help="Ingest the generated batch"),
    out: Optional[Path] = typer.Option(None, "--out", help="Write the generated batch to this file"),
    environment: Optional[str] = ENV, runtime_url: Optional[str] = RUNTIME, api_key: Optional[str] = KEY,
):
    """Generate synthetic studies, series and headers without pixels (dicom_generate_synthetic)."""
    payload = {key: value for key, value in {
        "modalities": modality or None, "instances": instances, "seriesPerStudy": series,
        "day": day, "persist": persist or None}.items() if value is not None}
    _strategy("POST", "/synthetic", payload, environment, runtime_url, api_key, out)


RULE_ACTIONS = {"catalog": ("GET", "/rules/catalog"), "preview": ("POST", "/rules/preview"),
                "compile": ("POST", "/rules/compile"), "query": ("POST", "/rules/query"),
                "indexes": ("POST", "/rules/indexes"), "backfill-plan": ("POST", "/rules/backfill-plan")}
SUMMARY_ACTIONS = {"catalog": ("GET", "/metadata/catalog"), "rules": ("GET", "/metadata/rules"),
                   **{name: ("POST", f"/metadata/{name}") for name in (
                       "preview", "source", "publish", "search-plan", "apply-search", "query", "rebuild-series")}}


def _action(actions: dict, action: str, source: Optional[Path], environment, runtime_url, api_key) -> None:
    if action not in actions:
        raise typer.BadParameter(f"action must be one of {', '.join(actions)}")
    method, path = actions[action]
    if method == "GET" and source is not None:
        raise typer.BadParameter(f"{action} takes no request body")
    if method == "POST" and source is None:
        raise typer.BadParameter(f"{action} needs a JSON request body file")
    _strategy(method, path, _payload(source) if method == "POST" else None, environment, runtime_url, api_key)


@dicom_app.command("rules")
def rules(
    action: str = typer.Argument(..., help="catalog, preview, compile, query, indexes or backfill-plan"),
    source: Optional[Path] = typer.Argument(None, exists=True, dir_okay=False, help="JSON request body"),
    environment: Optional[str] = ENV, runtime_url: Optional[str] = RUNTIME, api_key: Optional[str] = KEY,
):
    """Rule profiles by modality: preview projections, compile queries, apply indexes, plan backfills."""
    _action(RULE_ACTIONS, action, source, environment, runtime_url, api_key)


@dicom_app.command("summaries")
def summaries(
    action: str = typer.Argument(..., help="catalog, rules, preview, source, publish, search-plan, "
                                           "apply-search, query or rebuild-series"),
    source: Optional[Path] = typer.Argument(None, exists=True, dir_okay=False, help="JSON request body"),
    environment: Optional[str] = ENV, runtime_url: Optional[str] = RUNTIME, api_key: Optional[str] = KEY,
):
    """Study and series metadata summaries and their Atlas Search index."""
    _action(SUMMARY_ACTIONS, action, source, environment, runtime_url, api_key)
