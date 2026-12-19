"""``kehrnel dicom``: the DICOMweb domain API from the command line.

The commands mirror ``/api/domains/dicom/dicomweb`` (QIDO-RS search and
WADO-RS metadata). Strategy operations such as ingest, rules and synthetic
data run through ``kehrnel run <op> --domain dicom`` and ``/api/strategies/dicom/tiered_store``.
"""
from __future__ import annotations

import urllib.parse
from typing import List, Optional

import typer

DICOM_HELP = """DICOMweb (PS3.18) search and metadata for the active environment.

[bold]Examples[/bold]
  kehrnel dicom capabilities --env dev
  kehrnel dicom search studies -q StudyDate=20260301-20260331 -q ModalitiesInStudy=MR
  kehrnel dicom search instances --study 2.25.1 --include ImageLaterality
  kehrnel dicom metadata 2.25.1 --series 2.25.1.1
"""

dicom_app = typer.Typer(help=DICOM_HELP, rich_markup_mode="rich")

LEVELS = ("studies", "series", "instances")


def _call(path: str, params: list[tuple[str, str]], environment: Optional[str],
          runtime_url: Optional[str], api_key: Optional[str]) -> None:
    from kehrnel.cli import unified as cli

    base = cli._resolve_runtime_url(runtime_url)
    if not base:
        raise typer.BadParameter("No runtime URL configured. Set it with `kehrnel setup` or pass --runtime-url.")
    env_id = cli._require_env(environment)
    query = urllib.parse.urlencode(params)
    url = f"{base.rstrip('/')}/api/domains/dicom/dicomweb/{path.lstrip('/')}" + (f"?{query}" if query else "")
    status, body, content_type = cli._http_raw(
        "GET", url, cli._resolve_api_key(api_key), accept="application/dicom+json",
        headers={"x-active-env": env_id},
    )
    cli._emit_json({"status": status, "environment": env_id,
                    "response": cli._decode_response_body(body, content_type)})
    raise typer.Exit(0 if status < 400 else 1)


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
