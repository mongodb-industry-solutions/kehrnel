"""Core synthetic dataset job orchestration."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import hashlib
import json
import logging
import os
from collections import OrderedDict
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.synthetic_worker import SpawnJobExecutor, available_memory_bytes

logger = logging.getLogger("kehrnel.jobs")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class SyntheticJobManager:
    """Bounded job control plane with disposable spawned execution processes.

    The manager is generic and delegates generation logic to strategy ops.
    Job work runs off the API event loop so ``POST /synthetic/jobs`` can
    return HTTP 202 immediately with a ``job_id`` for polling.
    """

    def __init__(self, runtime: StrategyRuntime, store: Any | None = None, *, executor=None, max_running=1, history_limit=50):
        self.runtime = runtime
        self.store = store
        if not isinstance(max_running, int) or max_running < 1 or not isinstance(history_limit, int) or history_limit < 1:
            raise ValueError("Job concurrency and history limits must be positive integers")
        self.executor = executor or SpawnJobExecutor()
        self.max_running = max_running
        self.history_limit = history_limit
        self._active: set[str] = set()
        self._closing = False
        self._owner = str(uuid.uuid4())
        self._jobs: Dict[str, Dict[str, Any]] = OrderedDict()
        self._tasks: Dict[str, asyncio.Task] = {}
        self._cancel_events: Dict[str, threading.Event] = {}
        self._lock = asyncio.Lock()
        self._main_loop: asyncio.AbstractEventLoop | None = None
        runtime.synthetic_job_runner = self.run_inline

    @classmethod
    def from_environment(cls, runtime, store=None):
        return cls(runtime, store, executor=SpawnJobExecutor(
            memory_mb=int(os.getenv("KEHRNEL_JOB_MEMORY_MB", "512")),
            timeout_seconds=int(os.getenv("KEHRNEL_JOB_TIMEOUT_SECONDS", "900")),
        ), max_running=int(os.getenv("KEHRNEL_JOB_MAX_RUNNING", "1")),
            history_limit=int(os.getenv("KEHRNEL_JOB_HISTORY_LIMIT", "50")))

    async def _reserve(self, identifier, payload):
        if len(json.dumps(payload, allow_nan=False).encode()) > 1024 * 1024:
            raise KehrnelError(code="JOB_PAYLOAD_TOO_LARGE", status=413, message="Job input exceeds 1 MiB")
        async with self._lock:
            if self._closing or len(self._active) >= self.max_running:
                raise KehrnelError(code="JOBS_BUSY", status=429, message="Job capacity is busy; retry later")
            available = available_memory_bytes()
            required = (len(self._active) + 1) * getattr(self.executor, "memory_bytes", 0) + 256 * 1024 * 1024
            if available is not None and available < required:
                raise KehrnelError(code="JOB_MEMORY_PRESSURE", status=503, message="Insufficient memory headroom to start a job")
            self._active.add(identifier)

    async def _release(self, identifier):
        async with self._lock:
            self._active.discard(identifier)
            self._tasks.pop(identifier, None)
            self._cancel_events.pop(identifier, None)
            completed = [key for key, rec in self._jobs.items() if rec.get("status") in ("completed", "failed", "canceled")]
            sizes = {key: len(json.dumps(self._jobs[key], default=str).encode()) for key in completed}
            total = sum(sizes.values())
            # Count limits alone do not bound histories containing large results.
            while len(completed) > self.history_limit or (total > 4 * 1024 * 1024 and len(completed) > 1):
                oldest = completed.pop(0)
                total -= sizes[oldest]
                self._jobs.pop(oldest, None)

    def _invalidate_after_job(self, env_id):
        invalidate = getattr(self.runtime, "invalidate_env_cache", None)
        if invalidate:
            # The worker can have persisted dictionary changes even on partial failure.
            invalidate(env_id, dict_only=True)

    async def run_inline(self, *, env_id, domain, op, payload, data_store=None, activation_precondition=None):
        identifier = str(uuid.uuid4())
        await self._reserve(identifier, payload)
        try:
            async def ignore_progress(**values):
                pass
            result, stats = await self.executor.run(self.runtime, env_id=env_id, domain=domain, op=op,
                payload=payload, data_store=data_store, activation_precondition=activation_precondition,
                progress_cb=ignore_progress, should_cancel=lambda: self._closing)
            logger.info("synthetic_job %s", json.dumps({"event": "inline_finished", "job_id": identifier, **stats}))
            return result
        finally:
            self._invalidate_after_job(env_id)
            await self._release(identifier)

    async def shutdown(self):
        self._closing = True
        for event in tuple(self._cancel_events.values()):
            event.set()
        await asyncio.gather(*tuple(self._tasks.values()), return_exceptions=True)
        close = getattr(self.store, "close", None)
        if close:
            await asyncio.to_thread(close)


    async def recover_incomplete_jobs(self, *, retry: bool = False) -> Dict[str, int]:
        """Recover persisted work after process restart.

        The safe default records interrupted jobs as failed. Deployments whose
        strategy operations are idempotent can request retry, preserving the
        original job id and payload for audit continuity.
        """

        if not self.store:
            return {"found": 0, "retried": 0, "failed": 0}
        persisted = await asyncio.to_thread(self.store.list, env_id=None, domain=None)
        incomplete = [
            dict(item)
            for item in persisted
            if item.get("status") in {"queued", "running", "canceling"}
        ]
        counts = {"found": len(incomplete), "retried": 0, "failed": 0}
        loop = asyncio.get_running_loop()
        self._main_loop = loop
        for record in incomplete:
            job_id = str(record.get("job_id") or "")
            if not job_id:
                continue
            pin = record.get("activation_precondition")
            if (not retry or not isinstance(record.get("payload"), dict)
                    or isinstance(record.get("request"), dict)
                    or not isinstance(pin, dict)
                    or any(not pin.get(field) for field in (
                        "activationId", "strategyId", "configHash", "manifestDigest", "dataTargetDigest", "effectiveConfigHash"))):
                now = _now_iso()
                record.update(
                    status="failed",
                    phase="interrupted",
                    completed_at=record.get("completed_at") or now,
                    updated_at=now,
                    error={
                        "code": "JOB_INTERRUPTED",
                        "message": "Worker restarted before the job completed.",
                    },
                )
                await asyncio.to_thread(self.store.upsert, record)
                counts["failed"] += 1
                continue
            payload = record["payload"]
            try:
                await self._reserve(job_id, payload)
            except KehrnelError as error:
                record.update(status="failed", phase="interrupted", updated_at=_now_iso(),
                    completed_at=_now_iso(), error={"code": error.code, "message": str(error)})
                await asyncio.to_thread(self.store.upsert, record)
                counts["failed"] += 1
                continue
            record.update(status="queued", phase="recovered", progress=0, updated_at=_now_iso())
            public = self._public(record)
            record["payload"], record["request"] = public["payload"], public["request"]
            async with self._lock:
                self._jobs[job_id] = record
                self._cancel_events[job_id] = threading.Event()
            await self._persist_upsert(record)
            async with self._lock:
                self._tasks[job_id] = loop.create_task(
                    self._run_job_wrapper(
                        job_id=job_id,
                        env_id=str(record.get("env_id") or ""),
                        domain=str(record.get("domain") or ""),
                        op=str(record.get("op") or ""),
                        payload=payload,
                    )
                )
            counts["retried"] += 1
        return counts

    async def create_job(
        self,
        *,
        env_id: str,
        domain: str,
        op: str,
        payload: Dict[str, Any],
        metadata: Dict[str, Any] | None = None,
        requested_by: str | None = None,
        requester_id: str | None = None,
        team_id: str | None = None,
        activation_precondition: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        prepared = await self.runtime.prepare_synthetic_job(
            env_id=env_id, domain=domain, op=op, payload=payload,
            data_store=(metadata or {}).get("data_store"),
            activation_precondition=activation_precondition,
        )
        domain = prepared["domain"]
        job_id = str(uuid.uuid4())
        await self._reserve(job_id, payload)
        now = _now_iso()
        rec = {
            "job_id": job_id,
            "type": "synthetic",
            "worker_owner": self._owner,
            "env_id": env_id,
            "domain": domain,
            "op": op,
            "status": "queued",
            "phase": "queued",
            "progress": 0,
            "requested_by": self._redact_requester(requested_by),
            "requester_id": (requester_id or "").strip() or None,
            "team_id": (team_id or "").strip() or None,
            "payload": payload,
            "result": None,
            "error": None,
            "stats": {},
            "source_database": (
                payload.get("source_database")
                or payload.get("source_db")
                or payload.get("sourceDatabase")
            ),
            "source_collection": payload.get("source_collection") or payload.get("sourceCollection"),
            "target_database": (metadata or {}).get("target_database"),
            # Data store chosen when the job was created; the worker runs outside
            # the request, so it is passed to dispatch explicitly.
            "data_store": prepared["data_store"],
            "activation_precondition": deepcopy(prepared["activation_precondition"]),
            "target_collections": (metadata or {}).get("target_collections"),
            "model_source": (metadata or {}).get("model_source"),
            "created_at": now,
            "updated_at": now,
            "started_at": None,
            "completed_at": None,
        }
        public = self._public(rec)
        # Persist and retain summaries, never the submitted models/compositions.
        rec["payload"], rec["request"] = public["payload"], public["request"]
        loop = asyncio.get_running_loop()
        self._main_loop = loop
        async with self._lock:
            self._jobs[job_id] = rec
            cancel_event = threading.Event()
            self._cancel_events[job_id] = cancel_event
        # Persist queued state before a worker can publish a newer status.
        try:
            await self._persist_upsert(rec)
        except BaseException:
            await self._release(job_id)
            self._jobs.pop(job_id, None)
            raise
        async with self._lock:
            self._tasks[job_id] = loop.create_task(
                self._run_job_wrapper(
                    job_id=job_id,
                    env_id=env_id,
                    domain=domain,
                    op=op,
                    payload=payload,
                )
            )
        return self._public(rec)

    async def _run_job_wrapper(
        self,
        *,
        job_id: str,
        env_id: str,
        domain: str,
        op: str,
        payload: Dict[str, Any],
    ) -> None:
        # Yield so create_job can finish and the HTTP 202 response is sent first.
        try:
            await asyncio.sleep(0)
            await self._run_job(job_id=job_id, env_id=env_id, domain=domain, op=op, payload=payload)
        except asyncio.CancelledError:
            event = self._cancel_events.get(job_id)
            if event:
                event.set()
            await self._patch(job_id, status="canceled", phase="canceled", progress=100,
                completed_at=_now_iso(), error={"code": "JOB_CANCELED", "message": "Job canceled; worker stopped"})
            raise
        finally:
            self._invalidate_after_job(env_id)
            await self._release(job_id)

    async def _run_job(self, *, job_id: str, env_id: str, domain: str, op: str, payload: Dict[str, Any]) -> None:
        main_loop = self._main_loop or asyncio.get_running_loop()
        cancel_event = self._cancel_events.get(job_id) or threading.Event()

        async def progress_cb(
            *,
            progress: int | None = None,
            phase: str | None = None,
            stats: Dict[str, Any] | None = None,
        ):
            patch: Dict[str, Any] = {"updated_at": _now_iso()}
            if progress is not None:
                patch["progress"] = max(0, min(100, int(progress)))
            if phase:
                patch["phase"] = str(phase)
            if stats:
                current = (self._jobs.get(job_id) or {}).get("stats") or {}
                patch["stats"] = {**current, **stats}
            if asyncio.get_running_loop() is main_loop:
                await self._patch(job_id, **patch)
                return
            fut = asyncio.run_coroutine_threadsafe(self._patch(job_id, **patch), main_loop)
            await asyncio.wrap_future(fut)

        def should_cancel() -> bool:
            return cancel_event.is_set()

        data_store = (self._jobs.get(job_id) or {}).get("data_store")
        logger.info("synthetic_job %s", json.dumps({"event": "started", "job_id": job_id}))
        try:
            if cancel_event.is_set():
                raise KehrnelError(code="JOB_CANCELED", status=499, message="Queued job canceled before execution")
            await self._patch(job_id, status="running", phase="starting", progress=1, started_at=_now_iso())
            result, worker_stats = await self.executor.run(self.runtime, env_id=env_id, domain=domain, op=op,
                payload=payload, data_store=data_store, job_id=job_id,
                activation_precondition=deepcopy((self._jobs.get(job_id) or {}).get("activation_precondition")),
                progress_cb=progress_cb, should_cancel=should_cancel)
            await self._patch(job_id, stats={**(self._jobs[job_id].get("stats") or {}), **worker_stats})
            if cancel_event.is_set():
                await self._patch(
                    job_id,
                    status="canceled",
                    phase="canceled",
                    progress=100,
                    completed_at=_now_iso(),
                    updated_at=_now_iso(),
                    error="Canceled",
                )
                return
            await self._patch(
                job_id,
                status="completed",
                phase="completed",
                progress=100,
                completed_at=_now_iso(),
                updated_at=_now_iso(),
                result=result,
                source_database=(result or {}).get("source_database") if isinstance(result, dict) else None,
                source_collection=(result or {}).get("source_collection") if isinstance(result, dict) else None,
                target_database=(result or {}).get("target_database") if isinstance(result, dict) else None,
                target_collections=(
                    ((result or {}).get("target_collections") or (result or {}).get("target"))
                    if isinstance(result, dict)
                    else None
                ),
                model_source=(result or {}).get("model_source") if isinstance(result, dict) else None,
            )
        except KehrnelError as exc:
            status = "canceled" if exc.code in ("JOB_CANCELED", "CANCELED") or cancel_event.is_set() else "failed"
            phase = "canceled" if status == "canceled" else "failed"
            await self._patch(
                job_id,
                status=status,
                phase=phase,
                completed_at=_now_iso(),
                updated_at=_now_iso(),
                error={"code": exc.code, "message": str(exc), "details": exc.details},
                stats={**(self._jobs[job_id].get("stats") or {}), **((exc.details or {}).get("worker") or {})},
            )
        except Exception as exc:
            await self._patch(
                job_id,
                status="failed",
                phase="failed",
                completed_at=_now_iso(),
                updated_at=_now_iso(),
                error={"code": "INTERNAL_ERROR", "message": f"Job failed ({type(exc).__name__})"},
            )

        finally:
            rec = self._jobs.get(job_id) or {}
            logger.info("synthetic_job %s", json.dumps({"event": "finished", "job_id": job_id,
                "status": rec.get("status"), "error_code": (rec.get("error") or {}).get("code") if isinstance(rec.get("error"), dict) else None,
                "worker_peak_rss_bytes": (rec.get("stats") or {}).get("worker_peak_rss_bytes"),
                "duration_seconds": (rec.get("stats") or {}).get("duration_seconds")}))

    async def _patch(self, job_id: str, **patch: Any) -> None:
        async with self._lock:
            rec = self._jobs.get(job_id)
            if not rec:
                return
            rec.update(patch)
            rec["updated_at"] = patch.get("updated_at") or _now_iso()
            self._jobs[job_id] = rec
        await self._persist_patch(job_id, rec)

    async def get_job(self, job_id: str) -> Dict[str, Any] | None:
        async with self._lock:
            rec = self._jobs.get(job_id)
        if rec:
            return self._public(rec)
        if self.store:
            try:
                persisted = await asyncio.to_thread(self.store.get, job_id)
                if persisted:
                    return self._public(persisted)
            except Exception:
                return None
        return None

    async def list_jobs(self, env_id: str | None = None, domain: str | None = None) -> list[Dict[str, Any]]:
        items: list[Dict[str, Any]]
        if self.store:
            try:
                items = await asyncio.to_thread(self.store.list, env_id=env_id, domain=domain)
            except Exception:
                async with self._lock:
                    items = list(self._jobs.values())
        else:
            async with self._lock:
                items = list(self._jobs.values())
        # Overlay in-memory records (active updates can be fresher than persisted state).
        async with self._lock:
            for jid, mem in self._jobs.items():
                items = [j for j in items if j.get("job_id") != jid]
                items.append(mem)
        if env_id:
            items = [j for j in items if j.get("env_id") == env_id]
        if domain:
            items = [j for j in items if str(j.get("domain") or "").lower() == str(domain).lower()]
        items.sort(key=lambda j: j.get("created_at") or "", reverse=True)
        summaries = [self._public(j) for j in items[:100]]
        for summary in summaries:
            summary["result"] = None  # Fetch the individual job for its bounded result.
        return summaries

    async def cancel_job(self, job_id: str) -> Dict[str, Any]:
        # Never claim that another API worker's process has been stopped.
        persisted = await asyncio.to_thread(self.store.get, job_id) if self.store and job_id not in self._jobs else None
        async with self._lock:
            rec = self._jobs.get(job_id) or persisted
            if not rec:
                raise KehrnelError(code="JOB_NOT_FOUND", status=404, message=f"Job {job_id} not found")
            if rec.get("status") not in ("completed", "failed", "canceled") and rec.get("worker_owner") != self._owner:
                raise KehrnelError(code="JOB_OWNER_UNAVAILABLE", status=409, message="Cancellation must reach the API worker that owns this job")

            status = rec.get("status")
            if status in ("completed", "failed", "canceled"):
                return self._public(rec)

            task = self._tasks.get(job_id)
            ev = self._cancel_events.get(job_id)
            if ev is None:
                ev = threading.Event()
                self._cancel_events[job_id] = ev
            ev.set()

            # If there is no in-memory task (or it has already finished), treat the job as
            # effectively canceled. This prevents a persisted job from remaining "canceling"
            # across restarts.
            if task is None or task.done():
                now = _now_iso()
                rec["status"] = "canceled"
                rec["phase"] = "canceled"
                rec["progress"] = 100
                rec["completed_at"] = rec.get("completed_at") or now
                rec["updated_at"] = now
                rec["error"] = rec.get("error") or "Canceled"
                self._jobs[job_id] = rec
                self._tasks.pop(job_id, None)
            else:
                rec["status"] = "canceling"
                rec["phase"] = "canceling"
                rec["updated_at"] = _now_iso()
                self._jobs[job_id] = rec

        await self._persist_upsert(rec)
        return self._public(rec)

    async def _persist_upsert(self, rec: Dict[str, Any]) -> None:
        if not self.store:
            return
        try:
            await asyncio.to_thread(self.store.upsert, rec)
        except Exception:
            return

    async def _persist_patch(self, job_id: str, rec: Dict[str, Any]) -> None:
        if not self.store:
            return
        try:
            await asyncio.to_thread(self.store.patch, job_id, rec)
        except Exception:
            return

    def _public(self, rec: Dict[str, Any] | None) -> Dict[str, Any] | None:
        if rec is None:
            return None
        data = dict(rec)
        # Backward/consumer compatibility: expose both keys.
        data["id"] = data.get("job_id")
        # Do not expose requester metadata to API consumers.
        data.pop("requested_by", None)
        data.pop("worker_owner", None)
        data.pop("activation_precondition", None)
        data["requester_id"] = rec.get("requester_id")
        data["team_id"] = rec.get("team_id")
        if not isinstance(rec.get("request"), dict):
            payload = (rec.get("payload") or {}) if isinstance(rec.get("payload"), dict) else {}
            recipe_summary = payload.get("recipe") if isinstance(payload.get("recipe"), dict) else {}
            # Do not echo full payload back for large jobs unless needed by caller.
            data["payload"] = {"keys": sorted(list(payload.keys()))}
            # Expose minimal request summary for UI traceability.
            data["request"] = {
                "patient_count": payload.get("patient_count"),
                "model_count": len(payload.get("models") or []) if isinstance(payload.get("models"), list) else None,
                "plan_only": payload.get("plan_only"),
                "dry_run": payload.get("dry_run"),
                "source_collection": payload.get("source_collection"),
                "model_source": payload.get("model_source") if isinstance(payload.get("model_source"), dict) else None,
                "study_id": payload.get("studyId") or recipe_summary.get("studyId"),
                "profile": payload.get("profile") or recipe_summary.get("profile"),
                "subjects": payload.get("subjects") or recipe_summary.get("subjects"),
                "persist": payload.get("persist"),
                "publish": payload.get("publish"),
            }
            has_models = isinstance(payload.get("models"), list) and len(payload.get("models")) > 0
            has_templates = isinstance(payload.get("templates"), list) and len(payload.get("templates")) > 0
            has_source = bool(payload.get("source_collection"))
            if has_models:
                data["request"]["input_mode"] = "model_catalog"
            elif has_templates:
                data["request"]["input_mode"] = "template_list"
            elif has_source:
                data["request"]["input_mode"] = "source_collection"
            else:
                data["request"]["input_mode"] = "auto"
        if data["request"].get("patient_count") is not None and data.get("patient_count") is None:
            data["patient_count"] = data["request"]["patient_count"]
        result = rec.get("result") if isinstance(rec.get("result"), dict) else {}
        target = result.get("target") if isinstance(result.get("target"), dict) else {}
        source = result.get("source") if isinstance(result.get("source"), dict) else {}
        data["target_database"] = data.get("target_database") or result.get("target_database")
        data["target_collections"] = (
            data.get("target_collections")
            if isinstance(data.get("target_collections"), dict)
            else (
                result.get("target_collections")
                if isinstance(result.get("target_collections"), dict)
                else target
            )
        )
        data["source_database"] = (
            result.get("source_database")
            or source.get("database")
            or data.get("source_database")
        )
        data["source_collection"] = (
            result.get("source_collection")
            or source.get("collection")
            or data.get("source_collection")
        )
        # Backward compatibility for HDL/proxy field names.
        data["targetDatabase"] = data.get("target_database")
        data["targetCollections"] = data.get("target_collections")
        data["sourceDatabase"] = data.get("source_database")
        data["sourceCollection"] = data.get("source_collection")
        return data

    def _redact_requester(self, requester: str | None) -> str | None:
        if not requester:
            return None
        digest = hashlib.sha256(requester.encode("utf-8")).hexdigest()[:12]
        return f"key:{digest}"
