# Strategy Synthetic And Job Endpoints

## Strategy synthetic

- `POST /api/strategies/openehr/rps_dual/synthetic/generate`
- `GET /api/strategies/openehr/rps_dual/synthetic/stats`

## Environment-scoped synthetic jobs

- `GET /environments/{env_id}/synthetic/jobs`
- `POST /environments/{env_id}/synthetic/jobs`
- `GET /environments/{env_id}/synthetic/jobs/{job_id}`
- `POST /environments/{env_id}/synthetic/jobs/{job_id}/cancel`

## Universal runtime execution

- `POST /environments/{env_id}/run` with `operation=synthetic_generate_batch`

These APIs power sampling and synthetic data generation workflows.


## Job resource protection

The selected strategy variant and data store are carried into the worker. Generation uses that store's pinned configuration release and retains the job ID for resource provenance. Disabled environments, unready stores and production-store restrictions remain enforced.

Environment-scoped jobs execute in a fresh spawned process. The worker receives
only its selected activation, manifest and resolved bindings through private IPC;
it does not inherit the API's database clients or mutable runtime caches. The
worker exits after each job, so retained objects and allocator arenas are released
by the operating system. Request payloads are replaced with summaries in job
history, and completed task/cancellation handles are removed.

Synchronous `synthetic_generate_batch` operations, including planning previews,
and `rebuild_slim_search_collection` use the same process isolation and admission
budget when called through the API runtime. The older strategy-specific
`/synthetic/generate` endpoint retains its existing maximum of 100 records and
request-based execution; use environment-scoped jobs for bulk generation.

| Server setting | Default | Meaning |
| --- | --- | --- |
| `KEHRNEL_JOB_MAX_RUNNING` | `1` | Concurrent isolated operations per API process; excess work is rejected rather than queued in memory. |
| `KEHRNEL_JOB_MEMORY_MB` | `512` | Worker RSS ceiling in MiB, sampled during execution. Linux also enforces an address-space ceiling at four times this value. |
| `KEHRNEL_JOB_TIMEOUT_SECONDS` | `900` | Wall-clock execution deadline; expiry stops and reaps the worker. |
| `KEHRNEL_JOB_HISTORY_LIMIT` | `50` | Completed summaries/results retained in API memory. Persisted individual jobs remain retrievable. |

Completed history also has a 4 MiB serialized-size budget. Inputs and IPC messages are limited to 1 MiB. Job lists return the latest 100
summaries, with `result: null`; retrieve an individual job for its result. Database
history listing excludes old request payloads and results before materializing
records, so opening the history page cannot reload all previous job inputs.

Admission checks available Linux host/cgroup memory and reserves 256 MiB of
headroom in addition to worker budgets. `JOBS_BUSY` returns HTTP 429 and
`JOB_MEMORY_PRESSURE` returns HTTP 503; the job endpoint includes
`Retry-After: 30`. Retry admission with backoff. Do not automatically resubmit a
job that already started: cancellation, timeouts, memory limits and failures can
leave successfully written batches in the target database.

Running jobs remain owned by their API process. Cancellation must reach that
owner; another worker returns `JOB_OWNER_UNAVAILABLE` instead of claiming that
work has stopped. This is not a distributed durable queue, and interrupted jobs
are not automatically replayed. Use a single API worker or sticky routing for job
control. Replica/worker counts multiply concurrency budgets.

## Deployment and operations

The API Compose services and EC2 release override apply a 1536 MiB memory ceiling,
one CPU, a 256-process limit, an init process, and `restart: unless-stopped`.
The memory-plus-swap ceiling equals the memory ceiling, preventing job-related
swap growth. Local Compose supports `KEHRNEL_CONTAINER_MEMORY_LIMIT` and
`KEHRNEL_CONTAINER_CPUS`; the EC2 release profile deliberately pins its reviewed
limits. The Kanopy profile reserves 512 MiB and limits the pod to 1536 MiB and one
CPU. Check aggregate UI/API/OS headroom before increasing these settings.

Container limits are the hard protection against rapid allocations between RSS
samples. An OOM exit can still interrupt the API; the restart policy restores the
service after process failure, but does not restart a merely unhealthy container.
The EC2 override includes these settings even when the instance's base Compose
checkout has not been updated.

Collect `kehrnel.jobs` lifecycle logs centrally. They include opaque job IDs,
status, worker RSS and duration without logging bindings or clinical payloads.
Monitor and alert on:

- Public availability and `/api/healthz`, requiring healthy JSON; alert after two
  consecutive one-minute failures, separately from EC2 system checks.
- Host available memory, used-memory percentage, paging, disk latency/queue and
  disk capacity. Begin with a warning at 85% used memory and urgent at 90%, then
  tune against the measured baseline.
- Both containers' RSS, restarts, OOM events and health; alert on every OOM exit.
- Job failures/timeouts, peak worker RSS, duration and repeated admission failures.

Use the [CloudWatch agent example](https://github.com/mongodb-industry-solutions/kehrnel/blob/staging/docs/examples/synthetic-host-monitoring.json)
as a starting point for host memory and disk collection. Installing the agent,
enabling ALB logs, creating alarms, choosing notification recipients and testing
delivery remain deployment-operator steps; merging this code does not enable them
in AWS. Preserve logs and process/container metrics before restarting when possible.

Before promotion, run the worker lifecycle tests and the MongoDB-backed synthetic
job/preview test. After deployment, verify effective container limits and restart
policy, run a small job in an approved test environment, and confirm the worker
PID disappears and API RSS returns near baseline. Never reproduce memory pressure
or load-test the shared production host.
