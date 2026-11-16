# Architecture

`pad-sync` is a crawl-and-archive pipeline with three persistent concerns: discovering pad links, deciding what to refresh next, and writing snapshots into the archive git repository.

## Components

- `Bootstrap` loads config, initializes logging, opens the archive repo, and seeds runtime state from git.
- `Coordinator` owns the main async loop and makes the direct function calls that connect graph updates, scheduling, and persistence.
- `Platform adapters` hide backend-specific URL matching, fetch behavior, and markdown extraction.
- `Graph store` keeps the in-memory document graph and metadata needed for scheduling and reachability.
- `Scheduler` assigns refresh times from per-domain and per-backend policy.
- `Fetch workers` run in parallel and return document snapshots plus discovered links.
- `Git writer` is the only component that mutates the archive repo.

## Communication

1. The coordinator asks the scheduler for the next work items and places them on a bounded async job queue.
2. Workers pull jobs from that queue, call the relevant backend adapter, and push results onto a bounded result queue.
3. The coordinator consumes results, updates the graph, derives follow-up work, and forwards file mutations to the git writer.
4. The git writer processes those mutations serially, committing and pushing each markdown change, and keeps the archive repo as the source of truth.
5. On restart, bootstrap reloads the archive repo and reconstructs runtime state from git.

This is not a general event bus. Most coordination is plain async function calls inside the coordinator, with queues only where work must fan out or be serialized.

## Scheduling Policy

- Scheduling is policy-driven rather than fixed to a single cadence.
- The scheduler combines backend-level and domain-level configuration when deciding how aggressively to poll a document.
- Backends can expose their own limits or hints, and domain overrides can tighten or relax them.
- The coordinator only asks for the next candidate; the policy layer decides whether it is eligible now or must be delayed.

## Persistence Model

- The archive repository stores the durable state; there is no separate database.
- Pad content is stored as markdown files, with platform-specific layout handled by the archive repository conventions.
- Runtime scheduling state is ephemeral and rebuilt in memory from the archive repo contents on startup.

## Suggested Rust Layout

- `src/main.rs` entry point and CLI wiring.
- `src/app.rs` top-level bootstrap and coordinator assembly.
- `src/config.rs` config loading and typed scheduling/backend policy.
- `src/graph.rs` graph model and reachability updates.
- `src/scheduler.rs` next-work selection and backoff policy.
- `src/git_store.rs` archive repo reads and writes.
- `src/backends/mod.rs` backend traits such as `PadBackend` and backend registry.
- `src/backends/*` concrete implementations like CodyMD or Etherpad.

## Extension Points

- New pad backends are added by implementing the backend trait and registering the adapter.
- Archive fallback for non-pad links can be inserted behind the same retrieval interface later.
- A read-only web UI can consume the graph and scheduler state without changing the crawl/write pipeline.
- Manual rescheduling can be modeled as an external event into the scheduler.

## Current fetch handling

Each platform scheduler compares fetched frontmatter and Markdown with the archive on disk.
New or changed documents are written, committed, and pushed under the archive write lock;
identical documents leave the file untouched. Document intervals are derived from the
last change's Git committer timestamp and shortest link distance from any root; there
is no document attempt counter. Startup reads those timestamps from each archived
file's latest commit. Successful writes refresh them from Git. Unchanged content and
retrieval errors leave the change timestamp intact, so checks become less frequent
as content ages.

The initial policy uses one quarter of content age multiplied by `min(depth + 1, 32)`.
The same multiplier scales a five-second minimum and a seven-day / 32 maximum, keeping
roots more frequent even at the cap. The deepest documents can reach seven days.
This formula is provisional. URLs without Git history use platform startup time as
the age baseline; their history cannot be recovered after restart.

The scheduler waits until both the document deadline and platform cooldown permit a
fetch. Deadlines use monotonic time; age uses wall time for comparison with Git.
Only pending deadlines and platform failure state are ephemeral.

Successful fetches parse outgoing links into `LinkStore`, including unchanged fetches.
New links are scheduled, removed links stop being monitored when unreachable, and
shortest depths are recomputed across all roots. Graph updates wake platform schedulers
to adjust queued deadlines. Failed retrievals preserve the previous outgoing links.
Unreachable archives are deleted, committed, and pushed by their platform scheduler.
Queued removals recheck root reachability; disabled platforms and shutdown preserve
archives. Schedulers wait for startup graph loading and cycle cleanup to finish, so
startup orphans and disconnected cycles are removed too.

Each platform has an independent cooldown gating all its queued documents. Connection,
timeout, request transport, and response body transport errors, HTTP 408/429, and HTTP
5xx increase that cooldown exponentially: 10, 20, 40, 80, 160, then at most 300 seconds.
A successful fetch or document error resets it to the normal five-second gap. Other
HTTP errors (including 404) and invalid pad payloads do not
increase platform backoff. Fetch logs include URL, platform, failure scope, delay, and
cause. HTTP requests time out after 30 seconds. Cooldowns use monotonic time, remain
in memory, and allow workload updates and cancellation while waiting.

`serve` runs continuously until Ctrl+C, cancellation, or a supervised task failure;
there is no automatic shutdown timer.

Archive write and scheduling Git errors fail the supervised task and produce an
unsuccessful process exit. An external supervisor must restart the service. Startup
fetches and resets the archive to upstream, discarding local changes; rejected pushes
are never force-pushed.
