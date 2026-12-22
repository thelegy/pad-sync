# Architecture

`pad-sync` is a crawl-and-archive pipeline with three persistent concerns: discovering pad links, deciding what to refresh next, and writing snapshots into the archive git repository.

A platform is a configured entry in `platforms.toml`, with a backend and a URL
matching regex. Scheduling and backoff are scoped to that platform. There is no
separate shared per-host limiter, so platforms matching the same host have
independent cooldowns.

## Startup and supervision

`pad-sync serve <ARCHIVE_REPO>` requires the path to the archive Git repository.
Use `pad-sync serve .` to select the current directory.

`app::run` creates a `Supervisor` and calls `bootstrap` before running supervised
tasks. Bootstrap opens the archive repository, fetches and hard-resets it to upstream,
loads roots and platform configuration, and creates the platform schedulers and
workload router. It seeds `LinkStore` from roots and archived Markdown links, then
cleans up unreachable links, including disconnected cycles. A shared readiness signal
keeps schedulers from processing work until graph loading and cleanup finish.

The supervisor runs the router and schedulers as async tasks with a shared cancellation
token. Ctrl+C or cancellation requests shutdown; a task error or panic also stops the
service and propagates failure. Shutdown allows five seconds for tasks to finish before
aborting them. Restarting the process is the external supervisor's responsibility.

## Runtime pipeline

`LinkStore` owns the document graph: roots and outgoing links keep document nodes
alive. Updating a document replaces its outgoing links while reusing existing nodes.
Callbacks report changes to the monitored URL set: creating a node adds its URL;
dropping a node removes it. Replacing an edge does not itself emit a callback, and a
URL retained through another incoming link stays monitored. Reachability cleanup
breaks disconnected cycles so their nodes can be dropped too.

1. Bootstrap wires the graph's monitoring callbacks to `Platforms`, which sends URL
   additions and removals through an unbounded workload channel to its supervised
   router. The router matches each URL against platform regexes and forwards it to
   that platform's unbounded workload channel. The router skips URLs without exactly
   one match. It warns for unmatched roots and ambiguous matches. Unmatched external
   links, workload dispatch, and fetch jobs are logged at debug level. Successful
   archive updates, deletions, and migrations are logged at info level after the push.
2. Each enabled platform owns a scheduler with a deadline heap and platform cooldown.
   Disabled platforms have no scheduler. It consumes
   workload updates and graph-change notifications while waiting for the next eligible
   document. Different platforms run concurrently; each scheduler fetches one document
   at a time by directly calling its backend.
3. On a successful fetch, the scheduler parses outgoing links and calls
   `ArchiveRepo::write_document` directly. It then updates `LinkStore` directly,
   including when the archived content was unchanged. Changes to monitored URLs
   trigger workload callbacks; a successful graph update wakes schedulers to recompute
   depth-based deadlines.
   Graph-update failures are logged; retrieval failures preserve prior links and content.
4. Bootstrap excludes `unmatched.md` from discovery and rebuilds it after cleanup.
   A supervised task batches graph updates for two seconds, then regenerates the
   report from reachable URLs. Only changed reports get a separate commit and push.
   Startup reconciles any updates still pending at shutdown.
5. `ArchiveRepo` holds a shared `RwLock<GitRepo>`. Its write lock covers content
   comparison, file mutation, commit, and push, serializing writes across platforms.
   Unchanged documents cause no mutation. Removals are handled by the owning scheduler,
   which rechecks reachability before calling the archive deletion method under the
   same lock. Disabled platforms and shutdown preserve archives.

Fetching, graph updates, and archive writes are direct calls within each scheduler;
there is no coordinator, fetch worker pool, result queue, or dedicated Git writer task.
Workload channels are unbounded and do not provide queue-capacity backpressure.

## Persistence model

- The archive repository holds durable Markdown content and configuration; there is
  no separate database.
- Frontmatter records the source URL and optional title. Platform archive paths are
  derived from the canonical URL by `PlatformInfo::archive_path`. Platform selection
  supplies canonicalization captures; the backend supplies default replacements
  and naming rules. Roots and graph insertions normalize URL aliases before scheduling.
- Startup collects URL and path changes while rebuilding the graph. It commits
  and pushes them together before scheduling begins. Scheduling deadlines and
  platform cooldowns live in memory. Git history supplies change timestamps.
- Each actual Markdown mutation is committed and pushed before its archive operation
  returns. Git failures propagate to the supervisor; pushes are never forced.

## Module layout

- `src/main.rs`: async executable entry point.
- `src/lib.rs`: module exports.
- `src/app.rs`: CLI, logging, shell completions, and service assembly.
- `src/bootstrap.rs`: archive/config loading and initial graph construction.
- `src/supervisor.rs`: task spawning, cancellation, shutdown, and failure propagation.
- `src/url_mapping.rs`: validated regex rewrites and readable path escaping.
- `src/platform.rs`: platform configuration and URL matching, workload routing,
  per-platform schedulers, archive path mapping, and scheduling/backoff policy.
- `src/link_store.rs`: in-memory links, reachability, shortest root depths, and
  monitoring callbacks.
- `src/archive_repo.rs`: archive configuration, frontmatter, document reads/writes,
  and the shared repository lock.
- `src/git_repo.rs`: filesystem and Git operations, including upstream reset and
  change-history lookup.
- `src/backends/mod.rs`: `PadBackend`, backend dispatch/registry, and fetch-failure
  classification.
- `src/backends/etherpad.rs`: the currently implemented Etherpad backend.

Adding a backend requires implementing `PadBackend` and extending `AnyPadBackend`
dispatch and `BackendRegistry` registration. Archive fallback, a web UI, and manual
rescheduling are future possibilities, not current pipeline components.

## Current fetch handling

Each platform scheduler compares fetched frontmatter and Markdown with the archive on disk.
New or changed documents are written, committed, and pushed under the archive write lock;
identical documents leave the file untouched. Document intervals are derived from the
last change's Git committer timestamp and shortest link distance from any root; there
is no document attempt counter. Startup reads those timestamps from each archived
file's latest commit. Successful writes refresh them from Git. Unchanged content and
retrieval errors leave the change timestamp intact, so checks become less frequent
as content ages.

Polling targets are configured per platform in an optional `[platforms.scheduling]`
table. Roots have depth zero; depth one means a direct link from a root, using
the shortest link distance when several paths exist. With defaults, roots are
checked every minute regardless of age. Depth-one pads are checked every two minutes while their last observed change is at
most seven days old. Older depth-one pads use content age divided by 24. Deeper pads
use age divided by 24 multiplied by `min(depth, 32)`, with a five-minute minimum.
All age-based intervals are capped at seven days. A changed pad's age resets,
returning it to frequent checks; unchanged content and failed retrievals keep aging.

These are scheduling targets, not freshness guarantees: queued work and platform
cooldowns can delay checks. New URLs receive a first check after one second,
subject to the same cooldown, even when Git history is old. Graph changes recompute
intervals using the shortest root depth, without postponing that first check.
URLs without Git history use platform startup time as their age baseline; their
history cannot be recovered after restart.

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
A successful fetch or document error resets it to the normal five-second gap.
Both the normal gap and maximum cooldown are configurable per platform; the first
platform failure waits twice the normal gap, capped by the maximum. Other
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

## Scheduling configuration

See [archive layout](archive-layout.md#platformstoml) for supported fields and
defaults. Configuration is validated at startup, including disabled platforms.
Existing configurations use the defaults automatically. Scheduling state remains
in memory; roots and backends do not own policy.

Backend hints remain future work. A concrete backend could eventually use
`Retry-After` to extend the platform cooldown, but header-based scheduling hints
are not implemented.
