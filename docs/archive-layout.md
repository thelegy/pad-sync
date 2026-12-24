# Archive Layout

This document defines the layout of the external archive repository managed by this project.

The archive repo is the data store, not the application repo, so its root stays flat and human-browseable.

## Checkout and recovery

Give pad-sync exclusive use of a Git checkout with an upstream branch. Fetch
and push must address the same repository. Push configuration changes from a
separate checkout. Startup fetches and resets to upstream, discarding tracked
edits and unpushed commits. A failed push stops the service.

If startup reports untracked files, move them aside and restart. Even ignored
files can block startup if they conflict with upstream or are Markdown or
archive configuration. New pads and the generated report are committed even
if ignored. Use regular files and directories for archive paths.

## Top-Level Layout

```text
platforms.toml
roots.toml
unmatched.md
<archive_root>/
```

### `unmatched.md`

pad-sync reserves this path for a generated list of reachable URLs that match
no platform, including unmatched roots. Hosts and their URLs are sorted.
Full URLs, including query strings, enter Git history. The file keeps only its
heading when the list is empty. The report is tracked even if ignored by Git.
Move any existing hand-written file at this path before starting pad-sync.

### `platforms.toml`

Describes how a pad backend is recognized and where its archived data lives in the repo.

For standard Etherpad deployments, specify a bare ASCII DNS name.

```toml
[[platforms]]
name = "example-platform"
kind = "etherpad"
domain = "example.invalid"
archive_root = "example-platform"
```

Set exactly one of `domain` or `match`. For custom deployments, replace the
`domain` line above with a regex. The equivalent explicit rule is

```toml
match = '^(?P<origin>https?://example\.invalid)/(?P<pad>p/[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?$'
```

Both forms match HTTP and HTTPS on the exact host, excluding subdomains.
URL parsing lowercases hosts and removes default ports (HTTP 80, HTTPS 443).
Other ports require a custom regex. The path must be `/p/<id>` with one
nonempty segment and optionally `/export/etherpad`. A trailing slash and
other export formats do not match. Queries and fragments are accepted.

Fields:

- `name`: stable platform identifier used by the crawler
- `kind`: backend type, for example `etherpad`
- `enabled`: optional boolean, defaults to `true`; `false` recognizes URLs but starts
  no scheduler and makes no fetches. Existing archived files remain untouched; their
  outgoing links are still parsed locally at startup using `kind`.
- `domain`: literal Etherpad host without scheme, credentials, port or path
- `match`: URL regex used for platform selection and canonical URL captures
- `archive_root`: top-level directory name used in the archive repo

### URL identity and naming

Etherpad expands `${origin}/${pad}` from either selector. The default
keeps the scheme and `p/` and drops export suffixes, queries and fragments. Roots, archived
URLs and discovered links then share one graph node. The result must be an
HTTP(S) URL on the same unique platform and stay unchanged on a second pass.
Relative links resolve against the canonical pad URL, even before an alias
is migrated or when the platform is disabled.

By default Etherpad uses the canonical URL path under `archive_root`.
Custom naming rules supply the path without the Markdown extension.
pad-sync always appends `.md` after expansion, so `A.v2` becomes `A.v2.md`.
To drop `p/` from filenames, use these platform overrides.

```toml
# Optional fields on the platform entry, before any nested tables:
canonical_replacement = '${origin}/${pad}'

[platforms.naming]
regex = '^https?://[^/]+/p/(?P<pad>[^/?#]+)$'
replacement = '${pad}'
```

Both rules must match the entire URL. Use `$1` or `${pad}` for captures and
`$$` for a literal dollar. Unknown captures fail startup.

Optional scheduling overrides follow their platform entry (all durations are
positive integer seconds):

```toml
[platforms.scheduling]
root_interval_secs = 60
depth_one_active_interval_secs = 120
depth_one_active_window_secs = 604800
min_interval_secs = 300
max_interval_secs = 604800
age_divisor = 24
depth_cap = 32
platform_gap_secs = 5
max_platform_backoff_secs = 300
```

Every field is optional; the example shows defaults. Roots always use the root
interval. Depth-one pads use the depth-one active interval for one week after their
last observed content change, then slow down with age. Deeper pads slow down with
both age and depth. See [scheduling behavior](architecture.md#current-fetch-handling)
for the formula. The platform gap limits total requests across all its documents;
failure cooldowns can delay them further.

Zero values and unknown scheduling fields are rejected. The maximum document
interval must be at least the minimum, root, and depth-one active intervals; the
maximum platform cooldown must be at least the platform gap.

### `roots.toml`

Defines crawl entry points.

Example:

```toml
[[roots]]
url = "https://example.invalid/p/example-pad"
```

Each entry contains only `url`, the starting point for the crawl. The platform is
selected by matching the URL against `platforms.toml`.

To disable a root, comment out its entire entry, including `[[roots]]`. Use
`roots = []` when there are no active entries. Configuration is loaded at startup;
restart after editing. A removed root can still be crawled if another root links
to it.

## Platform Directories

Each platform gets one top-level directory named by `archive_root`.

With the example defaults, `https://example.invalid/p/KoMa_82.test` becomes
`example-platform/p/KoMa_82.test.md`. Paths must be relative, with no backslashes,
empty components, `.` or `..`. Control characters, `%` and `:*?"<>|` are escaped
as UTF-8 bytes. For example, `:` becomes `%3A` and a literal `%3A` becomes
`%253A`. Other characters, including Unicode, stay readable.

### Migration

Before restarting, add the `origin` and `pad` captures to existing Etherpad
selectors or set `canonical_replacement` explicitly.

Remove any explicit `.md` suffix from old naming rules to avoid `.md.md`.
Startup reads only tracked `*.md` files. If it misses a parent, cleanup
can delete reachable children. In a separate checkout, use `git mv` to append
`.md` to known pad files that lack it, even on disabled platforms. Leave
unrelated files such as `A.txt` alone. Commit and push the configuration
and renames together before restarting.

Startup validates tracked Markdown before migration or cleanup. It checks every
`*.md` under an archive root and legacy pads with `url` or `source_url`
frontmatter elsewhere. Each pad must be readable and match exactly one platform.
Keep a disabled platform definition to preserve its archived links. Fix all
reported files and push the repairs before restarting.

Startup uses `git mv` to relocate archives on enabled platforms and rewrites
URL aliases in TOML frontmatter, preserving other fields and the body. It
pushes one commit before fetching, which updates scheduling timestamps.
Occupied or conflicting destinations stop startup before edits. Resolve the
conflicts and push before restarting. Writes and deletions check the stored
URL against the expected canonical URL.

## Pad Files

Archived pads are stored as Markdown files.

Frontmatter uses `url`; the reader also accepts legacy `source_url` fields.
Both YAML (`---`) and TOML (`+++`) frontmatter are supported.

Example:

```md
---
url: "https://example.invalid/p/example-pad"
title: "Example Pad"
---

# Pad content starts here
```

## Guidelines

- Keep file names stable across refreshes.
- Keep structure stable enough for machine writes, but simple enough to inspect by hand.

`PlatformInfo::archive_path` owns URL-to-path mapping. The archive repository reads
and writes the resulting relative path.
