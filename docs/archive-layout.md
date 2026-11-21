# Archive Layout

This document defines the layout of the external archive repository managed by this project.

The archive repo is the data store, not the application repo, so its root stays flat and human-browseable.

## Top-Level Layout

```text
platforms.toml
roots.toml
<archive_root>/
```

### `platforms.toml`

Describes how a pad backend is recognized and where its archived data lives in the repo.

Example:

```toml
[[platforms]]
name = "example-platform"
kind = "etherpad"
match = '^https?://example\.invalid/([^/]+)$'
archive_root = "example-platform"
```

Fields:

- `name`: stable platform identifier used by the crawler
- `kind`: backend type, for example `etherpad`
- `enabled`: optional boolean, defaults to `true`; `false` recognizes URLs but starts
  no scheduler and makes no fetches. Existing archived files remain untouched; their
  outgoing links are still parsed locally at startup using `kind`.
- `match`: URL regex used to detect documents belonging to this platform
- `archive_root`: top-level directory name used in the archive repo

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

Example:

```text
example-platform/
  example-pad.md
  nested/
    example-child-pad.md
```

If a platform has nested pad paths, mirror the path structure with directories.
Use percent-encoding for path segments that are not safe or stable as raw filenames.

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
