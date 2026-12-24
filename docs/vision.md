# Vision

A server that crawls different pads, builds a graph of known pads and archives the current state of each pads into an external archiving git repository.


## What matters

- Parallel execution for different platforms
- Bounded exponential backoff per platform
- Do not spam platforms
- With unchanged configuration, startup must rediscover every pad written to Git under the same canonical URL and with the same outgoing links.
- Load and link the entire archive, including supported legacy formats, before evaluating reachability or deleting anything.
- Failure to retrieve a known document is treated as no-change
- Failure to retrieve a new document does not cause a git update
- A document that is no longer reachable in the graph will be deleted from the git
- pad-sync has exclusive use of the archive checkout. Archive mutations run one at a time.
- Commit and push each Markdown mutation immediately.
- Every successful archive operation leaves the working tree and index clean, with all changes committed and pushed to upstream.
- Constantly tries to update documents according to backoff, without spamming
- Smart scheduling for document update checks: Documents, that have been stable for a long time do not need to be checked that often
- Build Graph using links in documents
- Store the markdown repr of pads, not the rendered html
- Archive failures stop the service. Restart from upstream and validate the archive before migration or cleanup. Never force push.
- Async-first architecture
- Logging. Info should not be too spammy but give an overview of what is being done.
- Pluggable backends, pads can be different instances of CodyMD, Etherpad, maybe more in the future
- Testing. We do not want to leak our pads in here, so self contained tests without actual network are important
- Durable archive content is in git; scheduling state is kept only in memory and may change after restart


## What does not matter yet

- Fallback interface using archive.org: When a link is not pointing to a pad, archive the target and maintain a list of archive - for now just treat as retrieval failure
- Web-view of archived pads with links on hover showing both the original link and the archived one
- Web-view of a pad shows when next update check is scheduled and can manually reschedule
