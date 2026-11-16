# Vision

A server that crawls different pads, builds a graph of known pads and archives the current state of each pads into an external archiving git repository.


## What matters

- Parallel execution for different platforms
- Bounded exponential backoff per platform
- Do not spam platforms
- On startup the git is loaded into the graph
- Failure to retrieve a known document is treated as no-change
- Failure to retrieve a new document does not cause a git update
- A document that is no longer reachable in the graph will be deleted from the git
- Every markdown mutation is committed and pushed immediately by the git writer
- Constantly tries to update documents according to backoff, without spamming
- Smart scheduling for document update checks: Documents, that have been stable for a long time do not need to be checked that often
- Build Graph using links in documents
- Store the markdown repr of pads, not the rendered html
- Only a single worker handles the git to not produce conflicts
- Never force push. If upstream of the archive repo changed, undo local changes and restart
- Async-first architecture
- Logging. Info should not be too spammy but give an overview of what is being done.
- Pluggable backends, pads can be different instances of CodyMD, Etherpad, maybe more in the future
- Testing. We do not want to leak our pads in here, so self contained tests without actual network are important
- Durable archive content is in git; scheduling state is kept only in memory and may change after restart


## What does not matter yet

- Fallback interface using archive.org: When a link is not pointing to a pad, archive the target and maintain a list of archive - for now just treat as retrieval failure
- Web-view of archived pads with links on hover showing both the original link and the archived one
- Web-view of a pad shows when next update check is scheduled and can manually reschedule
