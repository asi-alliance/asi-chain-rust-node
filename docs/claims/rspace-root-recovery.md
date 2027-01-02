# Recovery after a missing radix child

## Claim

If a read or a staged change encounters a missing child below an open
state root, the recovery target is the root of that history. A child
hash alone does not identify the leaf kind. The first byte of a complete
trie path supplies that information.

## Scope

- [Radix history](../../rspace++/src/rspace/history/instances/radix_history.rs)
  maps a missing node during a walk to `RootNotFound` for the owning root.
  An initial load of an absent root still reports the missing root itself.
- [Repository construction](../../rspace++/src/rspace/history/history_repository.rs)
  shares the guard between the repository and its history. Checkpoints
  and resets retain this guard.
- [Root availability](../../rspace++/src/rspace/history/history_repository_impl.rs)
  checks the recorded root, its stored node and any descendants reported
  missing for that root. The [guard](../../rspace++/src/rspace/history/prune_guard.rs)
  tracks at most 4,096 distinct pairs in memory. An eviction or process
  restart discards a hint. A later failed walk can record it again.

## Limits

This is a local recovery claim. The check covers observed misses and
does not scan the entire trie. It gives no bound on catch-up time and
does not change how a peer validates a page. See the
[regression evidence](../cbc-evidence/rspace-root-recovery.md).
