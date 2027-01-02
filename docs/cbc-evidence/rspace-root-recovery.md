# RSpace root recovery checks

The [recovery claim](../claims/rspace-root-recovery.md) concerns the
state to request after a local read fails.

The [repository regression](../../rspace++/tests/history/history_repository_tests.rs)
creates a branch with two data leaves. It removes the child while retaining
the recorded root and its top node. In the original code the read returns
the child pointer in `MissingNode`. The test requires the owning state in
`RootNotFound` for a read and a staged delete. It also checks that the
repository reports the state as unavailable until the child returns,
keeps the original root registration and reads the original datum after repair.

The [guard test](../../rspace++/src/rspace/history/prune_guard.rs)
checks duplicate reports and shared children. Clearing the checked pair
preserves a later report for another child and the other root's report.
A report does not pin the root for collection.

Run these checks with the pinned Rust toolchain under the repository test lock.

```bash
cargo test --locked -p rspace_plus_plus --test mod a_missing_radix_child_requires_the_owning_state_root
cargo test --locked -p rspace_plus_plus --lib a_repair_clears_only_the_checked_descendants_of_its_root
cargo test --locked -p casper --features test-utils --test mod runtime_state_requester_spec
```

The requester tests also cover invalid leaf kinds and unsolicited replies.
These are executable regression checks. Independent CbC acceptance and
a sustained validator recovery test are separate checks.
