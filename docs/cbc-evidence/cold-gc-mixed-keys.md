# Mixed cold-key verification

The [claim](../claims/cold-gc-mixed-keys.md) covers the following Rust tests.

| Check | Expected result |
| --- | --- |
| [Physical key scan](../../rspace++/src/rspace/history/cold_store_codec/tests.rs) | The sweep retains all 20 checkpoint rows with compression enabled and disabled. A comparison of the stored bytes against raw hashes deleted all 20 rows in the failing control. |
| [LMDB restart and paging](../../rspace++/tests/cold_store_compression.rs) | The count pass reports 2 of 6 rows as unreachable. Deletion retains all 4 live rows across reopen. A second fixture deletes 2,048 rows across pages. A malformed key aborts its page. |
| [Pins and missing nodes](../../rspace++/tests/history/history_repository_tests.rs) | A new pin protects all 5 rows. After expiry only the 2 aliases of the expired leaf disappear. An incomplete initial mark permits no deletion. |
| [State export](../../casper/tests/engine/state_sync_retention_spec.rs) | A joiner can fetch chunks from the advertised checkpoint through a pruning pass. |
| [LMDB key scan](../../shared/src/rust/store/lmdb_key_value_store.rs) | Key-only pagination returns the same keys and cursor as the value scan. |

~~~sh
cargo nextest run --locked -p rspace_plus_plus -p shared -E 'test(/history_repository|cold_gc|cold_store|cold_sweep|scan_key|repin/)'
cargo nextest run --locked -p casper --test mod -E 'test(/state_sync_retention_spec/)'
~~~

The [bounded model](../../formal/tlaplus/history_gc/README.md) explored 800
distinct states. The four controls each violated `Inv_Safety` when the model
disabled a guard, pin or remark step. The Rust tests check the physical key
encodings. The model covers the ordering of abstract operations.
