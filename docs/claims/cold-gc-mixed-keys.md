# Cold GC with mixed leaf keys

## Claim

In the [regression cases](../cbc-evidence/cold-gc-mixed-keys.md), a retained trie
leaf protects each cold row whose key represents its hash. This includes a root
pinned after the pass snapshot. The sweep accepts a raw 32-byte hash and the
40-byte fixed-width bincode encoding of that hash. It uses the original key
for deletion. It leaves compressed values and checkpoint writes unchanged.

## Scope

The [repository](../../rspace++/src/rspace/history/history_repository_impl.rs)
marks the retained roots and checks for new pins under the sweep guard on
each page. The [codec](../../rspace++/src/rspace/history/cold_store_codec.rs)
checks the length and rejects trailing bytes. The scan does not decode values.
An invalid key stops the sweep before it deletes any row in that page.
A missing trie node disables further deletion in the pass. Neither condition
undoes earlier page commits.

The claim assumes a complete set of retention roots and well-formed trie
references. It does not cover repair of previously lost data or the correctness
of [block validation](../Glossary.md#block-validation). See the
[configuration notes](../node/README.md#cold-store-pruning) before upgrading.
