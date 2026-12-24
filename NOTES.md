# hyper-h2-edge: purpose and attribution

This repository is an independent development fork of
[h2](https://github.com/hyperium/h2), based on upstream
0.4.21. Its purpose is to evaluate and carry selected fixes and improvements
while we eagerly wait for them to land upstream and appear in official releases.

We do not want to take credit for the upstream project or for fixes written by
other contributors. Credit belongs to the original authors and pull-request
authors. Our role here is integration, testing, and temporary maintenance;
renaming a package or carrying a patch does not make that work our own.

Preserve upstream copyright notices, licenses, author attribution, and commit
history. Record the original pull request and commit when carrying a change.
When an official release includes a carried fix, update the upstream base and
remove the redundant local patch. This is not an official Hyperium release or
an endorsement by its maintainers.

## Package identity

The Cargo package is named `hyper-h2-edge`. Its Rust library target remains `h2`
so existing source imports and upstream tests can retain their familiar names.
The package version currently matches the upstream base; the distinct package
name identifies this fork. Upstream documentation links describe the upstream API.

These development checkouts use sibling path dependencies where needed:
`hyper-util-edge` uses `hyper-edge`, and `hyper-edge` uses `hyper-h2-edge`.
Dependency aliases preserve the source names `hyper` and `h2`. Consumers must
select the renamed packages explicitly; they do not automatically replace the
original crates elsewhere in a dependency graph.

## Retained upstream performance fix

- [h2 #980](https://github.com/hyperium/h2/pull/980), commit
  `c8bfb22fedd515ca1de789474816b69262126642`: place one queued HEADERS/trailer
  frame after chained DATA in the same write. Integration preserves our logical
  byte capacity; upstream regression tests are located under `src/tests`.

Credit for this change and its original regressions belongs to the PR author.
Our work integrates and validates it with the local batching patch. The trailer
optimization also operates when copy batching is `None`.
