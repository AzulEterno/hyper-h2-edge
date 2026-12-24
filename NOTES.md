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

## Carried local batching patch

This fork carries our optional server DATA batching implementation via `h2::WriteBatchSize` and `h2::server::Builder::write_batch_size`.
This is our local patch, not an implementation or cherry-pick of
[h2 #903](https://github.com/hyperium/h2/pull/903). Upstream authors retain
credit for the underlying projects.

`None` disables optional DATA-copy batching. Other carried upstream fixes still
apply. A checked target must be between 32786 and
`isize::MAX` encoded bytes. The h2 encoder grows lazily on the first full 16 KiB
DATA frame and copies those payloads into the batch; other frame sizes retain
the upstream path. The target is not a total connection memory limit. Peer
frame sizes, flow control and flush ownership remain unchanged.

## Retained upstream performance fix

- [h2 #980](https://github.com/hyperium/h2/pull/980), commit
  `c8bfb22fedd515ca1de789474816b69262126642`: place one queued HEADERS/trailer
  frame after chained DATA in the same write. Integration preserves our logical
  byte capacity; upstream regression tests are located under `src/tests`.

Credit for this change and its original regressions belongs to the PR author.
Our work integrates and validates it with the local batching patch. The trailer
optimization also operates when copy batching is `None`.

[h2 #998](https://github.com/hyperium/h2/pull/998), commit
`379dae04a749718b02a35864f3b847aae543179d`, was benchmarked separately and in
combination. It is not retained: it supplied no clear incremental benefit in
the measured rustls/static and fixed-placement trailer workloads. Readiness
continues to flush the transport as in our stable base.

## HTTP/2 WebTransport

Validate SETTINGS_WT_ENABLED (0x2b67) and expose peer negotiation to the client.
The server advertises it with extended CONNECT only on explicit opt-in.
Keep this edge API until upstream has equivalent settings negotiation.
