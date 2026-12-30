# Connector contract protos

The `.proto` files under `dagweave/connector/v1/` define the ConnectRPC contract
between the in-cluster **connector** and the **dagweave** backend. The connector
is always the client: it dials dagweave outbound, and dagweave hosts the server
side. See [docs/contract.md](../docs/contract.md) for what the calls mean.

**This repo is canonical.** Change the contract here first. dagweave keeps a
verbatim copy at `proto/dagweave/connector/v1/` and imports the Go bindings from
this module. Nothing syncs the copy: after an edit here, re-copy the protos there,
move the `github.com/dagweave/connector` require in its `go.mod` to that connector
commit, and move `CONNECTOR_REF` in its Makefile to the same one, all in one
commit.

`make proto-drift` diffs the two trees and fails on any difference; `make check`
runs it. It needs a dagweave checkout, `../dagweave` by default or
`DAGWEAVE_DIR=<path>`, and a missing checkout is an error, not a skip, for the
same reason as the contract test.

The diff reads dagweave's `main`, so a coordinated proto change merges in dagweave
first and here second.

The contract test does not catch drift. It exercises only the fields someone wrote
a case for.

## The heartbeat carries no capacity numbers

`ServedInstance` has no node count, no allocatable cpu or memory and no pressure
score. dagweave works out how loaded a cluster is from a `NodeWait` of kind
`NODE_WAIT_KIND_UNSCHEDULABLE`, which is already on the wire and is the scheduler's own verdict,
not an estimate. Two rules follow:

- Do not add capacity fields here. Nodes are cluster-scoped, so no `Role` can hold
  a read of them, and a `targetNamespaces` install could never fill the field at
  all. A number half the fleet cannot report is worse than no number.
- Do not compute a score in the connector. Derivations belong on the side that can
  be redeployed, and the connector sits behind a Helm upgrade the operator controls.

Generated Go lands in `gen/dagweave/connector/v1/` (messages) and
`gen/dagweave/connector/v1/connectorv1connect/` (handlers), under the import
prefix `github.com/dagweave/connector/gen` (see `buf.gen.yaml` managed mode).
