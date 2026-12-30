# Signed commands: authenticating dagweave to the connector

Design, not yet implemented.

**Scope:** the inbound direction only: messages dagweave pushes down the stream
the connector opened. The outbound direction (the connector proving itself to
dagweave) is implemented; see "Ongoing auth" in `docs/security.md`.

## The gap

The connector authenticates itself to dagweave on every call with a short-lived
EdDSA assertion that is single-use. Nothing runs in the other direction. Once the
TLS handshake succeeds, the connector applies whatever arrives on the stream,
bounded only by:

- the executor's kind allowlist (Workflow, WorkflowTemplate, CronWorkflow),
- the per-`ArgoConnection` feature gates,
- the RBAC the Helm chart actually installed.

TLS server-certificate validation is therefore the entire inbound control. That is
a defensible trade for a connector that can only submit and delete Argo objects.
It is weaker once run identity is in use, because the connector then creates
ServiceAccounts, Roles and RoleBindings, which are permission-granting objects. A
command stream that can ask for a RoleBinding is worth authenticating.

## What signing would and would not buy

**It does not defend against a compromised dagweave.** Whoever owns dagweave owns
the signing key, so they can sign anything they could already send. The defence
against a compromised control plane is local policy: the allowlist, the feature
gates, and RBAC the connector cannot grant itself.

**It does defend the transport.** Concretely:

- A TLS-terminating middlebox on your egress path: a corporate proxy, a
  mis-issued or mis-trusted certificate, or a `dagweaveEndpoint` pointed at
  something it should not be.
- A compromised edge (load balancer or CDN terminating TLS) where the signing key
  lives further in.
- Replay of a command captured earlier, if the signature covers a nonce.

That is a narrower claim than "the connector does not trust dagweave", and the
security page should make the narrower one.

## Shape

Key distribution decides how large this is. The cheap version avoids a PKI
entirely:

1. **Bind at enrollment.** `EnrollResponse` gains dagweave's Ed25519 public key.
   The connector writes it into the same Secret that already holds its own
   keypair. Trust on first use, bootstrapped by the TLS handshake that enrollment
   already depends on. No CA, no chain, no revocation list.
2. **Sign each command.** `Command` gains `signature` plus `key_id`, over a
   canonical encoding of the command. Deterministic proto marshalling is not
   guaranteed stable, so sign an explicit byte string built from
   `command_id || connector_id || payload_type || payload_bytes`.
3. **Bind the command to its recipient and to time.** `connector_id` in the signed
   material stops a command minted for one cluster being aimed at another;
   `issued_at` plus the existing `command_id` gives the connector the same
   single-use property the outbound assertion has, with the same leader-failover
   question as below.
4. **Verify before dispatch.** The check belongs in `receiveCommands`, ahead of
   `Executor.DispatchCommand`, so no code path can apply an unverified command.

## The hard parts

**Rollout.** A connector that requires signatures cannot talk to a dagweave that
does not send them, and the reverse. That needs a negotiated period: dagweave signs
before connectors enforce, connectors enforce behind a `ConnectorConfig` toggle,
and the toggle defaults on only once the fleet has rolled. During that window the
defence is off.

**Rotation.** TOFU with no rotation story means dagweave can never change its
signing key without re-enrolling every connector. The minimum is a key id on each
command and a small set of accepted keys the connector can learn about on a
heartbeat, which brings in most of a PKI's moving parts. This needs a proper design.

**Replay across a connector leader failover.** The connector runs two replicas
with only the leader holding the channel. A per-process record of seen command
ids empties on failover, so the standby would accept a replay of anything the
outgoing leader already applied. The record has to live somewhere both replicas
read (a ConfigMap or the ConnectorConfig status need no new dependency), or the
window has to be argued away. Either way it needs an explicit decision.

**Both sides move together.** `proto/` is duplicated in the connector and in
dagweave and kept in sync by hand. A field added to `Command` is changed and
regenerated here, then dagweave takes the copy and moves its pins to that commit
(see [proto/README.md](../proto/README.md)). `make proto-drift` catches the two
copies drifting.

## Recommendation

Build it before run identity is widely used: the case for signing is stronger the
moment the connector can write a RoleBinding, and retrofitting a wire format costs
more than adding it early.

The rotation model is a design decision, not an implementation detail. Sequence it
as: agree the rotation model, then the proto change on both sides, then dagweave
signing, then connector verification behind a toggle, then flip the default.
