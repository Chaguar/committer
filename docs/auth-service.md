<!--
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
-->
# Authentication & Authorization Service (ACL)

The `auth` service is a central Authentication & Authorization Service (`AuthService`) that guards the
gRPC APIs exposed by the Chaguar Committer. It authenticates a client once and issues a short-lived,
certificate-bound opaque token; resource servers (Query, Sidecar) then authorize each RPC by
delegating to the `AuthService`. This decouples the one-time, expensive signature verification from
the many cheap per-call authorization checks, and works behind client-side load balancing because the
authoritative state lives in one place (the state database), not on a socket or an instance.

> This iteration adds the `AuthService` and its client helper (`utils/acl`). The Query Service and Sidecar do not
> call `AuthorizeIdentity` yet; this will be enforced in a future separate codebase update.

## Request flow

```
                 ┌──────────────────┐
                 │      Client      │
                 └─┬───┴──────────┬─┘
    IssueNonce,    │   ▲ token    │ RPC + token
    Authenticate   │   │          ▼
                   │   │ ┌─────────────────┐
                   │   │ │ Query Service / │
                   │   │ │     Sidecar     │
                   │   │ └────────┬────────┘
                   │   │          │ AuthorizeIdentity
                   ▼   │          ▼
             ┌─────────┴─────────────────┐
             │   AuthService instances   │
             │  (any instance, any step) │
             └─────────────┬─────────────┘
                           │ nonces and tokens
                           ▼
             ┌───────────────────────────┐
             │   Shared state database   │
             │ (PostgreSQL / YugabyteDB) │
             └───────────────────────────┘
```

1. **Get a token (client).** The client asks for a nonce (`IssueNonce`), signs it into an envelope, and exchanges
   the envelope for a token (`AuthenticateIdentity`); `acl.IssueToken` does both. Behind the load-balancing
   connection the two calls may reach different `AuthService` instances, which is fine: the nonce lives in the
   shared database, not in the instance that issued it.
2. **Call with the token (client).** The client sends each Query Service or Sidecar RPC with its token.
3. **Authorize the call (resource server).** The resource server asks any `AuthService` instance
   (`AuthorizeIdentity`) whether the token's identity may reach that RPC, then serves or refuses it. This step
   will be enforced in a future separate codebase update.
4. **Shared state (developer).** Every instance reads and writes nonces and tokens in the same database, so any
   instance can serve any step and instances can be added or restarted freely.

## Structure

The service is composed of focused collaborators, each with one responsibility:

- **`configProvider`** (`config_provider.go`) — *reads* the latest committed channel configuration from the
  `ns__config` namespace and exposes it as a `channelconfig.Bundle`, refreshing on an interval. The auth
  service never owns or mutates configuration; it only reads the configuration the committer commits.
- **`database`** (`database.go`) — persists the token-to-identity bindings in the `auth_tokens` table,
  keyed by each token's SHA-256 (with the client's MSP identity, certificate binding, scope, and expiry),
  and the unconsumed nonces in the `auth_nonces` table.
- **`Service`** (`auth_service.go`) — owns the above and exposes the gRPC handlers: `AuthenticateIdentity`
  verifies a signed envelope (scope, freshness, certificate binding, MSP identity and its expiry, signature)
  and issues a token, and `AuthorizeIdentity` answers authorization decisions, with `policy.go` resolving the
  resource policy.

## RPCs

The `AuthService` is defined in `Chaguar/common/api/committerpb` (`auth.proto`), next to the
`QueryService` and `SidecarService` it protects, so a client authenticates without importing this module.
Only the persisted `TokenRecord` is internal, in `api/servicepb`.

- `AuthenticateIdentity(signed_envelope, requested_scope) -> token, expire_time` — verifies the envelope
  (channel and empty-payload scope, timestamp freshness, TLS certificate binding, MSP identity
  resolution and expiry, signature), issues a random opaque token, and writes its hash and the
  token-to-identity binding to the store. The token expires after `token-ttl` or when the identity's
  certificate does, whichever comes first, so a token never outlives the identity it stands for.
  `requested_scope` lists the resources the token may reach, and the token reaches nothing else; an empty
  scope is refused before the nonce is consumed. Each entry is the gRPC full-method name
  of a Query, Sidecar or Deliver RPC (e.g. `/committerpb.QueryService/GetRows`); entries are trimmed and
  de-duplicated. The scope never adds authority: the identity's policy still decides each resource it names.
- `IssueNonce() -> nonce, expire_time` — issues the single-use challenge a client must sign into its
  envelope. It is the mandatory first step of authentication.
- `AuthorizeIdentity(token, resource, tls_cert_hash) -> token_expire_time` — resolves the token's record from the
  store, checks its expiry, certificate binding and resource scope, validates the bound identity,
  evaluates the resource's policy against the latest configuration, and returns the
  token's expiry. A resource server calls it for every unary RPC and, for a stream, whenever its cached
  decision lapses (**not yet implemented**: no resource server calls it yet; see *Enforcement at the resource
  servers*).

Every non-authorized outcome is a gRPC status error:
`Unauthenticated` (invalid/expired/unknown token or certificate mismatch, or a failed authentication),
`PermissionDenied` (scope or policy denial), `InvalidArgument` (no signed envelope, or a scope that is empty or names an unknown RPC), `ResourceExhausted`
(the challenge rate limit), `Unavailable` (authentication or authorization before the configuration is
loaded, or AuthService unreachable), or `Internal` (a token or nonce operation fails).

## Replay protection: the nonce challenge

Authentication is a two-step challenge-response. The client calls `IssueNonce`, receives 32 bytes of
server-chosen randomness, and places it in the `SignatureHeader.Nonce` of the envelope it then presents
to `AuthenticateIdentity`. Because the envelope's signature covers the whole marshaled payload — and the
`SignatureHeader` is part of that payload — the nonce cannot be substituted without invalidating the
signature.

The nonce is **consumed** when its envelope is redeemed: `AuthenticateIdentity` deletes the row and requires
that exactly one row was removed, so a second presentation of the same envelope fails. That single `DELETE` is
what makes the guarantee atomic even when two redemptions race, and even across instances. Because the nonce is
consumed before the freshness, binding and signature checks, a failed `AuthenticateIdentity` spends it too: a
client retries with a new `IssueNonce`, never with the same envelope.

Nonces are held in the shared state database (`auth_nonces`), not in one instance's memory, because a
client behind a load balancer has no guarantee its `IssueNonce` and `AuthenticateIdentity` calls reach the same
instance. Expired nonces are swept on the same tick as expired tokens.

This is what makes a captured envelope worthless rather than merely short-lived: the freshness window
and the certificate binding remain as defence in depth, but replay is closed by the nonce itself.

## Token and certificate binding

The token is 256 random bits, base64url-encoded, and carries no claims: it is a key into the token store
and nothing more. It needs no signature because only the `AuthService` resolves tokens, and it always
does so through the store - a token that was never issued has no record, and 256 random bits cannot be
guessed. The store is keyed by the token's SHA-256, never the token itself, so reading the database
yields nothing a client could present. A signed, self-describing token (such as a JWT) would only earn its
place if resource servers verified tokens locally, without the round trip to `AuthorizeIdentity`.

The certificate binding lives in the record, as the SHA-256 of the client's TLS certificate, and an
authorization compares it against the certificate the resource server observed - so a leaked token is
useless without the matching private key.

Whether the token is certificate-bound follows entirely from the transport: mutual TLS makes the
client's certificate present on the connection, and the service binds to it. There is no separate
"mutual TLS" toggle - the server's TLS mode is the one source of truth. The envelope's claimed hash must
match the connection exactly, so a client's TLS mode must match the servers': a client configured for
mutual TLS against a server that does not request its certificate claims a hash the connection cannot
back, and `AuthenticateIdentity` refuses it rather than silently issuing an unbound token.

**Mutual TLS is required, not optional.** The certificate binding is the token's proof-of-possession
property. Without mutual TLS the connection presents no client certificate, the token is not
certificate-bound, and it degrades to a plain bearer token that anyone who captures it can replay.
Deploy the `AuthService` and every ACL-protected resource server with `mode: mtls` end to end; the
non-mTLS path exists only for local development and tests and must not be used in production.

## Enforcement at the resource servers

> **Not yet implemented.** This section describes how the Query Service and Sidecar will enforce access. Neither
> calls the `AuthService` yet; this will be enforced in a future separate codebase update.

- **Per RPC.** Every gRPC server built by `utils/serve` will carry ACL interceptors, which a resource server will
  turn on when it registers, before it starts serving, so enforcement starts with the first RPC. The interceptors
  will send the caller's token and the connection's TLS certificate hash to `AuthorizeIdentity`. The call will
  proceed only if that succeeds; otherwise it will fail with the exact status code `AuthorizeIdentity` returned.
  Health checks (`grpc.health.v1.Health`) will be exempt.
- **Streams.** A stream will be authorized when it opens and will bind the token it presented. Every send and
  receive will then check that token's expiry locally and, once a re-authorization interval has passed, call
  `AuthorizeIdentity` on it again against the latest configuration, catching a policy change such as the
  identity's organization being removed. The re-check will hold the stream's lock, so no message crosses until
  the new decision is known. An expired token or a failed re-check will end the stream on its next message.
- **Fail-closed.** If a resource server cannot reach the `AuthService`, a unary call, a stream establishment and an
  open stream's re-authorization will all fail, and a failed re-authorization will end the stream. Each
  `AuthorizeIdentity` call will be bounded by a timeout. Run multiple `AuthService` instances: all state is in the
  shared database, so any instance can serve any request.
- **Opt-in per service.** A resource server will enforce only when its configuration enables it (see
  *Configuration*); without that, it serves without ACL checks.

## Client helpers (`utils/acl`)

`IssueToken` fetches a nonce, signs it into an envelope (`BuildAuthEnvelope`) and exchanges it for a token;
`TLSCertHash` gives the certificate hash a mutual-TLS client binds its token to.

**Not yet implemented:** attaching the token to calls. A client will attach it to a single RPC or stream, or dial
with per-RPC credentials that attach a token to every call and renew it at half its lifetime, so a reconnecting
stream always presents a live token.

## Configuration

- **`AuthService`** (`cmd/config/samples/auth.yaml`): `token-ttl`, `envelope-freshness-window`,
  `nonce-ttl`, `config-refresh-interval`, `sweep-interval`, `challenge-rate-limit`, and the state
  `database`, whose `retry` profile governs every query. Use `mtls` for the server TLS mode so tokens are
  certificate-bound.
- **Resource servers** (Query, Sidecar), **not yet implemented**: each will take an optional section listing every
  `AuthService` instance (calls balanced across them) and the TLS to reach them, plus the stream re-authorization
  interval and the `AuthorizeIdentity` timeout. The key names and defaults will be set by the enforcement update;
  without the section, a service will serve without ACL enforcement.

## Policy resolution

A resource is its gRPC full-method name (e.g. `/committerpb.QueryService/GetRows`). The policy is
the one the channel configuration's `ACLs` section names for it, or `/Channel/Application/Readers` when
the section names none (`policy.go`).

## Operational notes

- **Replay resistance.** The single-use nonce is the primary guard (see *Replay protection* above).
  Behind it: an authentication envelope is scoped to this channel and must carry an empty payload, so an
  ordinary transaction - which shares the envelope's header type and channel but always carries a
  payload - cannot be replayed to `AuthenticateIdentity` to issue a token in its signer's name, a necessary guard
  because any channel reader can observe committed transactions. The freshness window bounds how long an
  unredeemed envelope stays presentable, and under mutual TLS the certificate binding makes a captured
  envelope useless without the signer's private key.
- **Rate limiting the front door.** `IssueNonce` and `AuthenticateIdentity` are reachable without a token, and
  each costs the service real work - a database row for a nonce, a signature verification and MSP
  resolution for an authentication - so they share a token-bucket limit
  (`challenge-rate-limit`, default 200/s, burst 50) and return
  `ResourceExhausted` above it. This is deliberately separate from the server-wide `rate-limit`, which is off by
  default for the `AuthService`: once enforcement is implemented, the resource servers will call `AuthorizeIdentity`
  once per protected RPC, so its rate will track the whole cluster's traffic, and a per-instance cap on it would
  refuse legitimate checks. The limit is global
  per instance, not per client, so it caps total load rather than isolating one caller; mTLS is what
  restricts who can reach the service at all.
- **Cost per protected RPC** (once enforcement is implemented). Every unary call, stream establishment and stream
  re-authorization is one `AuthorizeIdentity` round trip plus one primary-key read of the token store. There is no decision cache on
  either side; add one only once load testing shows this round trip matters, and note that a cache
  would also delay revocation (below).
- **`AuthorizeIdentity` is callable directly.** It is not restricted to resource servers, so a caller holding a
  token can learn whether it is valid. That reveals nothing a token holder could not learn by using it,
  and a token cannot be guessed; mTLS is what restricts who reaches the service.
- **No revocation.** A token is valid until its `expire_time` - at most `token-ttl`, and never past its
  identity's certificate expiry - so `token-ttl` is the only lever on how long a compromised token remains
  usable; a withdrawn authority (a removed organization or rotated MSP) takes effect at the next configuration
  refresh. No RPC deletes a record, though with every lookup reading the store, a delete would take effect
  on all instances at once - so revocation is cheap to add later (it would stop being so if a token cache is
  introduced). `AuthorizeIdentity` checks the record's `expire_time` on every call rather than relying on the
  sweep.
- **Namespace scope is deferred.** Restricting a token to particular namespaces is future work, not part
  of this iteration. Only `GetRows` and `StreamBlocks` name the namespaces they touch; block
  query and block delivery return whole blocks spanning every namespace, and a block cannot be filtered
  to a subset without breaking the verification clients perform on it. A scope enforceable on two
  resources and meaning "denied entirely" on the rest is a poor primitive, and the obvious
  implementation fails open, since a `StreamBlocks` request with an empty `filter_namespaces` means *every*
  namespace. See
  [RFC 0004, *Future work: namespace scoping*](https://github.com/Chaguar/rfcs/blob/main/0004-committer-x-acls.md#future-work-namespace-scoping).
- **Bootstrap.** Until the first configuration block is committed and observed, `AuthenticateIdentity` and
  `AuthorizeIdentity` return `Unavailable` (`IssueNonce` still answers). Once enforcement is implemented,
  protected APIs will reject calls until the configuration is loaded.
