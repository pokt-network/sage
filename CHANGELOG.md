# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project aims to
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a
minor version may change configuration or behaviour; its section says so when it
does.

A version's section is its release notes: tagging `vX.Y.Z` publishes the
`## [X.Y.Z]` section below, and the release workflow refuses a tag that has none.
A pre-release tag (`vX.Y.Z-rc1`) uses its own section if there is one, else
`## [X.Y.Z]`. Write the entry before the tag.

## [Unreleased]

### Added

- `relay.blocked_methods` tuning knob: JSON-RPC methods the gateway refuses
  instead of relaying, as comma-separated names or `prefix*`
  (`anvil_*,hardhat_*`), per service or globally, set at runtime through
  `PUT /admin/tuning/relay.blocked_methods[/{serviceID}]`. HTTP answers 403 with
  JSON-RPC `-32600` (the new `method_filter` middleware; a batch holding a
  blocked method is refused whole); a WebSocket frame gets the same error and is
  not sent on, counted in `sage_websocket_blocked_methods_total`. A call
  addressed by URL path (CometBFT's `GET /status`) is matched on that path. A
  config that sets `gateway_config.middleware_chain` must name
  `method_filter` for the HTTP half to run.

### Changed

- A request that names a JSON-RPC member (`jsonrpc`, `id`, `method`, `params`)
  more than once is refused with HTTP 400 and `-32600` (WebSocket: the same
  error on the frame) instead of relayed. Parsers disagree about which copy
  counts, so the gateway and the node could read two different requests.
- Request bodies of 1 MiB or more share a 128 MiB in-flight budget, reserved
  as the bytes arrive and not from the declared length; a request that waits
  10 s for its share is answered 503 with `Retry-After: 1`. A request for a
  service that is not configured has at most 64 KiB of its body read before
  its 400.
- A gRPC answer, native or gRPC-Web, is bounded by the service's
  `max_response_body_bytes` (256 MiB by default), as an HTTP one is. Past it
  the relay is not retried and is counted in
  `sage_oversized_responses_total`. A native answer between 4 MiB and the
  ceiling, refused before, now reaches the client.
- A relay response's payload is checked against the hash its signature covers.
  A mismatch fails the relay and blacklists the supplier for the session
  (`payload_hash_mismatch`).
- Block height: with two or more parties reporting, the perceived head rises
  no further than one sync allowance above the second-highest party. One
  party running ahead no longer moves the floor every other party is filtered
  by.
- Reputation: a key with no signal for the idle TTL no longer votes on its
  pool's chronic baseline (`docs/scoring.md`).
- `PUT /admin/flags/{flag}` and its per-service form answer 404 for a flag
  that does not exist and 400 for a body without `enabled`. Both were a 200;
  `{}` turned the flag off.
- `POST /admin/reload` reports `active_health_checks` `enabled`, `interval`,
  `max_workers`, `probe_timeout`, `min_traffic_signals` and `peer_probe_stream`
  under `needs_restart`. It reported the whole block applied; only `local` and
  `disable_backend_url_dedup` are.
- `DELETE /admin/config` loads and validates the file before it removes the
  uploaded config, and removes nothing when the file cannot be used.
- CI runs the vulnerability scan daily as well as on every push.

- Dependencies: golang.org/x/net v0.63.0 (an HTTP/2 client fix), and with it
  x/crypto v0.59.0, a tagged release in place of a pseudo-version.
- Go 1.27.5 and golang.org/x/net v0.64.0 (with it x/crypto v0.60.0), for six
  advisories published 2026-12-08: memory and CPU exhaustion in `net/http`,
  `encoding/json` and `mime/multipart`, and an HTTPS-proxy connection pooled
  under the wrong authority (GO-2026-7037, -7038, -7039, -7049, -7051, -7052).

### Removed

- The `supplier_affinity` middleware and its feature flag. After a write it
  moved the client's last supplier to the front of the candidate list, and
  selection draws at random within a tier, so it never pinned a supplier. No
  routing changes. A `middleware_chain` that names it still loads: the name
  is skipped with a startup warning, as is a `feature_flags` entry for it. A
  WebSocket connection stays on one supplier as before.
- The `client_ip` middleware and `relay.Context.ClientIP`. Its only reader
  was `supplier_affinity`. The WebSocket connection caps and notification
  budgets resolve the client themselves, as before, and `trusted_proxies`
  still applies to them. A `middleware_chain` that names it still loads, with
  a startup warning.

### Fixed

- An empty 2xx answer to a JSON-RPC notification was graded as a failed relay
  against the supplier that sent it.
- A supplier status outside 200–599 inside a relay response reached
  `WriteHeader`; it is answered as 502.
- CometBFT: a pruned-height sentence anywhere in a response body, including in
  an echoed `id`, marked the host as pruned. Only the error's own message and
  data are read.
- The over-serviced wording inside a node's answer was read as the relay
  miner's refusal, so the relay went unscored.
- A domain ban or release made while Redis was away was undone on that replica
  by its next poll; it is now kept and sent again until Redis takes it.
- The probe leader stood down after a Redis blip shorter than its lock, and no
  replica probed until the lock expired.
- A drain held under two keys for one target, or a row yielded twice, made the
  whole `/metrics` scrape fail.
- The endpoint's host was misread for a supplier URL with a user part, a
  query, a fragment or an IPv6 literal, which is what domain blocks and
  per-domain grouping match on.
- Session validation fetched a supplier's public key with no deadline.
- gRPC-Web answers, external block-height answers and the traffic sampler's
  method names were read or kept without a size limit.
- A native gRPC answer over 4 MiB failed as a transport error, whatever
  `max_response_body_bytes` said, and was retried on suppliers that send the
  same bytes. A service set below 4 MiB was not held to its ceiling.

## [0.1.0] - 2026-12-05

First tagged release. It loads a PATH config unmodified. `ARCHITECTURE.md` holds
the design and the reasoning behind it; `docs/` holds the generated reference for
every config key, admin route and metric.

Much of what follows is behind feature flags, global and per service. An entry
marked *off* ships disabled; `featureflag/defaults.go` holds every default, and
`GET /admin/flags` shows what is in force.

### Relay pipeline

- **One concern per middleware.** Parse, validate, cache, batch, coalescing,
  retry, hedge, circuit break, method blocks, endpoint selection, send and
  response grading are each one small middleware. `gateway_config.middleware_chain`
  sets the order and `relay.DefaultChainOrder()` is the default. Startup refuses an
  order that breaks a load-bearing rule, such as selection outside retry.
- **Retry and hedging.** A retry rotates to another endpoint. A hedge races a
  delayed second arm and never sends an arm into a pool already ruled out; with
  `rehedge` (*off*) it sends one more arm when the hedge fails before the
  primary. Large batches hedge only up to `hedge_max_batch_size` items.
- **Batches** fan out under per-service size and concurrency limits that are
  runtime knobs, stream their answers back in order, and grade each item on its
  own. An item that ends on a retry verdict still gets the node's answer.
- **Response cache** for finalized data, bounded in bytes; **singleflight**
  coalescing keyed by method and route. A null or error answer is never cached.
- **Quorum** (`quorum`, *off*): a client asks for one request to go to several
  operators and gets the majority answer, through `Target-Quorum-*` headers.
- **Shadow mode** (`shadow_mode`, *off*) runs relays to the supplier without
  answering the client, for dark launches.

### Transports

- **JSON-RPC, REST, CometBFT** (by path or by JSON-RPC method), **WebSocket**
  with subscriptions, and **gRPC** (native, with an auto-detected gRPC-Web
  fallback).
- Relays are signed for the session at the current height, by the application
  itself or by a delegated gateway. Relay connections are pooled with TLS session
  resumption, and a supplier's redirect is never followed.
- When every stake of a service's RPC type is unusable, `rpc_type_fallbacks`
  moves the request one hop to another type, with PATH's key and semantics.

### Chains and endpoint selection

- **QoS plugins** for EVM, Cosmos/CometBFT (including the EVM face of chains that
  have one), Solana, TRON, and a declarative JSON-height plugin for chains such
  as NEAR. A service with no plugin is passed through, and startup says which
  services those are and why.
- **Height tracking.** A per-service head comes from heights that more than one
  party corroborates, one vote per party. Endpoint heights come from probes and
  from clients' head answers, judged at the moment the head was read. Selection
  prefers endpoints inside the sync allowance, in tiers, and retry and hedge never
  narrow into hosts far behind the head.
- **Archival routing** (EVM). Hosts are marked by the state and log depth they
  have served or refused, and requests for history go to hosts that hold it.
  With `archival_retry` (*off*), a refused historical read is retried where the
  history is. A health check with `expect_nonempty_result` can prove a host
  answers history empty, and `archival_empty_keep_out` (*off*) keeps that host
  out of history requests.
- **Stale answers** are measured per party: EVM and JSON-height chains by head,
  Cosmos by block time. Acting on them is *off* by default: `stale_response`
  grades and retries a stale answer, `stale_share` charges the party its stale
  share, and `state_canary` grades a fixed state call by its block's timestamp.

### Response grading and reputation

- **Every response gets a verdict and an attribution**: supplier, blockchain,
  client or unknown. A chain's own answer (a reverted call, a missing block,
  pruned state) is delivered to the client and does not cost the supplier. Relay
  miner refusals, timeouts, rate limits, spent quotas and capacity errors are
  graded by one table on every path.
- **Retry and circuit breaking are separate decisions.** A retry never escalates
  into a domain-wide lockout; the breaker keys on the host an attempt dialed and
  fails open when every domain in the pool is broken.
- **Reputation per backend key**, one signal per attempt. Retries and hedges do
  not move a key's failure rate, and a cancelled attempt is never evidence about
  the endpoint. Party-level penalties apply to every key an operator holds, and
  owners link operators through their dedicated domains. A policy penalty is set
  by hand, with its reason, and an operator can be reset; the measured ones
  (`stale_share`, `throttle_share`, `class_share`, `trust_penalty`) are *off*.
- **Method-aware blocks** keep a method away from a host that refuses or cannot
  serve it, without blocking the host for everything else.
- **A new pod starts from the fleet's state**: it hydrates reputation and party
  penalties from Redis and warms sessions before it reports ready.

### WebSocket

- A bridge with ping/pong liveness on both legs, subscription tracking, and
  replay on rebind: pending subscribes and reads are resent, and writes are
  answered "may or may not have been applied". Each client is answered in the
  frame type it sends.
- Connections move off a supplier at a session end, on a drain and on a
  no-answer stall, staying in the best tier; with `stale_response` (*off*), also
  off a stale head.
- Repeated notifications are dropped and charged to the supplier, and one client
  address may hold a limited number of live connections (a tuning knob).
- Per-service controls, *off* until an operator sets them: deny or answer
  chain-wide feeds in the gateway, with a message the operator writes; a
  per-connection notification budget; a share cap per party (`ws_share_cap`).

### Operation

- **Three ports, by design**: relays and health on `3069`, the admin API on
  loopback `9091`, Prometheus on `9090`. `pprof` is off unless set, because heap
  dumps hold signing keys.
- **Admin API** (optional bearer token, `admin_config.auth_token`): reputation and
  per-key timelines, operator drains and resets, reputation policy, per-service
  feature flags, runtime tuning knobs with the value in force per service, and a
  debug probe that pins one supplier for an HTTP relay or a WebSocket
  subscription.
- **Feature flags**, global and per service, defined once in
  `featureflag.DefaultFlags`; config carries only the overrides.
- **Redis is optional.** With it, flags, drains, bans, health-probe results and
  circuit-breaker state are shared across replicas, only the elected leader
  sends probes, and a replica that starts adopts the reputation the leader saved;
  after that each replica scores from its own traffic. Sentinel is supported, and a pod joins a Redis that
  was down when it booted. Without Redis, SAGE runs local-only.
- **Health checks** are config-driven, sent once by the leader and applied fleet
  wide, grouped by the URL each check dials.
- **Auto-drain** runs in shadow by default: the engine records which operator it
  would drain from a failing pool, and acts only with `auto_drain` (*off*).
- **Readiness** holds traffic until sessions are warm, releases on a deadline,
  and exports which half of readiness is failing.
- **Graceful shutdown** on SIGINT/SIGTERM with a 10s drain; open WebSockets are
  closed with 1012. Every goroutine contains its panics, counted in
  `sage_recovered_panics_total`.

### Observability

- Prometheus series for client requests and whose answer each status was,
  attempts and latency per operator, retry and hedge outcomes, selection tiers,
  batches, WebSocket sessions and frames, reputation, and health checks. The
  reference is generated: `docs/metrics.md`.
- A client-facing failure logs its attempt trail and what the request asked for.
- Grafana dashboards, a public quality view and a gateway operator view, generated
  from one source in `grafana/`.

### Config and PATH compatibility

- **Loads a PATH config unmodified.** Parsing is lenient but never silent: an
  unknown key goes to `cfg.Ignored` and is warned at startup, and a key SAGE
  parses but does not honour is reported as unimplemented or inert, with what
  decides the behaviour instead.
- **The client contract is a table.** SAGE's headers, error envelopes and health
  routes sit beside PATH's in `docs/path-compat.md`, each row pinned by a test.
- **Value types throughout**: the zero value is the safe default. Chain semantics
  such as chain IDs belong to the QoS plugin, validated at wire time.
- A config value may be `${VAR}`, expanded from the environment.

### Build and release

- `make sage_build` (CGO-free), `make test_unit` (`-short -race`), `make go_lint`
  (with `deadcode`), `make docs`, and an in-process mock backend
  (`bench/mock-config.yaml`) to run and load-test with no fullnode or suppliers.
- **Tagged releases** build linux and darwin binaries for amd64 and arm64 with
  checksums, and push `ghcr.io/pokt-network/sage:<tag>`; a release that is not a
  pre-release also moves `:latest`. A tag publishes only if CI passed on its
  commit.
- **CI gates on `govulncheck`** against a reviewed allowlist
  (`.github/vuln-allowlist.txt`), which records why each accepted finding is
  acceptable and flags entries that have stopped being reported. Dependabot
  covers Go modules, Docker and GitHub Actions.

### Security

- **SAGE authenticates no clients and rate-limits nothing.** Every relay it
  accepts is signed with the gateway key and spends staked POKT, so `3069` belongs
  behind an authenticating, rate-limiting edge. README and `SECURITY.md` say so.
- **Error responses carry no internal detail**: clients get the error kind and
  SAGE's message, and the cause chain stays in the log.
- **Prometheus label values are bounded by policy**, so a new metric cannot add an
  unbounded label.
- Outbound gRPC sets TLS 1.2 as the floor for supplier and fullnode connections.

### Notes

- Built against **poktroll v0.1.37**. Relay signing is tested against its
  relay-miner verifier, for an application signing for itself and for a
  delegated gateway.
- SAGE is a restructured successor to **PATH**. Bugs from PATH production are
  structurally prevented, listed in `ARCHITECTURE.md` under *Production Lessons
  Baked Into Architecture*.

[Unreleased]: https://github.com/pokt-network/sage/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/pokt-network/sage/releases/tag/v0.1.0
