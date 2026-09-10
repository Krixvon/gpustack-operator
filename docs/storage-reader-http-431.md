# #431: concrete HTTP BackendReader, local candidate

> **Purpose** — implementation and verification record for #431: concrete http backendreader, local candidate.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~7 min

Base: `f3094d8ba0d6e3b805377eaca8e3a74eeb06cf5a` , on the existing v0.5.1 upstream baseline. This slice
adds four Go files in `pkg/storageintent/placementread` ; it does not change the existing Reader,
controller, API schema, generated files, dependency versions, credentials or installation. Concurrent
controller termination changes belong to another agent and are excluded from this slice's manifest and
commit.

## Contents

- [Actual transport inventory](#actual-transport-inventory)
- [Fixed three-method wire](#fixed-three-method-wire)
- [Concrete adapter and fail-closed behavior](#concrete-adapter-and-fail-closed-behavior)
- [Narrow validation evidence](#narrow-validation-evidence)
- [Actual Python/Go integration](#actual-pythongo-integration)
- [Remaining deployment gates](#remaining-deployment-gates)

## Actual transport inventory

The Backend's `gpustack/api/auth.py:get_current_user` and `get_user_from_api_token` already verify
persisted API keys and active principals. `get_cluster_principal` is NOT sufficient for this readback: it
also accepts admins and legacy platform-wide server-token principals.

The separately owned Backend router must restrict authentication to the exact persisted SYSTEM principal
referenced by `Cluster.system_principal_id` , freshly derive the permanent cluster identity from DB, and
obtain its trusted current runtime. An input cluster ID, URL, digest or `approved` field is never this
authority.

`Server._enqueue_operator_process` in `gpustack/server/server.py` starts
`gpustack-operator wg` with a random Unix socket inside a mode-0700 directory.
`gpu_instances/gateway_client.py` trusts that Unix filesystem boundary, not its
self-signed TLS certificate. This is the Backend-to-local-worker-gateway
direction; it is not a remote worker/controller-to-Backend reader connection.

The gateway's `constructRestConfigByGPUStackAPI` and Backend's `get_k8s_client_config` use a registration
token with the cluster proxy. The worker-side proxy replaces incoming authentication with its own
ServiceAccount. That is NOT the dedicated Backend NFS Kubernetes identity, and is NOT an approved
credential source for this new reader.

Dedicated Backend-to-Kubernetes transport construction and remote Go-to-Backend credentials remain
distinct.

## Fixed three-method wire

Origin is trusted construction configuration; the fixed prefix is
`/v2/internal/nfs-placement`.

| Go method | HTTP method and suffix | Successful JSON |
| --- | --- | --- |
| ReadPublication | GET `/publications/{instance_public_id}` | publication object |
| ReadInstance | GET `/instances/{instance_public_id}` | current binding object |
| ResolveInstance | POST `/instances/resolve` | current binding object |

Resolve accepts exactly `namespace`, `name`, `uid` as lookup strings, not
authority. No lookup carries cluster, epoch, submitted spec or proof.

Publication has exactly seven keys: `instancePublicID`,
`relationshipPublicID`, `reservationState`, `publicationGeneration`, `pending`,
`committed`, `effective`. The last three are explicitly nullable. Initial durable
reservations may have generation zero; that is not a current binding or Pod grant.

Pending has `priorRevision` , `priorDigest` , `candidateRevision` , `candidateDigest` ; the initial prior
is integer zero and empty string. Committed has `spec` and `candidateDigest` ; spec is the existing exact
Active/Terminal Snapshot shape. Candidate digests retain their existing 64 lowercase hex format, without
adding `sha256:` .

Effective has exactly `now` , `clusterPublicID` , `podBinding` , `policyRef` , `probeRef` ,
`endpointFingerprint` , `eligibleNodes` . Nested storage fields use existing camelCase storage types.

Current binding has exactly the existing eight fields: `instancePublicID`,
`relationshipPublicID`, `namespace`, `name`, `uid`, `resourceVersion`,
`reservationState`, `publicationGeneration`. The state must be current and
generation positive. resourceVersion remains opaque text, including leading
zeros and Unicode; versions never pass through float64.

All non-200 responses fail unavailable; 404 is the sole special case for binding
methods, returning nil without authority. Publication 404 fails unavailable.
Server error text, URLs, bodies and credential errors are never returned to the
caller. The Backend-owned authentication and cross-cluster 404 decisions are not
implemented by this Go adapter.

## Concrete adapter and fail-closed behavior

`NewHTTPBackendReader(HTTPBackendConfig)` implements the existing BackendReader interface. Enabled
defaults false. The caller must supply its existing trusted HTTP transport, including credential
injection and TLS trust; this module does not create a token source, mint a credential or read a platform
token. Remote origins require HTTPS, with no userinfo, path, query or fragment.

Explicit `AllowLoopbackHTTP` accepts only literal loopback IPs for task-local tests.

The adapter clones the HTTP client configuration, clears any cookie jar, refuses redirects and does not
cache or perform application retries. The supplied trusted transport must also respect request
cancellation and the no-retry requirement. Each operation caps total request/body time at four seconds
(an earlier caller deadline wins), and caps the decoded HTTP response entity at 4 MiB. No body is
accepted after timeout.

JSON content type is required. These are conservative transport availability limits, not new proof or
authority semantics.

Decoding rejects duplicate keys, unknown or case-folded keys, missing required keys, invalid
UTF-8/surrogate escapes, malformed/trailing documents, numeric RV, integer overflow,
booleans/fractions/exponents for integer fields, and wrong returned lookup identities. Separate transport
types spell every JSON key; the untagged authority interface structs are not accidentally decoded through
Go's case-insensitive field matching.

Snapshot phase-specific shape remains exact.

Decoded objects are readbacks, not attestations. The existing Reader still
requires immutable UID binding, current raw Instance double-read, current
Snapshot, Probe/Node proof and publication consistency. Current Lease and Pod
admission checks remain necessary. A server-side concurrent authority change may
return 503; this adapter must not hide it with a retry.

## Narrow validation evidence

Commands run from the Operator worktree with:

```sh
GOTOOLCHAIN=go1.25.8
GOMODCACHE=$PWD/.cache/gomod
GOCACHE=$PWD/.cache/gobuild
GODEBUG=gotypesalias=0
CGO_ENABLED=1
```

- First real TLS binding tracer initially failed to compile for the absent
  constructor, then passed after implementation.
- Duplicate-UID response tracer initially failed with `duplicate authority
  fields accepted`, then passed after strict decoding. No relaxed wire fix.
- `go test -race -json ./pkg/storageintent/placementread -run '^TestHTTPBackend' -count=1`:
  46 passing tests (9 top-level + 37 subtests), zero failures/races. The optional
  Python test was skipped without environment configuration and is NOT counted
  as a passed cross-process test.
- Covered real TLS HTTP methods and injected test bearer transport, int64 max,
  opaque RV, initial/Terminal safe records, nested/duplicate/Unicode rejection,
  401/403/503/redirect, bad TLS, cancellation, response truncation, 4-MiB raw and
  gzip-decoded size caps, and an actual four-second total deadline.
- `.sbin/golangci-lint run --new-from-rev=f3094d8ba0d6e3b805377eaca8e3a74eeb06cf5a --timeout=5m ./pkg/storageintent/placementread`:
  zero issues, using `GOLANGCI_LINT_CACHE=$PWD/.cache/golangci`.
- Four final LSP files: zero diagnostics. Three initial diagnostic calls timed
  out; config/status confirmed the Go server running, and bounded file-scoped
  symbol-open plus diagnostic retries succeeded. No global configuration changed.
- GitNexus query/detect_changes was attempted; this isolated checkout is not
  indexed. No unrelated index rebuild or all-repository scan was performed.

Evidence (relative to this worktree):

| Artifact | SHA256 |
| --- | --- |
| `.dist/storage-reader-http-tests.log` | `156addd538908703f46d55e564e4d1048b1753788eae59cdb01b78efec1297a1` |
| `.dist/storage-reader-http-lint.log` | `e92606b0bf483111dff0a120c315ea165821348f31365020e2468a0059095c47` |
| `.dist/storage-reader-http-lsp.json` | `03d5dc1495df148677d2b9fd890e92deb39cdd298ef515eb222cbe00a0b2c39c` |
| `.dist/storage-reader-integration.test` | `6d05fc02662b89a4d23ccc1ccfed23fe6eafbe8b1a6122028d364bc09985c4f6` |

## Actual Python/Go integration

The opt-in `TestHTTPBackendReaderPythonIntegration` reads only task-local
`KRIXVON_READER_INTEGRATION_URL` , `KRIXVON_READER_INTEGRATION_TOKEN` , and
`KRIXVON_READER_INTEGRATION_BINDING` . The test-only RoundTripper injects that test bearer credential. It
calls all three real methods, checks exact binding and current Active/effective publication, and requires
wrong-UID absence.

No environment means an explicit skip, not integration evidence.

Build: `go test -c -o .dist/storage-reader-integration.test ./pkg/storageintent/placementread`.
Run by the Backend's real PG/auth/lifespan/uvicorn test with
`-test.run '^TestHTTPBackendReaderPythonIntegration$' -test.v`.

The initial cross-process runs observed Backend 503 on different methods while the Python precheck could
return 200. Safe instrumentation distinguished this from decoding: the Go request failed unavailable
after about 0.02 seconds, not after its deadline. The main agent observed PublicationUnavailable during
background WATCH/BOOKMARK revision changes. The unchanged Go binary subsequently passed one actual
cross-process run.

This does not erase the prior 503 evidence. The final Backend-owned five-case integration run passed 5/5,
with zero failures, errors or skips, in 29.30 seconds (591 warnings). It ran the final Go binary
`6d05fc02662b89a4d23ccc1ccfed23fe6eafbe8b1a6122028d364bc09985c4f6` against actual Python authentication,
DB identity, runtime and HTTP routes for all three methods plus wrong-UID rejection.

The positive fixture uses quiet WATCH, while a separate case explicitly verifies mid-read credential
expiry rejection. This proves the bounded integration behavior, not availability under real concurrent
WATCH churn or live deployment. It neither adds automatic retries nor relaxes the server's authority
checks.

Parent-owned final JUnit: `/tmp/gpu-cloud-431-reader-router-final.xml` , raw SHA256
`3d533977cd7bd861e5bd8f5fb93c457962916e198fc294bca10a8269a82edfd4` . The Backend preserves it losslessly
at
`openspec/changes/nfs-reachability-validator-placement/evidence-2026-09-07-reader-http/gpu-cloud-431-reader-router-final.xml.gz`
; the companion Backend report is `evidence-2026-09-07-reader-http.md` in the same OpenSpec change.

No separate final stdout log file was captured or invented.

## Remaining deployment gates

There is still no approved real remote Operator credential/TLS injection or enabled production provider.
Existing cluster registration/global tokens have not been copied or repurposed. Dedicated Backend
Kubernetes identity and discovery/RBAC/quota verification are separate prerequisites. No live/staging
call, installation, credential issuance, remote push or enablement occurred.

This slice is not third-wave completion or proof of a deployed authenticated provider. Existing probe
execution/backlog, terminal drain/unmount and final rollout gates are not replaced by these HTTP tests.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
