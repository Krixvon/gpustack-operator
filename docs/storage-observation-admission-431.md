# Issue 431 Observation admission candidate

> **Purpose** — implementation and verification record for issue 431 observation admission candidate.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~7 min

Local source and targeted-test candidate only. It is not installed, enabled,
published, or verified against a live cluster. It does not complete all of
OpenSpec tasks 1.3/2.3 or make reachability evidence placement authority.

## Contents

- [Fixed scope and provenance](#fixed-scope-and-provenance)
- [Implemented interface and checks](#implemented-interface-and-checks)
- [API-server clock proof (fixed dependency source)](#api-server-clock-proof-fixed-dependency-source)
- [Unknown fields, generator exception, and reproducibility](#unknown-fields-generator-exception-and-reproducibility)
- [Exact final commands and results](#exact-final-commands-and-results)
- [Explicit remaining gates / not implemented](#explicit-remaining-gates--not-implemented)

## Fixed scope and provenance

- Upstream `gpustack/gpustack-operator` v0.5.1, exact
  `a90444fa810ed9077813cd2b30d74b3d1450f18e`; parent API checkpoint
  `27d23f71663b2cfd465f75d68c45e58c9e98652b` on
  `codex/issue-431-storage-api`.
- Workspace: `/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator`.
- Go 1.25.8 and Kubernetes 0.35.3 remain pinned; no go.mod/go.sum/staging,
  worker API, v1 Instance alias/cast, dependency, or version changes.
- No remote fork/push, image build/publication, workflow, credential, cluster
  call, staging/live test, RBAC escalation, or automatic installation.
- The new manifest `storage-observation-admission-generated.sha256` records
  the current 49 generated outputs. The previous manifest is historical to the
  parent checkpoint: 45 outputs are unchanged; four now differ (CRD schema,
  protobuf comments, OpenAPI description, apply-configuration description).

## Implemented interface and checks

`pkg/storageintent/observation` exposes `NewHandler`, `Handle` on the real
controller-runtime `admission.Request`, an inert HTTP AdmissionReview wrapper,
`Configuration`, and the shared `CanonicalName` function. The generated direct
API client is injected; tests use the same handler with its generated fake.
There is no caller-supplied "trusted binding" built from the Observation body.

- Exact configured release namespace, resource/group/version/kind and no
  converted alternate kind/resource; every subresource is denied.
- CREATE only from the exact dedicated release probe ServiceAccount username.
  DELETE only from the configured Backend ServiceAccount. UPDATE (including
  PATCH/apply), CONNECT and other operations are denied, even for Backend/admin.
  Backend deletion deliberately does not require a damaged historical spec to
  pass CREATE validation before it can be removed.
- Strict exact root/spec/nested keys and scalar values. Raw AdmissionReview
  object decoding rejects duplicate keys, invalid UTF-8/surrogate escapes,
  unsupported contract/outcome, nulls, missing fields, wrong scalar types,
  whitespace/control-character identifiers and non-positive/overflow integers.
  This applies to bytes received from the API server; it cannot recover
  duplicate keys or other syntax already normalized by the API server.
- Nonempty finalizers and ownerReferences are rejected on CREATE: finalizer
  removal would require forbidden UPDATE, and ownership would add a GC deletion path. Non-null
  deletionTimestamp/deletionGracePeriodSeconds are denied when present in admission. Labels, annotations,
  managedFields and empty ownership arrays remain valid. Generic API-server CREATE first clears
  client-supplied deletion metadata; we do not claim the webhook can reject a field already removed
  there.

  No GC DELETE exemption was introduced.
- Direct cluster-scope GET Probe then Node using `metav1.GetOptions{}` (empty
  resourceVersion, never informer/RV=0/WithoutQuorum): verify Probe name/UID/ generation, contract,
  policy ID/revision, cluster ID, endpoint fingerprint, probe interval/timeout/backlog constants, sorted
  unique exact target tuple, live Node name/UID and protected `storage.gpustack.ai/node-public-id` value.
  Empty targets, deleted resources, stale bindings or any API error fail closed.

  These separate GETs are not an atomic multi-object snapshot; the Backend must still recheck
  authoritative state during ingestion.
- Canonical names use the unchanged shared fixture
  `api/storageintent/v1alpha1/testdata/observation-wire-v1.json`, SHA256
  `c9c43e3f6cd4e5cc5a9f7d0308df247e1e505a0f885cc496dfaaf75f4ffceeb2`.
  UTF-8 JSON does not escape HTML/U+2028/U+2029 or normalize Unicode; generation
  is positive decimal int64; full SHA256 becomes lowercase unpadded base32.
- Calendar and UTC spelling are strict. Intervals are minute-aligned Z only;
  observedAt allows Z or +00:00, with arbitrary decimal fractional precision.
  Whole-second comparison plus the nonzero fractional remainder prevents Go's
  RFC3339Nano truncation from accepting a timestamp beyond the 30-second limit.
  Only current/prior-nine creation buckets are accepted, and observations must
  be in their exact interval. No webhook-host clock fallback exists.

## API-server clock proof (fixed dependency source)

The trusted clock is the API-server-owned, serialized
`metadata.creationTimestamp` of the CREATE object, not a submitted spec field
or `time.Now()` on the webhook host. Missing/unexpected precision fails closed.

1. `staging/k8s.io/apiextensions-apiserver/pkg/registry/customresource/etcd.go:48`
   constructs CRD storage with `genericregistry.Store`.
2. `.cache/gomod/k8s.io/apiserver@v0.35.3/pkg/endpoints/handlers/create.go:171`
   invokes `WipeObjectMetaSystemFields` for ordinary CREATE. That primitive in
   `pkg/registry/rest/meta.go:30` clears creation/UID/deletion system metadata.
3. The same dependency's `pkg/registry/generic/registry/store.go:484` invokes
   `FillObjectMetaSystemFields` before `BeforeCreate` at 501 and the validating
   callback at 507. `pkg/registry/rest/meta.go:39-41` unconditionally assigns
   the API-server time and a new UID, replacing any client value.
4. `pkg/registry/rest/create.go:190-221` creates the validating admission
   attributes from this initialized object. It does not reuse the original body.
5. `staging/k8s.io/apimachinery/pkg/apis/meta/v1/unstructured/unstructured.go:356`
   serializes the CRD timestamp through `Time.MarshalQueryParameter`, and
   `time.go` uses UTC RFC3339 whole seconds. The contract here intentionally
   uses that serialized API-owned second; the handler cannot infer discarded
   subsecond precision.

Tests invoke the actual system-field wipe/fill primitives on Unstructured and
verify replacement/whole-second precision. The Store ordering is verified from
fixed source, not asserted as a running-cluster integration test. Trust in the
AdmissionRequest identity/clock requires authenticated API-server-only webhook
transport; the HTTP wrapper itself does not authenticate callers.

## Unknown fields, generator exception, and reproducibility

Kubernetes pruning re-enters a known property's schema even inside a preserved object
(`staging/k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning/algorithm.go`). Therefore
preservation is enabled only at the Observation root and its spec, probeRef, policyRef and node object
boundaries. The handler then rejects unknown fields. Probe and PlacementSnapshot generated definitions
are byte-identical to the parent checkpoint.

This is not client-only fieldValidation=Strict and does not confuse silent pruning with rejection.

Two minimal original-generator changes are marked `KRIXVON-CUSTOM`:

- Opt-in root `+k8s:crd-gen:preserveUnknownFields` support.
- Normalize the documented bare `+k8s:validation:preserveUnknownFields` flag to
  `preserveUnknownFields=true` in collectMarkers only. The original shared
  ParseMarker requires `=` and otherwise silently ignores the flag. The shared
  parser and other marker behavior remain unchanged.

The one full `gen/api` run first exposed the bare-field marker issue: root was preserved, nested unknowns
were still pruned. After the approved narrow fix, the original CRD generator alone regenerated the
storage CRD. No generated file was hand-edited. `hack/storage-crd` is a bounded adapter invoking the same
original generator and header/package alignment, not a second schema generator.

Its default mode generates in a temporary directory and compares exact bytes; only explicit `-write`
replaces the single storage CRD output.

## Exact final commands and results

From the workspace root, all Go calls use task-local dependency/build caches:

```sh
export GOTOOLCHAIN=go1.25.8
export GOMODCACHE="$PWD/.cache/gomod"
export GOCACHE="$PWD/.cache/gobuild"
export GODEBUG=gotypesalias=0
export CGO_ENABLED=1
go test ./gen/api/generator/cmd/crd-gen/generators -run '^TestStorageRootPreservationOptIn$' -count=1
go run ./hack/storage-crd -write
go run ./hack/storage-crd
go test -race -v ./pkg/storageintent/observation ./api/storageintent/v1alpha1 -count=1
GOLANGCI_LINT_CACHE="$PWD/.cache/golangci" .sbin/golangci-lint run ./pkg/storageintent/observation/... ./api/storageintent/... ./gen/api/generator/cmd/crd-gen/generators/... ./hack/storage-crd/...
git diff --check
shasum -a 256 -c docs/storage-observation-admission-generated.sha256
```

- Generator opt-in/nested marker regression passed.
- Storage CRD byte-for-byte temporary-directory reproduction passed.
- Race tests passed: 19 top-level tests plus 131 named subcases (12 new
  Observation tests plus 7 existing API/client tests; additional input loops
  are not counted as separate test names).
- Actual fixed-version pruning preserves unknown root/status/spec/probeRef/
  policyRef/node fields, after which the real handler denies all six cases;
  valid metadata/managedFields survives and is allowed.
- Targeted read-only lint: 0 issues. Incremental `git diff --check`: clean.
  The parent checkpoint's inherited generated.proto EOF blank-line exception
  is unchanged; no formatter edits were made to that generated file.
- No deletions or unrelated generated changes; shared fixture unchanged.
- Darwin race linker reports the existing malformed LC_DYSYMTAB warning; both
  test binaries execute successfully with no race report.
- Full final test/reproduction log (local, ignored):
  `.dist/storage-observation-admission-tests.log`, SHA256
  `c4edd27458d850679ee772393aacfb955a2ef409cc535e0272b9dc268c00d09d`.
- LSP: JSON/wire diagnostics 0. Admission diagnostics timed out; effective
  config/status confirmed Go running, then Go compiler/race tests and targeted
  lint supplied static checking. GitNexus detect_changes was attempted and
  reports this clone unindexed; no full indexing/scan was performed.

The full generator command used the existing logical task-local module path,
as documented at the parent API checkpoint (the upstream wrapper has physical
path assumptions). Exactly one full run occurred in this step:

```sh
cd -L .cache/source/gpustack.ai/gpustack
PATH=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin:/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin/protoc/bin:$PATH GOTOOLCHAIN=go1.25.8 GOMODCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gomod GOCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go run -mod=mod ./gen/api
```

## Explicit remaining gates / not implemented

- Runtime route/setup and webhook installation are NOT wired. Default Config
  returns no handler or configuration. Returned configuration is inert,
  failurePolicy=Fail, matchPolicy=Exact, sideEffects=None, all operations and
  Observation subresources, without namespace/object selectors that bypass
  denial. Creating this value does not install it or establish authentication.
- Authenticate API-server-only transport, issue scoped TLS configuration,
  install fail-closed webhook and minimal RBAC/quota policies together before
  permitting Observation writes. Do not install the preservation-only CRD and
  claim unknown-field rejection while the webhook is absent.
- Probe/Snapshot admission and runtime reconciliation, active name-ledger
  authority enforcement, protected-label writer admission, dedicated probe Pod
  execution/SA-to-node fencing, Lease/Pod fencing, tenant permissions and quota
  enforcement remain separate. No Observation UPDATE CEL was added: the raw
  handler rejects UPDATE; this is not enforced while it is uninstalled.
- Backend ingestion must recheck current authority, durable ordering/replay,
  commit-before-delete and deletion UID/resourceVersion preconditions. This
  handler authorizes the Backend DELETE identity; it cannot attest a database
  commit happened. No Lease, workload Pod, or placement permission is created.
- Live authenticated API-server integration and end-to-end probes remain
  untested. The local HTTP test uses synthetic AdmissionReviews, not staging.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
