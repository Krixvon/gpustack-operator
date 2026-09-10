# Issue 431 Snapshot admission checkpoint

> **Purpose** — implementation and verification record for issue 431 snapshot admission checkpoint.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~8 min

Local candidate only; tasks 1.3/3.1 remain incomplete. This checkpoint neither
publishes placement nor installs/enables an admission endpoint. Missing real
Backend or publisher-fence readers causes denial; no runtime mock, approval
boolean, tenant route, credential, RBAC or Lease policy was added.

## Contents

- [Base and scope](#base-and-scope)
- [Implemented admission](#implemented-admission)
- [Required trusted interfaces and missing real adapters](#required-trusted-interfaces-and-missing-real-adapters)
- [Unknown-field generator delta](#unknown-field-generator-delta)
- [Targeted verification and tool limits](#targeted-verification-and-tool-limits)

## Base and scope

- Upstream v0.5.1 `a90444fa810ed9077813cd2b30d74b3d1450f18e` is unchanged.
- Local parent `1367b1b53bbfa2ce3c602db6632b92bb0eb3327d`, branch
  `codex/issue-431-storage-api`, worktree
  `/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator`.
- New side-mounted `pkg/storageintent/placementadmission`, six Snapshot-only
  marker comments, original CRD generator opt-in array-item support, its
  synthetic test, one existing pruning-test expectation and these documents.
  No Instance API/core runtime/dependency/version changes or remote writes.
- File ownership manifest: `storage-placement-admission-431-files.txt`.
  Nodeprobe and the parent's placement-name implementation are unchanged.

## Implemented admission

`NewHandler(Config, Dependencies)` returns an inert handler for the real controller-runtime
`admission.Request` . Config explicitly binds release namespace, Backend ServiceAccount and release
operator ServiceAccount. Its default is off. `HTTPWebhook` and `Configuration` only construct candidates;
no route/server/install call occurs. Configuration is Exact/Fail, all Snapshot operations/subresources,
without selector bypasses.

Identity is trusted only over a future authenticated API-server-only transport.

- Backend-only CREATE/UPDATE/DELETE, exact resource/group/version/kind and
  configured namespace. Operator/admin/tenant, alternate converted kinds,
  CONNECT and every subresource are denied. PATCH/apply arrive as UPDATE.
- Root exactly apiVersion/kind/metadata/spec; exact phase and nested keys;
  unknown versions, missing/null/wrong-type fields, duplicate JSON keys and
  malformed Unicode are denied before authority reads. Integer versions must
  be positive int64 decimal integers; committed revision is nonnegative.
- Pending has only its six envelope fields plus next revision and digest.
  Active has exactly podBinding, policyRef, probeRef, fingerprint and nonempty
  eligibleNodes in addition to the envelope. Terminal has envelope only.
  Pod/node bindings are structurally checked but never become proof by shape.
- Name uses `placementname.CanonicalName` unchanged. Identity/relationship
  anchors remain immutable. UPDATE verifies old/new UID/resourceVersion and
  directly reads the current Snapshot to match old UID/RV/complete spec.
  CREATE requires absence and Pending, never direct Active. DELETE requires
  durable terminal Backend state even if its old carrier is still Active.
- Generation/revision never decrease. Active changes only through Pending at
  a higher publication generation and unchanged prior revision. Pending can be superseded by a
  higher-generation Pending or completed at the same generation from current committed state. Active
  prior-revision restoration is possible only when current Backend facts match exactly; forward repair
  can advance revision. Terminal completion cannot precede the Pending candidate revision.

  Terminal never transitions back to another phase. Exact spec replay still requires current durable
  state and fence validation.
- Nonempty ownerReferences/finalizers and termination metadata are denied;
  GC is not a substitute for Backend terminal cleanup. Legal labels,
  annotations and managedFields remain usable. Kubernetes may normalize
  system/metadata syntax before admission; this cannot reject bytes already
  removed there. Damaged legacy objects that cannot establish a strict
  canonical identity are denied, not granted a broad cleanup bypass.
- Proof timestamps use strict UTC calendar syntax and arbitrary decimal
  precision, without Go RFC3339Nano truncation. Nodes are sorted/unique and
  name/UID unique, label equals public ID, expiry is strictly after observation
  and at most 300 seconds later. Current proof must independently match fresh
  effective readback and be neither future-observed nor expired at that read.
- Real direct clients GET current Snapshot, Lease, leader Pod, referenced Probe
  and eligible Nodes with empty resourceVersion (not informer/RV=0 authority). Active must match Probe
  UID/generation/policy/cluster/fingerprint, exact targets, and live protected Node label/name/UID. The
  concrete Lease must match the fence readback and is reread after other checks. API errors or changed
  state deny.

  The handler has a four-second context budget under a five-second webhook timeout; adapters must honor
  cancellation.

These separate API/Backend reads are **not an atomic transaction**. The actual
publisher must hold the enforced Lease and commit the specified protocol;
Pod admission must independently revalidate current authority at Pod CREATE.
This checkpoint does not execute or certify either runtime protocol.

## Required trusted interfaces and missing real adapters

`PublicationReader.ReadPublication(ctx, instancePublicID)` receives only the immutable lookup key, not
the submitted candidate to approve. It returns durable reservation state/public IDs/publication
generation, optional pending prior revision/digest plus candidate revision/digest, committed row-derived
complete Snapshot spec/digest, and independent effective authority readback.

No `Approved` , `Verified` , request-supplied source or boolean escape exists.

The Backend source reviewed in `gpu-cloud-431-wave3-completion` is
`gpustack/krixvon/nfs_placement_{models,store,documents}.py` . Its store is explicitly **flush-only**,
not a runtime safety receipt. Initial Pending's null prior revision/digest maps to zero/empty here;
reservation generation is separate from the old committed row generation during refresh. Terminal source
contains reason/public IDs and projects no Active authority.

Reserved initial publication must not require or manufacture a pre-current Instance shell.

The source cannot yet supply a production Effective adapter. A correct adapter must recompute Pod storage
binding from internal reserved identities plus trusted actual desired/current projection and current
PV/PVT/owner/cluster, without exporting those internal identities. It must also join proof to the exact
accepted observation/ingestion receipt for Probe UID/generation and fingerprint.

`read_effective` alone lacks this provenance, and a quarantine cursor is not it. Combining a fresh Probe
with old effective proof is forbidden. Missing joins return no Effective result; Active then denies.
Actual transport, transaction/isolation, subscription identity, digest/defaulting and durable receipt
integration remain required, not DTO fill-in work.

`PublisherFenceReader.ReadPublisherFence(ctx, instancePublicID)` must return current Lease plus a proved
request/ack lineage, current leader-election Pod identity/Pod readback and authoritative
request/ack/current instants.

Handler checks Backend holder, exact Lease UID, nonempty opaque request RV different from current RV,
positive epoch matching the raw fence-epoch annotation, target generation, request ID and exact
acknowledgement including current operator Pod UID. Lease duration must be 30 seconds and unexpired; ack
must commit within 8 seconds, including exact fractional boundary comparison.

The reader itself still must prove drain completion, exact CAS lineage, Pod-bound authenticated leader
identity, epoch invalidation/renewal and clock provenance. A typed tuple or Pod shape cannot attest
those.

The main controller has fixed canonical annotation wire separately (`fence-epoch`, `drain-request-id` ,
`target-publication-generation` , `drain-ack` under `storage.gpustack.ai/` ), in Backend
`nfs_placement_lease_wire.py` and shared `tests/krixvon/fixtures/nfs-placement-lease-v1.json` (SHA256
`fe433683f1a4e3a6fd57b2f3dbbbce4c5407477d088bb0cf1f510ff0f75952c3` ).

The next Lease slice must consume those bytes; this checkpoint does not claim Go wire integration and
does not invent another encoding or install a Lease webhook. At this checkpoint no production
Backend/current-proof or publisher-fence reader is supplied, so there is no runtime allow path.

Remaining acceptance: real readers and their authenticated transport; durable
receipt/DB-CAS/terminal and leader/Lease integration; Lease/Pod admission and
in-flight drain; identity/RBAC/quota/install inventory; APIService join; crash,
concurrent-replica and live compatibility/canary evidence. None is implied by
the following unit/schema test results.

## Unknown-field generator delta

Only Snapshot root/spec/podBinding/policyRef/probeRef and eligible-node object items preserve unknown
fields, allowing strict raw admission to reject them. Known-property pruning would otherwise silently
remove nested extras. The approved `KRIXVON-CUSTOM` opt-in marker
`+k8s:validation:preserveUnknownItemFields` accepts only slices of objects, marks Items.Schema (not the
array/root), and has a synthetic positive/negative regression.

EligibleNodes is its sole production usage.

One `go run ./hack/storage-crd -write` invokes the original CRD generator; one subsequent invocation
without `-write` reproduced bytes exactly. The generated diff is six added preservation lines solely
inside NFSPlacementSnapshot. Probe and Observation generated function bodies compare byte-identical to
parent (5086 and 5223 bytes respectively). Their source types did not change.

The Observation pruning test now checks Probe remains unpreserved, rather than incorrectly asserting
Snapshot can never independently opt in. Its remaining tests pass unchanged.

New 49-output hash manifest: `storage-placement-admission-generated.sha256` , 49/49 verified. Exactly one
generated file differs from the previous manifest: `api/storageintent/v1alpha1/zz_generated.crds.go` ,
SHA256 `4b9262fcb4accf11ec0cddcebf49c428e02ec3bfe1b970141b69e51d88268772` . No full generator run or
handwritten generated edit occurred.

Other generators' historical outputs remain unchanged; this is CRD-only reproduction evidence, not a
claim that comment changes would leave a full generator run identical.

## Targeted verification and tool limits

Commands from this worktree used Go 1.25.8, task-local GOMODCACHE/GOCACHE and
`GODEBUG=gotypesalias=0 CGO_ENABLED=1`:

```sh
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go test -race -v ./pkg/storageintent/placementadmission -count=1
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go test ./pkg/storageintent/placementadmission ./pkg/storageintent/observation ./api/storageintent/v1alpha1 -count=1
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go test ./gen/api/generator/cmd/crd-gen/generators -run TestStorage -count=1
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go run ./hack/storage-crd
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 GOLANGCI_LINT_CACHE=$PWD/.cache/golangci .sbin/golangci-lint run ./pkg/storageintent/placementadmission/... ./gen/api/generator/cmd/crd-gen/generators/...
shasum -a 256 -c docs/storage-placement-admission-generated.sha256
git diff --cached --check
```

Results: race PASS (15 top-level tests / 139 named subcases, 1.951 seconds),
all three scoped packages PASS, generator regression PASS, original CRD
byte-for-byte reproduction PASS, lint 0 issues, generated hashes 49/49 OK.
The macOS linker emitted the existing LC_DYSYMTAB warning; race command exit 0.
This report records the observed tool results, not a live API-server test.

Actual fixed-version pruning tests preserve root/status/spec/nested/item extras
then prove handler denial before API reads; legitimate metadata and all three
phases pass. The generated storage CRDs also pass existing structural/CEL
validation. Direct client tests use NewSimpleClientset, not real API-server
CAS/defaulting/identity proof. No broad security/index scan was rerun.

LSP used before semantic navigation. Two first diagnostic calls timed out; configuration/server/status
were checked and retries recovered. Nine new Go files plus generator source/tests and touched pruning
test report 0 final diagnostics. `nfs.go` retains six existing metadata-omitempty informational hints;
its only changes are marker comments, not those fields.

GitNexus detect_changes was attempted and reports this repo unindexed; no global configuration or index
changes were made.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
