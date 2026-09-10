# #431 v1 projection, real Pod drain and handoff checkpoint

> **Purpose** — implementation and verification record for #431 v1 projection, real pod drain and handoff checkpoint.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~9 min

This is an executable **local, default-off candidate**, not W3 acceptance,
deployment approval, a live Kubernetes test, or completion of the NFS checker.
No remote push, credential, role, manifest installation, or environment change
was performed. Parent checkpoint: `e94f7bbb6b8dad5e332c52794ae4d1f22a3106a8`;
upstream remains v0.5.1 `a90444fa810ed9077813cd2b30d74b3d1450f18e`.

## Contents

- [Connected execution boundary](#connected-execution-boundary)
- [Fixed interfaces and wire](#fixed-interfaces-and-wire)
- [Verification and generator scope](#verification-and-generator-scope)
- [Remaining actual prerequisites, not completed by fixtures](#remaining-actual-prerequisites-not-completed-by-fixtures)

## Connected execution boundary

1. `placementread.Reader` resolves immutable public Instance identity through
   the required Backend durable UID binding, then reads the **raw** namespaced
   `worker.gpustack.ai/v1alpha1 instances` resource. It never builds authority
   from a Pod label, an annotation, a guessed name, or aggregated v1 recursion.
2. It joins the committed Backend publication and fresh effective proof to the
   direct Active Snapshot, current Probe and Nodes, then re-reads raw Instance
   and Snapshot UID/RV/spec. Missing binding, changed UID/RV, missing receipts,
   Pending/Terminal, changed proof/target, or API failure denies the read.
3. The real `InstanceHandler.CastObjectFrom` adds the v1-only projection after
   that read agrees with the object being served. Unavailable authority means
   no placement projection, not invented success. The backing CRD is unchanged.
4. Backend handoff admission requires its existing, privately observed drain
   fence, direct **aggregated v1** read matching durable UID/RV, original raw
   desired spec and projected storagePlacement, and current leader Pod identity.
   The only handoff annotation is `storage.gpustack.ai/fence-epoch = old + 1`.
   Holder becomes `operator/<current leader Pod UID>`; request/generation/ack
   annotations are cleared; other Lease fields are preserved except renewTime.
5. The independent direct observer follows its own ack-to-handoff transition.
   A cold observer cannot import an existing operator-held Lease as proof.
   Native duration remains 30 seconds. Missed mandatory renewal start windows
   stop Pod authority conservatively at 10 seconds; the runtime attempts renewal
   every 8 seconds. Current Pod-bound leader and exact old UID/RV remain required.
6. The **actual InstanceReconciler's sole Pod CREATE call** now passes through
   the concrete `podplacement.Runtime` when enabled. Initial create, recreation
   after deletion and requeued work therefore share one boundary. Ephemeral
   paths and directly classified non-NFS PV/PVT paths retain upstream behavior;
   classification failure never takes that bypass.
7. `StopAndDrain` first closes new entries, then waits for every real in-flight
   Pod CREATE client call to return, including unsuccessful API responses. It
   remains stopped on timeout/cancellation. Only a subsequently verified handoff
   epoch permits new creates. A second drain cannot be undone by an older drain
   completion. This mutex tracks the actual leader process; it is **not** a
   substitute for distributed Lease/Pod-bound leader enforcement.
8. A real `admission.Request` Pod handler checks current DB-bound owner UID and
   namespace, Snapshot/Lease UIDs and opaque RVs, current leader, full retained
   storage volumes/mounts, workload SA, scheduler and protected node affinity.
   CREATE rejects direct nodeName, wrong mounts/PVC/subpath, extra storage-bearing
   containers, malformed Instance owner claims, stale or forged fence fields.
   Every required affinity OR term must contain an eligible public-ID constraint.
9. UPDATE/PATCH preserves storage, owner and fence fields. It allows Kueue to add
   stricter node selectors or AND constraints but not remove existing constraints
   or widen OR eligibility. An already-running Pod's status does not require a
   newly fresh proof and is not evicted, patched or deleted due to proof expiry.
   Native scheduler `pods/binding` is not a Pod CREATE/UPDATE and is not matched.

`Worker.Config` has a nil/default-off programmatic composition seam. It requires the real authenticated
Backend reader, the manager's already-configured PodUIDLeaderIdentity, exact existing leader
name/namespace/duration, and trusted lifecycle identity selection.

`Worker.Start` wires the **actual** singleton reconciler and APIService handler, in-process
Lease/Pod/Snapshot webhook handlers, an independent leader observer and bounded per-instance drain/renew
jobs. A slow drain does not block the leader observer or all other instances. No configuration objects
are installed, no CLI enable flag is added, and no public Backend route or token-based attestation
registration is introduced.

## Fixed interfaces and wire

`placementread.BackendReader` requires `ReadPublication`, `ReadInstance(publicID)`
and `ResolveInstance(namespace, name, uid)` from the same trusted server-bound
reader. CurrentInstanceBinding has exactly **8** fields:

`instancePublicID`, `relationshipPublicID`, `namespace`, `name`, `uid`,
`resourceVersion`, `reservationState`, `publicationGeneration`.

Cluster selection is server-side. `reservationState=current` is identity and publication state, **not**
proof that attachment already succeeded. Backend may return it for its exact attaching/pending
acquisition pair as well as a completed attachment. A durable immutable UID binding is mandatory;
same-name recreated objects must not be adopted.

Backend owns and tests that durable source; Go's test fixture is explicitly not its production
implementation.

The v1 Instance preserves metadata/spec/status protobuf fields 1/2/3 and the existing eight InstanceSpec
fields, including `nodeName` at field 8. Optional `storagePlacement` is field 9 and has exactly nine
fields: contractVersion, backendKind (`nfs`), placementRevision, relationshipPublicID, podBinding,
policyRef, probeRef, endpointFingerprint, eligibleNodes.

Publication generation stays in Snapshot and the binding readback, not a tenth Instance placement field.
Manual spec conversion rejects non-nil placement on a raw write; the old Instance pointer cast has been
removed.

CREATE supplying placement is forbidden. UPDATE permits only an unchanged echo
of the **fresh server-read** projection, strips it before raw storage, and rejects
addition, modification or deletion. This preserves normal merge PATCH of `stop`:
the registry legitimately inherits the old projection while merging the patch.
Both ordinary persistence and registry dry-run validation enforce the rule.

Pod annotations are precisely the approved seven keys, all under
`storage.gpustack.ai/`:

| Key suffix | Encoding |
| --- | --- |
| snapshot-uid | nonempty opaque text |
| snapshot-resource-version | nonempty opaque text, including leading zeroes |
| publication-generation | canonical positive signed-int64 decimal string |
| placement-revision | canonical positive signed-int64 decimal string |
| lease-uid | nonempty opaque text |
| lease-resource-version | nonempty opaque text, including leading zeroes |
| lease-holder-identity | nonempty opaque text |

Opaque text rejects invalid UTF-8, control characters and surrounding whitespace. Version values reject
booleans, floating point, signs, leading zeroes, zero and overflow. There is **no eighth epoch
annotation**; epoch comes from the current privately verified Lease. Annotation maps are not authority
and do not replace body, affinity, storage or identity verification.

Fixture: `pkg/storageintent/podplacement/testdata/nfs-pod-fence-v1.json` , SHA256
`9614cfc3c650c951d2a9afbde1e45d0e214e7ab5fd53a79fce94aaea3c403afa` . Both Go and independent Node BigInt
checks pass its two vectors, including opaque `0042` , `opaque:β/0007` and int64 maximum
9223372036854775807.

## Verification and generator scope

- **8 targeted packages pass `go test -race -json -count=1`: 48 top-level tests
  plus 221 subtests = 269 passing tests; no failure or race report.**
- The real typed-client lifecycle covers drain -> acknowledged fence -> actual
  Lease handoff handler -> direct observer -> actual Pod admission -> Pod create.
  A second Backend request waits for a blocked real Pod API response, blocks
  requeue/recreation, and resumes only after a fresh handoff.
- `TestReconcilerActualCreateRecreateAndDrain` invokes the actual reconciler and
  original Pod builder, not a detached callback simulation. Its client creates
  the backing Pod but delays the response; acknowledgement waits for that reply.
- `TestActualRegistryMergePatchPreservesReadOnlyProjection` uses the fixed
  Kubernetes HTTP `handlers.PatchResource` and the actual registry/proxy against
  fake raw storage. Normal stop merge PATCH returns 200; overwrite/delete of the
  projection return 403; the raw CRD never contains storagePlacement.
- Generated protobuf field-8 round-trip, int64 preservation, deepcopy and
  conversion rejection are tested. Existing Snapshot, Lease, controller and
  APIService package regression tests remain included, not a full-repository scan.
- Targeted lint against the fixed parent commit: **0 issues**. `git diff --check`
  passes; no tracked file deletion, go.mod/go.sum change or v1alpha1 CRD delta.
- LSP navigation preceded code exploration. Initial diagnostics timed out and
  one new export was temporarily stale; effective config/status confirmed Go running. Reading the export
  and retrying resolved it. Final 28 handwritten files have no severity-1/2 diagnostics; ten severity-4
  existing deprecated SchemeGroupVersion hints remain. Compiler/race/lint also verify the code. GitNexus
  detect_changes reports this isolated clone unindexed; no index/full scan or global configuration change
  was made.

The original API generator completed once from the existing module-shaped
logical path. The physical wrapper first reproduced its already-documented
module-path assumption failure; the existing documented command succeeded:

```sh
cd -L .cache/source/gpustack.ai/gpustack
PATH=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin:/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin/protoc/bin:$PATH \
GOTOOLCHAIN=go1.25.8 \
GOMODCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gomod \
GOCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gobuild \
GODEBUG=gotypesalias=0 CGO_ENABLED=1 go run -mod=mod ./gen/api
```

This changes v1 representation and its required conversion, deepcopy, protobuf, OpenAPI/model-name and
apply-configuration outputs. The full generator also synchronized **six comment-only preserveUnknown
marker lines** in storageintent generated.proto from the already-approved Snapshot source. Parent
approved that exception; generated protobuf Go and all CRD schemas are unchanged. No generated file was
hand-edited.

No second full generation/49-file re-scan was performed.

From the physical clone root, verification commands used task-local caches:

```sh
GOTOOLCHAIN=go1.25.8 GOMODCACHE="$PWD/.cache/gomod" GOCACHE="$PWD/.cache/gobuild" \
GODEBUG=gotypesalias=0 CGO_ENABLED=1 go test -race -json -count=1 \
  ./api/worker/v1 ./pkg/storageintent/placementadmission ./pkg/storageintent/placementlease \
  ./pkg/storageintent/placementread ./pkg/storageintent/podplacement \
  ./pkg/worker/controllers/worker ./pkg/worker/extensionapis/worker ./pkg/worker
GOTOOLCHAIN=go1.25.8 GOMODCACHE="$PWD/.cache/gomod" GOCACHE="$PWD/.cache/gobuild" \
GOLANGCI_LINT_CACHE="$PWD/.cache/golangci" GODEBUG=gotypesalias=0 CGO_ENABLED=1 \
  .sbin/golangci-lint run --new-from-rev=e94f7bbb6b8dad5e332c52794ae4d1f22a3106a8 --timeout=5m \
  ./api/worker/v1 ./internal/storageplacementtest ./pkg/storageintent/placementadmission \
  ./pkg/storageintent/placementlease ./pkg/storageintent/placementread ./pkg/storageintent/podplacement \
  ./pkg/worker/controllers/worker ./pkg/worker/extensionapis/worker ./pkg/worker
```

Evidence (ignored local output, not an external publication):

- `.dist/storage-pod-placement-tests.log`: SHA256
  `3598c28de8f48faa900cfb94f99127ecbf21fd00c9e405f844a09a99ab8693b6`.
- `.dist/storage-pod-placement-lint.log`: SHA256
  `e92606b0bf483111dff0a120c315ea165821348f31365020e2468a0059095c47`.
- `.dist/storage-pod-placement-lsp-final.json`: SHA256
  `0e0c6e105acf896c180fba87a76b5c04ce1b7f9e933be61c88ebc58c5a3de029`.
- `.cache/pod-placement-generator.log`: SHA256
  `0b4a08bf19a947c41a8dc83b4a8fcaf80f26b2e7ff1c87620256c41748d31444`.
- `.dist/storage-pod-placement-files.json` records the complete changed-file
  manifest and per-file hashes, including the exact generated output delta.

## Remaining actual prerequisites, not completed by fixtures

1. A real **authenticated Python Backend -> Go BackendReader provider** carrying
   the durable f7 binding, committed transaction/receipt proof and current storage
   source is still absent. No HTTP/credential/DTO-approval shortcut was created.
   Missing provider keeps the default-off composition unavailable.
2. Trusted runtime identity selection, Downward API Pod identity and existing
   Pod-bound operator client must be connected to the deployed process. Existing
   manager ID/namespace/duration must match, not a guessed new leader resource.
3. Webhook configurations, authenticated API-server transport, CA/service routing,
   fail-closed enforcement and least-privilege RBAC must be installed and tested together before enable.
   The Pod hook targets Instance-owned/fence-bearing objects, including old ownership on UPDATE, not
   arbitrary cluster Pods. Tenant direct Pod creation/adoption/binding around this path must remain
   forbidden by RBAC. It does not grant permission merely because a selector skips unrelated system Pods.

   No new permission or install was performed here.
4. Independent observers can miss a transient unacked/request/handoff RV under
   load or restart; they deliberately deny and require a new Backend epoch.
   The local 16-job dispatch cap is not a measured scale/availability guarantee.
   Integration must verify renewal/drain liveness at intended concurrency.
5. Real NFS success-check semantics/executor, distributed probe backlog guard,
   quota/RBAC and Observation transport still have their earlier separate gates.
   No TCP connect, fixture or Pod constructor is represented as NFS I/O success.
6. Parent owns Backend initial acquisition, publication recovery, terminal-zero
   proof over the durable owner UID, and running attach/detach behavior. This
   checkpoint does not authorize a downtime/recreate policy change or certify
   live attachment success. Existing running Pods are not rewritten by refresh.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
