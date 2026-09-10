# Issue 431 node-local transport candidate

> **Purpose** — implementation and verification record for issue 431 node-local transport candidate.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~7 min

This is a local, side-mounted task 2.2 implementation slice, **not completion of
task 2.2**. No production NFS checker or distributed target guard exists here.
With either missing, the module returns `unavailable` without API calls,
execution or publication. It is default-off and is not registered, installed,
enabled, published or tested against a live/staging cluster.

## Contents

- [Scope and provenance](#scope-and-provenance)
- [Implemented module and interface](#implemented-module-and-interface)
- [Fixed-source findings and remaining gates](#fixed-source-findings-and-remaining-gates)
- [Verification (only this package)](#verification-only-this-package)

## Scope and provenance

- Upstream v0.5.1 remains pinned at
  `a90444fa810ed9077813cd2b30d74b3d1450f18e`.
- This slice starts after the accepted Observation admission candidate
  `911fc616650be2f0014fc70061bf40433c5e9ab2` and the parent's independent
  placement-name commit `7624b60544e2c609f74fc2ad884485ce09b1f3b1`.
- Worktree: `/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator`;
  branch: `codex/issue-431-storage-api`.
- Only new `pkg/storageintent/nodeprobe/**` and these two evidence documents
  belong to this slice. No generated/schema/shared observation wire changes,
  dependency upgrades, existing runtime edits or parent placement-name edits.
- No remote push/fork, workflow, image/package, credential, RBAC/quota creation,
  NFS I/O, mount, chmod, deletion or deployment was performed.

## Implemented module and interface

`New(Config, probeName, Dependencies)` constructs a runner for one Probe on
one injected local node. `Step` makes at most one execution attempt per local
interval and one CREATE attempt per invocation; `Run` waits for exact UTC
minute boundaries with no catch-up burst. Result conditions are fixed safe
strings, never raw API/NFS errors, endpoints, credentials or placement proof.

Dependencies are trusted runtime adapters, not tenant request parameters:

- Generated typed Kubernetes/Probe/Observation clients perform direct GET/LIST
  with empty resourceVersion (not RV=0 or informer authority).
- Identity contains exact release namespace, cluster public ID, Pod name/UID,
  Node name/UID and dedicated ServiceAccount name. Readback checks Pod binding,
  current Node UID and protected public-ID label. Probe scope, UID/generation,
  policy/revision, cluster, constants 60/10/10, sorted unique exact targets and
  endpoint fingerprint must match; empty targets are `not_targeted`.
- `WorkerPVTReader` uses the real generated worker client REST route
  `/apis/worker.gpustack.ai/v1/instancepersistentvolumetypes/{name}` and raw
  response bytes. This retains optional missing/null values and rejects
  unknown NFS fields before typed decoding can discard them. Name, kind,
  API version, cluster scope, UID/RV and deletion state are checked. It does
  not add a tenant endpoint lookup route. Readback failures are redacted.
- PVT UID/RV and exact endpoint are reread with Probe/Pod/Node before execution
  under the guard and again after execution/before publication. A change
  discards the pending candidate. Separate GETs are not an atomic snapshot;
  existing admission and Backend ingestion must independently validate state.
- Endpoint fingerprint uses the Backend's five-key sorted canonical JSON,
  exact ordered options and optional-null semantics. The shared fixture copy
  is byte-identical, SHA256
  `977d3edbf08b36f6e2bfd39ef852cbe3f95fb57c8c5437ab841f0853ab99eb02`.
  Source: Backend worktree `gpu-cloud-431-wave3-completion`,
  `openspec/changes/nfs-reachability-validator-placement/fixtures/nfs-endpoint-v1.json`.
- Observation names reuse `observation.CanonicalName` unchanged. Bodies have
  no ownerReferences/finalizers and do not forge API-server creation time.

### Time and bounded transport

The node UTC clock supplies interval/observedAt, **not** API-server time.
Existing admission independently checks API-owned creation time/skew. Local
invalid/backward time or a crossed observation bucket fails closed.

Each Step has a one-minute overall transport context (one cadence), including guard acquisition and API
requests; an earlier caller deadline wins. The executor gets a separate ten-second context, not a
one-minute NFS timeout. Executor timing starts after capacity API reads so API latency cannot be reported
as NFS latency. Starting in the final ten seconds is skipped.

Late success is converted to timeout; capability errors are unavailable, never fabricated NFS
success/failure. The checker runs synchronously; no orphan goroutine is launched for an adapter that
ignores cancellation. These contexts require adapters to honor cancellation and do not prove hard
OS-process/mount cleanup bounds for the missing real checker/guard.

Pending memory holds at most one immutable Observation. Ambiguous CREATE failures retry that exact
evidence, resolving direct GET before another execution. AlreadyExists succeeds only when the stored
binding and complete spec agree; conflicts are not overwritten. Pending evidence expires outside
current/prior-nine buckets or is discarded after authority changes. There are no UPDATE/PATCH/DELETE
calls and no unbounded replay queue.

### Capacity and distributed guard prerequisite

Before execution and CREATE, transport checks an active, unscoped namespace ResourceQuota for the exact
Observation count hard limit 10000 and an observed status. Missing/error/full quota fails closed. LISTs
use limit 100; pagination requires stable RV, non-repeating continuation and namespace, and stops at
10000 objects. Unexpected responses fail closed.

Native admission quota must still arbitrate concurrent global CREATE; status readback alone is no lock.

The per-target count includes old Probe UID/generation/policy revision and terminating carriers for the
same policy/cluster/public-node tuple. At ten, no new execution/CREATE occurs. Only Backend
consumption/deletion releases a carrier. Transport cannot guarantee max ten across replicas by
LIST+CREATE alone: `TargetGuard.WithTarget` must serialize the complete callback through CREATE/readback
and fence lost ownership.

Its key deliberately excludes generation/revision so replacing intent cannot reset the limit.

**No production TargetGuard adapter is implemented.** The two-runner test
uses a test-only serialized adapter to verify interface ordering/dedupe, not
to claim a mutex is a distributed guard. No single-replica assumption or new
per-target Lease resource policy has been approved or introduced.

## Fixed-source findings and remaining gates

The current spec defines a 60-second cadence, ten-second timeout and outcomes, but does not define the
NFS operation establishing success. Relevant sources are the Backend's
`nfs-reachability-validator-placement/{design.md,specs/` +
`nfs-reachability-validator-placement/spec.md}` and parent `persistent-storage-relationships` OpenSpec.

Existing Operator `api/worker/v1/instance_persistent_volume_type.go` includes PVC-templated subDirectory
and mountPermissions (chmod after mount); it does not establish a safe node-local probe path/identity or
authorize mount/chmod/write.

`pkg/worker/extensionapis/worker/instance_persistent_volume_type.go:361` OnGet directly reads
StorageClass using APIReader, and its conversion at 575 projects the NFS fields and source metadata. The
CSI release construction in `pkg/worker/kuberess/apps_csi_driver_nfs.go` has driver/liveness deployment
details, not an export reachability measurement. TCP connect/NULL RPC/CSI liveness must not be relabeled
as approved NFS success.

Existing `pkg/devicemanager/option.go:64` selects `manager.WithoutKubeElectionOptions()` , whose
implementation at `pkg/manager/option.go:115` disables KubeLeaderElection. Generic manager leader options
are not a Pod-bound per-target fenced writer. This scoped source review found no reusable enforcement
mechanism for the required distributed guard; it is not an exhaustive repository security scan.

Remaining implementation/acceptance gates:

1. Approve precise NFS success operation, target path/template handling,
   execution identity and allowed side effects. Implement and prove its hard
   timeout/cancellation/resource cleanup, then inject a real Executor.
2. Select and implement enforceable distributed target fencing/capacity
   reservation. Any new per-target Lease or admission-slot policy remains a
   proposal requiring explicit specification/authorization, not inventory.
3. Bind trusted runtime Pod/node/namespace identity and dedicated credentials;
   enable no broader permissions than the agreed inventory. Needed reads here
   include Probe/Observation, own Pod/current Node/PVT and release quota.
4. Install native quota, authenticated API-server-only Observation webhook and
   minimal RBAC; integrate Backend ingestion and runtime scheduling only in a
   later approved slice. No credentials or resources are created here.
5. Real API-server concurrent replicas, network ambiguity, restart, clock skew
   and actual NFS integration acceptance remain unrun. Fake/httptest checks
   do not provide those deployment guarantees or complete task 2.2.

## Verification (only this package)

From the worktree root, with task-local caches:

```sh
.sbin/golangci-lint fmt pkg/storageintent/nodeprobe
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 go test -race -v ./pkg/storageintent/nodeprobe -count=1
GOTOOLCHAIN=go1.25.8 GOMODCACHE=$PWD/.cache/gomod GOCACHE=$PWD/.cache/gobuild GODEBUG=gotypesalias=0 CGO_ENABLED=1 GOLANGCI_LINT_CACHE=$PWD/.cache/golangci .sbin/golangci-lint run ./pkg/storageintent/nodeprobe/...
git diff --check
```

Final result: 15 top-level tests plus 61 named subcases PASS under race detector; lint 0 issues. The
macOS linker emitted its LC_DYSYMTAB warning, exit 0. Captured output:
`.dist/storage-nodeprobe-431-tests.log` (ignored local evidence), SHA256
`9246a451d0683084694beea975888213bf4efb2b18ce0e4be2a7eb0b883fd300` .

Tests cover shared fingerprints, strict NFS projection, actual worker HTTP route, authority changes,
capability absence, exact deadline/outcomes, minute alignment, restart dedupe, immutable ambiguous
CREATE/AlreadyExists, old-generation backlog, quota, bounded pagination, and test guard protocol.

The first generated `fake.NewClientset` attempt failed because its SMD field-managed tracker lacks
native/CRD type schemas. Tests use the existing `NewSimpleClientset` since no SSA is used; no
generator/library changes were made. The simple fake is expressly not admission/defaulting/server proof.
Targeted tests also exposed and fixed API-read latency being counted against NFS execution time before
the final recorded run.

LSP was used before semantic navigation. One diagnostic request timed out; config/server/status were
checked (Go running, parent workspace root), then diagnostics recovered. All seven new Go files report 0
final diagnostics. The generated GroupVersion deprecation required converting its metav1 value to
schema.GroupVersion only in tests; final compiler/lint checks pass.

GitNexus detect_changes was attempted and returned repository-not-indexed; no broad index/repository scan
or global configuration change was made. No schema/generator/admission rerun was needed for this isolated
package.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
