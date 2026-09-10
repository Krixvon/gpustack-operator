# #431 Lease admission and independent direct fence candidate

> **Purpose** — implementation and verification record for #431 lease admission and independent direct fence candidate.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~8 min

Local, default-off source checkpoint; not an installation, deployment, W3
completion, or a claim that real controller Pod requests are drained.

## Contents

- [Fixed base and ownership](#fixed-base-and-ownership)
- [Implemented lifecycle and ownership](#implemented-lifecycle-and-ownership)
- [Actual direct fence, not cross-process time DTOs](#actual-direct-fence-not-cross-process-time-dtos)
- [Leader identity and native lifecycle compatibility](#leader-identity-and-native-lifecycle-compatibility)
- [Drain and remaining real runtime gates](#drain-and-remaining-real-runtime-gates)
- [Verification and limited iteration](#verification-and-limited-iteration)

## Fixed base and ownership

- Upstream v0.5.1 exact baseline: `a90444fa810ed9077813cd2b30d74b3d1450f18e`.
- Parent checkpoint: `bf60dadf4d77f617c17b32295993f028d47d9a26`;
  parent tree `9d7a768845d65c79677fd3a53e87fc2ddfdcd13c`.
- Branch: `codex/issue-431-storage-api`.
- Source ownership: new `pkg/storageintent/placementlease`, plus the approved
  minimal `pkg/manager/config.go` hook and `storage_leader{,_test}.go`.
- Full candidate manifest: `storage-placement-lease-431-files.txt`.
- No API types, generator source/output, CRDs, dependencies, charts, RBAC,
  credentials, workflows, existing Instance API aliases, or Backend files changed.
- Repository `AGENTS.md` references missing `CLAUD.md`; this is not silently
  replaced with authority from the separate `CLAUDE.md` technical document.

## Implemented lifecycle and ownership

`NewHandler` and its HTTP/configuration builders install/register nothing. Config
defaults off. A missing private fence or real Backend dependency denies requests.
The configuration candidate scopes exact existing leader name and deterministic
placement names, including generated-name attempts, without label selectors.
It is not installed or API-server integration tested.

1. Backend-only deterministic Lease CREATE: independently read durable instance
   publication identity/generation, exact canonical name/release namespace, epoch
   1, random request ID, three exact protected annotations, Backend holder,
   30-second duration. No ownerReferences/finalizers/generateName/terminating body.
2. Backend reissue/preemption: direct old-object UID/RV readback plus exact CAS;
   epoch increments by one without int64 wrap, different request ID, current
   publication generation, prior ack removed. Only holder, renewTime, and the
   protected request tuple change; other object fields stay unchanged.
3. Operator acknowledgement: authenticated Pod-bound ServiceAccount extras,
   direct Pod UID/name/SA/live match, direct current-leader proof, exact unacked
   request RV, one canonical seven-field ack, every other field preserved.
   Repeated ack, stale replica, new epoch, unknown annotation, unrelated mutation,
   namespace/subresource/converted GVR mismatch, or absent timing proof denies.
4. Backend renewal: the private ack remains valid; only renewTime advances;
   tuple/holder/UID/other fields are retained. The actual Go CAS sender starts
   renewal by ten seconds and cannot revive an expired session.
5. Terminal Lease DELETE: exact Backend identity, direct current Lease, UID and
   RV DeleteOptions preconditions, durable terminal/Terminal readback, valid
   publisher fence, and direct Snapshot NotFound. Missing prerequisites deny.
6. Backend-to-operator handoff and operator-held renewal **remain denied** until
   real aggregated Instance storagePlacement readback and its handoff session
   are wired. An Active Snapshot's shape is not an Instance attestation.

This is a complete tested allow/deny publication-fence slice, not completion of
the complete placement/Pod lifecycle. The Backend reader in these tests is a
test fixture, not the Python reader's production transport.

## Actual direct fence, not cross-process time DTOs

There are two sealed implementations of `FenceAuthority`, both usable directly
as the existing Snapshot `PublisherFenceReader`:

- `Publisher` really sends typed Kubernetes CREATE/UPDATE CAS requests. It alone
  creates its private session after successful exact response readback; no public
  RegisterReceipt, Approved boolean, caller clock, or imported timestamp exists.
  Its send-to-ack bound starts before the API call. Restart requires a new epoch.
- `DirectFenceObserver` independently reads the same Kubernetes Lease. It does
  not receive the Go Publisher's session, and requires no Python-to-Go session
  endpoint or new credentials. It must first read absence or the old Lease, then
  the exact unacked request UID/RV, then that request's matching ack. Initial
  CREATE requires a preceding NotFound; updates require the same UID and exact
  epoch-increment mutation from the previously observed object.

Let t0 be the private monotonic start of the previous most-current GET, and t1 the completion of the
exact ack GET. Request commit is later than t0; ack commit is earlier than t1. Therefore t1−t0 <= 8
seconds is a conservative upper bound on request-commit to ack-commit latency. It is deliberately
stricter than measuring from when the observer first receives the new request.

It is **not** the Backend's send-to-ack bound; Python Backend must separately own that timer.

A renewal must preserve the whole tuple and change only renewTime/RV. The old private lease must still be
valid when the renewal is observed. The preceding GET start becomes the new conservative 30-second lower
bound; an already expired prior version cannot be revived. No client renewTime supplies elapsed time
authority.

Snapshot string time fields are a consistent projection of the proven monotonic intervals against the
carrier renewTime, not claimed API-server wall-clock timestamps.

Cold replicas, read failures, missed unacked RV, unexpected mutation, recreated UID, or deadline misses
lose private evidence. They reject instead of trusting an already-acknowledged shape. A new epoch is the
recovery path. This means webhook/operator replicas must be warmed before a publication attempt; fast ack
or observer lag can cause a conservative denial.

`Run` observes runtime-selected identities once per second, serially; large sets/slow reads require
operational sizing and are not a demonstrated performance guarantee. No assumption says all replicas must
see a transient request. Nothing starts the observer automatically.

## Leader identity and native lifecycle compatibility

The manager hook is opt-in `PodUIDLeaderIdentity`; nil keeps upstream behavior.
It reads its own Pod directly before constructing native client-go LeaseLock with
exact Pod UID identity. It reuses the existing election Lease name/namespace and
existing transport. No new SA, Lease, credential, or role is introduced.

- Namespace source: `pkg/systemname/kuberes.go`, environment
  `KUBERNETES_POD_NAMESPACE`, fallback `gpustack-system`.
- Election ID and duration source: manager Config, not a hard-coded duration.
  Upstream defaults in `pkg/manager/option.go` are `leader.gpustack.ai`, 15-second
  lease and 10-second renew deadline; flags may override them. Tests intentionally
  use 12-second observer and 21-second manager values.
- Current leadership requires observing same UID/holder with changed RV and
  advanced renewTime. Freshness ends at previous GET send + configured duration.
  Cold observations and gaps over duration/3 fail closed. Direct Pod resolution
  uses a bounded namespace LIST (limit 100, no continuation accepted), then exact
  name/UID GET and a final unchanged election UID/RV read. Missing existing read
  permission denies; no RBAC is added.
- Leader Lease admission permits native owner renew, owner release (empty holder,
  duration=1, unchanged transitions), and acquire with transitions+1. A different
  nonempty holder can be displaced only after nonblocking private continuous
  observation of unchanged UID/RV/holder for at least the larger of the configured
  duration and the prior carrier duration. API-server handler never sleeps through
  that window. Native release/acquire/renew paths are represented in targeted tests.

Fixed dependency evidence:

- controller-runtime v0.23.3 `pkg/leaderelection/leader_election.go` normally builds
  hostname + random UUID, not a Pod UID; the manager custom lock interface is the
  actual supported override. Old default holders must not be guessed from names.
- client-go v0.35.3 `tools/leaderelection/leaderelection.go`, release and
  tryAcquireOrRenew; `resourcelock/leaselock.go` preserves the CAS object's metadata
  and replaces LeaseSpec from the native election record.
- apiserver v0.35.3 `pkg/authentication/serviceaccount/util.go` defines and emits
  `authentication.kubernetes.io/pod-name` and `.../pod-uid` as single-value extras.
  They are trusted only from an authenticated API-server AdmissionReview path.
- All generated client GET calls use `metav1.GetOptions{}`. ResourceVersion stays
  opaque and unset for most-current reads; `"0"` is never used. The fixed staging
  `apimachinery/pkg/apis/meta/v1/types.go` GetOptions defaults unset.
  [Kubernetes API resource-version semantics](https://kubernetes.io/docs/reference/using-api/api-concepts/#semantics-for-get-and-list)
  distinguish most-current unset from potentially stale Any (`"0"`). Consistent
  server-side cache implementations do not weaken the requested semantics.

## Drain and remaining real runtime gates

`OperatorAcknowledger.Acknowledge` performs current leader/Pod and exact request reads, calls required
`PodRequestDrainer.StopAndDrain` , re-reads leader and request, and writes only the exact canonical ack
by CAS. Its own DirectFenceObserver must have pre-request evidence; an operator restart cannot adopt an
existing unacked request. Failed drain, leader change, request change, deadline, or missing drainer
writes no acknowledgement.

Drainer success means all actual Pod API requests finished and dequeue stays stopped; it is not a generic
permission boolean.

Still required before any enablement:

- Wire **every existing controller Pod CREATE request and dequeue** into a real
  StopAndDrain implementation. Test-only drainer functions do not do this.
- Bind the actual Python durable PublicationReader and independent Backend CAS
  owner session to its existing authenticated runtime. The observer removes the
  need to export private session timestamps, not the need for real DB authority.
- Complete current aggregated Instance storagePlacement direct readback, handoff
  clearing request/ack while retaining epoch, operator-held expiry/session and
  Pod CREATE admission. Those allow paths are deliberately absent, not approved.
- Authenticated API-server-only webhook transport, correct Pod-bound SA tokens,
  direct read permissions, configuration of the same manager election identity,
  observer startup/liveness, TLS installation and failure-policy testing. Raw
  `HTTPWebhook()` does not authenticate arbitrary HTTP callers by itself.
- Existing earlier gates remain: real NFS checker, distributed probe guard,
  actual effective proof/desired-storage readbacks, runtime registration/testing.

No live/staging API request, credential creation, remote push, or install ran.
No new helper PR was created.

## Verification and limited iteration

Exact final commands/output are preserved in `storage-placement-lease-431-tests.log`.

- `go test -race ./pkg/storageintent/placementlease ./pkg/manager -count=1 -json`
  with task-local Go 1.25.8/module/build caches: **16 top-level tests + 26 subtests
  passed**, both packages exit 0. Includes real Snapshot handler integration:
  same valid Pending denies before ack, allows after independent observed ack,
  and denies when durable pending record disappears.
- Scoped golangci-lint: **0 issues**. No full-repository scan or generation.
- LSP diagnostics: all 15 owned Go files checked; one informational severity-4
  CutPrefix simplification suggestion in admission.go, no code errors/warnings.
  Transient request timeouts were followed by config/list/status checks and one
  bounded retry; no server/global config change or broad scan.
- GitNexus detect_changes attempted; this isolated repo is not indexed. Did not
  create an index. Used scoped compile/race/lint and diff checks as fallback.
- Shared Lease fixture bytes `cmp` equal to the Backend fixture; SHA-256
  `fe433683f1a4e3a6fd57b2f3dbbbce4c5407477d088bb0cf1f510ff0f75952c3`.
  Both vectors, opaque RVs and int64 maximum round-trip exactly.
- Initial valid-lifecycle rejection was traced to Kubernetes MicroTime JSON
  decoding into Local() versus Go UTC pointer representation. `sameObject` uses
  Kubernetes semantic equality, preserving timestamps without private Go pointer
  comparisons. No broad policy or schema relaxation was used.
- macOS race linker printed known LC_DYSYMTAB warnings; test processes exit 0.
- `git diff --check` passed. No CRD/output changes; the prior 49-generated-file
  manifest was not rerun or represented as a newly generated result.

Skills used: LSP for semantic navigation/diagnostics; codebase-design to keep
private timing/lineage behind sealed interfaces rather than exposing attestations.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
