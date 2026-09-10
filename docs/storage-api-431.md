# Issue 431 storage API candidate

> **Purpose** — implementation and verification record for issue 431 storage api candidate.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~6 min

Historical checkpoint: this report and `storage-api-431-generated.sha256`
describe commit `27d23f71663b2cfd465f75d68c45e58c9e98652b`. The subsequent
Observation admission/schema candidate and its new 49-file hash manifest are
documented in [storage-observation-admission-431.md](storage-observation-admission-431.md).

This is a local, default-dark API/schema/generated-client candidate, not an
installed Operator or completion of all OpenSpec task 1.3. No remote fork, push,
workflow, image publication, credential, cluster write, or gate enablement was
performed.

## Contents

- [Source and ownership](#source-and-ownership)
- [Carriers and enforcement boundary](#carriers-and-enforcement-boundary)
- [Reproduction](#reproduction)
- [Verification scope](#verification-scope)

## Source and ownership

- Upstream: `gpustack/gpustack-operator`, tag `v0.5.1`, exact source
  `a90444fa810ed9077813cd2b30d74b3d1450f18e`, matching the Backend source pin.
  This is not verification of the live cluster's image digest.
- Local branch: `codex/issue-431-storage-api`.
- The upstream `AGENTS.md` points at absent `CLAUD.md`; there is no
  `CONTRIBUTING.md`. The existing `CLAUDE.md`, development documentation, and
  generator skill were used as technical guidance, not silently substituted as
  the missing Codex instruction target.
- `api/storageintent/v1alpha1` deliberately has a distinct Go package basename
  and `groupGoName=StorageIntent`. The existing generator otherwise conflates
  `api/storage` with the bundled Kubernetes `storage` package and panics in
  informer generation. The wire group remains **storage.gpustack.ai/v1alpha1**.
- `gen/api/main.go` adds only this CRD package. Existing `worker/v1` remains an
  extension API; its aliases, conversion, proxy, and runtime are unchanged.
- The only generator behavior change adds the standard OpenAPI `date-time`
  string format to the CRD marker allowlist, preserving the existing
  `datetime` entry. A generated-format regression test covers all three
  timestamp fields. Generated files were never hand-edited.

## Carriers and enforcement boundary

| Carrier | Scope | Schema behavior |
|---|---|---|
| NFSReachabilityProbe | Cluster | Exact spec properties, required fields, version 1, 60/10/10 constants, atomic target replacement; empty targets are allowed and mean none |
| NFSReachabilityObservation | Namespaced | Exact spec properties, required bindings, canonical minute spelling, three outcomes, date-time observation; no status subresource |
| NFSPlacementSnapshot | Namespaced | Exact envelope properties, positive publication generation, nonnegative committed revision, Pending/Active/Terminal CEL field-presence rules, Pending next revision, positive Active revision, nonempty atomic Active node list |

Namespaced means the Kubernetes schema and generated clients are namespaced; the configured release
namespace is **not** enforced by these types alone. Unknown properties are not preserved by these
structural schemas. Kubernetes may prune them before validating admission: pruning is **not rejection**.

The final transport/admission integration must reject unknown submitted fields at the required raw/strict
boundary and cannot claim a Go struct alone does so.

The following remain explicitly unimplemented here:

- Dedicated authenticated Backend/topology/probe/operator ownership, RBAC and
  positive/negative authorization; release-namespace enforcement.
- Observation CREATE-only admission (including UPDATE/PATCH denial), exact
  deterministic name, canonical calendar validity, current/prior-nine window,
  observed-time bucket and future-skew checks. No immutability CEL is claimed.
- Strict sorted/unique public IDs, label equality, active Node/name/UID ledger,
  policy revision, probe generation, target membership, current proof and UTC
  semantics. The schema has no live authority and does not manufacture one.
- Namespace ResourceQuota, observation backlog limits in the controller,
  quarantine, ingestion, delete-after-commit, and probe execution.
- Deterministic per-instance Lease, leader drain/acknowledgement protocol,
  publication CAS, Pod fencing, APIService snapshot join and runtime installation.
- Monotonic update/terminal transitions and immutable identity anchors; phase
  shape CEL is not a state machine or Lease authorization.
- External short-lived install identity, signed bundle, full inventory,
  revocation evidence, compatibility discovery, canary and rollback.

The complete shared observation-name fixture is preserved byte-for-byte at
`api/storageintent/v1alpha1/testdata/observation-wire-v1.json`, SHA-256
`c9c43e3f6cd4e5cc5a9f7d0308df247e1e505a0f885cc496dfaaf75f4ffceeb2`.
It is a handoff fixture, not evidence that a Go name encoder is implemented.
Do not substitute default Go JSON escaping when implementing the encoder.

## Reproduction

The original `make generate` was attempted and its existing protobuf builder assumes the working
directory ends in the module path. At the requested clone path it generated proto input but then looked
under nonexistent `<clone>/gpustack.ai/gpustack` . Running the wrapper from a logical symlink also fails
because it resolves its absolute `gen/api` path outside that logical Go module.

The successful equivalent uses the same unmodified `gen/api` entrypoint from a task-local module-shaped
logical path, with the tool PATH that the wrapper normally supplies:

```sh
# From the clone root, create these once (the target is this clone only).
mkdir -p .cache/source/gpustack.ai
ln -s /Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator .cache/source/gpustack.ai/gpustack
cd -L .cache/source/gpustack.ai/gpustack
PATH=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin:/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.sbin/protoc/bin:$PATH \
GOTOOLCHAIN=go1.25.8 \
GOMODCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gomod \
GOCACHE=/Users/azetry/Documents/krixvon-projects/worktrees/gpu-cloud-431-operator/.cache/gobuild \
GODEBUG=gotypesalias=0 CGO_ENABLED=1 go run -mod=mod ./gen/api
```

Tooling remains task-local: Go 1.25.8, protoc 33.5, protoc-gen-go 1.36.11, protoc-gen-gogo
`v1.3.3-0.20221024144010-f67b8970b736` , goimports from `golang.org/x/tools v0.49.0` (the upstream
wrapper's unpinned default resolved this version), golangci-lint 2.11.4. Repository `go.mod` /`go.sum`
and staging dependencies are unchanged. No global configuration or tool installation was performed.

The initial `api/storage` informer panic and the date-time marker errors were retained as failed
attempts, not counted as successful generation. The `TestGeneratedTimestampFormats` regression test
failed on all three missing formats before regeneration from the corrected marker/generator source.

Full `make lint` would rewrite every package using `--fix` ; validation therefore uses read-only targeted
golangci-lint with the repository configuration instead.

## Verification scope

- Original generator completed with all stages, including informer generation.
  A subsequent unchanged-source generation matched all 55 then-present changed
  source/generated-file SHA-256 values. Final comment/lint cleanup is generated
  again rather than patched into output.
- Read-only golangci-lint 2.11.4, repository configuration, targeted at
  `api/storageintent/...` and the changed CRD generator package: **0 issues**
  after correcting two comment spellings and one shadowed test variable.
- Go LSP navigation succeeded for the generator and Kubernetes validation APIs.
  Generator helper diagnostics: zero. API type diagnostics had only six informational `omitzero` hints on
  the same standard Kubernetes metadata embedding used upstream. The new external client test diagnostic
  request timed out; config/list/status confirmed the Go server was running with the parent workspace
  root.

  Compiler/race tests and targeted lint are the fallback, not a claim of a clean diagnostic response for
  that file.
- GitNexus reported the new clone unindexed; no full-repository indexing or scan
  was started, and its result is UNKNOWN, not a safety pass.

Test success below covers schema/phase rules and generated client scope, not any
of the runtime/admission/install responsibilities listed above. No live API
server was contacted.

Final race run:

```sh
GOTOOLCHAIN=go1.25.8 GODEBUG=gotypesalias=0 CGO_ENABLED=1 \
  go test -race -v ./api/storageintent/v1alpha1 ./pkg/kubeclients/... -count=1
```

With the task-local Go caches above, this exited 0: seven top-level tests, 32 table cases, and 185
generated-client packages compiled with no test files. The three fake-client action cases verify the real
generated GVR and namespace selection, not live API authorization. The Darwin race linker emitted one
`LC_DYSYMTAB` warning; execution still completed successfully. The local full log is
`.dist/storage-api-final-tests.log` .

Final unchanged-source reproduction after lint cleanup exited 0 and matched **all 49 generated-file
SHA-256 values exactly**. The checked-in hash manifest is `docs/storage-api-431-generated.sha256` ;
`shasum -a 256 -c` verifies it from the clone root. `docs/storage-api-431-files.txt` lists this
candidate's files.

Pre-commit GitNexus `detect_changes(scope=all)` again reported this clone not indexed; ordinary Git diff
and the checks above remain the authoritative scoped evidence. `git diff --check` passed, no tracked file
remains deleted, and `go.mod` , `go.sum` , `staging/` , `api/v1/` , and `api/worker/` have zero diff from
the baseline.

After staging new files, `git diff --cached --check` reports one generator-format warning:
`api/storageintent/v1alpha1/generated.proto:346: new blank line at EOF` . The upstream protobuf output
(including baseline worker proto files) ends this way. No generated file or whitespace exclusion was
hand-edited to conceal it; this is an explicit remaining formatting exception, not a claim that the
staged whitespace check passed.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
