# Placement carrier name compatibility — issue 431

> **Purpose** — implementation and verification record for placement carrier name compatibility — issue 431.
> **Audience** contributors · **Prerequisites** [Architecture](architecture.md) ·
> **Read time** ~2 min

## Contents

- [Contract](#contract)

## Contract

`pkg/storageintent/placementname.CanonicalName` implements the Backend's
existing `storage.gpustack.ai/NFSPlacement/v1` naming contract. Snapshot and
Lease use the same 61-character name in distinct resources in the configured
release namespace. Only a reserved immutable Backend public identity is a
valid authority input; computing a name itself grants no authority.

The copied fixture is byte-identical to the Backend fixture at `0f84f189d` : `nfs-placement-name-v1.json`
, SHA-256 `b9ef76945653de0fdbcd366f8422ab30a89823955ca6ccbdff984e9c8415e5b1` . The exact domain plus NUL
and UTF-8 JSON array are hashed with full SHA-256, encoded as lowercase unpadded base32, then prefixed
with `nfsplace-` .

No display-name substitution, namespace hashing, normalization, truncation, HTML escaping, or Unicode
separator escaping is performed.

Three targeted tests pass under `go test -race -v ./pkg/storageintent/placementname -count=1` , using the
pinned Go 1.25.8 and task-local caches. They cover both shared Backend vectors, three additional exact
UTF-8 outputs independently read from Backend `536763c36` , and rejection of whitespace/control/invalid
UTF-8 identities without leaking the input in errors.

The first fixture test initially failed because the implementation package did not exist, before adding
the implementation. Gofmt and LSP diagnostics pass for both Go files; targeted golangci-lint reports 0
issues and the fixture comparison passes.

GitNexus impact is UNKNOWN because this operator clone is unindexed, not a zero-dependency result. No
existing generated code, module dependencies, Observation naming, live cluster, credentials, installation
or enable gates were changed. Snapshot/Lease creation, admission, ownership, CAS, drain and Pod fencing
are still separate incomplete runtime integrations; these unit tests do not validate those behaviors.

---

**See also** — [Architecture](architecture.md) · [All documentation](README.md)

**Next** → [All documentation](README.md).
