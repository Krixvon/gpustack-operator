// Package podplacement binds the existing Pod execution path to current NFS
// publication authority. Runtime construction is opt-in; no resources install.
package podplacement

import (
	"errors"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	SnapshotUIDKey = "storage.gpustack.ai/snapshot-uid"
	SnapshotRVKey  = "storage.gpustack.ai/snapshot-resource-version"
	GenerationKey  = "storage.gpustack.ai/publication-generation"
	RevisionKey    = "storage.gpustack.ai/placement-revision"
	LeaseUIDKey    = "storage.gpustack.ai/lease-uid"
	LeaseRVKey     = "storage.gpustack.ai/lease-resource-version"
	HolderKey      = "storage.gpustack.ai/lease-holder-identity"
	IdentityLabel  = "storage.gpustack.ai/node-public-id"
)

var errUnavailable = errors.New("current Pod placement authority unavailable")

// Fence is a wire value, never authority. Every field is verified by live
// readers at admission. Epoch is intentionally NOT an eighth Pod annotation.
type Fence struct {
	SnapshotUID             string `json:"snapshotUID"`
	SnapshotResourceVersion string `json:"snapshotResourceVersion"`
	PublicationGeneration   int64  `json:"publicationGeneration"`
	PlacementRevision       int64  `json:"placementRevision"`
	LeaseUID                string `json:"leaseUID"`
	LeaseResourceVersion    string `json:"leaseResourceVersion"`
	LeaseHolderIdentity     string `json:"leaseHolderIdentity"`
}

func opaque(s string) bool {
	if s == "" || !utf8.ValidString(s) || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func (f Fence) Annotations() (map[string]string, error) {
	if !opaque(f.SnapshotUID) || !opaque(f.SnapshotResourceVersion) || !opaque(f.LeaseUID) ||
		!opaque(f.LeaseResourceVersion) || !opaque(f.LeaseHolderIdentity) || f.PublicationGeneration < 1 || f.PlacementRevision < 1 {
		return nil, errUnavailable
	}
	return map[string]string{
		SnapshotUIDKey: f.SnapshotUID, SnapshotRVKey: f.SnapshotResourceVersion,
		GenerationKey: strconv.FormatInt(f.PublicationGeneration, 10), RevisionKey: strconv.FormatInt(f.PlacementRevision, 10),
		LeaseUIDKey: f.LeaseUID, LeaseRVKey: f.LeaseResourceVersion, HolderKey: f.LeaseHolderIdentity,
	}, nil
}

func DecodeFence(a map[string]string) (Fence, error) {
	f := Fence{
		SnapshotUID: a[SnapshotUIDKey], SnapshotResourceVersion: a[SnapshotRVKey], LeaseUID: a[LeaseUIDKey],
		LeaseResourceVersion: a[LeaseRVKey], LeaseHolderIdentity: a[HolderKey],
	}
	var err error
	f.PublicationGeneration, err = strconv.ParseInt(a[GenerationKey], 10, 64)
	if err != nil {
		return Fence{}, errUnavailable
	}
	f.PlacementRevision, err = strconv.ParseInt(a[RevisionKey], 10, 64)
	if err != nil {
		return Fence{}, errUnavailable
	}
	want, err := f.Annotations()
	if err != nil {
		return Fence{}, err
	}
	for key, value := range want {
		if a[key] != value {
			return Fence{}, errUnavailable
		}
	}
	return f, nil
}
