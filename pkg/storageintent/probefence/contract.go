// Package probefence owns the exact distributed fence for one node probe
// target and one canonical observation interval.
package probefence

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

const (
	nameDomain       = "storage.gpustack.ai/NFSProbeFence/v2\x00"
	WireAnnotation   = "storage.gpustack.ai/probe-fence-wire"
	DigestAnnotation = "storage.gpustack.ai/probe-fence-digest"
	LeaseDuration    = 65 * time.Second
)

var (
	errInvalid      = errors.New("invalid probe fence")
	intervalPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:00Z$`)
)

// Key binds the actual endpoint authority and node target to exactly one UTC
// interval. No field is supplied by a Lease caller without direct API readback.
type Key struct {
	ProbeName               string `json:"probeName"`
	ProbeUID                string `json:"probeUID"`
	ProbeGeneration         int64  `json:"probeGeneration"`
	PolicyPublicID          string `json:"policyPublicID"`
	PolicyRevision          int64  `json:"policyRevision"`
	ClusterPublicID         string `json:"clusterPublicID"`
	PersistentVolumeTypeRef string `json:"persistentVolumeTypeRef"`
	EndpointFingerprint     string `json:"endpointFingerprint"`
	NodePublicID            string `json:"nodePublicID"`
	NodeName                string `json:"nodeName"`
	NodeUID                 string `json:"nodeUID"`
	IntervalStartedAt       string `json:"intervalStartedAt"`
}

type Owner struct {
	Namespace, PodName, PodUID, NodeName, NodeUID, ServiceAccountName string
}

func validText(value string) bool {
	if value == "" || !utf8.ValidString(value) || strings.TrimFunc(value, unicode.IsSpace) != value {
		return false
	}
	for _, r := range value {
		if r < 32 || r >= 0x7f && r <= 0x9f {
			return false
		}
	}
	return true
}

func (key Key) valid() bool {
	if key.ProbeGeneration < 1 || key.PolicyRevision < 1 || !intervalPattern.MatchString(key.IntervalStartedAt) {
		return false
	}
	interval, err := time.Parse(time.RFC3339, key.IntervalStartedAt)
	if err != nil || interval.Year() < 1 || interval.UTC().Format(time.RFC3339) != key.IntervalStartedAt {
		return false
	}
	for _, value := range []string{
		key.ProbeName, key.ProbeUID, key.PolicyPublicID, key.ClusterPublicID, key.PersistentVolumeTypeRef,
		key.EndpointFingerprint, key.NodePublicID, key.NodeName, key.NodeUID,
	} {
		if !validText(value) {
			return false
		}
	}
	return true
}

func wire(key Key) ([]byte, []byte, error) {
	if !key.valid() {
		return nil, nil, errInvalid
	}
	value, err := json.Marshal(key)
	if err != nil {
		return nil, nil, errInvalid
	}
	digest := sha256.Sum256(append([]byte(nameDomain), value...))
	return value, digest[:], nil
}

func Name(key Key) (string, error) {
	_, digest, err := wire(key)
	if err != nil {
		return "", err
	}
	return "nfsprobe-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest)), nil
}

func Decode(lease *coordination.Lease) (Key, error) {
	var key Key
	if lease == nil || len(lease.Annotations) != 2 || json.Unmarshal([]byte(lease.Annotations[WireAnnotation]), &key) != nil {
		return key, errInvalid
	}
	wire, digest, err := wire(key)
	if err != nil || lease.Annotations[WireAnnotation] != string(wire) ||
		lease.Annotations[DigestAnnotation] != "sha256:"+hex.EncodeToString(digest) {
		return Key{}, errInvalid
	}
	return key, nil
}

func NewLease(key Key, owner Owner, now meta.MicroTime) (*coordination.Lease, error) {
	name, err := Name(key)
	wire, digest, wireErr := wire(key)
	if err != nil || wireErr != nil || !validOwner(owner) {
		return nil, errInvalid
	}
	return &coordination.Lease{
		TypeMeta: meta.TypeMeta{APIVersion: coordination.SchemeGroupVersion.String(), Kind: "Lease"},
		ObjectMeta: meta.ObjectMeta{
			Name: name, Namespace: owner.Namespace,
			Annotations: map[string]string{WireAnnotation: string(wire), DigestAnnotation: "sha256:" + hex.EncodeToString(digest)},
			OwnerReferences: []meta.OwnerReference{{
				APIVersion: core.SchemeGroupVersion.String(), Kind: "Pod", Name: owner.PodName,
				UID: types.UID(owner.PodUID), Controller: ptr.To(true),
			}},
		},
		Spec: coordination.LeaseSpec{
			HolderIdentity: ptr.To("storage-probe/" + owner.PodUID), LeaseDurationSeconds: ptr.To(int32(LeaseDuration / time.Second)),
			AcquireTime: &now, RenewTime: &now, LeaseTransitions: ptr.To(int32(0)),
		},
	}, nil
}

func validOwner(owner Owner) bool {
	for _, value := range []string{owner.Namespace, owner.PodName, owner.PodUID, owner.NodeName, owner.NodeUID, owner.ServiceAccountName} {
		if !validText(value) {
			return false
		}
	}
	return true
}

// MatchesStored proves the exact persisted Lease carrier. API-controlled UID
// and resourceVersion are mandatory; timestamps are deliberately not treated
// as caller-owned expiry authority.
func MatchesStored(lease *coordination.Lease, key Key, owner Owner) bool {
	return matches(lease, key, owner, true)
}

func MatchesCandidate(lease *coordination.Lease, key Key, owner Owner) bool {
	return matches(lease, key, owner, false)
}

// StoredOwner reconstructs the only owner identity encoded by a persisted
// probe fence. The caller must still read the Pod and Node directly before
// classifying that owner as live or orphaned.
func StoredOwner(lease *coordination.Lease, namespace, serviceAccount string) (Key, Owner, bool) {
	key, err := Decode(lease)
	if err != nil || len(lease.OwnerReferences) != 1 {
		return Key{}, Owner{}, false
	}
	ref := lease.OwnerReferences[0]
	owner := Owner{
		Namespace: namespace, PodName: ref.Name, PodUID: string(ref.UID),
		NodeName: key.NodeName, NodeUID: key.NodeUID, ServiceAccountName: serviceAccount,
	}
	if !MatchesStored(lease, key, owner) {
		return Key{}, Owner{}, false
	}
	return key, owner, true
}

func matches(lease *coordination.Lease, key Key, owner Owner, stored bool) bool {
	name, err := Name(key)
	decoded, decodeErr := Decode(lease)
	if err != nil || decodeErr != nil || decoded != key || !validOwner(owner) || lease.Name != name || lease.Namespace != owner.Namespace ||
		lease.DeletionTimestamp != nil || lease.GenerateName != "" || len(lease.Finalizers) != 0 || len(lease.Labels) != 0 ||
		!reflect.DeepEqual(lease.OwnerReferences, []meta.OwnerReference{{
			APIVersion: core.SchemeGroupVersion.String(), Kind: "Pod", Name: owner.PodName,
			UID: types.UID(owner.PodUID), Controller: ptr.To(true),
		}}) || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "storage-probe/"+owner.PodUID ||
		lease.Spec.LeaseDurationSeconds == nil || *lease.Spec.LeaseDurationSeconds != int32(LeaseDuration/time.Second) ||
		lease.Spec.AcquireTime == nil || lease.Spec.RenewTime == nil || lease.Spec.LeaseTransitions == nil ||
		*lease.Spec.LeaseTransitions != 0 || lease.Spec.Strategy != nil || lease.Spec.PreferredHolder != nil {
		return false
	}
	return !stored || lease.UID != "" && lease.ResourceVersion != ""
}

func Same(before, after *coordination.Lease) bool {
	return before != nil && after != nil && before.Name == after.Name && before.Namespace == after.Namespace && before.UID == after.UID &&
		before.ResourceVersion == after.ResourceVersion && before.DeletionTimestamp == nil && after.DeletionTimestamp == nil &&
		reflect.DeepEqual(before.Annotations, after.Annotations) && reflect.DeepEqual(before.OwnerReferences, after.OwnerReferences) &&
		reflect.DeepEqual(before.Spec, after.Spec)
}
