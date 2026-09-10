// Package terminalprep defines the private native-Lease wire contract that
// proves a node durably journaled an exact retained-NFS terminal attempt.
package terminalprep

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	coordination "k8s.io/api/coordination/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

const (
	AnchorKey          = "storage.gpustack.ai/terminal-anchor"
	BindingDigestKey   = "storage.gpustack.ai/terminal-binding-digest"
	MountsDigestKey    = "storage.gpustack.ai/terminal-mounts-digest"
	IntentUIDKey       = "storage.gpustack.ai/terminal-intent-uid"
	IntentVersionKey   = "storage.gpustack.ai/terminal-intent-resource-version"
	anchorDomain       = "gpustack-terminal-anchor-v1"
	bindingDomain      = "gpustack-terminal-binding-v1"
	preparerHolderBase = "node-preparer/"
)

var ErrUnavailable = errors.New("terminal preparation unavailable")

// Preparation is the exact durable journal proof carried by a create-only
// native Lease. It contains no authority to stop or terminalize on its own.
type Preparation struct {
	Anchor, BindingDigest, MountsDigest string
	IntentUID, IntentResourceVersion    string
}

func digest(fields []string) (string, error) {
	for _, field := range fields {
		if field == "" || strings.ContainsAny(field, "\r\n") {
			return "", ErrUnavailable
		}
	}
	sum := sha256.Sum256([]byte(strings.Join(fields, "\n")))
	return hex.EncodeToString(sum[:]), nil
}

func owners(binding storage.NFSTerminalBinding) ([]string, error) {
	if binding.PublicationGeneration < 1 || binding.FenceEpoch < 1 || len(binding.OwnerPodUIDs) == 0 {
		return nil, ErrUnavailable
	}
	result := append([]string(nil), binding.OwnerPodUIDs...)
	for i, uid := range result {
		if uid == "" || strings.ContainsAny(uid, "\r\n") || (i > 0 && result[i-1] >= uid) {
			return nil, ErrUnavailable
		}
	}
	return result, nil
}

// Anchor implements the cross-language stable terminal tuple digest. It omits
// replaceable Intent and placement-Lease identities by design.
func Anchor(binding storage.NFSTerminalBinding) (string, error) {
	uids, err := owners(binding)
	if err != nil {
		return "", err
	}
	fields := make([]string, 0, 9+len(uids))
	fields = append(fields,
		anchorDomain, strconv.FormatInt(binding.PublicationGeneration, 10),
		binding.InstancePublicID, binding.InstanceUID, binding.RelationshipPublicID,
		binding.PVUID, binding.NodePublicID, binding.NodeUID, strconv.Itoa(len(uids)),
	)
	return digest(append(fields, uids...))
}

// BindingDigest implements the cross-language exact current carrier digest.
func BindingDigest(binding storage.NFSTerminalBinding) (string, error) {
	uids, err := owners(binding)
	if err != nil {
		return "", err
	}
	fields := make([]string, 0, 13+len(uids))
	fields = append(fields,
		bindingDomain, strconv.FormatInt(binding.PublicationGeneration, 10),
		binding.LeaseUID, binding.LeaseResourceVersion, strconv.FormatInt(binding.FenceEpoch, 10),
		binding.HolderIdentity, binding.InstancePublicID, binding.InstanceUID,
		binding.RelationshipPublicID, binding.PVUID, strconv.Itoa(len(uids)),
	)
	fields = append(fields, uids...)
	fields = append(fields, binding.NodePublicID, binding.NodeUID)
	return digest(fields)
}

// MountsDigest binds the exact sorted nonempty journal target set.
func MountsDigest(targets []string) (string, error) {
	if len(targets) == 0 {
		return "", ErrUnavailable
	}
	previous := ""
	for _, target := range targets {
		if target == "" || strings.ContainsAny(target, "\r\n") || previous >= target {
			return "", ErrUnavailable
		}
		previous = target
	}
	return digest(targets)
}

func validDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	raw, err := hex.DecodeString(value)
	if err != nil || strings.ToLower(value) != value {
		return false
	}
	for _, b := range raw {
		if b != 0 {
			return true
		}
	}
	return false
}

// NewLease constructs the sole admitted preparation representation.
func NewLease(namespace,
	name,
	nodePublicID,
	intentUID,
	intentVersion string,
	binding storage.NFSTerminalBinding,
	mountsDigest string) (*coordination.Lease,
	error,
) {
	anchor, err := Anchor(binding)
	if err != nil {
		return nil, err
	}
	bindingDigest, err := BindingDigest(binding)
	if err != nil || !validDigest(mountsDigest) || intentUID == "" || intentVersion == "" || nodePublicID != binding.NodePublicID {
		return nil, ErrUnavailable
	}
	holder := preparerHolderBase + nodePublicID
	return &coordination.Lease{
		TypeMeta: meta.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"},
		ObjectMeta: meta.ObjectMeta{Name: name, Namespace: namespace, Annotations: map[string]string{
			AnchorKey: anchor, BindingDigestKey: bindingDigest, MountsDigestKey: mountsDigest,
			IntentUIDKey: intentUID, IntentVersionKey: intentVersion,
		}},
		Spec: coordination.LeaseSpec{HolderIdentity: &holder},
	}, nil
}

// Read validates the exact preparation shape and, when binding is non-nil,
// recomputes every digest that Kubernetes can verify.
func Read(lease *coordination.Lease, binding *storage.NFSTerminalBinding, intentUID, intentVersion string, stored bool) (Preparation, error) {
	if lease == nil || lease.APIVersion != "coordination.k8s.io/v1" || lease.Kind != "Lease" || lease.Name == "" || lease.Namespace == "" ||
		lease.GenerateName != "" || lease.DeletionTimestamp != nil || len(lease.OwnerReferences) != 0 || len(lease.Finalizers) != 0 ||
		lease.Spec.HolderIdentity == nil || !strings.HasPrefix(*lease.Spec.HolderIdentity, preparerHolderBase) ||
		lease.Spec.LeaseDurationSeconds != nil || lease.Spec.AcquireTime != nil || lease.Spec.RenewTime != nil ||
		lease.Spec.LeaseTransitions != nil || lease.Spec.Strategy != nil || lease.Spec.PreferredHolder != nil || len(lease.Annotations) != 5 ||
		(stored && (lease.UID == "" || lease.ResourceVersion == "")) || (!stored && (lease.UID != "" || lease.ResourceVersion != "")) {
		return Preparation{}, ErrUnavailable
	}
	proof := Preparation{
		Anchor: lease.Annotations[AnchorKey], BindingDigest: lease.Annotations[BindingDigestKey],
		MountsDigest: lease.Annotations[MountsDigestKey], IntentUID: lease.Annotations[IntentUIDKey],
		IntentResourceVersion: lease.Annotations[IntentVersionKey],
	}
	if !validDigest(proof.Anchor) || !validDigest(proof.BindingDigest) || !validDigest(proof.MountsDigest) ||
		proof.IntentUID == "" || proof.IntentResourceVersion == "" || strings.ContainsAny(proof.IntentUID+proof.IntentResourceVersion, "\r\n") {
		return Preparation{}, ErrUnavailable
	}
	if binding == nil {
		return proof, nil
	}
	anchor, err := Anchor(*binding)
	if err != nil {
		return Preparation{}, err
	}
	bindingDigest, err := BindingDigest(*binding)
	if err != nil || anchor != proof.Anchor || bindingDigest != proof.BindingDigest || intentUID != proof.IntentUID ||
		intentVersion != proof.IntentResourceVersion || *lease.Spec.HolderIdentity != preparerHolderBase+binding.NodePublicID {
		return Preparation{}, ErrUnavailable
	}
	return proof, nil
}
