// Package terminalproducer turns an exact, node-bound detach intent into an
// immutable receipt only after the matching kubelet NFS mount was unmounted.
package terminalproducer

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

const (
	nfsCSIDriver  = "nfs.csi.gpustack.ai"
	identityLabel = "storage.gpustack.ai/node-public-id"
)

var errUnavailable = errors.New("node-local unmount evidence unavailable")

// Config contains only trusted pod wiring. Node UID and public identity are
// always read back from the API server and compared with the intent.
type Config struct {
	Namespace string
	NodeName  string
	Timeout   time.Duration
}

// Attempt is the complete host-side interface. An adapter must either perform
// the real unmount or resume its own durable exact-attempt journal.
type Attempt struct {
	IntentUID             string
	IntentResourceVersion string
	Binding               storage.NFSTerminalBinding
	PersistentVolumeName  string
}

// HostUnmount is the narrow seam around the privileged host operation.
type HostUnmount interface {
	Ensure(context.Context, Attempt) error
	Forget(string) error
}

// PublisherFence is implemented in production only by the monotonic direct
// observer. A current-looking Lease DTO or client wall clock is insufficient.
type PublisherFence interface {
	placementadmission.PublisherFenceReader
	Observe(context.Context, string) error
}

// Producer watches one release namespace and reconciles only intents bound to
// its directly read local Node. Missing or unverifiable state remains pending.
type Producer struct {
	config Config
	client kubernetes.Interface
	host   HostUnmount
	fence  PublisherFence
}

func New(config Config, client kubernetes.Interface, host HostUnmount, fence PublisherFence) (*Producer, error) {
	if len(validation.IsDNS1123Label(config.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(config.NodeName)) != 0 ||
		config.Timeout <= 0 || config.Timeout > 10*time.Second || client == nil || host == nil || fence == nil {
		return nil, errUnavailable
	}
	return &Producer{config: config, client: client, host: host, fence: fence}, nil
}

// Run performs an initial exact inventory and then watches from that list's
// resourceVersion. Watch loss restarts inventory; it never implies success.
func (p *Producer) Run(ctx context.Context) error {
	child, cancel := context.WithCancel(ctx)
	results := make(chan error, 2)
	go func() { results <- p.runIntents(child) }()
	go func() { results <- p.observeFences(child) }()
	err := <-results
	cancel()
	<-results
	return err
}

func (p *Producer) runIntents(ctx context.Context) error {
	for ctx.Err() == nil {
		items, version, err := p.inventory(ctx)
		if err != nil {
			if err = waitRetry(ctx); err != nil {
				return err
			}
			continue
		}
		for i := range items {
			_ = p.Reconcile(ctx, &items[i])
		}
		stream, err := p.client.StorageIntentV1alpha1().NFSDetachIntents(p.config.Namespace).Watch(ctx, meta.ListOptions{
			ResourceVersion: version, AllowWatchBookmarks: true, TimeoutSeconds: int64Ptr(5),
		})
		if err != nil {
			if err = waitRetry(ctx); err != nil {
				return err
			}
			continue
		}
		p.consume(ctx, stream)
	}
	return ctx.Err()
}

func (p *Producer) observeFences(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		ids, err := p.snapshotIdentities(ctx)
		if err == nil {
			for _, id := range ids {
				_ = p.fence.Observe(ctx, id)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (p *Producer) snapshotIdentities(ctx context.Context) ([]string, error) {
	ids := make(map[string]bool)
	version, token := "", ""
	seen := make(map[string]bool)
	for page := 0; page < 100; page++ {
		list, err := p.client.StorageIntentV1alpha1().NFSPlacementSnapshots(p.config.Namespace).List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || list.ResourceVersion == "" || len(list.Items) > 200 {
			return nil, errUnavailable
		}
		if page == 0 {
			version = list.ResourceVersion
		} else if list.ResourceVersion != version {
			return nil, errUnavailable
		}
		for i := range list.Items {
			snapshot := &list.Items[i]
			name, err := placementname.CanonicalName(snapshot.Spec.InstancePublicID)
			if err != nil || snapshot.Name != name || snapshot.Namespace != p.config.Namespace || snapshot.UID == "" ||
				snapshot.ResourceVersion == "" || snapshot.DeletionTimestamp != nil {
				return nil, errUnavailable
			}
			ids[snapshot.Spec.InstancePublicID] = true
			if len(ids) > 1000 {
				return nil, errUnavailable
			}
		}
		if list.Continue == "" {
			result := make([]string, 0, len(ids))
			for id := range ids {
				result = append(result, id)
			}
			sort.Strings(result)
			return result, nil
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return nil, errUnavailable
		}
		seen[list.Continue], token = true, list.Continue
	}
	return nil, errUnavailable
}

func int64Ptr(value int64) *int64 { return &value }

func (p *Producer) inventory(ctx context.Context) ([]storage.NFSDetachIntent, string, error) {
	result := make([]storage.NFSDetachIntent, 0)
	version, token := "", ""
	seen := make(map[string]bool)
	for page := 0; page < 100; page++ {
		list, err := p.client.StorageIntentV1alpha1().NFSDetachIntents(p.config.Namespace).List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || list.ResourceVersion == "" || len(list.Items) > 200 {
			return nil, "", errUnavailable
		}
		if page == 0 {
			version = list.ResourceVersion
		} else if version == "" || list.ResourceVersion != version {
			return nil, "", errUnavailable
		}
		result = append(result, list.Items...)
		if list.Continue == "" {
			return result, version, nil
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return nil, "", errUnavailable
		}
		seen[list.Continue], token = true, list.Continue
	}
	return nil, "", errUnavailable
}

func waitRetry(ctx context.Context) error {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (p *Producer) consume(ctx context.Context, stream watch.Interface) {
	defer stream.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-stream.ResultChan():
			if !ok || event.Type == watch.Error {
				return
			}
			if event.Type != watch.Added && event.Type != watch.Modified {
				continue
			}
			intent, ok := event.Object.(*storage.NFSDetachIntent)
			if ok {
				_ = p.Reconcile(ctx, intent)
			}
		}
	}
}

// Reconcile is intentionally level based. It resolves an ambiguous receipt
// CREATE before entering the host seam and revalidates both intent and Lease
// after the unmount before publishing evidence.
func (p *Producer) Reconcile(parent context.Context, observed *storage.NFSDetachIntent) error {
	if p == nil || observed == nil || parent.Err() != nil {
		return errUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, p.config.Timeout)
	defer cancel()
	intent, err := p.currentIntent(ctx, observed.Name)
	if err != nil || intent.UID != observed.UID || intent.ResourceVersion != observed.ResourceVersion ||
		!reflect.DeepEqual(intent.Spec, observed.Spec) {
		return errUnavailable
	}
	if intent.Spec.NodeUID == "" || intent.Spec.NodePublicID == "" || intent.Spec.ContractVersion != 1 ||
		intent.Spec.HolderIdentity != "backend-publisher/"+intent.Spec.InstancePublicID ||
		len(intent.Spec.OwnerPodUIDs) == 0 || !sameOwnerUIDs(intent.Spec.OwnerPodUIDs) {
		return errUnavailable
	}
	node, err := p.client.CoreV1().Nodes().Get(ctx, p.config.NodeName, meta.GetOptions{})
	if err != nil || node == nil || node.DeletionTimestamp != nil || string(node.UID) != intent.Spec.NodeUID ||
		node.Labels[identityLabel] != intent.Spec.NodePublicID {
		return errUnavailable
	}
	if done, err := p.receiptExists(ctx, intent); err != nil || done {
		if err != nil {
			return err
		}
		return p.host.Forget(string(intent.UID))
	}
	if err = p.exactLease(ctx, intent.Spec); err != nil {
		return err
	}
	pv, err := p.persistentVolume(ctx, intent.Spec.PVUID)
	if err != nil {
		return err
	}
	gone, err := p.ownersGone(ctx, pv.Spec.ClaimRef.Namespace, intent.Spec.OwnerPodUIDs)
	if err != nil || !gone {
		return errUnavailable
	}
	attempt := Attempt{
		IntentUID: string(intent.UID), IntentResourceVersion: intent.ResourceVersion,
		Binding: intent.Spec, PersistentVolumeName: pv.Name,
	}
	if err = p.host.Ensure(ctx, attempt); err != nil {
		return err
	}
	current, err := p.currentIntent(ctx, intent.Name)
	if err != nil || current.UID != intent.UID || current.ResourceVersion != intent.ResourceVersion ||
		!reflect.DeepEqual(current.Spec, intent.Spec) || p.exactLease(ctx, intent.Spec) != nil {
		return errUnavailable
	}
	if gone, err = p.ownersGone(ctx, pv.Spec.ClaimRef.Namespace, intent.Spec.OwnerPodUIDs); err != nil || !gone {
		return errUnavailable
	}
	receipt := &storage.NFSUnmountReceipt{
		TypeMeta:   meta.TypeMeta{APIVersion: storage.GroupVersion.String(), Kind: "NFSUnmountReceipt"},
		ObjectMeta: meta.ObjectMeta{Name: intent.Name, Namespace: p.config.Namespace},
		Spec:       storage.NFSUnmountReceiptSpec{NFSTerminalBinding: intent.Spec, IntentUID: string(intent.UID)},
	}
	created, err := p.client.StorageIntentV1alpha1().NFSUnmountReceipts(p.config.Namespace).Create(ctx, receipt, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		done, readErr := p.receiptExists(ctx, intent)
		if readErr != nil || !done {
			return errUnavailable
		}
		return p.host.Forget(string(intent.UID))
	}
	if err != nil || created == nil || created.UID == "" || created.Name != receipt.Name || created.Namespace != receipt.Namespace ||
		!reflect.DeepEqual(created.Spec, receipt.Spec) {
		return errUnavailable
	}
	done, err := p.receiptExists(ctx, intent)
	if err != nil || !done {
		return errUnavailable
	}
	return p.host.Forget(string(intent.UID))
}

func (p *Producer) ownersGone(ctx context.Context, namespace string, ownerUIDs []string) (bool, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 || len(ownerUIDs) == 0 || !sameOwnerUIDs(ownerUIDs) {
		return false, errUnavailable
	}
	wanted := make(map[string]bool, len(ownerUIDs))
	for _, uid := range ownerUIDs {
		wanted[uid] = true
	}
	token := ""
	seen := make(map[string]bool)
	for page := 0; page < 100; page++ {
		list, err := p.client.CoreV1().Pods(namespace).List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || len(list.Items) > 200 {
			return false, errUnavailable
		}
		for i := range list.Items {
			pod := &list.Items[i]
			if pod.Namespace != namespace || pod.Name == "" || pod.UID == "" || pod.ResourceVersion == "" {
				return false, errUnavailable
			}
			if wanted[string(pod.UID)] {
				return false, nil
			}
		}
		if list.Continue == "" {
			return true, nil
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return false, errUnavailable
		}
		seen[list.Continue], token = true, list.Continue
	}
	return false, errUnavailable
}

func (p *Producer) currentIntent(ctx context.Context, name string) (*storage.NFSDetachIntent, error) {
	if len(validation.IsDNS1123Subdomain(name)) != 0 {
		return nil, errUnavailable
	}
	intent, err := p.client.StorageIntentV1alpha1().NFSDetachIntents(p.config.Namespace).Get(ctx, name, meta.GetOptions{})
	if err != nil || intent == nil || intent.Namespace != p.config.Namespace || intent.Name != name || intent.UID == "" ||
		intent.ResourceVersion == "" || intent.DeletionTimestamp != nil {
		return nil, errUnavailable
	}
	return intent, nil
}

func (p *Producer) receiptExists(ctx context.Context, intent *storage.NFSDetachIntent) (bool, error) {
	receipt, err := p.client.StorageIntentV1alpha1().NFSUnmountReceipts(p.config.Namespace).Get(ctx, intent.Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	expected := storage.NFSUnmountReceiptSpec{NFSTerminalBinding: intent.Spec, IntentUID: string(intent.UID)}
	if err != nil || receipt == nil || receipt.UID == "" || receipt.DeletionTimestamp != nil || receipt.Name != intent.Name ||
		receipt.Namespace != p.config.Namespace || !reflect.DeepEqual(receipt.Spec, expected) {
		return false, errUnavailable
	}
	return true, nil
}

func (p *Producer) exactLease(ctx context.Context, binding storage.NFSTerminalBinding) error {
	name, err := placementname.CanonicalName(binding.InstancePublicID)
	if err != nil {
		return errUnavailable
	}
	fresh, err := p.fence.ReadPublisherFence(ctx, binding.InstancePublicID)
	lease := fresh.Lease
	if err != nil || lease == nil || lease.DeletionTimestamp != nil || string(lease.UID) != binding.LeaseUID ||
		lease.Name != name || lease.Namespace != p.config.Namespace ||
		lease.ResourceVersion != binding.LeaseResourceVersion || lease.Spec.HolderIdentity == nil ||
		*lease.Spec.HolderIdentity != binding.HolderIdentity ||
		lease.Annotations[placementlease.EpochKey] != strconv.FormatInt(binding.FenceEpoch, 10) ||
		fresh.Request.LeaseUID != binding.LeaseUID || fresh.Request.BackendHolderIdentity != binding.HolderIdentity ||
		fresh.Request.FenceEpoch != binding.FenceEpoch || fresh.Request.TargetGeneration != binding.PublicationGeneration ||
		fresh.Request.RequestID == "" || fresh.Request.OperatorPodUID != "" ||
		fresh.Acknowledgement.LeaseUID != binding.LeaseUID || fresh.Acknowledgement.BackendHolderIdentity != binding.HolderIdentity ||
		fresh.Acknowledgement.FenceEpoch != binding.FenceEpoch || fresh.Acknowledgement.TargetGeneration != binding.PublicationGeneration ||
		fresh.Acknowledgement.RequestID != fresh.Request.RequestID || fresh.Acknowledgement.OperatorPodUID == "" ||
		fresh.CurrentLeaderPodUID != fresh.Acknowledgement.OperatorPodUID || fresh.LeaderPod == nil ||
		string(fresh.LeaderPod.UID) != fresh.CurrentLeaderPodUID || strings.TrimSpace(fresh.Now) == "" {
		return errUnavailable
	}
	return nil
}

func (p *Producer) persistentVolume(ctx context.Context, uid string) (*core.PersistentVolume, error) {
	if uid == "" {
		return nil, errUnavailable
	}
	var found *core.PersistentVolume
	token := ""
	seen := make(map[string]bool)
	complete := false
	for page := 0; page < 100; page++ {
		list, err := p.client.CoreV1().PersistentVolumes().List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || len(list.Items) > 200 {
			return nil, errUnavailable
		}
		for i := range list.Items {
			pv := &list.Items[i]
			if string(pv.UID) != uid {
				continue
			}
			if found != nil {
				return nil, errUnavailable
			}
			found = pv.DeepCopy()
		}
		if list.Continue == "" {
			complete = true
			break
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return nil, errUnavailable
		}
		seen[list.Continue], token = true, list.Continue
	}
	if !complete || found == nil || found.Name == "" || found.ResourceVersion == "" || found.DeletionTimestamp != nil ||
		found.Spec.CSI == nil || found.Spec.CSI.Driver != nfsCSIDriver || found.Status.Phase != core.VolumeBound ||
		found.Spec.ClaimRef == nil || len(validation.IsDNS1123Label(found.Spec.ClaimRef.Namespace)) != 0 ||
		found.Spec.ClaimRef.Name == "" || found.Spec.ClaimRef.UID == "" {
		return nil, errUnavailable
	}
	return found, nil
}

func sameOwnerUIDs(values []string) bool {
	if values == nil {
		return false
	}
	copyOf := make([]string, len(values))
	copy(copyOf, values)
	sort.Strings(copyOf)
	if !reflect.DeepEqual(values, copyOf) {
		return false
	}
	for i := 1; i < len(values); i++ {
		if values[i] == values[i-1] {
			return false
		}
	}
	return true
}
