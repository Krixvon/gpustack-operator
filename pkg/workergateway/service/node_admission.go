package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	componentresource "k8s.io/component-helpers/resource"
	klog "k8s.io/klog/v2"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/nodefeature"
	"gpustack.ai/gpustack/pkg/systemname"
	"gpustack.ai/gpustack/pkg/utils/httpx"
	workerctrl "gpustack.ai/gpustack/pkg/worker/controllers/worker"
	"gpustack.ai/gpustack/pkg/workergateway/manager"
)

// Node admission is a read-only preflight over one live worker cluster. It
// makes no reservation; the caller must recheck immediately before creating
// a UID-bound Instance, and the scheduler remains final authority.
type nodeAdmissionRequest struct {
	Cluster        string `json:"cluster"`
	NodeName       string `json:"nodeName"`
	NodeUID        string `json:"nodeUID"`
	InternalSKU    string `json:"internalSKU"`
	Accelerator    int64  `json:"accelerator"`
	CPUMillicores  int64  `json:"cpuMillicores"`
	RAMBytes       int64  `json:"ramBytes"`
	LocalDiskBytes int64  `json:"localDiskBytes"`
}

type nodeAdmissionResponse struct {
	Cluster          string            `json:"cluster"`
	NodeName         string            `json:"nodeName"`
	NodeUID          string            `json:"nodeUID"`
	InternalSKU      string            `json:"internalSKU"`
	Accelerator      int64             `json:"accelerator"`
	CPUMillicores    int64             `json:"cpuMillicores"`
	RAMBytes         int64             `json:"ramBytes"`
	LocalDiskBytes   int64             `json:"localDiskBytes"`
	SchedulableUnits int64             `json:"schedulableUnits"`
	ObservedAt       time.Time         `json:"observedAt"`
	SourceVersions   map[string]string `json:"sourceVersions"`
	EvidenceDigest   string            `json:"evidenceDigest"`
}

type strictWorkerReader interface {
	ListWorkerSnapshotStrict(context.Context, string, schema.GroupVersionKind, string) (manager.WorkerObjectSnapshot, error)
}

func exactObject[T runtime.Object](items []runtime.Object, name string) (T, error) {
	var zero T
	var found T
	foundExact := false
	for _, item := range items {
		typed, ok := item.(T)
		if !ok {
			return zero, errors.New("worker returned a mismatched object type")
		}
		// Kubernetes objects share ObjectMeta but runtime.Object does not expose it.
		metadata, ok := item.(interface{ GetName() string })
		if !ok {
			return zero, errors.New("worker object lacks metadata")
		}
		if metadata.GetName() == name {
			if foundExact {
				return zero, errors.New("worker returned duplicate object identity")
			}
			found = typed
			foundExact = true
		}
	}
	if !foundExact {
		return zero, errors.New("exact worker object is missing")
	}
	return found, nil
}

func (s *Service) handleNodeAdmission(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Manager.(strictWorkerReader)
	if !ok {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	var req nodeAdmissionRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil || decoder.Decode(new(any)) != io.EOF ||
		req.Cluster == "" || req.NodeName == "" || req.NodeUID == "" || req.InternalSKU == "" ||
		req.Accelerator <= 0 || req.CPUMillicores <= 0 || req.RAMBytes <= 0 || req.LocalDiskBytes <= 0 {
		httpx.Error(w, http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	load := func(gvk schema.GroupVersionKind) (manager.WorkerObjectSnapshot, error) {
		snapshot, err := reader.ListWorkerSnapshotStrict(ctx, req.Cluster, gvk, core.NamespaceAll)
		if err == nil && snapshot.ResourceVersion == "" {
			err = errors.New("worker snapshot has no resource version")
		}
		return snapshot, err
	}
	nodes, err := load(core.SchemeGroupVersion.WithKind("Node"))
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	node, err := exactObject[*core.Node](nodes.Objects, req.NodeName)
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	devices, err := load(worker.SchemeGroupVersionKind("Devices"))
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	dev, err := exactObject[*worker.Devices](devices.Objects, req.NodeName)
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	types, err := load(worker.SchemeGroupVersionKind("InstanceType"))
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	instanceType, err := exactObject[*worker.InstanceType](types.Objects, req.InternalSKU)
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	podObjects, err := load(core.SchemeGroupVersion.WithKind("Pod"))
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	pods := make([]*core.Pod, 0, len(podObjects.Objects))
	for _, item := range podObjects.Objects {
		pod, ok := item.(*core.Pod)
		if !ok {
			httpx.Error(w, http.StatusServiceUnavailable)
			return
		}
		pods = append(pods, pod)
	}
	units, err := schedulableNodeUnits(req, node, dev, instanceType, pods)
	if err != nil {
		httpx.Error(w, http.StatusServiceUnavailable)
		return
	}
	response := nodeAdmissionResponse{
		Cluster: req.Cluster, NodeName: req.NodeName, NodeUID: req.NodeUID,
		InternalSKU: req.InternalSKU, Accelerator: req.Accelerator,
		CPUMillicores: req.CPUMillicores, RAMBytes: req.RAMBytes,
		LocalDiskBytes: req.LocalDiskBytes, SchedulableUnits: units,
		ObservedAt: time.Now().UTC(),
		SourceVersions: map[string]string{
			"node": node.ResourceVersion, "devices": dev.ResourceVersion,
			"instanceType": instanceType.ResourceVersion,
			"nodesList":    nodes.ResourceVersion, "devicesList": devices.ResourceVersion,
			"instanceTypesList": types.ResourceVersion, "podsList": podObjects.ResourceVersion,
		},
	}
	for _, revision := range response.SourceVersions {
		if revision == "" {
			httpx.Error(w, http.StatusServiceUnavailable)
			return
		}
	}
	evidence, _ := json.Marshal(response)
	digest := sha256.Sum256(evidence)
	response.EvidenceDigest = "sha256:" + hex.EncodeToString(digest[:])
	httpx.JSON(w, http.StatusOK, response)
}

// admissionToleratedTaints maps each admin taint key that keeps other workloads off a node,
// without withholding the node from sale, to the one effect it is allowed with.
// krixvon.com/external:NoSchedule marks a partner-hosted node: it keeps platform Pods that are not
// admitted through Kueue off the machine, while Instance Pods still reach it through the
// ResourceFlavor tolerations. The same key with NoExecute still withholds the node, because it
// would evict the non-Kueue system Pods the node needs while the Devices ledger kept reporting
// units.
//
// The list is deliberately explicit. The ResourceFlavor tolerations are Exists-everything, so
// they alone would also tolerate the node.kubernetes.io condition taints (not-ready, unreachable,
// memory-pressure, unschedulable) and any maintenance taint an admin sets to stop sales.
var admissionToleratedTaints = map[string]core.TaintEffect{
	"krixvon.com/external": core.TaintEffectNoSchedule,
}

// taintWithholdsNode reports whether a node taint withholds the node from admission. Only
// NoSchedule and NoExecute taints count. Such a taint is admitted only when its key and effect
// are listed in admissionToleratedTaints and the ResourceFlavor tolerations that Instance Pods
// receive tolerate it. The toleration check reads the tolerations compiled into this binary; the
// gpu-cloud server's embedded worker gateway and the in-cluster Operator that reconciles the live
// flavors can run different commits, so a change to those tolerations must reach both.
func taintWithholdsNode(taint *core.Taint) bool {
	if taint.Effect != core.TaintEffectNoSchedule && taint.Effect != core.TaintEffectNoExecute {
		return false
	}
	if effect, ok := admissionToleratedTaints[taint.Key]; !ok || effect != taint.Effect {
		return true
	}
	for _, toleration := range workerctrl.ResourceFlavorTolerations() {
		if toleration.ToleratesTaint(klog.Background(), taint, false) {
			return false
		}
	}
	return true
}

func schedulableNodeUnits(
	req nodeAdmissionRequest, node *core.Node, dev *worker.Devices,
	instanceType *worker.InstanceType, pods []*core.Pod,
) (int64, error) {
	if string(node.UID) != req.NodeUID || node.Labels[workerctrl.NodeUIDLabelKey] != req.NodeUID ||
		node.Labels[systemname.ManagedLabelKey] != "true" || node.DeletionTimestamp != nil ||
		dev.Name != node.Name || instanceType.Name != req.InternalSKU {
		return 0, errors.New("node identity or management evidence changed")
	}
	owned := false
	for _, ref := range dev.OwnerReferences {
		if ref.Kind == "Node" && ref.Name == node.Name && ref.UID == node.UID &&
			ref.APIVersion == "v1" {
			owned = true
		}
	}
	if !owned || len(dev.Status.Groups) == 0 || !instanceType.Spec.Acceleratable ||
		instanceType.Status.Entrance == "" ||
		!instanceType.Status.Detail.AcceleratorReady() {
		return 0, errors.New("node devices or instance type admission is unavailable")
	}
	if instanceType.Spec.Inactive || instanceType.Status.Phase != "Active" {
		return 0, nil
	}
	unitCPU, cpuErr := resource.ParseQuantity(instanceType.Spec.UnitResources.CPU)
	unitRAM, ramErr := resource.ParseQuantity(instanceType.Spec.UnitResources.RAM)
	maxDisk, diskErr := resource.ParseQuantity(instanceType.Spec.LocalStorage)
	if cpuErr != nil || ramErr != nil || diskErr != nil ||
		unitCPU.Sign() <= 0 || unitRAM.Sign() <= 0 || maxDisk.Sign() <= 0 {
		return 0, errors.New("instance type resource limits are unavailable")
	}
	ceilPerCard := func(total int64) int64 {
		parts := total / req.Accelerator
		if total%req.Accelerator != 0 {
			parts++
		}
		return parts
	}
	if ceilPerCard(req.CPUMillicores) > unitCPU.MilliValue() ||
		ceilPerCard(req.RAMBytes) > unitRAM.Value() || req.LocalDiskBytes > maxDisk.Value() {
		return 0, errors.New("requested shape exceeds the instance type resource limits")
	}
	if node.Labels[core.LabelOSStable] != instanceType.Spec.OS ||
		node.Labels[core.LabelArchStable] != instanceType.Spec.Arch {
		return 0, errors.New("node is outside the instance type OS or architecture")
	}
	if group := instanceType.Spec.GeneralGroup; group != "" && group != "generic" &&
		nodefeature.ExtractGeneralNodeKey(node) != group {
		return 0, errors.New("node is outside the instance type CPU group")
	}
	inPool := false
	for _, key := range nodefeature.ExtractAcceleratableNodeKeys(node) {
		if key == instanceType.Spec.AcceleratorGroup {
			inPool = true
		}
	}
	if !inPool {
		return 0, errors.New("node is outside the instance type accelerator pool")
	}
	ready := false
	for _, condition := range node.Status.Conditions {
		if condition.Type == core.NodeReady && condition.Status == core.ConditionTrue {
			ready = true
		}
	}
	if !ready || node.Spec.Unschedulable {
		return 0, nil
	}
	for i := range node.Spec.Taints {
		if taintWithholdsNode(&node.Spec.Taints[i]) {
			return 0, nil
		}
	}
	manufacturer, _, ok := strings.Cut(instanceType.Spec.AcceleratorGroup, "-")
	if !ok || manufacturer == "" {
		return 0, errors.New("invalid accelerator pool identity")
	}
	acceleratorName := nodefeature.GetAcceleratableResourceName(manufacturer, workercore.DeviceAllocationModeExclusive)
	allocatableGPU, ok := node.Status.Allocatable[acceleratorName]
	if !ok {
		return 0, errors.New("node accelerator allocation is unavailable")
	}
	freeGPU := workerctrl.NodeExclusiveAcceleratorRemaining(workercore.Devices(*dev), instanceType.Spec.AcceleratorGroup)
	if freeGPU > allocatableGPU.Value() {
		freeGPU = allocatableGPU.Value()
	}
	if instanceType.Status.Accelerator.Remaining.Value() < freeGPU {
		freeGPU = instanceType.Status.Accelerator.Remaining.Value()
	}
	if instanceType.Status.Accelerator.OnceMaxRequest.Value() < req.Accelerator {
		return 0, nil
	}
	available := map[core.ResourceName]int64{}
	var scheduledGPURequested int64
	for _, resourceName := range []core.ResourceName{core.ResourceCPU, core.ResourceMemory, core.ResourceEphemeralStorage} {
		value, ok := node.Status.Allocatable[resourceName]
		if !ok {
			return 0, fmt.Errorf("node %s allocation is unavailable", resourceName)
		}
		if resourceName == core.ResourceCPU {
			available[resourceName] = value.MilliValue()
		} else {
			available[resourceName] = value.Value()
		}
	}
	for _, pod := range pods {
		if pod.Spec.NodeName != node.Name || pod.Status.Phase == core.PodSucceeded || pod.Status.Phase == core.PodFailed {
			continue
		}
		requests := componentresource.PodRequests(pod, componentresource.PodResourcesOptions{})
		limits := componentresource.PodLimits(pod, componentresource.PodResourcesOptions{})
		gpuRequest := requests[acceleratorName]
		scheduledGPURequested += gpuRequest.Value()
		for _, name := range []core.ResourceName{core.ResourceCPU, core.ResourceMemory, core.ResourceEphemeralStorage} {
			// GPUStack can scale scheduler requests below the Instance's CPU and
			// RAM limits. Count the larger value so a live Instance does not make
			// its unrequested headroom appear available for another sale.
			quantity := requests[name]
			if limit := limits[name]; limit.Cmp(quantity) > 0 {
				quantity = limit
			}
			if name == core.ResourceCPU {
				available[name] -= quantity.MilliValue()
			} else {
				available[name] -= quantity.Value()
			}
		}
	}
	// A Pod can be bound before Allocate writes the Devices ledger. Compare
	// both views without subtracting already allocated Pods twice.
	if nodeGPUAvailable := allocatableGPU.Value() - scheduledGPURequested; nodeGPUAvailable < freeGPU {
		freeGPU = nodeGPUAvailable
	}
	units := freeGPU / req.Accelerator
	for _, bound := range []int64{
		available[core.ResourceCPU] / req.CPUMillicores,
		available[core.ResourceMemory] / req.RAMBytes,
		available[core.ResourceEphemeralStorage] / req.LocalDiskBytes,
	} {
		if bound < units {
			units = bound
		}
	}
	if units < 0 {
		units = 0
	}
	return units, nil
}
