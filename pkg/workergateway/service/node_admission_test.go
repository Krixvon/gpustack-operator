package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/nodefeature"
	"gpustack.ai/gpustack/pkg/systemname"
	workerctrl "gpustack.ai/gpustack/pkg/worker/controllers/worker"
	"gpustack.ai/gpustack/pkg/workergateway/manager"
)

const admissionGroup = "nvidia-geforce-rtx-4090"

func admissionFixture() (nodeAdmissionRequest, *core.Node, *worker.Devices, *worker.InstanceType) {
	req := nodeAdmissionRequest{
		Cluster: "3", NodeName: "worker-b", NodeUID: "uid-b",
		InternalSKU: "gpustack--generic-ln-x64-12c-39g--nvidia-geforce-rtx-4090-1d",
		Accelerator: 1, CPUMillicores: 12000,
		RAMBytes: 39 * 1024 * 1024 * 1024, LocalDiskBytes: 100 * 1024 * 1024 * 1024,
	}
	gpuName := nodefeature.GetAcceleratableResourceName("nvidia", workercore.DeviceAllocationModeExclusive)
	node := &core.Node{
		ObjectMeta: meta.ObjectMeta{Name: req.NodeName, UID: "uid-b", ResourceVersion: "11", Labels: map[string]string{
			workerctrl.NodeUIDLabelKey: req.NodeUID, systemname.ManagedLabelKey: "true",
			core.LabelOSStable: "linux", core.LabelArchStable: "amd64",
			nodefeature.AcceleratableFeatureLabelPrefix + admissionGroup: "true",
		}},
		Status: core.NodeStatus{
			Conditions: []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}},
			Allocatable: core.ResourceList{
				core.ResourceCPU:              resource.MustParse("24"),
				core.ResourceMemory:           resource.MustParse("80Gi"),
				core.ResourceEphemeralStorage: resource.MustParse("200Gi"),
				gpuName:                       resource.MustParse("2"),
			},
		},
	}
	dev := &worker.Devices{
		ObjectMeta: meta.ObjectMeta{Name: req.NodeName, ResourceVersion: "12", OwnerReferences: []meta.OwnerReference{{
			APIVersion: "v1", Kind: "Node", Name: req.NodeName, UID: node.UID,
		}}},
		Status: workercore.DevicesStatus{Groups: []workercore.DevicesAllocationGroup{{
			Manufacturer: "nvidia", ID: "geforce-rtx-4090",
			Accelerators: []workercore.AcceleratorAllocation{
				{ID: "gpu-a", Remaining: int32(nodefeature.ResourceMaxUnits)},
				{ID: "gpu-b", Remaining: int32(nodefeature.ResourceMaxUnits)},
			},
		}}},
	}
	it := &worker.InstanceType{
		ObjectMeta: meta.ObjectMeta{Name: req.InternalSKU, ResourceVersion: "13"},
		Spec: workercore.InstanceTypeSpec{
			Acceleratable: true, AcceleratorGroup: admissionGroup, OS: "linux", Arch: "amd64",
			UnitResources: workercore.InstanceTypeUnitResources{CPU: "12", RAM: "39Gi"}, LocalStorage: "100Gi",
		},
		Status: workercore.InstanceTypeStatus{
			Entrance: "queue", Phase: "Active", Detail: workercore.InstanceTypeDetail{Manufacturer: "nvidia"},
			Accelerator: workercore.InstanceTypeResource{
				Remaining: resource.MustParse("2"), OnceMaxRequest: resource.MustParse("2"),
			},
		},
	}
	return req, node, dev, it
}

func TestSchedulableNodeUnits(t *testing.T) {
	req, node, dev, it := admissionFixture()
	units, err := schedulableNodeUnits(req, node, dev, it, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(2), units)

	pod := &core.Pod{Spec: core.PodSpec{NodeName: node.Name, Containers: []core.Container{{
		Name: "busy", Resources: core.ResourceRequirements{Requests: core.ResourceList{
			core.ResourceCPU: resource.MustParse("15"),
		}},
	}}}}
	units, err = schedulableNodeUnits(req, node, dev, it, []*core.Pod{pod})
	require.NoError(t, err)
	assert.Zero(t, units, "existing Pod requests exhaust the requested CPU shape")

	node.Spec.Taints = []core.Taint{{Key: "maintenance", Effect: core.TaintEffectNoSchedule}}
	units, err = schedulableNodeUnits(req, node, dev, it, nil)
	require.NoError(t, err)
	assert.Zero(t, units)
	node.Spec.Taints = nil

	dev.OwnerReferences[0].UID = "replaced-node"
	_, err = schedulableNodeUnits(req, node, dev, it, nil)
	assert.Error(t, err, "a stale Devices ledger must not prove the replacement Node")
}

func TestSchedulableNodeUnits_MultipleAccelerators(t *testing.T) {
	req, node, dev, it := admissionFixture()
	req.Accelerator = 2
	req.CPUMillicores = 24000
	req.RAMBytes = 78 * 1024 * 1024 * 1024
	// The local disk ceiling is per Instance, not per accelerator.
	units, err := schedulableNodeUnits(req, node, dev, it, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), units)

	req.LocalDiskBytes = 200 * 1024 * 1024 * 1024
	_, err = schedulableNodeUnits(req, node, dev, it, nil)
	assert.Error(t, err, "doubling the per-Instance local disk exceeds the SKU limit")
}

func TestSchedulableNodeUnits_AccountsForOvercommittedPods(t *testing.T) {
	req, node, dev, it := admissionFixture()
	// An accelerated Instance can request 100m CPU for scheduling while
	// retaining a 12-core limit. Its full sold shape must reduce preflight.
	pod := &core.Pod{Spec: core.PodSpec{NodeName: node.Name, Containers: []core.Container{{
		Name: "instance", Resources: core.ResourceRequirements{
			Requests: core.ResourceList{
				core.ResourceCPU:              resource.MustParse("100m"),
				core.ResourceMemory:           resource.MustParse("128Mi"),
				core.ResourceEphemeralStorage: resource.MustParse("1Gi"),
			},
			Limits: core.ResourceList{
				core.ResourceCPU:              resource.MustParse("12"),
				core.ResourceMemory:           resource.MustParse("39Gi"),
				core.ResourceEphemeralStorage: resource.MustParse("100Gi"),
			},
		},
	}}}}
	units, err := schedulableNodeUnits(req, node, dev, it, []*core.Pod{pod})
	require.NoError(t, err)
	assert.Equal(t, int64(1), units)

	req.Accelerator = 2
	req.CPUMillicores = 24000
	req.RAMBytes = 78 * 1024 * 1024 * 1024
	units, err = schedulableNodeUnits(req, node, dev, it, []*core.Pod{pod})
	require.NoError(t, err)
	assert.Zero(t, units, "the remaining node resources cannot serve another two-GPU Instance")
}

func TestSchedulableNodeUnits_CountsBoundPodsBeforeLedgerUpdate(t *testing.T) {
	req, node, dev, it := admissionFixture()
	gpuName := nodefeature.GetAcceleratableResourceName("nvidia", workercore.DeviceAllocationModeExclusive)
	pod := &core.Pod{Spec: core.PodSpec{NodeName: node.Name, Containers: []core.Container{{
		Name: "pending", Resources: core.ResourceRequirements{Requests: core.ResourceList{
			gpuName: resource.MustParse("1"),
		}},
	}}}}
	units, err := schedulableNodeUnits(req, node, dev, it, []*core.Pod{pod})
	require.NoError(t, err)
	assert.Equal(t, int64(1), units, "bound Pod is counted before Allocate updates Devices")

	dev.Status.Groups[0].Accelerators[0].Remaining = 0
	units, err = schedulableNodeUnits(req, node, dev, it, []*core.Pod{pod})
	require.NoError(t, err)
	assert.Equal(t, int64(1), units, "allocated Pod is not subtracted from Devices twice")
}

func TestSchedulableNodeUnits_NodeTaints(t *testing.T) {
	external := core.Taint{Key: "krixvon.com/external", Value: "true", Effect: core.TaintEffectNoSchedule}
	cases := []struct {
		name          string
		taints        []core.Taint
		unschedulable bool
		notReady      bool
		wantUnits     int64
	}{
		{name: "no taint", wantUnits: 2},
		{name: "admin taint tolerated by the flavor", taints: []core.Taint{external}, wantUnits: 2},
		{
			name: "admin taint key with NoExecute effect",
			taints: []core.Taint{{
				Key: "krixvon.com/external", Value: "true", Effect: core.TaintEffectNoExecute,
			}},
		},
		{
			name:   "not-ready condition taint",
			taints: []core.Taint{{Key: core.TaintNodeNotReady, Effect: core.TaintEffectNoExecute}},
		},
		{
			name:   "unreachable condition taint",
			taints: []core.Taint{{Key: core.TaintNodeUnreachable, Effect: core.TaintEffectNoExecute}},
		},
		{
			name:   "memory-pressure condition taint",
			taints: []core.Taint{{Key: core.TaintNodeMemoryPressure, Effect: core.TaintEffectNoSchedule}},
		},
		{
			name: "condition taint next to a tolerated admin taint",
			taints: []core.Taint{
				external, {Key: core.TaintNodeDiskPressure, Effect: core.TaintEffectNoSchedule},
			},
		},
		{
			name:   "unschedulable condition taint",
			taints: []core.Taint{{Key: core.TaintNodeUnschedulable, Effect: core.TaintEffectNoSchedule}},
		},
		{name: "cordoned", taints: []core.Taint{external}, unschedulable: true},
		{name: "not ready", taints: []core.Taint{external}, notReady: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, node, dev, it := admissionFixture()
			node.Spec.Taints = tc.taints
			node.Spec.Unschedulable = tc.unschedulable
			if tc.notReady {
				node.Status.Conditions[0].Status = core.ConditionFalse
			}
			units, err := schedulableNodeUnits(req, node, dev, it, nil)
			require.NoError(t, err)
			assert.Equal(t, tc.wantUnits, units)
		})
	}
}

type admissionReader struct {
	manager.Manager
	objects         map[string][]runtime.Object
	errGVK          string
	emptyVersionGVK string
}

func (f *admissionReader) ListWorkerSnapshotStrict(_ context.Context, cluster string, gvk schema.GroupVersionKind, _ string) (manager.WorkerObjectSnapshot, error) {
	if cluster != "3" || gvk.Kind == f.errGVK {
		return manager.WorkerObjectSnapshot{}, errors.New("unavailable")
	}
	version := "100"
	if gvk.Kind == f.emptyVersionGVK {
		version = ""
	}
	return manager.WorkerObjectSnapshot{Objects: f.objects[gvk.Kind], ResourceVersion: version}, nil
}

func TestNodeAdmissionEndpoint(t *testing.T) {
	req, node, dev, it := admissionFixture()
	reader := &admissionReader{objects: map[string][]runtime.Object{
		"Node": {node}, "Devices": {dev}, "InstanceType": {it}, "Pod": {},
	}}
	service := &Service{Manager: reader}
	body, err := json.Marshal(req)
	require.NoError(t, err)
	request := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		service.Index().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/nodeadmissions", strings.NewReader(string(body))))
		return w
	}
	w := request()
	require.Equal(t, http.StatusOK, w.Code)
	var response nodeAdmissionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Equal(t, req.NodeUID, response.NodeUID)
	assert.Equal(t, int64(2), response.SchedulableUnits)
	assert.Equal(t, "11", response.SourceVersions["node"])
	assert.True(t, strings.HasPrefix(response.EvidenceDigest, "sha256:"))
	t.Logf("PAIRED_JSON=%s", w.Body.Bytes())

	nameOnly := req
	nameOnly.Cluster = "worker-cluster"
	nameBody, err := json.Marshal(nameOnly)
	require.NoError(t, err)
	nameW := httptest.NewRecorder()
	service.Index().ServeHTTP(nameW, httptest.NewRequest(http.MethodPost, "/nodeadmissions", strings.NewReader(string(nameBody))))
	assert.Equal(t, http.StatusServiceUnavailable, nameW.Code,
		"a display name cannot select the registered numeric worker")

	reader.errGVK = "Pod"
	assert.Equal(t, http.StatusServiceUnavailable, request().Code,
		"a failed Pod list cannot be interpreted as an empty node")
}

func TestNodeAdmissionInactiveType(t *testing.T) {
	cases := []struct {
		name             string
		phase            string
		wrongUID         bool
		missingKind      string
		failedKind       string
		emptyVersionKind string
		wantStatus       int
	}{
		{name: "inactive exact type", phase: "Inactive", wantStatus: http.StatusOK},
		{name: "inactive desired state precedes status", phase: "Active", wantStatus: http.StatusOK},
		{name: "wrong Node UID", phase: "Inactive", wrongUID: true, wantStatus: http.StatusServiceUnavailable},
		{name: "missing Node", phase: "Inactive", missingKind: "Node", wantStatus: http.StatusServiceUnavailable},
		{name: "missing Devices", phase: "Inactive", missingKind: "Devices", wantStatus: http.StatusServiceUnavailable},
		{name: "missing InstanceType", phase: "Inactive", missingKind: "InstanceType", wantStatus: http.StatusServiceUnavailable},
		{name: "failed Pod list", phase: "Inactive", failedKind: "Pod", wantStatus: http.StatusServiceUnavailable},
		{name: "unversioned Pod list", phase: "Inactive", emptyVersionKind: "Pod", wantStatus: http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, node, dev, it := admissionFixture()
			req.LocalDiskBytes = 15 * 1024 * 1024 * 1024
			it.Spec.LocalStorage = "15Gi"
			it.Spec.Inactive = true
			it.Status.Phase = tc.phase
			if tc.wrongUID {
				req.NodeUID = "replacement"
			}
			reader := &admissionReader{objects: map[string][]runtime.Object{
				"Node": {node}, "Devices": {dev}, "InstanceType": {it}, "Pod": {},
			}, errGVK: tc.failedKind, emptyVersionGVK: tc.emptyVersionKind}
			delete(reader.objects, tc.missingKind)
			body, err := json.Marshal(req)
			require.NoError(t, err)
			service := &Service{Manager: reader}
			w := httptest.NewRecorder()
			service.Index().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/nodeadmissions", strings.NewReader(string(body))))
			require.Equal(t, tc.wantStatus, w.Code)
			if tc.wantStatus != http.StatusOK {
				return
			}
			var response nodeAdmissionResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			assert.Zero(t, response.SchedulableUnits)
			assert.Equal(t, req.NodeUID, response.NodeUID)
			assert.Equal(t, req.InternalSKU, response.InternalSKU)
			assert.Equal(t, req.LocalDiskBytes, response.LocalDiskBytes)
			assert.Equal(t, it.ResourceVersion, response.SourceVersions["instanceType"])
			require.Len(t, response.SourceVersions, 7)
			for _, version := range response.SourceVersions {
				assert.NotEmpty(t, version)
			}
			assert.True(t, strings.HasPrefix(response.EvidenceDigest, "sha256:"))
		})
	}
}

func TestNodeAdmissionInactiveToActiveReadsFreshState(t *testing.T) {
	req, node, dev, it := admissionFixture()
	it.Spec.Inactive = true
	it.Status.Phase = "Inactive"
	reader := &admissionReader{objects: map[string][]runtime.Object{
		"Node": {node}, "Devices": {dev}, "InstanceType": {it}, "Pod": {},
	}}
	service := &Service{Manager: reader}
	body, err := json.Marshal(req)
	require.NoError(t, err)
	read := func() nodeAdmissionResponse {
		w := httptest.NewRecorder()
		service.Index().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/nodeadmissions", strings.NewReader(string(body))))
		require.Equal(t, http.StatusOK, w.Code)
		var response nodeAdmissionResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		return response
	}
	assert.Zero(t, read().SchedulableUnits)
	it.Spec.Inactive = false
	it.Status.Phase = "Active"
	it.ResourceVersion = "14"
	active := read()
	assert.Equal(t, int64(2), active.SchedulableUnits)
	assert.Equal(t, "14", active.SourceVersions["instanceType"])
	reader.errGVK = "Pod"
	w := httptest.NewRecorder()
	service.Index().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/nodeadmissions", strings.NewReader(string(body))))
	assert.Equal(t, http.StatusServiceUnavailable, w.Code, "a fresh read failure must not reuse prior zero or positive capacity")
}
