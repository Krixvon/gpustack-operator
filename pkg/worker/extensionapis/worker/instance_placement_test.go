package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/extensionapi"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/scheme"
	kmeta "k8s.io/apimachinery/pkg/api/meta"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/apiserver/pkg/endpoints/handlers"
	"k8s.io/apiserver/pkg/endpoints/request"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestActualRegistryMergePatchPreservesReadOnlyProjection(t *testing.T) {
	for _, tc := range []struct {
		name, patch string
		want        int
	}{
		{"normal stop", `{"spec":{"stop":true}}`, http.StatusOK},
		{"overwrite", `{"spec":{"storagePlacement":{"placementRevision":2}}}`, http.StatusForbidden},
		{"delete", `{"spec":{"storagePlacement":null}}`, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture.New(t)
			cli := ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(f.Raw).WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context,
				c ctrlcli.WithWatch,
				o ctrlcli.Object,
				opts ...ctrlcli.UpdateOption,
			) error {
				if err := c.Update(ctx, o, opts...); err != nil {
					return err
				}
				if raw, ok := o.(*workercore.Instance); ok {
					f.Binding.ResourceVersion = raw.ResourceVersion
					return f.Clients.Tracker().Update(workercore.SchemeGroupVersion.WithResource("instances"), raw, raw.Namespace)
				}
				return nil
			}}).Build()
			h := &InstanceHandler{ObjectInfo: &worker.Instance{}, Placement: f.Reader}
			h.CurdOperations = extensionapi.WithCurdProxy[*worker.Instance,
				*worker.InstanceList,
				*workercore.Instance,
				*workercore.InstanceList](nil,
				h,
				cli,
				cli)
			kind := worker.SchemeGroupVersion.WithKind("Instance")
			fm,
				err := managedfields.NewDefaultFieldManager(managedfields.NewDeducedTypeConverter(),
				scheme.Scheme,
				scheme.Scheme,
				scheme.Scheme,
				kind,
				worker.SchemeGroupVersion,
				"",
				nil)
			if err != nil {
				t.Fatal(err)
			}
			scope := &handlers.RequestScope{
				Namer:          handlers.ContextBasedNaming{Namer: kmeta.NewAccessor()},
				Serializer:     serializer.NewCodecFactory(scheme.Scheme),
				ParameterCodec: scheme.ParameterCodec,

				Creater:         scheme.Scheme,
				Convertor:       scheme.Scheme,
				UnsafeConvertor: scheme.Scheme,
				Defaulter:       scheme.Scheme,
				Typer:           scheme.Scheme,
				FieldManager:    fm,

				Resource:            worker.SchemeGroupVersion.WithResource("instances"),
				Kind:                kind,
				MetaGroupVersion:    meta.SchemeGroupVersion,
				HubGroupVersion:     worker.SchemeGroupVersion,
				MaxRequestBodyBytes: 65536,

				Authorizer: authorizer.AuthorizerFunc(func(context.Context, authorizer.Attributes) (authorizer.Decision, string, error) {
					return authorizer.DecisionAllow, "test", nil
				}),
			}
			patch := handlers.PatchResource(h, scope, admission.NewChainHandler(), []string{string(types.MergePatchType)})
			ctx := request.WithRequestInfo(audit.WithAuditContext(context.Background()),
				&request.RequestInfo{
					IsResourceRequest: true,
					Verb:              "patch",
					APIPrefix:         "apis",
					APIGroup:          worker.SchemeGroupVersion.Group,
					APIVersion:        "v1",
					Resource:          "instances",
					Namespace:         f.Raw.Namespace,
					Name:              f.Raw.Name,
				})
			req := httptest.NewRequest(http.MethodPatch,
				"/apis/worker.gpustack.ai/v1/namespaces/workload/instances/instance-name",
				strings.NewReader(tc.patch)).WithContext(ctx)
			req.Header.Set("Content-Type", string(types.MergePatchType))
			req.Header.Set("Accept", "application/json")
			res := httptest.NewRecorder()
			patch(res, req)
			if res.Code != tc.want {
				t.Fatalf("HTTP %d want %d: %s", res.Code, tc.want, res.Body.String())
			}
			var raw workercore.Instance
			if err = cli.Get(context.Background(), ctrlcli.ObjectKeyFromObject(f.Raw), &raw); err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(raw)
			if strings.Contains(string(b), "storagePlacement") {
				t.Fatal("projection persisted to backing CRD")
			}
			if tc.want == http.StatusOK && (raw.Spec.Stop == nil || !*raw.Spec.Stop) {
				t.Fatal("stop patch not persisted")
			}
		})
	}
}

func TestInstanceConversionDoesNotAliasAndRejectsPlacement(t *testing.T) {
	f := fixture.New(t)
	h := &InstanceHandler{}
	out := h.CastObjectFrom(context.Background(), f.Raw)
	out.Name = "mutated"
	out.Spec.Volume.Persistent.Name = "mutated"
	if f.Raw.Name == "mutated" || f.Raw.Spec.Volume.Persistent.Name == "mutated" {
		t.Fatal("shared cast still aliases raw object")
	}
	out.Spec.StoragePlacement = &worker.InstanceStoragePlacement{ContractVersion: 1}
	if h.CastObjectTo(out) != nil {
		t.Fatal("read-only placement silently dropped")
	}
}
