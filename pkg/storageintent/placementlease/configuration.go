package placementlease

import (
	"strconv"

	admreg "k8s.io/api/admissionregistration/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const WebhookPath = "/validate-storage-gpustack-ai-placement-leases"

func (h *Handler) HTTPWebhook() *admission.Webhook {
	if h == nil || !h.config.Enabled {
		return nil
	}
	return (&admission.Webhook{Handler: h}).WithRecoverPanic(true)
}

// Configuration is an inert installation candidate. The object-name condition
// cannot be changed using labels, applies to DELETE via request.name, and avoids
// blocking unrelated Kubernetes Leases. Placement names match all namespaces so
// a wrong-namespace carrier cannot bypass the handler's namespace rejection.
func (h *Handler) Configuration(client admreg.WebhookClientConfig) (*admreg.ValidatingWebhookConfiguration, error) {
	if h == nil || !h.config.Enabled {
		return nil, nil
	}
	if client.URL != nil || client.Service == nil || client.Service.Namespace != h.config.Namespace || client.Service.Name == "" ||
		client.Service.Path == nil || *client.Service.Path != WebhookPath || len(client.CABundle) == 0 {
		return nil, errUnavailable
	}
	return &admreg.ValidatingWebhookConfiguration{
		ObjectMeta: meta.ObjectMeta{Name: "placement-leases.storage.gpustack.ai"},
		Webhooks: []admreg.ValidatingWebhook{{
			Name: "placement-leases.storage.gpustack.ai", ClientConfig: *client.DeepCopy(),
			Rules: []admreg.RuleWithOperations{{Operations: []admreg.OperationType{admreg.OperationAll}, Rule: admreg.Rule{
				APIGroups: []string{"coordination.k8s.io"}, APIVersions: []string{"v1"},
				Resources: []string{"leases", "leases/*"}, Scope: ptr.To(admreg.NamespacedScope),
			}}},
			MatchConditions: []admreg.MatchCondition{{
				Name: "protected-lease-name",
				Expression: "request.name.startsWith('nfsplace-') || " +
					"(request.operation == 'CREATE' && has(object.metadata.generateName) && object.metadata.generateName.startsWith('nfsplace-')) || " +
					"(request.namespace == " + strconv.Quote(h.config.Namespace) +
					" && request.name == " + strconv.Quote(h.deps.Leader.config.Name) + ")",
			}},
			FailurePolicy: ptr.To(admreg.Fail), MatchPolicy: ptr.To(admreg.Exact), SideEffects: ptr.To(admreg.SideEffectClassNone),
			TimeoutSeconds: ptr.To(int32(5)), AdmissionReviewVersions: []string{"v1"},
		}},
	}, nil
}
