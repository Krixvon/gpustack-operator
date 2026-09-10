package podplacement

import (
	admreg "k8s.io/api/admissionregistration/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const WebhookPath = "/validate-storage-gpustack-ai-instance-pods"

const fenceMatchCondition = "(has(object.metadata.ownerReferences) && object.metadata.ownerReferences.exists(o, " +
	"o.kind == 'Instance' && o.apiVersion.startsWith('worker.gpustack.ai/'))) || " +
	"(oldObject != null && has(oldObject.metadata.ownerReferences) && oldObject.metadata.ownerReferences.exists(o, " +
	"o.kind == 'Instance' && o.apiVersion.startsWith('worker.gpustack.ai/'))) || " +
	"(has(object.metadata.annotations) && object.metadata.annotations.exists(k, k.startsWith('storage.gpustack.ai/'))) || " +
	"(oldObject != null && has(oldObject.metadata.annotations) && " +
	"oldObject.metadata.annotations.exists(k, k.startsWith('storage.gpustack.ai/')))"

func (h *Handler) HTTPWebhook() *admission.Webhook {
	if h == nil {
		return nil
	}
	return (&admission.Webhook{Handler: h}).WithRecoverPanic(true)
}

// Configuration is returned only, never installed. Binding is deliberately not
// matched: it is the scheduler's native Pod binding API (Kind Binding), not a
// Pod CREATE or UPDATE. Tenant binding permission must remain absent in RBAC.
func (h *Handler) Configuration(client admreg.WebhookClientConfig) (*admreg.ValidatingWebhookConfiguration, error) {
	if h == nil {
		return nil, nil
	}
	if client.URL != nil || client.Service == nil || client.Service.Namespace != h.runtime.fence.Namespace() || client.Service.Name == "" ||
		client.Service.Path == nil || *client.Service.Path != WebhookPath || len(client.CABundle) == 0 {
		return nil, errUnavailable
	}
	return &admreg.ValidatingWebhookConfiguration{
		ObjectMeta: meta.ObjectMeta{Name: "instance-pods.storage.gpustack.ai"},
		Webhooks: []admreg.ValidatingWebhook{{
			Name: "instance-pods.storage.gpustack.ai", ClientConfig: *client.DeepCopy(),
			MatchConditions: []admreg.MatchCondition{{Name: "instance-owner-or-fence", Expression: fenceMatchCondition}},
			Rules: []admreg.RuleWithOperations{{
				Operations: []admreg.OperationType{
					admreg.Create,
					admreg.Update,
				},
				Rule: admreg.Rule{
					APIGroups:   []string{""},
					APIVersions: []string{"v1"},
					Resources: []string{
						"pods",
						"pods/status",
						"pods/ephemeralcontainers",
						"pods/resize",
					},
					Scope: ptr.To(admreg.NamespacedScope),
				},
			}},

			FailurePolicy:           ptr.To(admreg.Fail),
			MatchPolicy:             ptr.To(admreg.Exact),
			SideEffects:             ptr.To(admreg.SideEffectClassNone),
			TimeoutSeconds:          ptr.To(int32(5)),
			AdmissionReviewVersions: []string{"v1"},
		}},
	}, nil
}
