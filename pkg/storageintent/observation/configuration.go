package observation

import (
	"errors"

	admreg "k8s.io/api/admissionregistration/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

// WebhookPath is reserved; this package does not register it in the running server.
const WebhookPath = "/validate-storage-gpustack-ai-v1alpha1-nfsreachabilityobservation"

// HTTPWebhook prepares a real AdmissionReview HTTP handler but does not register
// a route. Its eventual caller must enforce authenticated API-server transport.
func (h *Handler) HTTPWebhook() *admission.Webhook {
	if h == nil || !h.config.Enabled {
		return nil
	}
	return (&admission.Webhook{Handler: h}).WithRecoverPanic(true)
}

// Configuration returns an inert installation candidate. All namespaces and
// subresources match so a selector cannot bypass exact-namespace denial. No
// install call, elevated role, certificate, or network policy is created here.
func Configuration(config Config, client admreg.WebhookClientConfig) (*admreg.ValidatingWebhookConfiguration, error) {
	if !config.Enabled {
		return nil, nil
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	if client.Service == nil || client.URL != nil || client.Service.Namespace != config.ReleaseNamespace ||
		client.Service.Name == "" || client.Service.Path == nil || *client.Service.Path != WebhookPath || len(client.CABundle) == 0 {
		return nil, errors.New("observation webhook requires explicit service path and CA configuration")
	}
	return &admreg.ValidatingWebhookConfiguration{
		ObjectMeta: meta.ObjectMeta{Name: "nfs-observation.storage.gpustack.ai"},
		Webhooks: []admreg.ValidatingWebhook{{
			Name:         "nfs-observation.storage.gpustack.ai",
			ClientConfig: *client.DeepCopy(),
			Rules: []admreg.RuleWithOperations{{
				Operations: []admreg.OperationType{admreg.OperationAll},
				Rule: admreg.Rule{
					APIGroups: []string{storage.GroupName}, APIVersions: []string{"v1alpha1"},
					Resources: []string{observationResource, observationResource + "/*"}, Scope: ptr.To(admreg.NamespacedScope),
				},
			}},
			FailurePolicy: ptr.To(admreg.Fail), MatchPolicy: ptr.To(admreg.Exact), SideEffects: ptr.To(admreg.SideEffectClassNone),
			TimeoutSeconds: ptr.To(int32(5)), AdmissionReviewVersions: []string{"v1"},
		}},
	}, nil
}
