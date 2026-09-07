package terminaladmission

import (
	"fmt"

	admreg "k8s.io/api/admissionregistration/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

// WebhookPath is registered only by the explicitly enabled storage runtime.
const WebhookPath = "/validate-storage-gpustack-ai-v1alpha1-nfsterminalcarriers"

func (h *Handler) HTTPWebhook() *admission.Webhook {
	if h == nil || !h.config.Enabled {
		return nil
	}
	return (&admission.Webhook{Handler: h}).WithRecoverPanic(true)
}

// Configuration returns an inert fail-closed installation candidate. It never
// creates the webhook, CRDs, credentials, Roles or bindings itself.
func Configuration(config Config, client admreg.WebhookClientConfig) (*admreg.ValidatingWebhookConfiguration, error) {
	if !config.Enabled {
		return nil, nil
	}
	if err := config.validate(); err != nil || client.Service == nil || client.URL != nil ||
		client.Service.Namespace != config.ReleaseNamespace || client.Service.Name == "" || client.Service.Path == nil ||
		*client.Service.Path != WebhookPath || len(client.CABundle) == 0 {
		return nil, errUnavailable
	}
	return &admreg.ValidatingWebhookConfiguration{
		ObjectMeta: meta.ObjectMeta{Name: "nfs-terminal-carriers.storage.gpustack.ai"},
		Webhooks: []admreg.ValidatingWebhook{{
			Name:         "nfs-terminal-carriers.storage.gpustack.ai",
			ClientConfig: *client.DeepCopy(),
			Rules: []admreg.RuleWithOperations{{
				Operations: []admreg.OperationType{admreg.OperationAll},
				Rule: admreg.Rule{
					APIGroups: []string{storage.GroupName}, APIVersions: []string{"v1alpha1"},
					Resources: []string{intentResource, intentResource + "/*", receiptResource, receiptResource + "/*"},
					Scope:     ptr.To(admreg.NamespacedScope),
				},
			}},
			FailurePolicy: ptr.To(admreg.Fail), MatchPolicy: ptr.To(admreg.Exact), SideEffects: ptr.To(admreg.SideEffectClassNone),
			TimeoutSeconds: ptr.To(int32(5)), AdmissionReviewVersions: []string{"v1"},
		}, {
			Name: "nfs-terminal-preparation.storage.gpustack.ai", ClientConfig: *client.DeepCopy(),
			Rules: []admreg.RuleWithOperations{{Operations: []admreg.OperationType{admreg.OperationAll}, Rule: admreg.Rule{
				APIGroups: []string{"coordination.k8s.io"}, APIVersions: []string{"v1"},
				Resources: []string{"leases", "leases/*"}, Scope: ptr.To(admreg.NamespacedScope),
			}}},
			MatchConditions: []admreg.MatchCondition{{
				Name: "terminal-preparation-annotation",
				Expression: fmt.Sprintf(
					"request.namespace == '%s' && (request.userInfo.username == '%s' || "+
						"(request.operation != 'DELETE' && (object.metadata.name.startsWith('detach-') || "+
						"(has(object.metadata.annotations) && 'storage.gpustack.ai/terminal-anchor' in object.metadata.annotations))) || "+
						"(request.operation != 'CREATE' && (oldObject.metadata.name.startsWith('detach-') || "+
						"(has(oldObject.metadata.annotations) && 'storage.gpustack.ai/terminal-anchor' in oldObject.metadata.annotations))))",
					config.ReleaseNamespace,
					config.ReceiptServiceAccount.username(),
				),
			}},
			FailurePolicy: ptr.To(admreg.Fail), MatchPolicy: ptr.To(admreg.Exact), SideEffects: ptr.To(admreg.SideEffectClassNone),
			TimeoutSeconds: ptr.To(int32(5)), AdmissionReviewVersions: []string{"v1"},
		}},
	}, nil
}
