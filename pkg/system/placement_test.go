package system

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestValidateDeviceManagerNamespaces(t *testing.T) {
	testCases := []struct {
		name       string
		namespaces []string
		wantErr    bool
	}{
		{name: "the system namespace alone", namespaces: []string{"gpustack-system"}},
		{name: "an extra namespace", namespaces: []string{"gpustack-system", "gpustack-external"}},
		{name: "an empty list", namespaces: nil, wantErr: true},
		{name: "an invalid name", namespaces: []string{"Not_A_Namespace"}, wantErr: true},
		{name: "an empty name", namespaces: []string{"gpustack-system", ""}, wantErr: true},
		{name: "a repeated name", namespaces: []string{"gpustack-system", "gpustack-system"}, wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateDeviceManagerNamespaces(tc.namespaces)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
