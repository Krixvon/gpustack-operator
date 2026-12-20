package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Test_installApplications pins that an application install failing — a placement refusal, a
// failed upgrade or hook — does not fail the worker, while a shutdown still does.
func Test_installApplications(t *testing.T) {
	refused := errors.New("no Ready, schedulable node satisfies the platform node requirement")

	testCases := []struct {
		name    string
		cancel  bool
		install error
		wantErr bool
	}{
		{name: "a successful install"},
		{name: "a refused or failed install keeps the worker running", install: refused},
		{name: "a shutdown during the install stops the worker", cancel: true, install: context.Canceled, wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancel {
				cancel()
			}

			err := installApplications(ctx, func(context.Context) error {
				return tc.install
			})
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
