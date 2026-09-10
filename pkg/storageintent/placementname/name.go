// Package placementname implements the Backend's versioned Snapshot/Lease name.
// A name is not authority: callers must separately verify the reserved Backend
// identity, release namespace, resource kind and current placement/Lease fence.
package placementname

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// CanonicalName returns the shared 61-character name for a Snapshot and Lease
// in their distinct resources. It never substitutes a display name or DB ID.
func CanonicalName(instancePublicID string) (string, error) {
	if instancePublicID == "" || !utf8.ValidString(instancePublicID) || strings.TrimFunc(instancePublicID, unicode.IsSpace) != instancePublicID {
		return "", errors.New("invalid placement instance public identity")
	}
	for _, r := range instancePublicID {
		if r < 32 || (r >= 0x7f && r <= 0x9f) {
			return "", errors.New("invalid placement instance public identity")
		}
	}
	// Text above contains no JSON controls. Preserve UTF-8, HTML, slashes and
	// Unicode separators exactly, as Python ensure_ascii=False does.
	wire := `["` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(instancePublicID) + `"]`
	digest := sha256.Sum256([]byte("storage.gpustack.ai/NFSPlacement/v1\x00" + wire))
	return "nfsplace-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:])), nil
}
