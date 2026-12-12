package ootle

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// resourcePrefix is the prefix a resource address is written with
// (address_prefixes::RESOURCE in tari-ootle crates/template_lib_types).
const resourcePrefix = "resource_"

// resourceKeyLen is the length of a resource address's key in bytes
// (ObjectKey::LENGTH in tari-ootle crates/template_lib_types/src/entity_id.rs).
const resourceKeyLen = 32

// ErrInvalidResourceAddress is returned (wrapped) for a string that is not an Ootle
// resource address.
var ErrInvalidResourceAddress = errors.New("ootle: invalid resource address")

// CanonicalResourceAddress returns the resource address s in the one form the wallet
// daemon writes resources in, the form stealth_utxos.list reports an output's
// resource in: "resource_" followed by the 32-byte key in lower-case hex
// (ResourceAddress's Display in tari-ootle
// crates/template_lib_types/src/substates/resource.rs). The daemon also accepts
// other spellings of the same resource when asked for one: ResourceAddress::from_str
// strips an optional "resource_" prefix, and the hex decoder (hex.rs) takes
// upper-case digits. A setting in one of those forms names the same resource, but
// compared byte for byte with what the daemon lists it would match no output.
// Anything else (another length, a character that is not a hex digit, a prefix in
// another case) is not a resource address and wraps ErrInvalidResourceAddress, as
// the daemon would refuse it.
func CanonicalResourceAddress(s string) (string, error) {
	key := strings.TrimPrefix(s, resourcePrefix)
	if len(key) != 2*resourceKeyLen {
		return "", fmt.Errorf("%w: want %s followed by %d hex digits", ErrInvalidResourceAddress, resourcePrefix, 2*resourceKeyLen)
	}
	if _, err := hex.DecodeString(key); err != nil {
		return "", fmt.Errorf("%w: want %s followed by %d hex digits", ErrInvalidResourceAddress, resourcePrefix, 2*resourceKeyLen)
	}
	return resourcePrefix + strings.ToLower(key), nil
}

// SameResource reports whether a and b name the same resource, however each is
// spelled (see CanonicalResourceAddress). Strings that are not resource addresses
// are the same only if they are equal.
func SameResource(a, b string) bool {
	if a == b {
		return true
	}
	ca, errA := CanonicalResourceAddress(a)
	cb, errB := CanonicalResourceAddress(b)
	return errA == nil && errB == nil && ca == cb
}
