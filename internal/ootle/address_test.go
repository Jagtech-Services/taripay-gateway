package ootle

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// upstreamLocalnetAddress is the address literal in tari-ootle
// crates/ootle_address/src/macros.rs, an address the reference implementation
// accepts.
const upstreamLocalnetAddress = "otl_loc_1nsy5c5mfn7jgmg5nm3s3m4vr829tgpeehmymkme6k5wszde6wc7zcfwtyyxwn62tqefqyfyjangalt4zrygzwyf8c6c2jtfqyd8dk0gtwcv5x"

func TestBech32m_BIP350Vectors(t *testing.T) {
	// Valid bech32m strings from BIP-350.
	for _, s := range []string{
		"a1lqfn3a",
		"abcdef1l7aum6echk45nj3s0wdvt2fg8x9yrzpqzd3ryx",
		"split1checkupstagehandshakeupstreamerranterredcaperredlc445v",
		"?1v759aa",
	} {
		hrp, values, err := bech32mDecodeValues(s)
		if err != nil {
			t.Errorf("decode(%q) error = %v", s, err)
			continue
		}
		if got := bech32mEncodeValues(hrp, values); got != s {
			t.Errorf("re-encode(%q) = %q", s, got)
		}
	}
	// A bech32 (not bech32m) checksum must be refused.
	if _, _, err := bech32mDecodeValues("a12uel5l"); err == nil {
		t.Error("bech32 (non-m) checksum was accepted")
	}
}

// bech32mDecodeValues / bech32mEncodeValues check the checksum over raw 5-bit
// values, for the BIP-350 vectors whose payload is not whole bytes.
func bech32mDecodeValues(s string) (string, []byte, error) {
	pos := strings.LastIndexByte(s, '1')
	hrp := s[:pos]
	var values []byte
	for i := pos + 1; i < len(s); i++ {
		values = append(values, byte(strings.IndexByte(bech32Charset, s[i])))
	}
	if bech32Polymod(append(bech32HrpExpand(hrp), values...)) != bech32mConst {
		return "", nil, errors.New("checksum mismatch")
	}
	return hrp, values[:len(values)-6], nil
}

func bech32mEncodeValues(hrp string, values []byte) string {
	check := append(bech32HrpExpand(hrp), values...)
	check = append(check, 0, 0, 0, 0, 0, 0)
	mod := bech32Polymod(check) ^ bech32mConst
	var sb strings.Builder
	sb.WriteString(hrp + "1")
	for _, v := range values {
		sb.WriteByte(bech32Charset[v])
	}
	for i := 0; i < 6; i++ {
		sb.WriteByte(bech32Charset[(mod>>uint(5*(5-i)))&31])
	}
	return sb.String()
}

func TestParseAddress_UpstreamAddressRoundTrips(t *testing.T) {
	a, err := ParseAddress(upstreamLocalnetAddress)
	if err != nil {
		t.Fatalf("ParseAddress() error = %v", err)
	}
	if a.Network() != "localnet" {
		t.Errorf("Network() = %q, want localnet", a.Network())
	}
	if a.DestinationTag() != nil {
		t.Errorf("DestinationTag() = %x, want none", a.DestinationTag())
	}
	if got := a.String(); got != upstreamLocalnetAddress {
		t.Errorf("String() = %q, want the input back", got)
	}
}

func TestAddress_WithDestinationTag(t *testing.T) {
	base, err := ParseAddress(upstreamLocalnetAddress)
	if err != nil {
		t.Fatalf("ParseAddress() error = %v", err)
	}
	tag := []byte("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	tagged, err := base.WithDestinationTag(tag)
	if err != nil {
		t.Fatalf("WithDestinationTag() error = %v", err)
	}
	s := tagged.String()
	if s == upstreamLocalnetAddress || !strings.HasPrefix(s, "otl_loc_1") {
		t.Fatalf("tagged address = %q", s)
	}
	back, err := ParseAddress(s)
	if err != nil {
		t.Fatalf("ParseAddress(tagged) error = %v", err)
	}
	if !bytes.Equal(back.DestinationTag(), tag) {
		t.Errorf("DestinationTag() = %q, want %q", back.DestinationTag(), tag)
	}
	if back.accountKey != base.accountKey || back.viewKey != base.viewKey {
		t.Error("tagging changed the address keys")
	}
	// The base address is untouched.
	if base.DestinationTag() != nil {
		t.Error("WithDestinationTag modified the receiver")
	}

	for _, bad := range [][]byte{nil, {}, bytes.Repeat([]byte{'x'}, MaxDestinationTagLen+1)} {
		if _, err := base.WithDestinationTag(bad); err == nil {
			t.Errorf("WithDestinationTag(%d bytes) succeeded, want an error", len(bad))
		}
	}
	if _, err := base.WithDestinationTag(bytes.Repeat([]byte{'x'}, MaxDestinationTagLen)); err != nil {
		t.Errorf("WithDestinationTag(max length) error = %v", err)
	}
}

func TestAddress_SameAccount(t *testing.T) {
	base, err := ParseAddress(upstreamLocalnetAddress)
	if err != nil {
		t.Fatalf("ParseAddress() error = %v", err)
	}
	tagged, err := base.WithDestinationTag([]byte("payment-1"))
	if err != nil {
		t.Fatalf("WithDestinationTag() error = %v", err)
	}
	otherTag, _ := base.WithDestinationTag([]byte("payment-2"))
	otherAccount := base
	otherAccount.accountKey[0] ^= 1
	otherView := base
	otherView.viewKey[0] ^= 1
	otherNetwork := base
	otherNetwork.hrp = "otl_"

	for _, tc := range []struct {
		name string
		b    Address
		want bool
	}{
		{"itself", base, true},
		{"tagged", tagged, true},
		{"another tag", otherTag, true},
		{"another account key", otherAccount, false},
		{"another view key", otherView, false},
		{"another network", otherNetwork, false},
	} {
		if got := tagged.SameAccount(tc.b); got != tc.want {
			t.Errorf("%s: SameAccount() = %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestParseAddress_RejectsBadInput(t *testing.T) {
	flipped := []byte(upstreamLocalnetAddress)
	if flipped[20] == 'q' {
		flipped[20] = 'p'
	} else {
		flipped[20] = 'q'
	}
	for name, s := range map[string]string{
		"empty":            "",
		"not bech32":       "hello world",
		"corrupted":        string(flipped),
		"unknown prefix":   bech32mEncode("btc_", make([]byte, 64)),
		"too short":        bech32mEncode("otl_", make([]byte, 63)),
		"tag too long":     bech32mEncode("otl_", make([]byte, 64+MaxDestinationTagLen+1)),
		"mixed case":       strings.ToUpper(upstreamLocalnetAddress[:30]) + upstreamLocalnetAddress[30:],
		"layer-1 address":  "f2Rv5mjJ7k8Tn3",
		"component string": "component_0101010101010101010101010101010101010101010101010101010101010101",
	} {
		if _, err := ParseAddress(s); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("%s: ParseAddress() error = %v, want ErrInvalidAddress", name, err)
		}
	}
	// Upper-case as a whole is a valid spelling of the same address.
	if a, err := ParseAddress(strings.ToUpper(upstreamLocalnetAddress)); err != nil || a.String() != upstreamLocalnetAddress {
		t.Errorf("upper-case address: got %q, %v", a.String(), err)
	}
}

// An address created by a real tari_ootle_walletd 0.57.0 on Esmeralda
// (accounts.create, 2026-12-11), with the owner public key it reported.
func TestParseAddress_WalletDaemonAddress(t *testing.T) {
	const addr = "otl_esm_18ptyr4z8zsqrmwj3hqfyy7r29q6dl629ennm9d245sqc49qyh4amyevtufsueguhjt0x6zncau52nysx6307227knfng2ejfr80r7pslxnqwf"
	const ownerPublicKey = "385641d44714003dba51b81242786a2834dfe945cce7b2b555a4018a9404bd7b"
	a, err := ParseAddress(addr)
	if err != nil {
		t.Fatalf("ParseAddress() error = %v", err)
	}
	if a.Network() != "esmeralda" {
		t.Errorf("Network() = %q, want esmeralda", a.Network())
	}
	if got := hex.EncodeToString(a.accountKey[:]); got != ownerPublicKey {
		t.Errorf("account key = %s, want %s", got, ownerPublicKey)
	}
	if a.String() != addr {
		t.Errorf("String() = %q, want the input back", a.String())
	}
}
