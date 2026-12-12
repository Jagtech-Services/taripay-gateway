// Package ootle is the gateway's native-Go support for taking payments on the Tari
// Ootle layer-2 network. It has no cgo and no Tari SDK dependency: it encodes and
// decodes Ootle addresses itself and talks to the merchant's own
// tari_ootle_walletd over its JSON-RPC API, the same way the gateway talks to the
// merchant's minotari_console_wallet for layer 1.
//
// How an Ootle invoice is tracked: an Ootle address can carry a "destination tag"
// of up to 64 bytes (tari-ootle crates/ootle_address). A wallet sending a stealth
// transfer to a tagged address copies the tag into the transfer's encrypted memo
// (tari-ootle applications/tari_walletd/src/handlers/accounts.rs: the transfer's
// destination tag falls back to the one embedded in the destination address), and
// the receiving wallet reports that memo with each received output
// (stealth_utxos.list). So each invoice gets the merchant's one address with the
// invoice's payment ID as the tag, the direct counterpart of a layer-1 integrated
// address, and needs no on-chain contract and no transaction of its own.
package ootle

import (
	"errors"
	"fmt"
	"strings"
)

// MaxDestinationTagLen mirrors DestinationTag::MAX_LEN in tari-ootle
// crates/ootle_address/src/destination_tag.rs.
const MaxDestinationTagLen = 64

const publicKeyLen = 32

// hrps are the human-readable prefixes of tari-ootle
// crates/ootle_address/src/hrp.rs, by network name.
var hrps = map[string]string{
	"otl_":     "mainnet",
	"otl_loc_": "localnet",
	"otl_esm_": "esmeralda",
	"otl_igr_": "igor",
	"otl_nxt_": "nextnet",
	"otl_stg_": "stagenet",
}

// ErrInvalidAddress is returned (wrapped) for any string that is not a well-formed
// Ootle address.
var ErrInvalidAddress = errors.New("ootle: invalid address")

// Address is a decoded Ootle address: bech32m over
// account public key (32) ++ view public key (32) ++ optional destination tag.
type Address struct {
	hrp            string
	accountKey     [publicKeyLen]byte
	viewKey        [publicKeyLen]byte
	destinationTag []byte
}

// ParseAddress decodes an Ootle address string.
func ParseAddress(s string) (Address, error) {
	hrp, data, err := bech32mDecode(strings.TrimSpace(s))
	if err != nil {
		return Address{}, fmt.Errorf("%w: %v", ErrInvalidAddress, err)
	}
	if _, ok := hrps[hrp]; !ok {
		return Address{}, fmt.Errorf("%w: unrecognised prefix %q", ErrInvalidAddress, hrp)
	}
	if len(data) < 2*publicKeyLen {
		return Address{}, fmt.Errorf("%w: %d bytes, want at least %d", ErrInvalidAddress, len(data), 2*publicKeyLen)
	}
	if len(data) > 2*publicKeyLen+MaxDestinationTagLen {
		return Address{}, fmt.Errorf("%w: destination tag longer than %d bytes", ErrInvalidAddress, MaxDestinationTagLen)
	}
	a := Address{hrp: hrp}
	copy(a.accountKey[:], data[:publicKeyLen])
	copy(a.viewKey[:], data[publicKeyLen:2*publicKeyLen])
	if tag := data[2*publicKeyLen:]; len(tag) > 0 {
		a.destinationTag = append([]byte(nil), tag...)
	}
	return a, nil
}

// Network is the name of the network the address belongs to ("mainnet",
// "esmeralda", ...).
func (a Address) Network() string { return hrps[a.hrp] }

// SameAccount reports whether a and b belong to the same account on the same
// network: the same account and view keys, whatever destination tag either carries.
func (a Address) SameAccount(b Address) bool {
	return a.hrp == b.hrp && a.accountKey == b.accountKey && a.viewKey == b.viewKey
}

// DestinationTag returns the address's destination tag, nil if it has none.
func (a Address) DestinationTag() []byte { return append([]byte(nil), a.destinationTag...) }

// WithDestinationTag returns a copy of the address carrying tag in place of any
// tag it had.
func (a Address) WithDestinationTag(tag []byte) (Address, error) {
	if len(tag) == 0 || len(tag) > MaxDestinationTagLen {
		return Address{}, fmt.Errorf("ootle: destination tag must be 1 to %d bytes, got %d", MaxDestinationTagLen, len(tag))
	}
	a.destinationTag = append([]byte(nil), tag...)
	return a, nil
}

// String encodes the address as lower-case bech32m.
func (a Address) String() string {
	data := make([]byte, 0, 2*publicKeyLen+len(a.destinationTag))
	data = append(data, a.accountKey[:]...)
	data = append(data, a.viewKey[:]...)
	data = append(data, a.destinationTag...)
	return bech32mEncode(a.hrp, data)
}

// ---- bech32m (BIP-350), without BIP-173's 90-character limit, which Ootle
// addresses exceed ----

const bech32Charset = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"

const bech32mConst = 0x2bc830a3

func bech32Polymod(values []byte) uint32 {
	gen := [5]uint32{0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3}
	chk := uint32(1)
	for _, v := range values {
		top := chk >> 25
		chk = (chk&0x1ffffff)<<5 ^ uint32(v)
		for i := 0; i < 5; i++ {
			if (top>>uint(i))&1 == 1 {
				chk ^= gen[i]
			}
		}
	}
	return chk
}

func bech32HrpExpand(hrp string) []byte {
	out := make([]byte, 0, 2*len(hrp)+1)
	for i := 0; i < len(hrp); i++ {
		out = append(out, hrp[i]>>5)
	}
	out = append(out, 0)
	for i := 0; i < len(hrp); i++ {
		out = append(out, hrp[i]&31)
	}
	return out
}

func bech32mEncode(hrp string, data []byte) string {
	values := convertBits8to5(data)
	check := append(bech32HrpExpand(hrp), values...)
	check = append(check, 0, 0, 0, 0, 0, 0)
	mod := bech32Polymod(check) ^ bech32mConst
	var sb strings.Builder
	sb.Grow(len(hrp) + 1 + len(values) + 6)
	sb.WriteString(hrp)
	sb.WriteByte('1')
	for _, v := range values {
		sb.WriteByte(bech32Charset[v])
	}
	for i := 0; i < 6; i++ {
		sb.WriteByte(bech32Charset[(mod>>uint(5*(5-i)))&31])
	}
	return sb.String()
}

func bech32mDecode(s string) (hrp string, data []byte, err error) {
	if s != strings.ToLower(s) && s != strings.ToUpper(s) {
		return "", nil, errors.New("mixed-case string")
	}
	s = strings.ToLower(s)
	pos := strings.LastIndexByte(s, '1')
	if pos < 1 || pos+7 > len(s) {
		return "", nil, errors.New("missing separator or checksum")
	}
	hrp = s[:pos]
	for i := 0; i < len(hrp); i++ {
		if hrp[i] < 33 || hrp[i] > 126 {
			return "", nil, errors.New("invalid character in prefix")
		}
	}
	values := make([]byte, 0, len(s)-pos-1)
	for i := pos + 1; i < len(s); i++ {
		idx := strings.IndexByte(bech32Charset, s[i])
		if idx < 0 {
			return "", nil, fmt.Errorf("invalid character %q", s[i])
		}
		values = append(values, byte(idx))
	}
	if bech32Polymod(append(bech32HrpExpand(hrp), values...)) != bech32mConst {
		return "", nil, errors.New("checksum mismatch")
	}
	data, err = convertBits5to8(values[:len(values)-6])
	if err != nil {
		return "", nil, err
	}
	return hrp, data, nil
}

func convertBits8to5(data []byte) []byte {
	out := make([]byte, 0, (len(data)*8+4)/5)
	var acc uint32
	var bits uint
	for _, b := range data {
		acc = acc<<8 | uint32(b)
		bits += 8
		for bits >= 5 {
			bits -= 5
			out = append(out, byte(acc>>bits)&31)
		}
	}
	if bits > 0 {
		out = append(out, byte(acc<<(5-bits))&31)
	}
	return out
}

// convertBits5to8 applies BIP-173's padding rule, as tari-ootle's decoder does
// (validate_segwit_padding): at most 4 leftover bits, all zero.
func convertBits5to8(values []byte) ([]byte, error) {
	out := make([]byte, 0, len(values)*5/8)
	var acc uint32
	var bits uint
	for _, v := range values {
		acc = acc<<5 | uint32(v)
		bits += 5
		if bits >= 8 {
			bits -= 8
			out = append(out, byte(acc>>bits))
		}
	}
	if bits >= 5 || acc&(1<<bits-1) != 0 {
		return nil, errors.New("invalid padding")
	}
	return out, nil
}
