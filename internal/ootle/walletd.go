package ootle

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// NativeTariResourceAddress is the Ootle network's native Tari resource
// (STEALTH_TARI_RESOURCE_ADDRESS in tari-ootle
// crates/template_lib_types/src/constants.rs). Its smallest unit is the microtari,
// as on layer 1.
const NativeTariResourceAddress = "resource_0101010101010101010101010101010101010101010101010101010101010101"

// Output statuses reported by stealth_utxos.list (OutputStatus in tari-ootle
// crates/wallet/sdk/src/models/confidential_output.rs).
const (
	OutputStatusUnspent           = "Unspent"
	OutputStatusSpent             = "Spent"
	OutputStatusLockedForSpend    = "LockedForSpend"
	OutputStatusLockedUnconfirmed = "LockedUnconfirmed"
	OutputStatusInvalid           = "Invalid"
	OutputStatusBurnt             = "Burnt"
)

// maxResponseBytes bounds how much of a wallet daemon response is read whole (the
// answers to auth.request and accounts.get, which are small). stealth_utxos.list,
// which anyone can make longer, is read as a stream instead (ListOutputs).
const maxResponseBytes = 64 << 20

// Client talks to a tari_ootle_walletd over JSON-RPC. It only ever reads: it lists
// received outputs and looks up the account's address. It never asks the wallet to
// sign or send anything.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// NewClient builds a Client for the wallet daemon at baseURL (for example
// "http://127.0.0.1:5100"; "/json_rpc" is appended). apiKey is a wallet daemon API
// key (auth.create_api_key), sent as a bearer token. With an empty apiKey the
// client asks the daemon for a short-lived read-only token before each call, which
// only works when the daemon runs with authentication "none".
func NewClient(baseURL, apiKey string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		http: &http.Client{
			Timeout: 60 * time.Second,
			// A redirect is never followed. Following one would send the
			// request, and from Go's client the body of a 307 or 308 with it,
			// to whatever address the redirect names; the daemon never
			// redirects, so its answer is treated as the response (an HTTP
			// 3xx that is not JSON-RPC, an error).
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

// post sends one JSON-RPC request and returns the response, whose body the caller
// must close.
func (c *Client) post(ctx context.Context, method string, params any, token string) (*http.Response, error) {
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: 1, Method: method, Params: params})
	if err != nil {
		return nil, fmt.Errorf("ootle: %s: encode request: %w", method, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/json_rpc", bytes.NewReader(body))
	if err != nil {
		// Not err: net/url's parse errors quote part of the URL, which may
		// hold credentials (config checks the URL with safeurl.ParseHTTP).
		return nil, fmt.Errorf("ootle: %s: build request: the wallet daemon URL is not a valid URL", method)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ootle: %s: %w", method, withoutURL(err))
	}
	return resp, nil
}

// withoutURL drops the request URL that net/http puts in front of its errors
// (`Post "http://...": dial tcp ...`): it is the configured wallet daemon URL, which
// may carry credentials that must not reach the log or GET /health.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

func (c *Client) call(ctx context.Context, method string, params any, token string, out any) error {
	resp, err := c.post(ctx, method, params, token)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := readLimited(resp.Body, maxResponseBytes)
	if err != nil {
		return fmt.Errorf("ootle: %s: read response: %w", method, err)
	}
	var decoded rpcResponse
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return fmt.Errorf("ootle: %s: HTTP %d, response is not JSON-RPC: %w", method, resp.StatusCode, err)
	}
	if decoded.Error != nil {
		return fmt.Errorf("ootle: %s: %w", method, decoded.Error)
	}
	if len(decoded.Result) == 0 {
		return fmt.Errorf("ootle: %s: HTTP %d, response has no result", method, resp.StatusCode)
	}
	if out != nil {
		if err := json.Unmarshal(decoded.Result, out); err != nil {
			return fmt.Errorf("ootle: %s: decode result: %w", method, err)
		}
	}
	return nil
}

// errResponseTooLarge is returned when a wallet daemon response is larger than the
// gateway will read.
var errResponseTooLarge = errors.New("response is larger than the gateway reads")

// readLimited reads all of r, failing with errResponseTooLarge rather than
// returning a truncated body when r holds more than limit bytes. A truncated body
// would otherwise surface as a misleading JSON decoding error.
func readLimited(r io.Reader, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w (%d bytes)", errResponseTooLarge, limit)
	}
	return raw, nil
}

// token returns the bearer token for one call: the configured API key, or a
// short-lived token limited to reading accounts and stealth outputs.
func (c *Client) token(ctx context.Context) (string, error) {
	if c.apiKey != "" {
		return c.apiKey, nil
	}
	return c.anonymousToken(ctx)
}

// AnonymousAuthAccepted reports whether the daemon hands a token to a caller that
// presents no credentials, that is whether it runs with authentication "none". Such
// a daemon grants anyone who can reach its JSON-RPC port any permission they ask
// for, spending the account's funds included (AnonymousAuth in tari-ootle
// applications/tari_walletd/src/handlers/auth/anonym.rs accepts credentials None,
// and auth.request then grants the permissions requested). The probe asks only for
// the two read permissions the gateway uses, so a token it gets can do nothing
// more. A daemon that answers with an error is reported as false; an error is
// returned when the daemon could not be asked or its answer could not be read.
func (c *Client) AnonymousAuthAccepted(ctx context.Context) (bool, error) {
	_, err := c.anonymousToken(ctx)
	var refused *rpcError
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &refused):
		return false, nil
	default:
		return false, err
	}
}

// anonymousToken asks the daemon for a short-lived token limited to reading
// accounts and stealth outputs, presenting no credentials.
func (c *Client) anonymousToken(ctx context.Context) (string, error) {
	params := map[string]any{
		"permissions": []any{
			map[string]any{"StealthUtxos": []any{"Read", nil}},
			map[string]any{"Accounts": []any{"Read", nil}},
		},
		"credentials": "None",
	}
	var result struct {
		Token string `json:"token"`
	}
	if err := c.call(ctx, "auth.request", params, "", &result); err != nil {
		return "", err
	}
	if result.Token == "" {
		return "", errors.New("ootle: auth.request returned an empty token")
	}
	return result.Token, nil
}

// Account is a wallet account: the component that holds its funds and the address
// others pay.
type Account struct {
	ComponentAddress string
	Address          string
}

// GetAccount looks up an account by name, or the wallet's default account when
// name is empty.
func (c *Client) GetAccount(ctx context.Context, name string) (Account, error) {
	token, err := c.token(ctx)
	if err != nil {
		return Account{}, err
	}
	var result struct {
		Account struct {
			ComponentAddress string `json:"component_address"`
		} `json:"account"`
		Address string `json:"address"`
	}
	if name == "" {
		err = c.call(ctx, "accounts.get_default", map[string]any{}, token, &result)
	} else {
		err = c.call(ctx, "accounts.get", map[string]any{"name_or_address": name}, token, &result)
	}
	if err != nil {
		return Account{}, err
	}
	if result.Address == "" || result.Account.ComponentAddress == "" {
		return Account{}, errors.New("ootle: wallet daemon returned an account without an address")
	}
	return Account{ComponentAddress: result.Account.ComponentAddress, Address: result.Address}, nil
}

// SpendAuth is how a stealth output may be spent: the variant of its spend
// authorization (SpendAuthorization in tari-ootle
// crates/template_lib_types/src/stealth/unspent_output.rs, which stealth_utxos.list
// returns as "auth"). A payer chooses it when paying (the pay_to field of the
// daemon's stealth transfer), and only SpendAuthKey leaves the output to the
// receiving account alone.
type SpendAuth int

const (
	// SpendAuthUnknown is an output whose authorization the daemon did not send, or
	// sent in a form the gateway does not recognise. It is never counted as paid.
	SpendAuthUnknown SpendAuth = iota
	// SpendAuthKey is an output spendable only with the one-time key derived from
	// the receiving account's keys (the "Key" variant, pay_to StealthPublicKey, the
	// daemon's default): only the merchant can move it.
	SpendAuthKey
	// SpendAuthScript is an output spendable only by satisfying a condition tree
	// (the "Script" variant, TIP-0006: pay_to AccessRule, TemplateFunction or
	// Conditions). The merchant's key cannot spend it; whoever the tree names (the
	// payer's own key, an HTLC refund leaf) can.
	SpendAuthScript
	// SpendAuthKeyAndScript is an output spendable through either path (the
	// "KeyAndScript" variant): whoever satisfies the condition tree can take it back
	// before the merchant moves it.
	SpendAuthKeyAndScript
)

func (a SpendAuth) String() string {
	switch a {
	case SpendAuthKey:
		return "Key"
	case SpendAuthScript:
		return "Script"
	case SpendAuthKeyAndScript:
		return "KeyAndScript"
	default:
		return "unknown"
	}
}

// parseSpendAuth classifies an output's "auth" as the daemon serialises it, an
// externally tagged enum: {"Key":"<64 hex>"}, {"Script":"<hash>"} or
// {"KeyAndScript":{"spend_key":...,"condition_root":...}}. Only an object with the
// single member "Key" whose value is a 32-byte key in hex is SpendAuthKey; a missing
// field (a daemon from before TIP-0006, or a renamed field) or anything else is not.
func parseSpendAuth(raw json.RawMessage) SpendAuth {
	var variants map[string]json.RawMessage
	if err := json.Unmarshal(raw, &variants); err != nil || len(variants) != 1 {
		return SpendAuthUnknown
	}
	for variant, body := range variants {
		switch variant {
		case "Key":
			var key string
			if err := json.Unmarshal(body, &key); err != nil || len(key) != 2*publicKeyLen {
				return SpendAuthUnknown
			}
			if _, err := hex.DecodeString(key); err != nil {
				return SpendAuthUnknown
			}
			return SpendAuthKey
		case "Script":
			return SpendAuthScript
		case "KeyAndScript":
			return SpendAuthKeyAndScript
		}
	}
	return SpendAuthUnknown
}

// Output is one stealth output the wallet has received.
type Output struct {
	// ID identifies the output within its resource; it never changes.
	ID string
	// Value is in the resource's smallest unit.
	Value  uint64
	Status string
	// OnChain is the wallet's is_on_chain flag.
	OnChain bool
	// DestinationTag is the tag carried in the output's memo, nil if none.
	DestinationTag []byte
	// Auth is how the output may be spent (see SpendAuth).
	Auth SpendAuth
	// Frozen is the wallet's is_frozen flag: the resource's issuer has frozen the
	// output, and nobody can spend it until it is unfrozen.
	Frozen bool
	// Resource is the resource the daemon listed the output in
	// (address.resource_address).
	Resource string
}

// CreditProblem says why o must not be counted as a payment to the merchant, or ""
// if it may be. resource is the resource payments are accepted in; "" skips that
// check. An output is counted only if the merchant alone can spend it (SpendAuthKey),
// it is not frozen, and it is in resource. Anything else is money the merchant may
// never be able to move: a payer who pays with a condition tree that names their own
// key can take the output back after the store has shipped. The resource is compared
// as a resource, not as text (SameResource): the gateway's setting may spell it in
// another form the daemon accepts.
func (o Output) CreditProblem(resource string) string {
	switch {
	case o.Auth != SpendAuthKey:
		return fmt.Sprintf("its spend authorization is %s, not Key: the merchant's key alone does not control it, and whoever its conditions name may take it back", o.Auth)
	case o.Frozen:
		return "it is frozen: nobody can spend it until the resource's issuer unfreezes it"
	case resource != "" && !SameResource(o.Resource, resource):
		return fmt.Sprintf("it is in resource %q, not the resource invoices are paid in (%s)", o.Resource, resource)
	}
	return ""
}

// ListOutputs returns the stealth outputs of resourceAddress the wallet knows for
// the account, spent ones included, for which keep returns true (every one when
// keep is nil).
//
// The daemon has no paging or "changed since" query: every call lists every output
// the account has ever received, and anyone who knows the account's address (every
// Ootle invoice carries it) can add outputs to that list for the price of a fee. So
// the answer is decoded as a stream, one output at a time, and an output keep
// refuses is dropped as soon as it is read: what the gateway holds in memory grows
// with the outputs it keeps, not with the size of the list. No byte limit applies to
// this answer, unlike the others (maxResponseBytes); the client's timeout bounds
// how long the daemon may take to send it.
func (c *Client) ListOutputs(ctx context.Context, resourceAddress, accountComponentAddress string, keep func(Output) bool) ([]Output, error) {
	token, err := c.token(ctx)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"resource_address": resourceAddress}
	if accountComponentAddress != "" {
		params["account_address"] = accountComponentAddress
	}
	const method = "stealth_utxos.list"
	resp, err := c.post(ctx, method, params, token)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	outputs, err := decodeOutputList(json.NewDecoder(resp.Body), resp.StatusCode, resourceAddress, keep)
	if err != nil {
		return nil, fmt.Errorf("ootle: %s: %w", method, err)
	}
	return outputs, nil
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("wallet daemon error %d: %s", e.Code, e.Message)
}

// listedOutput is one entry of stealth_utxos.list's "utxos" (UtxoInfo in tari-ootle
// clients/wallet_daemon_client/src/types.rs), only the fields the gateway uses.
type listedOutput struct {
	Address struct {
		ResourceAddress string `json:"resource_address"`
		ID              string `json:"id"`
	} `json:"address"`
	Value     json.RawMessage `json:"value"`
	Status    string          `json:"status"`
	Memo      json.RawMessage `json:"memo"`
	Auth      json.RawMessage `json:"auth"`
	IsFrozen  bool            `json:"is_frozen"`
	IsOnChain bool            `json:"is_on_chain"`
}

// decodeOutputList reads a stealth_utxos.list JSON-RPC response from dec: the
// envelope's members in any order, an "error" member as an *rpcError, and the
// result's "utxos" array one entry at a time, keeping the outputs keep accepts.
// resource is the resource that was asked for: an output listed in it shares that
// string rather than holding a copy.
func decodeOutputList(dec *json.Decoder, httpStatus int, resource string, keep func(Output) bool) ([]Output, error) {
	notJSONRPC := func(err error) error {
		return fmt.Errorf("HTTP %d, response is not JSON-RPC: %w", httpStatus, err)
	}
	if err := expectDelim(dec, '{'); err != nil {
		return nil, notJSONRPC(err)
	}
	var (
		outputs   []Output
		sawResult bool
		rpcErr    *rpcError
	)
	for dec.More() {
		key, err := objectKey(dec)
		if err != nil {
			return nil, notJSONRPC(err)
		}
		switch key {
		case "error":
			if err := dec.Decode(&rpcErr); err != nil {
				return nil, notJSONRPC(err)
			}
		case "result":
			if outputs, err = decodeListResult(dec, resource, keep); err != nil {
				return nil, err
			}
			sawResult = true
		default:
			if err := skipValue(dec); err != nil {
				return nil, notJSONRPC(err)
			}
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return nil, notJSONRPC(err)
	}
	switch {
	case rpcErr != nil:
		return nil, rpcErr
	case !sawResult:
		return nil, fmt.Errorf("HTTP %d, response has no result", httpStatus)
	}
	return outputs, nil
}

// decodeListResult reads stealth_utxos.list's result object from dec.
func decodeListResult(dec *json.Decoder, resource string, keep func(Output) bool) ([]Output, error) {
	if err := expectDelim(dec, '{'); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	var outputs []Output
	sawUtxos := false
	for dec.More() {
		key, err := objectKey(dec)
		if err != nil {
			return nil, fmt.Errorf("decode result: %w", err)
		}
		if key != "utxos" {
			if err := skipValue(dec); err != nil {
				return nil, fmt.Errorf("decode result: %w", err)
			}
			continue
		}
		sawUtxos = true
		if err := expectDelim(dec, '['); err != nil {
			return nil, fmt.Errorf("decode result: utxos: %w", err)
		}
		for dec.More() {
			var u listedOutput
			if err := dec.Decode(&u); err != nil {
				return nil, fmt.Errorf("decode result: utxos: %w", err)
			}
			o, err := u.output(resource)
			if err != nil {
				return nil, err
			}
			if keep == nil || keep(o) {
				outputs = append(outputs, o)
			}
		}
		if err := expectDelim(dec, ']'); err != nil {
			return nil, fmt.Errorf("decode result: utxos: %w", err)
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	if !sawUtxos {
		return nil, errors.New("decode result: no utxos")
	}
	return outputs, nil
}

// output converts u into an Output.
func (u *listedOutput) output(resource string) (Output, error) {
	if u.Address.ID == "" {
		return Output{}, errors.New("returned an output without an id")
	}
	value, err := parseAmount(u.Value)
	if err != nil {
		return Output{}, fmt.Errorf("output %s: %w", u.Address.ID, err)
	}
	listedIn := u.Address.ResourceAddress
	if listedIn == resource {
		listedIn = resource
	}
	return Output{
		ID:             u.Address.ID,
		Value:          value,
		Status:         u.Status,
		OnChain:        u.IsOnChain,
		DestinationTag: MemoDestinationTag(u.Memo),
		Auth:           parseSpendAuth(u.Auth),
		Frozen:         u.IsFrozen,
		Resource:       listedIn,
	}, nil
}

// expectDelim reads the next token from dec and fails unless it is want.
func expectDelim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := tok.(json.Delim); !ok || d != want {
		return fmt.Errorf("expected %q, got %v", want, tok)
	}
	return nil
}

// objectKey reads the next member name of the object dec is in.
func objectKey(dec *json.Decoder) (string, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", err
	}
	key, ok := tok.(string)
	if !ok {
		return "", fmt.Errorf("expected a member name, got %v", tok)
	}
	return key, nil
}

// skipValue reads past the next value in dec, however deeply nested, without
// keeping it.
func skipValue(dec *json.Decoder) error {
	depth := 0
	for {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}

// parseAmount reads an amount the wallet daemon sends as a decimal string (and
// tolerates a bare JSON number).
func parseAmount(raw json.RawMessage) (uint64, error) {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("unreadable amount %s", string(raw))
	}
	return v, nil
}

// MemoDestinationTag extracts the destination tag from an output memo as the
// wallet daemon serialises it: a one-key JSON object naming the memo kind, with
// the memo body as hex (Memo in tari-ootle crates/wallet/crypto/src/memo.rs).
// Two kinds carry a tag:
//
//	DestinationTagAndBytes: tag length (1) ++ tag ++ message
//	SenderAddress:          account key (32) ++ view key (32) ++ tag length (1) ++ tag
//
// Anything else, or a malformed body, yields nil.
func MemoDestinationTag(memo json.RawMessage) []byte {
	var kinds map[string]string
	if err := json.Unmarshal(memo, &kinds); err != nil || len(kinds) != 1 {
		return nil
	}
	for kind, bodyHex := range kinds {
		body, err := hex.DecodeString(bodyHex)
		if err != nil {
			return nil
		}
		switch kind {
		case "DestinationTagAndBytes":
			return lengthPrefixed(body)
		case "SenderAddress":
			if len(body) < 2*publicKeyLen {
				return nil
			}
			return lengthPrefixed(body[2*publicKeyLen:])
		}
	}
	return nil
}

func lengthPrefixed(b []byte) []byte {
	if len(b) < 1 {
		return nil
	}
	n := int(b[0])
	if n == 0 || n > MaxDestinationTagLen || len(b) < 1+n {
		return nil
	}
	return append([]byte(nil), b[1:1+n]...)
}
