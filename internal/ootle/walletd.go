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

// maxResponseBytes bounds how much of a wallet daemon response is read.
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
		http:    &http.Client{Timeout: 60 * time.Second},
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

func (c *Client) call(ctx context.Context, method string, params any, token string, out any) error {
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: 1, Method: method, Params: params})
	if err != nil {
		return fmt.Errorf("ootle: %s: encode request: %w", method, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/json_rpc", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("ootle: %s: build request: %w", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("ootle: %s: %w", method, err)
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
		return fmt.Errorf("ootle: %s: wallet daemon error %d: %s", method, decoded.Error.Code, decoded.Error.Message)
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
}

// ListOutputs returns every stealth output of resourceAddress the wallet knows for
// the account, spent ones included.
func (c *Client) ListOutputs(ctx context.Context, resourceAddress, accountComponentAddress string) ([]Output, error) {
	token, err := c.token(ctx)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"resource_address": resourceAddress}
	if accountComponentAddress != "" {
		params["account_address"] = accountComponentAddress
	}
	var result struct {
		Utxos []struct {
			Address struct {
				ID string `json:"id"`
			} `json:"address"`
			Value     json.RawMessage `json:"value"`
			Status    string          `json:"status"`
			Memo      json.RawMessage `json:"memo"`
			IsOnChain bool            `json:"is_on_chain"`
		} `json:"utxos"`
	}
	if err := c.call(ctx, "stealth_utxos.list", params, token, &result); err != nil {
		return nil, err
	}
	outputs := make([]Output, 0, len(result.Utxos))
	for _, u := range result.Utxos {
		if u.Address.ID == "" {
			return nil, errors.New("ootle: stealth_utxos.list returned an output without an id")
		}
		value, err := parseAmount(u.Value)
		if err != nil {
			return nil, fmt.Errorf("ootle: output %s: %w", u.Address.ID, err)
		}
		outputs = append(outputs, Output{
			ID:             u.Address.ID,
			Value:          value,
			Status:         u.Status,
			OnChain:        u.IsOnChain,
			DestinationTag: MemoDestinationTag(u.Memo),
		})
	}
	return outputs, nil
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
