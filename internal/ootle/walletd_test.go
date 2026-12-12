package ootle

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func memoJSON(kind string, body []byte) json.RawMessage {
	b, _ := json.Marshal(map[string]string{kind: hex.EncodeToString(body)})
	return b
}

func TestMemoDestinationTag(t *testing.T) {
	tag := []byte("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	keys := make([]byte, 64)

	tagAndBytes := append([]byte{byte(len(tag))}, tag...)
	tagAndBytes = append(tagAndBytes, []byte("thanks!")...)
	sender := append(append([]byte{}, keys...), byte(len(tag)))
	sender = append(sender, tag...)

	for name, tc := range map[string]struct {
		memo json.RawMessage
		want string
	}{
		"tag and message":           {memoJSON("DestinationTagAndBytes", tagAndBytes), string(tag)},
		"sender address with tag":   {memoJSON("SenderAddress", sender), string(tag)},
		"sender address, no tag":    {memoJSON("SenderAddress", append(append([]byte{}, keys...), 0)), ""},
		"plain message":             {json.RawMessage(`{"Message":"hello"}`), ""},
		"bytes":                     {memoJSON("Bytes", tag), ""},
		"null":                      {json.RawMessage(`null`), ""},
		"absent":                    {nil, ""},
		"truncated tag":             {memoJSON("DestinationTagAndBytes", []byte{10, 'a', 'b'}), ""},
		"zero-length tag":           {memoJSON("DestinationTagAndBytes", []byte{0, 'a'}), ""},
		"empty body":                {memoJSON("DestinationTagAndBytes", nil), ""},
		"sender address too short":  {memoJSON("SenderAddress", keys[:40]), ""},
		"not hex":                   {json.RawMessage(`{"DestinationTagAndBytes":"zz"}`), ""},
		"two kinds":                 {json.RawMessage(`{"Message":"a","Bytes":"00"}`), ""},
		"tag longer than permitted": {memoJSON("DestinationTagAndBytes", append([]byte{65}, make([]byte, 65)...)), ""},
	} {
		if got := string(MemoDestinationTag(tc.memo)); got != tc.want {
			t.Errorf("%s: tag = %q, want %q", name, got, tc.want)
		}
	}
}

// fakeWalletd answers JSON-RPC calls from a table and records what it was asked.
type fakeWalletd struct {
	t        *testing.T
	results  map[string]string
	requests []recordedCall
}

type recordedCall struct {
	Method string
	Params map[string]any
	Auth   string
}

func (f *fakeWalletd) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Method string         `json:"method"`
		Params map[string]any `json:"params"`
	}
	if err := json.Unmarshal(body, &req); err != nil || r.URL.Path != "/json_rpc" {
		f.t.Errorf("bad request to fake walletd: path %s body %s", r.URL.Path, body)
	}
	f.requests = append(f.requests, recordedCall{req.Method, req.Params, r.Header.Get("Authorization")})
	result, ok := f.results[req.Method]
	if !ok {
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`)
		return
	}
	_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":`+result+`}`)
}

func TestClient_ListOutputs(t *testing.T) {
	tag := "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"
	memo := memoJSON("DestinationTagAndBytes", append([]byte{byte(len(tag))}, tag...))
	fake := &fakeWalletd{t: t, results: map[string]string{
		"auth.request": `{"token":"short-lived"}`,
		"stealth_utxos.list": `{"utxos":[
			{"address":{"resource_address":"resource_01","id":"aa01"},"value":"1500000","status":"Unspent","memo":` + string(memo) + `,"is_on_chain":true,"is_frozen":false},
			{"address":{"resource_address":"resource_01","id":"aa02"},"value":"7","status":"Spent","memo":null,"is_on_chain":false}
		]}`,
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	outputs, err := NewClient(srv.URL+"/", "").ListOutputs(context.Background(), NativeTariResourceAddress, "component_ab")
	if err != nil {
		t.Fatalf("ListOutputs() error = %v", err)
	}
	if len(outputs) != 2 {
		t.Fatalf("len(outputs) = %d, want 2", len(outputs))
	}
	if o := outputs[0]; o.ID != "aa01" || o.Value != 1500000 || o.Status != OutputStatusUnspent || !o.OnChain || string(o.DestinationTag) != tag {
		t.Errorf("outputs[0] = %+v", o)
	}
	if o := outputs[1]; o.ID != "aa02" || o.Value != 7 || o.Status != OutputStatusSpent || o.OnChain || o.DestinationTag != nil {
		t.Errorf("outputs[1] = %+v", o)
	}

	// Without an API key the client asks for a token limited to reading, and uses it.
	if len(fake.requests) != 2 || fake.requests[0].Method != "auth.request" || fake.requests[1].Method != "stealth_utxos.list" {
		t.Fatalf("requests = %+v", fake.requests)
	}
	perms, _ := json.Marshal(fake.requests[0].Params["permissions"])
	if string(perms) != `[{"StealthUtxos":["Read",null]},{"Accounts":["Read",null]}]` {
		t.Errorf("requested permissions = %s, want read-only", perms)
	}
	if fake.requests[1].Auth != "Bearer short-lived" {
		t.Errorf("list call Authorization = %q", fake.requests[1].Auth)
	}
	if p := fake.requests[1].Params; p["resource_address"] != NativeTariResourceAddress || p["account_address"] != "component_ab" {
		t.Errorf("list params = %v", p)
	}
}

func TestClient_APIKeyIsSentDirectly(t *testing.T) {
	fake := &fakeWalletd{t: t, results: map[string]string{
		"accounts.get":         `{"account":{"component_address":"component_ab"},"address":"otl_esm_1xyz"}`,
		"accounts.get_default": `{"account":{"component_address":"component_cd"},"address":"otl_esm_1def"}`,
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	c := NewClient(srv.URL, "the-api-key")

	acct, err := c.GetAccount(context.Background(), "merchant")
	if err != nil || acct.ComponentAddress != "component_ab" || acct.Address != "otl_esm_1xyz" {
		t.Fatalf("GetAccount(merchant) = %+v, %v", acct, err)
	}
	def, err := c.GetAccount(context.Background(), "")
	if err != nil || def.ComponentAddress != "component_cd" {
		t.Fatalf("GetAccount(default) = %+v, %v", def, err)
	}
	if len(fake.requests) != 2 {
		t.Fatalf("requests = %+v, want no auth.request", fake.requests)
	}
	for _, r := range fake.requests {
		if r.Auth != "Bearer the-api-key" {
			t.Errorf("%s Authorization = %q", r.Method, r.Auth)
		}
	}
	if fake.requests[0].Params["name_or_address"] != "merchant" {
		t.Errorf("accounts.get params = %v", fake.requests[0].Params)
	}
}

func TestClient_Errors(t *testing.T) {
	ctx := context.Background()

	fake := &fakeWalletd{t: t, results: map[string]string{"auth.request": `{"token":"t"}`}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	if _, err := NewClient(srv.URL, "").ListOutputs(ctx, NativeTariResourceAddress, ""); err == nil || !strings.Contains(err.Error(), "method not found") {
		t.Errorf("JSON-RPC error: got %v", err)
	}

	for name, result := range map[string]string{
		"missing id":       `{"utxos":[{"address":{},"value":"1","status":"Unspent"}]}`,
		"unreadable value": `{"utxos":[{"address":{"id":"aa"},"value":"lots","status":"Unspent"}]}`,
		"negative value":   `{"utxos":[{"address":{"id":"aa"},"value":"-5","status":"Unspent"}]}`,
	} {
		f := &fakeWalletd{t: t, results: map[string]string{"stealth_utxos.list": result}}
		s := httptest.NewServer(f)
		if _, err := NewClient(s.URL, "k").ListOutputs(ctx, NativeTariResourceAddress, ""); err == nil {
			t.Errorf("%s: ListOutputs() succeeded, want an error", name)
		}
		s.Close()
	}

	notJSON := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "<html>bad gateway</html>")
	}))
	defer notJSON.Close()
	if _, err := NewClient(notJSON.URL, "k").GetAccount(ctx, ""); err == nil || !strings.Contains(err.Error(), "502") {
		t.Errorf("non-JSON response: got %v", err)
	}

	empty := &fakeWalletd{t: t, results: map[string]string{"auth.request": `{"token":""}`}}
	es := httptest.NewServer(empty)
	defer es.Close()
	if _, err := NewClient(es.URL, "").GetAccount(ctx, ""); err == nil {
		t.Error("empty token was accepted")
	}
}

// A wallet daemon response is read up to maxResponseBytes, and one byte more is
// refused with errResponseTooLarge, through the client's own call path. The
// response is valid JSON-RPC either way, so reading it whole, or truncating it into
// a decoding error, would both fail here.
func TestClient_ResponseSizeLimit(t *testing.T) {
	const prefix = `{"jsonrpc":"2.0","id":1,"result":{"account":{"component_address":"component_ab"},"address":"otl_x"},"pad":"`
	const suffix = `"}`
	serve := func(size int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, prefix)
			chunk := strings.Repeat("x", 1<<20)
			for left := size - len(prefix) - len(suffix); left > 0; left -= len(chunk) {
				if _, err := io.WriteString(w, chunk[:min(left, len(chunk))]); err != nil {
					return // the client stopped reading
				}
			}
			_, _ = io.WriteString(w, suffix)
		}))
	}
	ctx := context.Background()

	atLimit := serve(maxResponseBytes)
	defer atLimit.Close()
	if acct, err := NewClient(atLimit.URL, "k").GetAccount(ctx, ""); err != nil || acct.ComponentAddress != "component_ab" {
		t.Errorf("response of exactly %d bytes: GetAccount() = %+v, %v; want it read", maxResponseBytes, acct, err)
	}

	over := serve(maxResponseBytes + 1)
	defer over.Close()
	if _, err := NewClient(over.URL, "k").GetAccount(ctx, ""); !errors.Is(err, errResponseTooLarge) {
		t.Errorf("response of %d bytes: GetAccount() error = %v, want errResponseTooLarge", maxResponseBytes+1, err)
	}
}

func TestReadLimited(t *testing.T) {
	if got, err := readLimited(strings.NewReader("12345"), 5); err != nil || string(got) != "12345" {
		t.Errorf("readLimited at the limit = %q, %v; want the whole body", got, err)
	}
	if _, err := readLimited(strings.NewReader("123456"), 5); !errors.Is(err, errResponseTooLarge) {
		t.Errorf("readLimited over the limit error = %v, want errResponseTooLarge", err)
	}
}
