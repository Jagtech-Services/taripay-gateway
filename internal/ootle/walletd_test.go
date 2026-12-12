package ootle

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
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

	outputs, err := NewClient(srv.URL+"/", "").ListOutputs(context.Background(), NativeTariResourceAddress, "component_ab", nil)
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

// The spend authorization, frozen flag and resource are decoded from the shapes
// tari_ootle_walletd's stealth_utxos.list sends (serde's externally tagged
// SpendAuthorization), and only a key-path output that is not frozen and is in the
// requested resource is creditable. A Script or KeyAndScript output can be spent
// back by whoever its conditions name, so it must never pay an invoice.
func TestClient_ListOutputs_SpendAuthorization(t *testing.T) {
	key := strings.Repeat("ab", 32)
	entry := func(id, auth string, frozen bool) string {
		s := fmt.Sprintf(`{"address":{"resource_address":%q,"id":%q},"value":"1000","status":"Unspent","memo":null,"is_on_chain":true,"is_burnt":false,"is_frozen":%t,"sender_address":null`, NativeTariResourceAddress, id, frozen)
		if auth != "" {
			s += `,"auth":` + auth
		}
		return s + "}"
	}
	list := strings.Join([]string{
		entry("key", `{"Key":"`+key+`"}`, false),
		entry("script", `{"Script":"`+key+`"}`, false),
		entry("key-and-script", `{"KeyAndScript":{"spend_key":"`+key+`","condition_root":"`+key+`"}}`, false),
		entry("missing", "", false),
		entry("null", "null", false),
		entry("unknown-variant", `{"Multisig":"`+key+`"}`, false),
		entry("two-variants", `{"Key":"`+key+`","Script":"`+key+`"}`, false),
		entry("short-key", `{"Key":"abcd"}`, false),
		entry("not-hex-key", `{"Key":"`+strings.Repeat("zz", 32)+`"}`, false),
		entry("key-as-bytes", `{"Key":[1,2,3]}`, false),
		entry("frozen", `{"Key":"`+key+`"}`, true),
		`{"address":{"resource_address":"resource_other","id":"other-resource"},"value":"1000","status":"Unspent","memo":null,"is_on_chain":true,"is_frozen":false,"auth":{"Key":"` + key + `"}}`,
	}, ",")
	fake := &fakeWalletd{t: t, results: map[string]string{"stealth_utxos.list": `{"utxos":[` + list + `]}`}}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	outputs, err := NewClient(srv.URL, "k").ListOutputs(context.Background(), NativeTariResourceAddress, "", nil)
	if err != nil {
		t.Fatalf("ListOutputs() error = %v", err)
	}
	want := map[string]struct {
		auth       SpendAuth
		frozen     bool
		creditable bool
	}{
		"key":             {SpendAuthKey, false, true},
		"script":          {SpendAuthScript, false, false},
		"key-and-script":  {SpendAuthKeyAndScript, false, false},
		"missing":         {SpendAuthUnknown, false, false},
		"null":            {SpendAuthUnknown, false, false},
		"unknown-variant": {SpendAuthUnknown, false, false},
		"two-variants":    {SpendAuthUnknown, false, false},
		"short-key":       {SpendAuthUnknown, false, false},
		"not-hex-key":     {SpendAuthUnknown, false, false},
		"key-as-bytes":    {SpendAuthUnknown, false, false},
		"frozen":          {SpendAuthKey, true, false},
		"other-resource":  {SpendAuthKey, false, false},
	}
	if len(outputs) != len(want) {
		t.Fatalf("got %d outputs, want %d", len(outputs), len(want))
	}
	for _, o := range outputs {
		w, ok := want[o.ID]
		if !ok {
			t.Errorf("unexpected output %q", o.ID)
			continue
		}
		if o.Auth != w.auth || o.Frozen != w.frozen {
			t.Errorf("%s: Auth = %v, Frozen = %t; want %v, %t", o.ID, o.Auth, o.Frozen, w.auth, w.frozen)
		}
		problem := o.CreditProblem(NativeTariResourceAddress)
		if (problem == "") != w.creditable {
			t.Errorf("%s: CreditProblem() = %q, want creditable %t", o.ID, problem, w.creditable)
		}
	}
	// Without a resource to check against, only the resource check is skipped.
	for _, o := range outputs {
		if o.ID == "other-resource" && o.CreditProblem("") != "" {
			t.Errorf("other-resource: CreditProblem(\"\") = %q, want none", o.CreditProblem(""))
		}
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
	if _, err := NewClient(srv.URL, "").ListOutputs(ctx, NativeTariResourceAddress, "", nil); err == nil || !strings.Contains(err.Error(), "method not found") {
		t.Errorf("JSON-RPC error: got %v", err)
	}

	for name, result := range map[string]string{
		"missing id":       `{"utxos":[{"address":{},"value":"1","status":"Unspent"}]}`,
		"unreadable value": `{"utxos":[{"address":{"id":"aa"},"value":"lots","status":"Unspent"}]}`,
		"negative value":   `{"utxos":[{"address":{"id":"aa"},"value":"-5","status":"Unspent"}]}`,
	} {
		f := &fakeWalletd{t: t, results: map[string]string{"stealth_utxos.list": result}}
		s := httptest.NewServer(f)
		if _, err := NewClient(s.URL, "k").ListOutputs(ctx, NativeTariResourceAddress, "", nil); err == nil {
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

// Anyone who knows the merchant's Ootle address can add outputs to the account's
// list (dust payments), and every poll lists all of them, spent ones included. A
// list larger than the 64 MiB the gateway reads of other answers must still be
// read, and what the gateway holds while reading it must grow with the outputs it
// keeps, not with the list: an attacker could otherwise stop Ootle payments for
// good, or push the gateway's memory up by hundreds of MiB on every poll.
func TestClient_ListOutputs_StreamsAListLargerThanAnyCap(t *testing.T) {
	tag := "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"
	tagged := string(memoJSON("DestinationTagAndBytes", append([]byte{byte(len(tag))}, tag...)))
	// A dust output with a long memo that carries no tag: about 1 KiB each.
	dustMemo := string(memoJSON("Bytes", make([]byte, 400)))
	entry := func(id, memo string) string {
		return `{"address":{"resource_address":"` + NativeTariResourceAddress + `","id":"` + id + `"},"value":"1","status":"Unspent","memo":` + memo + `,"sender_address":null,"auth":{"Key":"` + strings.Repeat("ab", 32) + `"},"is_burnt":false,"is_frozen":false,"is_on_chain":true}`
	}
	total := maxResponseBytes + 8<<20
	var written int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		written = 0
		write := func(s string) bool {
			n, err := io.WriteString(w, s)
			written += n
			return err == nil
		}
		write(`{"jsonrpc":"2.0","id":1,"result":{"utxos":[`)
		write(entry("tagged-first", tagged))
		for i := 0; written < total; i++ {
			if !write("," + entry(fmt.Sprintf("dust-%08d", i), dustMemo)) {
				return
			}
		}
		write("," + entry("tagged-last", tagged) + `]}}`)
	}))
	defer srv.Close()

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var peak uint64
	seen := 0
	keep := func(o Output) bool {
		seen++
		if seen%20000 == 0 {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapInuse)
		}
		return o.DestinationTag != nil
	}
	outputs, err := NewClient(srv.URL, "k").ListOutputs(context.Background(), NativeTariResourceAddress, "", keep)
	if err != nil {
		t.Fatalf("ListOutputs() of a %d-byte list error = %v, want it read", written, err)
	}
	if written <= maxResponseBytes {
		t.Fatalf("the list was only %d bytes; the test needs more than %d", written, maxResponseBytes)
	}
	if len(outputs) != 2 || outputs[0].ID != "tagged-first" || outputs[1].ID != "tagged-last" || string(outputs[1].DestinationTag) != tag {
		t.Fatalf("kept %d output(s) (%+v), want the two tagged ones", len(outputs), outputs)
	}
	if seen < 60000 {
		t.Errorf("keep saw %d outputs, want every one listed", seen)
	}
	// PLACEHOLDER bound for this test only: far below the list's size.
	const heapGrowthLimit = 32 << 20
	if peak > before.HeapInuse+heapGrowthLimit {
		t.Errorf("heap in use reached %d MiB while reading a %d MiB list (from %d MiB), want it to stay within %d MiB of the start", peak>>20, written>>20, before.HeapInuse>>20, heapGrowthLimit>>20)
	}
}

func TestClient_ListOutputs_ResponseErrors(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		status int
		body   string
		want   string
	}{
		"daemon error":         {200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"Unauthorized"}}`, "wallet daemon error -32001: Unauthorized"},
		"error after result":   {200, `{"jsonrpc":"2.0","result":{"utxos":[]},"error":{"code":5,"message":"late"}}`, "wallet daemon error 5: late"},
		"not JSON":             {502, `<html>bad gateway</html>`, "HTTP 502, response is not JSON-RPC"},
		"no result":            {200, `{"jsonrpc":"2.0","id":1}`, "response has no result"},
		"null result":          {200, `{"jsonrpc":"2.0","id":1,"result":null}`, "decode result"},
		"no utxos":             {200, `{"jsonrpc":"2.0","id":1,"result":{}}`, "no utxos"},
		"truncated":            {200, `{"jsonrpc":"2.0","id":1,"result":{"utxos":[{"address":{"id":"a"},"value":"1"`, "utxos"},
		"output without an id": {200, `{"result":{"utxos":[{"address":{},"value":"1","status":"Unspent"}]}}`, "without an id"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		}))
		_, err := NewClient(srv.URL, "k").ListOutputs(ctx, NativeTariResourceAddress, "", nil)
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.HasPrefix(err.Error(), "ootle: stealth_utxos.list: ") {
			t.Errorf("%s: ListOutputs() error = %v, want one containing %q", name, err, tc.want)
		}
	}

	// Members the gateway does not use, nested or not, are skipped.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","extra":{"a":[1,{"b":null}],"c":"d"},"id":1,"result":{"page":[[]],"utxos":[{"address":{"id":"a","resource_address":"r"},"value":"5","status":"Unspent","memo":null,"unused":{"x":[1,2]},"is_on_chain":true}],"total":1},"error":null}`)
	}))
	defer srv.Close()
	outputs, err := NewClient(srv.URL, "k").ListOutputs(ctx, "r", "", nil)
	if err != nil || len(outputs) != 1 || outputs[0].ID != "a" || outputs[0].Value != 5 || outputs[0].Resource != "r" {
		t.Errorf("ListOutputs() = %+v, %v; want the one output", outputs, err)
	}
}

// The wallet daemon URL may carry credentials (a password, or a token in a reverse
// proxy's path), and the client's errors reach the log on every failed poll and GET
// /health, so they never repeat it: net/http puts the request URL in front of its
// errors (`Post "http://.../s3cret-path/json_rpc": dial tcp ...`), and net/url's
// parse errors quote the text after a password's unencoded special character.
func TestClient_ErrorsDoNotRevealTheURL(t *testing.T) {
	ctx := context.Background()
	for _, baseURL := range []string{
		"http://gw:s3cret-pw@127.0.0.1:1/s3cret-path", // nothing listening
		"http://gw:s3cret-pw/x@127.0.0.1:1",           // does not parse: invalid port ":s3cret-pw"
		"http://127.0.0.1:1/%zzs3cret-path",           // does not parse: invalid URL escape
	} {
		c := NewClient(baseURL, "")
		_, err := c.ListOutputs(ctx, NativeTariResourceAddress, "", nil)
		if err == nil {
			t.Fatalf("ListOutputs() against %q error = nil, want an error", baseURL)
		}
		_, err2 := c.GetAccount(ctx, "")
		for _, e := range []error{err, err2} {
			if e == nil {
				t.Errorf("a call against %q succeeded", baseURL)
				continue
			}
			if strings.Contains(e.Error(), "s3cret") || strings.Contains(e.Error(), "gw:") {
				t.Errorf("error = %q, must not repeat the wallet daemon URL", e)
			}
		}
	}
}

// A daemon with authentication "none" hands a token to anyone who asks without
// credentials, with any permission they ask for: AnonymousAuthAccepted tells the
// gateway so it can warn, whether or not it has an API key itself. The probe asks
// for nothing beyond the two read permissions the gateway uses.
func TestClient_AnonymousAuthAccepted(t *testing.T) {
	ctx := context.Background()

	open := &fakeWalletd{t: t, results: map[string]string{"auth.request": `{"token":"anyone"}`}}
	srv := httptest.NewServer(open)
	accepted, err := NewClient(srv.URL, "a-real-key").AnonymousAuthAccepted(ctx)
	srv.Close()
	if err != nil || !accepted {
		t.Errorf("AnonymousAuthAccepted() against a none-mode daemon = %v, %v; want true, nil", accepted, err)
	}
	if len(open.requests) != 1 || open.requests[0].Auth != "" || open.requests[0].Params["credentials"] != "None" {
		t.Fatalf("probe requests = %+v, want one auth.request without credentials", open.requests)
	}
	perms, _ := json.Marshal(open.requests[0].Params["permissions"])
	if string(perms) != `[{"StealthUtxos":["Read",null]},{"Accounts":["Read",null]}]` {
		t.Errorf("probe asked for permissions %s, want only the two read permissions", perms)
	}

	refusing := &fakeWalletd{t: t} // every method answers with a JSON-RPC error
	srv = httptest.NewServer(refusing)
	accepted, err = NewClient(srv.URL, "").AnonymousAuthAccepted(ctx)
	srv.Close()
	if err != nil || accepted {
		t.Errorf("AnonymousAuthAccepted() against a daemon that refuses = %v, %v; want false, nil", accepted, err)
	}

	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "bad gateway")
	}))
	accepted, err = NewClient(srv.URL, "").AnonymousAuthAccepted(ctx)
	srv.Close()
	if err == nil || accepted {
		t.Errorf("AnonymousAuthAccepted() against a non-JSON-RPC answer = %v, %v; want false and an error", accepted, err)
	}
	accepted, err = NewClient(srv.URL, "").AnonymousAuthAccepted(ctx) // closed: nothing listening
	if err == nil || accepted {
		t.Errorf("AnonymousAuthAccepted() with the daemon down = %v, %v; want false and an error", accepted, err)
	}
}

// The client never follows a redirect: it would send the request (with its bearer
// token and, for a 307 or 308, its body) on to whatever address the redirect names.
func TestClient_DoesNotFollowRedirects(t *testing.T) {
	landed := 0
	landing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		landed++
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"token":"t","utxos":[]}}`)
	}))
	defer landing.Close()
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, landing.URL+"/json_rpc", code)
		}))
		_, err := NewClient(redirect.URL, "the-api-key").ListOutputs(context.Background(), NativeTariResourceAddress, "", nil)
		redirect.Close()
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("HTTP %d", code)) {
			t.Errorf("HTTP %d: ListOutputs() error = %v, want one naming the redirect status", code, err)
		}
	}
	if landed != 0 {
		t.Errorf("%d request(s) followed a redirect, want none", landed)
	}
}
