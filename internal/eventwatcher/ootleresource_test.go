package eventwatcher

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// goldenUTXO is one output as tari_ootle_walletd v0.57.0 lists it
// (stealth_utxos.list): the shape of the first output of go-tari-grpc-lib's
// ootle/walletd/testdata/golden/responses/stealth_utxos.list.json, with the
// resource, ID, value and memo filled in. No drift check covers this copy: if the
// library's golden answer changes, change it here too.
func goldenUTXO(resource, id, value, paymentID string) string {
	tag := append([]byte{byte(len(paymentID))}, paymentID...)
	return fmt.Sprintf(`{"address":{"resource_address":%q,"id":%q},"value":%q,"status":"Unspent","memo":{"DestinationTagAndBytes":%q},"sender_address":null,"auth":{"Key":"26c6ca8d553ebf5633cad2f5becd608acb99bfade1005254aa59bc4fc372985a"},"is_burnt":false,"is_frozen":false,"is_on_chain":true}`,
		resource, id, value, hex.EncodeToString(tag))
}

// The wallet daemon accepts a resource address without its "resource_" prefix or
// in upper-case hex, and always lists an output's resource as "resource_" with
// lower-case hex. An output in the configured resource pays the invoice however
// the setting spells it (config.Load also rewrites the setting into the daemon's
// form), and the daemon is always asked for the resource in its own form. Compared
// as text, every payment was recorded as not counted, and every Ootle invoice
// expired unpaid.
func TestOotlePoll_ResourceSpelledAnotherWayStillPays(t *testing.T) {
	key := strings.Repeat("ab", 32)
	listed := "resource_" + key
	account, err := ootle.ParseComponentAddress("component_066beff582e1f7eebe63968f552d0f63f7643366c1474c34b60ea6165e34f31c")
	if err != nil {
		t.Fatal(err)
	}
	for _, configured := range []string{listed, key, strings.ToUpper(key), "resource_" + strings.ToUpper(key)} {
		t.Run(configured[:12], func(t *testing.T) {
			store, w, wantWebhooks := ootleStores(t)
			logs := captureLog(t)
			inv := ootleInvoice(t, store, "order-resource-"+configured[:12], 1_000_000)
			utxo := goldenUTXO(listed, txID("utxo-1"), "1000000", inv.PaymentID)
			var (
				mu     sync.Mutex
				params map[string]any
			)
			daemon := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				var req struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
					Params map[string]any  `json:"params"`
				}
				_ = json.Unmarshal(body, &req)
				if req.Method != "stealth_utxos.list" {
					_, _ = fmt.Fprintf(rw, `{"jsonrpc":"2.0","id":%s,"error":{"code":-1,"message":"unexpected %s"}}`, req.ID, req.Method)
					return
				}
				mu.Lock()
				params = req.Params
				mu.Unlock()
				_, _ = fmt.Fprintf(rw, `{"jsonrpc":"2.0","id":%s,"result":{"utxos":[%s]}}`, req.ID, utxo)
			}))
			defer daemon.Close()
			client, err := walletd.New(daemon.URL+"/json_rpc", walletd.WithAPIKey("test-key"))
			if err != nil {
				t.Fatal(err)
			}
			resource, err := ootle.ParseResourceAddress(configured)
			if err != nil {
				t.Fatalf("ParseResourceAddress(%q): %v", configured, err)
			}
			p := w.NewOotlePoller(func(ctx context.Context, keep func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
				return client.ListStealthUTXOs(ctx, walletd.StealthUTXOsListRequest{ResourceAddress: resource, AccountAddress: &account}, keep)
			}).WithResource(configured)

			mustPoll(t, p, 1)
			mu.Lock()
			if params["resource_address"] != listed || params["account_address"] != account.String() || params["filter_by_status"] != nil {
				t.Errorf("the daemon was asked for %v, want resource %s and account %s in every status", params, listed, account)
			}
			mu.Unlock()
			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1_000_000 {
				t.Errorf("configured %q: status %q received %d, want confirmed / 1000000", configured, got.Status, got.AmountReceivedUTari)
			}
			if strings.Contains(logs.String(), "PAYMENT NOT COUNTED") {
				t.Errorf("configured %q: the payment was reported as not counted:\n%s", configured, logs.String())
			}
			wantWebhooks(EventPaymentConfirmed)
		})
	}
}
