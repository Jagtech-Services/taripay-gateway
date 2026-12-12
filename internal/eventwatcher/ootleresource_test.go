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

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// The wallet daemon accepts a resource address without its "resource_" prefix or
// in upper-case hex, and always lists an output's resource as "resource_" with
// lower-case hex. An output in the configured resource pays the invoice however
// the setting spells it (config.Load also rewrites the setting into the daemon's
// form). Compared as text, every payment was recorded as not counted, and every
// Ootle invoice expired unpaid.
func TestOotlePoll_ResourceSpelledAnotherWayStillPays(t *testing.T) {
	key := strings.Repeat("ab", 32)
	listed := "resource_" + key
	for _, configured := range []string{listed, key, strings.ToUpper(key), "resource_" + strings.ToUpper(key)} {
		t.Run(configured[:12], func(t *testing.T) {
			store, w, wantWebhooks := ootleStores(t)
			logs := captureLog(t)
			inv := ootleInvoice(t, store, "order-resource-"+configured[:12], 1_000_000)
			tag := append([]byte{byte(len(inv.PaymentID))}, inv.PaymentID...)
			utxo := fmt.Sprintf(`{"address":{"resource_address":%q,"id":"c0ffee"},"value":"1000000","status":"Unspent","memo":{"DestinationTagAndBytes":%q},"auth":{"Key":%q},"is_frozen":false,"is_on_chain":true}`,
				listed, hex.EncodeToString(tag), strings.Repeat("cd", 32))
			var (
				mu    sync.Mutex
				asked string
			)
			daemon := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				var req struct {
					Method string         `json:"method"`
					Params map[string]any `json:"params"`
				}
				_ = json.Unmarshal(body, &req)
				if req.Method != "stealth_utxos.list" {
					_, _ = fmt.Fprintf(rw, `{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"unexpected %s"}}`, req.Method)
					return
				}
				mu.Lock()
				asked, _ = req.Params["resource_address"].(string)
				mu.Unlock()
				_, _ = fmt.Fprintf(rw, `{"jsonrpc":"2.0","id":1,"result":{"utxos":[%s]}}`, utxo)
			}))
			defer daemon.Close()
			client := ootle.NewClient(daemon.URL, "test-key")
			p := w.NewOotlePoller(func(ctx context.Context, keep func(ootle.Output) bool) ([]ootle.Output, error) {
				return client.ListOutputs(ctx, configured, "component_ab", keep)
			}).WithResource(configured)

			mustPoll(t, p, 1)
			mu.Lock()
			if asked != configured {
				t.Errorf("the daemon was asked for %q, want %q", asked, configured)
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
