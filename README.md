# taripay-gateway

Self-hosted Tari (XTM) payment gateway. Self-hosted-per-merchant, BTCPay-Server-style
architecture: this service wraps a merchant-operated `minotari_console_wallet`
(daemon-mode gRPC), issues per-order invoices, and fires signed webhooks to cart
plugins (WooCommerce first) on confirmed payment. No third-party custody.

See `AGENTS.md` for architecture/contribution conventions.

The admin UI (`/admin`, `/admin/invoices`, `/admin/webhooks/*/retry`) requires the
`TARIPAY_ADMIN_AUTH_TOKEN` env var to be set; if unset, those routes are not registered
at all. To sign in from a browser, open `/admin` and enter the token as the **password**
(any username) in the browser's sign-in prompt. Scripts can send it as
`Authorization: Bearer <token>` instead. The browser sends the token with every request,
so only reach the admin UI over TLS or a trusted network.

## Configuration

Every setting is resolved in `CLI flag > env var > TOML config file > default` order
(run `gateway -h` for the full list of flags). Two settings are the exception:
**Postgres DSN** (`TARIPAY_POSTGRES_DSN` / `postgres_dsn` in the config file) and the
**webhook HMAC signing secret** (`TARIPAY_WEBHOOK_HMAC_SECRET` /
`webhook_hmac_secret`) have no corresponding CLI flag — they are env-var/config-file
only. This is deliberate: a CLI flag's value is visible to any other local user via
`/proc/<pid>/cmdline` or `ps`, and typically ends up in shell history too, which is a
real exposure for two genuinely secret values. Every other setting (wallet gRPC
address, HTTP listen address, webhook callback URL, admin auth token, etc.) remains
flag-settable as usual — this fix covers only the two values called out above.

## Invoice API

| Endpoint | Auth | Purpose |
|---|---|---|
| `POST /invoice` | `Authorization: Bearer <API token>` | Create an invoice: `{"order_ref": "...", "amount_utari": 1000000}`. Add `"chain": "ootle"` for an Ootle invoice (see below); the default is `"l1"`. |
| `POST /invoice/{id}/cancel` | `Authorization: Bearer <API token>` | Cancel an invoice no payment has been seen for. `409` if it has a payment or is otherwise closed; safe to retry. |
| `GET /invoice/{id}` | none (the id is an unguessable UUID) | Read an invoice's status and amounts. |
| `GET /health` | none | Wallet and database reachability. |

The API token is `TARIPAY_API_AUTH_TOKEN` (or `api_auth_token` in the config file); like
the other secrets it has no CLI flag. **If it is not set, both `POST` endpoints are disabled and
answer `503`** — invoice creation is never left open.

`POST /invoice` is safe to retry. While an order has an open invoice:

- the same `order_ref` and `amount_utari` returns that invoice with `200` (a new
  invoice is `201`);
- the same `order_ref` with a different amount, or on a different chain, is `409 Conflict`.

Once an order's invoice is closed (confirmed, expired, cancelled), the same `order_ref`
creates a new invoice.

## Ootle (layer 2) invoices

The gateway can also take payments on the Tari Ootle network, from the merchant's own
`tari_ootle_walletd`. It is off unless `TARIPAY_OOTLE_WALLETD_URL` is set. The gateway
only ever reads from the Ootle wallet (the account's address and the outputs it has
received); it never asks it to sign or send.

An Ootle invoice's `address` is the merchant account's Ootle address with the invoice's
payment ID as its **destination tag**, the Ootle counterpart of a layer-1 integrated
address. A wallet paying that address with a stealth transfer carries the tag in the
transfer's encrypted memo, and the gateway matches received outputs to invoices by it.
No on-chain contract and no per-invoice transaction is involved, and the code is plain
Go (no cgo, no Tari SDK).

| Setting (env / config file) | Default | Meaning |
|---|---|---|
| `TARIPAY_OOTLE_WALLETD_URL` / `ootle_walletd_url` (flag `-ootle-walletd-url`) | none: Ootle off | The wallet daemon's JSON-RPC address, e.g. `http://127.0.0.1:5100`. |
| `TARIPAY_OOTLE_WALLETD_API_KEY` / `ootle_walletd_api_key` | none | A wallet daemon API key, sent as a bearer token. Without one the gateway requests short-lived read-only tokens, which only works when the daemon runs with authentication `none`. |
| `TARIPAY_OOTLE_ACCOUNT` / `ootle_account` | the wallet's default account | Name of the account that receives payments. |
| `TARIPAY_OOTLE_RESOURCE_ADDRESS` / `ootle_resource_address` | native Tari | The one resource Ootle invoices are paid in. `amount_utari` is in that resource's smallest unit (microtari for native Tari). |
| `TARIPAY_OOTLE_POLL_SECONDS` / `ootle_poll_seconds` | `15` | How often received outputs are checked. |

Ootle invoices follow the same lifecycle and send the same webhooks as layer-1 ones
(webhooks carry `"chain"`), with these differences and limits:

- Ootle finalises a transaction when it commits, so an output the wallet reports on
  chain is `confirmed` at once; there is no confirmation depth.
- Only stealth transfers that carry the tag are matched. A payment sent to the
  merchant's address without the tag (or by a wallet that drops it) arrives in the
  wallet but is not attributed to any invoice.
- A payment only counts towards an invoice on its own chain.
- The wallet daemon does not report when an output arrived, so a payment that lands
  while the gateway is down is dated from when the gateway next sees it, and can be
  reported as late if the invoice expired in between.
- Every poll lists all of the account's outputs in the resource; there is no
  incremental query.

## Invoice lifecycle and webhook events

An invoice is `pending` until the wallet sees a payment, then `seen`, then `confirmed`
once confirmed payments cover the invoiced amount. Confirmed payments that do not
cover it leave the invoice `underpaid` until a top-up arrives. Status is derived from
the invoice's recorded transactions, so it does not move backwards (the one exception:
if the only payment seen is rejected by the wallet, the invoice returns to `pending`
and can be paid again).

- A layer-1 payment counts as **confirmed** once it has
  `TARIPAY_CONFIRMATION_DEPTH` / `-confirmation-depth` / `confirmation_depth`
  confirmations (default 10, minimum 1), the block holding the payment being the
  first. The gateway counts this itself from the payment's mined height and the
  wallet's chain height, so the wallet's own confirmation setting does not shorten
  it. Until then the payment is `seen`. Waiting payments are re-checked every 30
  seconds.
- **On time** means the payment was first *seen* at or before the invoice's
  `expires_at`. It does not have to be confirmed by then.
- An invoice not paid in full is closed as `expired` once `expires_at` passes. If an
  on-time payment is still waiting to confirm, it stays open for a further grace
  period (`TARIPAY_PAYMENT_SETTLE_GRACE_MINUTES` / `payment_settle_grace_minutes`,
  default 60, `0` to disable).
- Money that arrives on a closed invoice never changes its status. It is still added
  to `amount_received_utari` and reported, so the merchant can decide what to do.

Every webhook carries the invoice's `status` after the event, `amount_utari`,
`amount_received_utari` (confirmed funds only), where a transaction caused it `tx_id`,
plus `delivery_id` and `created_at` (when the event happened).

### Delivery

Webhooks are `POST`ed as JSON to the configured callback URL, signed with
`X-TariPay-Signature: sha256=<hex HMAC-SHA256 of the raw body>`. Verify the signature
before trusting anything in the body.

- **At least once.** Any non-2xx response or connection failure is retried with
  exponential backoff (30 seconds, doubling, capped at one hour) for up to 24 hours.
  After that the delivery stays failed and can be retried from the admin UI. These
  retry values are provisional.
- **De-duplicate on `delivery_id`.** It is the same for every retry of one webhook and
  is covered by the signature. A receiver should ignore a `delivery_id` it has already
  processed.
- **In order per invoice.** A later webhook for an invoice is not sent while an earlier
  one for the same invoice is still being retried.
- Webhooks are queued in the same database transaction as the invoice change they
  report, so one is never lost between the two; sending happens in the background.

| `event` | Meaning |
|---|---|
| `payment.seen` | First payment seen, not yet confirmed. |
| `payment.underpaid` | Confirmed funds received, less than invoiced. Sent again for each further partial payment. |
| `payment.confirmed` | Invoice paid in full. |
| `payment.rejected` | The only payment seen was rejected; the invoice is `pending` again. |
| `payment.overpaid` | A further confirmed payment on an already-confirmed invoice. |
| `payment.late` | A confirmed payment on an expired (or cancelled) invoice. |
| `invoice.expired` | Invoice closed unpaid or part-paid. |
| `invoice.cancelled` | Invoice cancelled by the store before any payment was seen. |
