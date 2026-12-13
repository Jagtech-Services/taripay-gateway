# Contributing to TariPay Gateway

TariPay Gateway is a self-hosted payment gateway for Tari. A merchant runs one gateway
next to their own Tari wallet. The gateway creates an invoice for each order, watches the
wallet for the payment, records it in PostgreSQL, and tells the merchant's store about it
with signed webhooks.

This file explains how to set up a development environment, which checks a change has to
pass, how commits and pull requests should look, how to change the database schema, and
which project rules every change has to respect.

- `README.md` describes the HTTP API, every setting, the invoice lifecycle and the
  webhooks.
- [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) is the guide operators follow to run the
  gateway in production, with the example files in `docker/`.
- `AGENTS.md` holds the project's conventions in the form given to AI coding agents.
- `SECURITY.md` explains how to report a security problem. Please do not open a public
  issue for one.

If you plan a larger change, it is worth opening an issue first to check that it fits the
project's scope (see [Project rules](#project-rules)).

## What you need

| Tool | Version | Used for |
|---|---|---|
| Go | 1.27.5 or newer | Building and testing. `go.mod` declares `go 1.27.5`, and CI installs the version named in that file. With the default `GOTOOLCHAIN=auto`, an older `go` command downloads 1.27.5 by itself. |
| PostgreSQL | CI uses 17 | About half of the tests run against a real database. Other versions are not tested. |
| golangci-lint | v2.16.0 | Linting. CI pins this version. It must be built with Go 1.27 or newer. |
| Docker | optional | The easiest way to get a throwaway PostgreSQL. It also lets you try the container image build. |

You do not need a Tari wallet to build the gateway or to run its tests. The tests replace
the wallets and the store's webhook endpoint with fakes.

## Get the code and build it

```sh
git clone https://github.com/Jagtech-Services/taripay-gateway.git
cd taripay-gateway
go build ./...
```

The code is laid out as `cmd/<binary>/main.go` plus `internal/<package>/`:

| Path | What it holds |
|---|---|
| `cmd/gateway` | The gateway itself: flags, startup, the invoice HTTP API and `GET /health`. |
| `cmd/healthcheck` | A small helper the container image uses for its health check. |
| `internal/config` | Reads every setting from flags, environment variables, a TOML file and defaults. |
| `internal/db` | The PostgreSQL connection, the migration runner and the SQL migrations. |
| `internal/invoice` | Invoices and the ledger of payments recorded against them. |
| `internal/eventwatcher` | Watches the wallets for payments and moves invoices through their lifecycle. |
| `internal/webhook` | The webhook queue, signing and delivery. |
| `internal/admin` | The admin UI (Go templates and HTMX). |
| `internal/httpauth` | The bearer-token check used by the invoice API. |
| `internal/walletconn` | How the gateway connects to the layer-1 wallet: TLS, credentials, and the list of gRPC methods it needs. `walletconntest` is a stand-in wallet for tests. |
| `internal/safeurl` | Checks the webhook and Ootle wallet daemon URLs, and describes them for logs without any part that could hold a credential. |
| `internal/logline` | Keeps every log entry on one line. |

Ootle (layer 2) addresses and the client for the Ootle wallet daemon come from
go-tari-grpc-lib's `ootle` and `ootle/walletd` packages.

## Running the tests

About half of the tests, at the time of writing, talk to a real PostgreSQL database. They
find it through the environment variable `TARIPAY_TEST_POSTGRES_DSN`, which holds a
PostgreSQL connection string.

> **The tests wipe the database they are given.** Most of the database-backed tests
> start by dropping the gateway's tables and creating them again, so a test run deletes
> everything the gateway had stored in that database. Give the tests a database of their
> own. Never point `TARIPAY_TEST_POSTGRES_DSN` at a database that holds real invoices.

### Start a throwaway database

Any empty PostgreSQL database will do, as long as the user in the connection string may
create and drop tables in it. With Docker, this starts one with the same image, user,
password and database name that CI uses, reachable from your own machine only:

```sh
docker run --rm -d --name taripay-test-postgres \
  -e POSTGRES_USER=taripay \
  -e POSTGRES_PASSWORD=taripay \
  -e POSTGRES_DB=taripay_test \
  -p 127.0.0.1:5432:5432 \
  postgres:17
```

Give the database a few seconds to start before you run the tests. If port 5432 is
already in use on your machine, change the first `5432` to a free port and use the same
port in the connection string below. When you are finished,
`docker stop taripay-test-postgres` stops the database and deletes it.

### Run the tests

```sh
export TARIPAY_TEST_POSTGRES_DSN=postgres://taripay:taripay@127.0.0.1:5432/taripay_test
go test -p 1 -count=1 -race -v ./...
```

This is the test command CI runs. Each flag is there for a reason:

- `-p 1` tests one package at a time. By default Go tests several packages at once, and
  every database-backed package resets the same database, so two packages running
  together would delete each other's tables. **Do not leave this flag out.**
- `-count=1` makes Go run the tests again instead of reusing a cached result.
- `-race` turns on Go's race detector.
- `-v` lists every test, including any that were skipped.

`AGENTS.md` lists a shorter form, `go test -p 1 ./...` with the database variable set.
It runs the same tests. The full command above also turns on the race detector and
skips the test cache, as CI does, so use it before you open a pull request.

For the same reason as `-p 1`, do not call `t.Parallel()` in a test that uses the
database.

### If `TARIPAY_TEST_POSTGRES_DSN` is not set

The tests that need a database do not fail. They skip themselves with this message:

```
SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against
```

`go test` still reports success, but only the tests that need no database have run: all
of `cmd/healthcheck`, `internal/config`, `internal/httpauth`, `internal/logline`,
`internal/safeurl` and `internal/walletconn`, and some of the tests in the other
packages. The database-backed tests in `cmd/gateway`, `internal/admin`,
`internal/db`, `internal/eventwatcher`, `internal/invoice` and `internal/webhook` have
not. A passing run without the variable therefore says very little. Without `-v` the
skipped tests are not shown at all.

### Tests are part of every change

New behaviour needs tests, and a bug fix needs a test that fails without the fix. "There
were no tests for this before" is not a reason to leave them out. Follow the pattern the
existing tests use: a real database, and fakes for the wallets and for the store's webhook
endpoint. A new test that reads or writes the gateway's tables should use its package's
existing setup helper, so that it skips when the variable is unset and starts from a
clean schema. A few tests need only a connection, for example to check what `GET /health`
reports about the database, and open one themselves without touching the tables.

## Running the gateway on your machine

```sh
export TARIPAY_POSTGRES_DSN=postgres://USER:PASSWORD@HOST:5432/DATABASE
export TARIPAY_NETWORK=esmeralda   # the Tari test network your wallet is on
go run ./cmd/gateway
```

- The database connection string is the one setting the gateway never starts without.
  Without it the gateway exits with an error.
- The network must be set as well when the wallet is on a Tari test network, as it
  should be on your machine (see the end of this section). `TARIPAY_NETWORK` defaults to
  `mainnet`. The gateway checks the wallet's network once, at startup: if the wallet
  answers then and is on another network than the configured one, the gateway refuses
  to start. A wallet that cannot be reached at that moment only gets a warning. The
  gateway also checks the address of every new layer-1 invoice, so a wallet on the
  wrong network that was down at startup is caught then: no invoice is created, and
  `POST /invoice` answers `502`. The gateway keeps running.
- Use a different database from the one the tests use, because the tests wipe theirs.
- On startup the gateway applies any database migrations that have not been applied yet.
- It listens on `127.0.0.1:8090`, so only your own machine can reach it, and expects a
  `minotari_console_wallet` gRPC service at `127.0.0.1:18143` unless told otherwise.
- Without a reachable wallet the gateway still starts, with a warning. `GET /health` then
  answers `503`, and creating a layer-1 invoice fails with `502`.
- A wallet that refuses the gateway's credentials, or does not allow one of the gRPC
  methods the gateway uses, stops it at startup. A wallet left at its default settings
  asks for no credentials and allows every method, so there is nothing to set for it.
  README.md's "Securing the wallet connection" explains how to lock a wallet down.
- `POST /invoice` answers `503` until `TARIPAY_API_AUTH_TOKEN` is set, and the admin UI is
  not served until `TARIPAY_ADMIN_AUTH_TOKEN` is set.

`README.md` lists every setting, with its flag, environment variable, config file key and
default, and `go run ./cmd/gateway -h` lists the command-line flags.

If you test with real payments, use a wallet on a Tari test network, never one that holds
real funds.

## Checks that must pass

A change is complete only when all of these pass. They are the checks CI runs on every
pull request (`.github/workflows/ci.yml`).

| Check | Command | It passes when |
|---|---|---|
| Build | `go build ./...` | It exits without an error. |
| Vet | `go vet ./...` | It reports nothing. |
| Format | `gofmt -l .` | It prints nothing. `gofmt -w .` fixes the files it lists. |
| Lint | `golangci-lint run ./...` | It reports nothing. |
| Tests | `go test -p 1 -count=1 -race -v ./...` | Every test passes, with `TARIPAY_TEST_POSTGRES_DSN` set so that none of the database tests are skipped. |

Notes:

- CI runs golangci-lint **v2.16.0** with the configuration in `.golangci.yml`, built from
  source with the Go version in `go.mod`. Install it the same way: run
  `go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0` from the
  repository's root, so that `go` uses the version `go.mod` names. Run elsewhere with an
  older `go`, the command builds a copy that refuses to run against this module. A different version may report
  different findings; CI's result is the one that counts.
- CI also checks the workflow files in `.github/workflows/` with
  [actionlint](https://github.com/rhysd/actionlint), in a job of its own. If you change
  one, run the same check with
  `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12`.
- If you add, remove or upgrade a dependency, run `go mod tidy` and commit `go.mod` and
  `go.sum` together.
- A second workflow, `.github/workflows/docker-build.yml`, runs the five checks in the
  table again (not actionlint), checks that the Go version in the Dockerfile's
  `FROM golang` line matches `go.mod`, and then builds the container image, on every
  pull request. If you change the Dockerfile, or add files the build needs, you can try
  the build yourself with `docker build -f docker/gateway/Dockerfile .`
- Update `README.md` when you change the API, a setting, a default or a webhook. Update
  `docs/DEPLOYMENT.md` and the examples in `docker/` too when the change affects how the
  gateway is set up, run or upgraded. Operators read both.

## Commits and pull requests

### Commit messages

Commits must follow [Conventional Commits](https://www.conventionalcommits.org/):

```
type(scope): short summary of the change

A few plain sentences: what was wrong or missing, and what the change does about it.
```

The scope is optional. When you use one, name the package or area the change touches,
for example `gateway`, `admin`, `webhook`, `eventwatcher`, `invoice`, `config` or `ootle`.

The type matters, because it decides the next version number under
[Semantic Versioning](https://semver.org/). The examples are real commits from this
repository.

| Commit | Example | Next version before 1.0.0 | Next version from 1.0.0 |
|---|---|---|---|
| `fix:` | `fix(eventwatcher): count each wallet transaction once via a ledger` | Patch: `0.y.Z` | Patch: `x.y.Z` |
| `feat:` | `feat(gateway): let the store cancel an unpaid invoice` | Minor: `0.Y.0` | Minor: `x.Y.0` |
| `!` after the type or scope, or a `BREAKING CHANGE:` footer | `feat(gateway)!: require an API token to create invoices and reject conflicting retries` | Minor: `0.Y.0` | Major: `X.0.0` |
| `docs:`, `test:`, `refactor:`, `build:`, `ci:`, `chore:` | `ci: add GitHub Actions CI workflow` | No release on their own | No release on their own |

Choose the type by what the change means to someone who runs the gateway, not by the size
of the diff.

A change is **breaking** when an existing installation, or the store's plugin, has to
change for things to keep working. Typical cases are a setting that becomes required or
is renamed, a change to an API request or response, and a change to the webhook body or
its signature. Mark it with `!` and add a `BREAKING CHANGE:` footer that tells operators
what they have to do, as the example in the table does.

[release-please](https://github.com/googleapis/release-please) reads the commit types on
`main` and proposes each release; see [docs/RELEASING.md](docs/RELEASING.md). The first
release will be `0.1.0`. Before `1.0.0`, a breaking change bumps the minor version, not
the major one (`bump-minor-pre-major` in `release-please-config.json`). Because pull
requests are rebase-merged, release-please sees every commit of a pull request, not
just its title: each commit needs a Conventional Commit message, and a commit that does
not follow the format is left out of the version and the changelog.

### Branches and history

- **Never commit or push directly to `main`.** Every change arrives through a pull
  request from a branch.
- **Rebase, never merge.** A pull request branch must not contain merge commits. To bring
  your branch up to date, rebase it on `main` and force-push it:

  ```sh
  git fetch origin
  git rebase origin/main
  git push --force-with-lease
  ```

### Pull requests

Use the same `type(scope): summary` format for the pull request title. In the
description, say:

- what the change does and why;
- how you tested it, including whether the database tests ran or were skipped;
- every new or changed setting and default, and where each default value comes from;
- whether it contains a database migration;
- whether it is a breaking change, and what an operator has to do;
- whether an AI tool wrote any of its commits, which parts, and which model (see
  [AI-assisted contributions](#ai-assisted-contributions)).

## Adding a database migration

The schema is changed only through SQL files in `internal/db/migrations/`. The gateway
has its own small migration runner in `internal/db/db.go`. It does not use a migration
framework, so there is no extra tool to install.

### How migrations are applied

Every `.sql` file in that directory is compiled into the gateway binary
(`//go:embed migrations/*.sql`). Each time the gateway starts, it:

1. creates a `schema_migrations` table if there is none;
2. sorts the `*.up.sql` files by name;
3. runs each one that is not yet recorded in `schema_migrations`, inside its own
   transaction, and records it there under its file name without the `.up.sql` ending.

If a migration fails, its transaction is rolled back and the gateway refuses to start.
So a migration either applies completely or not at all, and operators get schema changes
simply by starting a newer gateway.

### Steps

1. Take the next unused four-digit number and a short lower-case description, and create
   a pair of files:

   ```
   internal/db/migrations/NNNN_description.up.sql
   internal/db/migrations/NNNN_description.down.sql
   ```

   An existing pair is `0007_invoice_chain.up.sql` and `0007_invoice_chain.down.sql`.
   Keep the leading zeros, because the files are applied in name order.
2. Write the change in the `.up.sql` file. Start with a comment that says what the
   migration does and why, and what happens to rows that already exist.
3. Write the exact reverse in the `.down.sql` file. The gateway never runs it, but the
   test suite does: `internal/db/migrations_test.go` applies every migration, reverts
   every migration, and applies them all again. That test fails if your `.down.sql` is
   missing or if its SQL fails, but it does not prove that the reverse is complete. For
   the usual kind of migration, one that adds a column, an index or a constraint to an
   existing table, a `.down.sql` that leaves part of the change behind still passes,
   because reverting the earlier migrations drops the whole table afterwards.

   So check the reverse by hand. One way: take a scratch database that has every
   migration before yours applied (running a gateway built without your migration
   against it once does that), and save the output of `pg_dump --schema-only` for it.
   Apply your `.up.sql` and then your `.down.sql` with `psql`, save the output of
   `pg_dump --schema-only` again, and compare the two. They should be identical, apart
   from the `\restrict` and `\unrestrict` lines, which recent versions of `pg_dump` fill
   with a random key.
4. Do not register the files anywhere. They are picked up by name.
5. If the migration creates a new table, add that table to the reset statement in the
   test helpers. Each helper starts with
   `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`
   and then applies every migration again. A table that is missing from that list
   survives the reset, and the migration that creates it then fails because the table
   already exists. Search the `_test.go` files for `DROP TABLE IF EXISTS schema_migrations`
   to find every copy.
6. Run the full test suite against a database, as described above.

### Rules

- **Never edit or rename a migration that is already on `main`.** A database that has
  applied it will not run it again, so your edit would reach new installations only.
  Add a new migration instead.
- **Remember the data that is already there.** Migrations run against databases that
  hold a merchant's real invoices. A new `NOT NULL` column needs a `DEFAULT`, as in
  `0003_amount_received.up.sql`. A migration that changes rows that already exist needs
  a test that fills a database with such rows first, as the tests for `0009` and `0011`
  in `internal/db/migrations_test.go` do.
- **Each file runs inside one transaction.** Statements that PostgreSQL refuses to run
  inside a transaction, such as `CREATE INDEX CONCURRENTLY`, cannot be used.

## Project rules

Most of these rules come from `AGENTS.md`. The others are decisions recorded in the code,
and each one says where. A pull request that breaks a rule will be asked to change,
however good the code is.

### One merchant per gateway

Every deployment is single-tenant: one gateway, one wallet and one database, for one
merchant. Someone else may run a merchant's gateway for them, but each merchant still
gets a gateway, a wallet and a database of their own. Do not add anything that puts
several merchants' funds, wallets or records into one process or one database. For
example, do not add tenant or merchant identifiers to the schema or the API.

### Wallet calls go through the Jagtech libraries

The gateway talks to the layer-1 wallet (`minotari_console_wallet`) only through the
`walletGRPC` package of [go-tari-lib](https://github.com/Jagtech-Services/go-tari-lib).
The generated gRPC types it uses come from
[go-tari-grpc-lib](https://github.com/Jagtech-Services/go-tari-grpc-lib).

Do not write your own gRPC calls to the wallet in this repository, and do not copy
either library's code into it. If the call you need is not wrapped by `walletGRPC` yet,
stop and raise it in an issue here, so that it can be added to the library first. Changes
to the libraries are made in their own repositories.

Use the one `walletGRPC.Client` the gateway builds with `walletGRPC.New` and the dial
options from `internal/walletconn` (see `newWalletClient` in
`cmd/gateway/wallet_access.go`), which carry the wallet's credentials and TLS settings.
Give every one-shot call a deadline: `walletRPCTimeout` in `cmd/gateway/main.go`, except
for a call made to answer `GET /health`, which uses the shorter `healthCheckTimeout`
(also in `main.go`) so that the answer reaches the container's health check within its
5-second limit. Never use the library's deprecated package-level functions, such as
`InitWalletGRPC`: they connect without TLS or credentials and cannot be given a deadline.
golangci-lint reports a call to them (staticcheck's SA1019); `go build` and `go vet` do
not.

Operators allow the gateway only the wallet methods listed in
`walletconn.RequiredMethods`, none of which can spend. A call to another method needs
that list, the startup check in `cmd/gateway/wallet_access.go` and the lists in
`README.md` and `docs/DEPLOYMENT.md` changed with it, and it must never be a method that
spends.

The Ootle wallet daemon (`tari_ootle_walletd`) speaks JSON-RPC, not gRPC. The gateway
talks to it only through go-tari-grpc-lib's `ootle/walletd` package: the one
`walletd.Client` that `newOotleClient` in `cmd/gateway/ootle.go` builds with
`walletd.New`. Do not write JSON-RPC calls to the daemon in this repository. If the
method you need is missing from the library, stop and raise it there first. The gateway
uses read methods only. A method that submits a transaction would need its unknown
outcomes handled (`ootle.ErrAmbiguousSubmit`) and an operator's decision first.

### Settings come from configuration

Nothing that differs between deployments may be hard-coded. Addresses, the database
connection string, thresholds, lifetimes and secrets are all settings. `internal/config`
resolves each one in this order: command-line flag, environment variable, TOML config
file, default. When you add a setting:

- give it a `TARIPAY_...` environment variable and a key in the TOML file;
- add a command-line flag only if the value is not a secret. A flag's value is visible to
  other users of the machine in the process list, which is why the database connection
  string, the wallet gRPC password, the webhook signing secret, the API token and the
  Ootle API key have no flag;
- if it has a default, declare the default as a named constant;
- make the gateway refuse to start, with a clear message, when the value is invalid,
  instead of silently falling back to the default. The message must not repeat a secret,
  or a URL that could hold one (see `internal/safeurl`);
- add it to `Summary` and `knownEnvVars` in `internal/config/report.go`, so that the
  startup log shows it (a secret only as `set` or `unset`) and its environment variable
  is not reported as unknown;
- add tests for it in `internal/config`, and document it in the settings table in
  `README.md`, in "Every setting" in `docs/DEPLOYMENT.md` and in
  `docker/gateway.env.example`.

**Every default you add must carry a comment that says where the value comes from**: an
upstream default (name the file it was taken from), a decision by the project owner, or,
when nobody has decided yet, a plain statement that the value is not confirmed. The code
marks those with `PLACEHOLDER, UNCONFIRMED` or `PROVISIONAL`, so that they are easy to
find. `internal/config/config.go` has examples of the first two kinds, and
`DefaultNetwork` in `internal/config/network.go` and the tunables at the top of
`cmd/gateway/main.go` of the third.

The confirmation depth, the invoice lifetime and the handling of underpayments and
overpayments are the project owner's decisions. Do not change those values, or choose a
new default of that kind, without saying so plainly in the code comment and in the pull
request description.

### Out of scope for version 1

Please do not send pull requests for these. Open an issue if you want to discuss one.

- **Refunds.** The gateway only watches for incoming payments. It never asks a wallet to
  send funds.
- **Multi-currency support.**
- **Hosted multi-tenant admin tooling**, meaning tools for running many merchants from
  one installation.

### Other conventions

- **Admin UI:** plain Go templates and HTMX, with no JavaScript framework. HTMX is served
  from the copy in `internal/admin/static/`, not from a CDN. Use plain HTML forms, ask
  for confirmation before a destructive action (the webhook retry button shows how), and
  report the result in a `.flash-message` banner.
- **Layout:** keep to `cmd/<binary>/main.go` and `internal/<package>/`. Do not add a new
  top-level layout.
- **No cgo:** `docker/gateway/Dockerfile` builds the container image with
  `CGO_ENABLED=0`, so a dependency that needs cgo would break the build.
- **Invoice addresses:** a layer-1 invoice hands out the wallet's one-sided address with
  the invoice's payment ID embedded in it. The project owner decided this (see
  `invoiceAddress` in `cmd/gateway/main.go`); do not switch it to the wallet's
  interactive address.

## AI-assisted contributions

> **Draft.** The project owner has not confirmed this section yet. `AGENTS.md` asks AI
> agents to flag substantial contributions so that they can be disclosed in the way this
> file describes. The rules below are the proposed way to do that, and they may change.

You may use AI coding tools to contribute. Much of the code already in this repository
was written by AI coding agents working under the project owner's direction and review.
The recent commits record this with a `Co-Authored-By` trailer; older commits do not
carry one.

These rules apply to every commit that an AI tool wrote, in whole or in part. Help that
amounts to autocomplete, formatting or a mechanical rename does not count.

1. **The commit carries a `Co-Authored-By` trailer that names the model**, at the end of
   the commit message, as this repository's recent commits do. For example:

   ```
   Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>
   ```

2. **The pull request description says so.** If any commit in the pull request carries
   such a trailer, the description names the model and says roughly which parts of the
   change it wrote.
3. **A human reviews the change and takes responsibility for it before it is merged.**
   Whoever opens the pull request must have read and understood every line and must have
   run the checks in this file, and answers for the change as if they had typed it.
   "The AI wrote it" is not an answer to a review comment.

The same checks, tests and project rules apply whoever, or whatever, wrote the code. If
you direct an AI agent to work in this repository, have it read `AGENTS.md` first.

## License

TariPay Gateway is released under the MIT License. See `LICENSE`.
