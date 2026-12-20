# Deployment

How to deploy the Neverland HyperIndex indexer. Written for both humans and agents operating the
production host.

Runtime is Node **26.15.1** (`.nvmrc`), package manager **pnpm 10**, Envio **3.21.0**, chain
**Monad mainnet (143)**.

---

## Choose a deployment path

- **Existing V2 installation** — follow the [isolated V3 migration](#migrate-from-v2-to-v3).
  Leave the serving checkout, database and Hasura metadata intact.
- **Empty installation** — use the [first-time setup](#first-time).
- **Blue/green V3 installation** — use `bluegreen.sh` in `neverland-hyperindex-ops`.
  It renders `docker-compose.color.yml` for each color. `prod:update` cannot
  recreate `indexer-blue` or `indexer-green`. Meet the
  [ops image prerequisite](#ops-image-prerequisite) first.
- **Standalone V3 installation** — use the [routine update](#routine-v3-update)
  only if the schema, stored data and service configuration remain compatible.
- **Envio hosted service** — an alternative to self-hosting; see
  [Envio hosted service](#envio-hosted-service).

The indexer container uses `node:26.15.1-trixie-slim`. Envio's native addon needs glibc, so
Alpine (musl) images fail at codegen. The container installs `curl` for the healthcheck and the
ops scripts, then runs `pnpm install --frozen-lockfile && pnpm run codegen && pnpm run start`.
**There is no manual patch step and no build step** — see below.

### Ops image prerequisite

`bluegreen.sh` renders each color from `compose.tmpl.yml` in `neverland-hyperindex-ops`. Before
any V2 migration or V3 update through `bluegreen.sh`, the indexer service there must use the
glibc image `node:26.15.1-trixie-slim` and install `curl` with `apt-get`, as
`docker-compose.prod.yml` does. An Alpine image fails at codegen; see
[troubleshooting](#6-troubleshooting).

### Stack and endpoints

`docker-compose.prod.yml` runs four services on the internal `hyperindex` network:

- **PostgreSQL 16** (`neverland-postgres`) stores the indexed data in the `postgres_data` volume.
- **Hasura GraphQL Engine v2.36.0** (`neverland-hasura`) serves the GraphQL API. Requests
  without credentials use the read-only `public` role.
- **Envio indexer** (`neverland-indexer`) processes events and writes the entities.
- **Cloudflare Tunnel** (`neverland-cloudflared`) publishes Hasura. It is opt-in; see
  [public access](#public-access-through-cloudflare-tunnel).

Production publishes no Postgres or Hasura port on the host. The tunnel reaches Hasura at
`http://hasura:8080`, and only the metrics port is bound, to `127.0.0.1`. Use
`pnpm run prod:db` for a `psql` shell and `pnpm run prod:health` to check Hasura from the
indexer container. `pnpm run prod:up:local` starts Postgres, Hasura and the indexer without the
tunnel. The [staging stack](#staging) publishes its services on `127.0.0.1`.

| Service        | Production                                   | Staging                            |
| -------------- | -------------------------------------------- | ---------------------------------- |
| GraphQL API    | `http://hasura:8080/v1/graphql` (internal)   | `http://127.0.0.1:8081/v1/graphql` |
| Hasura console | `/console` through the tunnel (admin secret) | `http://127.0.0.1:8081/console`    |
| Metrics        | `http://127.0.0.1:9090/metrics`              | `http://127.0.0.1:9091/metrics`    |
| PostgreSQL     | `postgres:5432` (internal)                   | `127.0.0.1:5433`                   |

---

## 1. Native head batching

On Monad (chain 143), `config.yaml` sets [`block_throttle: 10`](https://docs.envio.dev/docs/HyperIndex/configuration-file#block-throttle).
At head Envio waits for ten new blocks before fetching. A fixed `end_block` lets the
last partial batch through. Historical requests may span many more blocks. Head
latency depends on block time and the threshold. Neither blocks per second nor
requests per minute have a hard cap.

The V2 time debounce and the earlier V3.9 time debounce and block quantization
patch are retired. Native batching covers their request-reduction purpose without
rounding the reported height or starting a timer. In a local synthetic RPC replay,
stock V3.21 fetched blocks 1–300, held at heights 301, 305 and 309, fetched 301–310,
and then flushed 311–315. With throttling off it issued nine follow-up log queries
instead of two. Both runs wrote all 315 rows. This experiment measures RPC query
behavior only. Use `pnpm run prod:progress` to monitor actual HyperSync requests.

---

## 2. Prefill: with or without

`PREFILL_HISTORIC_EPOCHS` decides whether settled Tides 1–11 are **written verbatim from disk** or
**recomputed from chain events**.

### With prefill — the default, and what production runs

```bash
PREFILL_HISTORIC_EPOCHS=true
PREFILL_DATA_DIR=/app/data
```

Requires these committed artifacts, which reach the container through the `.:/app` bind mount:

```
data/tide-1.json.gz  ...  data/tide-11.json.gz     # per-Tide leaderboard scoring
data/prefill-snapshot.json.gz                     # settlement state at the boundary
```

The files preserve the finalized indexer rows. Published draws remain in
`neverland-tide-draw/tides/N/leaderboard.json`. Earlier changes to scoring and
the draw client's rounding can account for differences between the two.

The last block in the snapshot is **125,039,690** (timestamp 1795534199). Tide 11
closed at 1795532400. Keeper finalizations during the following 30 minutes belong
to that snapshot. Tide 12 opens at **125,039,691** (1795534200). The first indexed
event at or after that time loads the snapshot once, then normal scoring resumes.

For Tide 9 and later, keep `nextTideStartTime` in every Tide file and `lastTide`
in the matching snapshot. The loader and verifier reject a missing cutoff.
The original Tide 1–8 files still work with the existing date overrides.

Compose mounts the repository at `/app` and sets `PREFILL_DATA_DIR=/app/data` to keep
the path independent of the working directory. Keep it nonempty.

### Without prefill — full recompute

```bash
PREFILL_HISTORIC_EPOCHS=false
```

Recomputes every Tide from chain events. Use only when you intend to *replace* historic
leaderboard values, or to regenerate the artifacts.

> ⚠️ A full recomputation can change historic user-facing points for settled Tides.
> Do not do this on production without an explicit decision to restate history.

Before a no-prefill resync, check `src/handlers/lp.ts`: all four LP contracts must stay registered
in `config.yaml` (UniswapV3Pool, NonfungiblePositionManager, BalancerAutoRangePool, the V2 pair).
If any were commented out as dead, uncomment them first or LP history will be wrong.

### Extending prefill

Keep the existing Tide files unchanged. Find the first block with a timestamp at
or after the next Tide's scheduled start. Confirm the previous block is earlier.
Use that previous block as `end_block` in a scratch copy of `config.yaml` and run
codegen there. The first indexed event can arrive many blocks after the start.

For the Tide 11 handoff, run two isolated local indexes with
`PREFILL_HISTORIC_EPOCHS=false` and `end_block: 125039690`. Use the scoring code at
`82f6f2d` for `SCORE_DB` and the lending fix for `LENDING_DB`. Both variables name
local Postgres containers. Run the current exporters from the repository root.
Use a scratch directory until the source rows and the new index have been checked.
Verify only the Tides exported from `SCORE_DB`. A replay without prefill recomputes
Tides 1–8, which can differ from the frozen files copied below.
Select a positive Tide number or an inclusive ascending range with `--tides`.
Omitting the flag in verification mode checks Tides 1–11.

```bash
out="$(mktemp -d)"
cp data/tide-{1..8}.json.gz "$out/"
pnpm run export:tides -- --docker "$SCORE_DB" --tides 9-11 --out "$out"
pnpm run export:snapshot -- --docker "$SCORE_DB" --lending-docker "$LENDING_DB" \
  --boundary-block 125039690 --out "$out"
pnpm run verify:tides -- --docker "$SCORE_DB" --tides 9-11 --out "$out"
```

The exporter requires the same progress block, end block and closed Tide on both
databases. It reads the timestamps of the boundary block and the next block from
`RPC_URL_143`, or the Monad endpoint in `src/helpers/viem.ts`, and refuses any
boundary other than the last block before the next Tide starts. The loader restores
the snapshot at that Tide's first event, which would undo later changes in the gap.
The scoring replay supplies historical points, buckets and lifetime
totals. The lending replay supplies users, reserve lists, balance checkpoints and
their oracle indices. The exporter keeps the original `User.points_id` and the
three cumulative point fields in `UserReservePoints`. When a single replay
reproduces both, omit `--lending-docker`.

Eight positions had closed before scoring began. The old replay still gave them
checkpoints for one or two units of dust. For each missing checkpoint the exporter
requires a matching `UserReserve` with zero scaled and current balances for both
deposits and debt. It retains the historical points and timestamps and writes
zero token and USD balances. It stops on an unconfirmed closure, a negative
checkpoint or a mismatch between open debts and `borrowedReservesCount`.

Compare the finalized `LeaderboardEpoch` and `UserEpochStats` rows against the active
index. Preserve exact integer literals when reading GraphQL responses. A snapshot
taken at head would include ongoing accrual in tables without an epoch column.
Check a fresh prefilled replay with `PREFILL_DATA_DIR="$out"` past the next Tide's
start. Verify the frozen rows and the lending checks below before replacing the
snapshot and adding the new Tide files to `data/` together.

---

## 3. Environment

Copy `.env.production` to `.env` and fill in secrets. Only `environment:` entries in
`docker-compose.prod.yml` reach the container — **there is no `env_file`**, so a variable in
`.env` that is not listed in the compose `environment:` block does nothing.

| variable                      | value                                | note                                        |
| ----------------------------- | ------------------------------------ | ------------------------------------------- |
| `ENVIO_API_TOKEN`             | *(secret)*                           | required; HyperSync access                  |
| `CLOUDFLARE_TUNNEL_TOKEN`     | *(secret)*                           | only for `prod:up:tunnel`                   |
| `POSTGRES_USER`               | `postgres`                           | compose default                             |
| `POSTGRES_PASSWORD`           | *(secret)*                           |                                             |
| `POSTGRES_DB`                 | `envio`                              | compose default; staging appends `_staging` |
| `HASURA_ADMIN_SECRET`         | *(secret)*                           |                                             |
| `RPC_URL_143`                 | `https://rpc-mainnet.monadinfra.com` | compose default; see below                  |
| `PREFILL_HISTORIC_EPOCHS`     | `true`                               | default; see above                          |
| `PREFILL_DATA_DIR`            | `/app/data`                          | absolute, never empty                       |
| `ENVIO_ENABLE_EXTERNAL_CALLS` | `false`                              | handlers are event-only; do not enable      |
| `ENVIO_ENABLE_ETH_CALLS`      | `false`                              | Monad nodes cannot serve archive state      |
| `LOG_LEVEL`                   | `info`                               | `debug` helps diagnose slow syncs           |
| `METRICS_PORT`                | `9090`                               | bound to 127.0.0.1 only                     |
| `DEBUG_LP_POINTS`             | `false`                              | verbose LP point tracing                    |

`.env.example` documents every variable with its default. Deployments on Envio's hosted service
set their variables in the Envio dashboard instead of `.env`; see
[Envio hosted service](#envio-hosted-service).

### Local development

For `pnpm run dev`, copy `.env.example` to `.env`. Envio starts and manages the local Postgres
and Hasura, so the database settings can stay at their defaults.

- `ENVIO_API_TOKEN` grants HyperSync access. Local development can rely on the Envio CLI login
  instead; self-hosted deployments need the token.
- `RPC_URL_143` is read by the compose files. Configure new V3 RPC sources with `chains[].rpc`
  in `config.yaml` instead.
- `ENVIO_TUI=false` disables the terminal UI in noninteractive runs.
- `LOG_LEVEL` and `METRICS_PORT` control logging and the metrics port.
- `DEBUG_LP_POINTS=true` enables verbose LP point tracing.
- `ENVIO_ENABLE_EXTERNAL_CALLS` (the master gate for external reads) and `ENVIO_ENABLE_ETH_CALLS`
  (`eth_call` reads, which also needed the master gate) both default to `false`.
  `shouldUseEthCalls()` in `src/handlers/shared.ts` returns `false`, so handlers stay event-only
  whatever these are set to.

### Keeper backfill floor

The current handlers apply every `LeaderboardKeeper` settlement in full and read neither
variable below. `src/handlers/leaderboardKeeper.ts` explains why the earlier
`ENVIO_LEADERBOARD_LIVE_EPOCH` backfill gate was removed. `scripts/compare-leaderboard-parity.ts`
reads `ENVIO_KEEPER_FINAL_ONLY_FROM_EPOCH`, or `PARITY_PROPOSED_FINAL_ONLY_FLOOR`, as a proposed
floor and checks the coverage condition below.

`ENVIO_KEEPER_FINAL_ONLY_FROM_EPOCH` is disabled when empty. A malformed non-empty value fails
loudly, and the floor must never be backdated merely because a Tide is closed. Enable it only
when every Tide from that floor forward has an archived ceremony manifest proving that every
active-phase raw Keeper user appears both in the manifest users and in the indexed
`UserEpochFinalization` rows after replay. Replays under the removed gate also set
`ENVIO_LEADERBOARD_LIVE_EPOCH` to the current live Tide.

---

## 4. Deploy

### Migrate from V2 to V3

The indexer mounts its checkout at `/app`. Pulling V3 into the serving V2
checkout would start V3 against V2 storage on the next restart. Keep V2 serving.
Do not use `prod:deploy`, `prod:up`, `prod:update`, `prod:restart:indexer`,
`prod:upgrade` or `prod:resync` on that stack for this migration.

1. In `neverland-hyperindex-ops`, confirm the live origin and identify the idle
   color. Verify that each color already has its own checkout in
   `/opt/neverland/apps/indexer-<color>`. The script updates the idle checkout.
   Each color has its own Compose project, Postgres volume and Hasura instance,
   with metadata stored in that color's database. Confirm the
   [ops image prerequisite](#ops-image-prerequisite).
2. Use `bluegreen.sh deploy <v3-ref> --expect <idle-color>` without
   `--auto-flip`. Check the target before confirming. This resets the idle
   color's volume. Replay from the configured start blocks with
   `PREFILL_HISTORIC_EPOCHS=true`.
3. Wait for the candidate to reach head and pass `bluegreen.sh validate`.
   Check the [expected changes and SQL invariants](#treasury-balances) below.
   At a common block, reconcile the lending and points differences and verify
   frozen Tide scores. Check the candidate's GraphQL queries before switching.
4. Switch traffic only after validation passes and all differences are explained.
   Keep the V2 color available for [rollback](#rollback).

### Rollback

Keep the previous color and its database intact until validation is complete.
To roll back, switch traffic to that color. Never cold-rebuild the previous
version from the new prefill files. Its reader lacks the Tide 12 cutoff and
would restore at Tide 11 end + 1, before the settlement gap closes. It also
passes the new numeric arrays as strings where the handlers require BigInts.

### Treasury balances

Include the lending balance fix in the next planned blue/green deployment. Build the
idle color from the configured start blocks with historical prefill enabled. A restart
alone leaves the missing credits in the database. Keep the active color serving until
the candidate catches up and passes the usual `neverland-hyperindex-ops` validation.

`bluegreen.sh validate` compares table row counts with a default tolerance of
five rows for live activity. It cannot detect value changes under the same IDs.
Against V2 at `be68ba2`, use `--expect-change none`. At block 132,060,000 all
shared table counts matched, including the 15 changed `Reserve` rows and 214
corrected `User` counters. The new `PendingReserveCash` table must be empty.

If the serving version predates the treasury balance fix in #19, the following
tables can also change in size. Declare these exceptions only for that upgrade.

```text
--expect-change ATokenBalanceHistoryItem,UserReserve,UserReservePoints,RedeemUnderlying,ReserveTx
```

Fee mints add balance history and can create positions and points baselines.
Withdrawals smaller than accrued interest can add redemption and transaction rows.
Repayments with aTokens and liquidations can remove spurious redemptions from both
tables. Inspect those deltas. Only cash withdrawals should have a redemption.
Self and zero-value aToken transfers no longer register either party, so addresses
whose only aToken activity was such a transfer can be missing from `User`,
`UserReserveList`, `UserLeaderboardState` and `UserDailyActivity`. If validation
reports one of these tables, confirm that its missing rows belong to such addresses
before declaring it.
Only `Pool.Repay` contributes to daily repayment volume and bonuses. Liquidations
still reduce the borrower's debt. For spot checks of a full repayment after the
lending core upgrade, confirm that both the scaled debt and open reserve count
reflect the closure. A genuine one-unit loan must remain open.
`PendingATokenDebit` and `PendingReserveCash` link token logs to the corresponding
Pool actions. Each row should clear in the same transaction.
`PendingGatewayWithdrawal.scaledAmount` stores the shares sent to the gateway.
`UserReservePoints.lastEligibleDepositRaw` is nullable so the current prefill
files still load. Mixed positions store eligible raw units separately from their
full public token and USD balances. Keep the existing frozen files intact.
Prefill counts each user’s open positions from `UserReserve.scaledDebt > 0`.
The Tide 11 snapshot overstates this count for 214 users, so a restart alone
cannot correct it. Check the last query below after a fresh replay.

At a complete block all seven counts below should be zero.

```sql
SELECT count(*) AS negative_positions FROM "UserReserve"
WHERE "scaledATokenBalance" < 0 OR "currentATokenBalance" < 0
   OR "scaledDebt" < 0 OR "currentDebt" < 0;

SELECT count(*) AS inconsistent_deposits FROM "UserReserve"
WHERE ("scaledATokenBalance" = 0) <> ("currentATokenBalance" = 0);

SELECT count(*) AS invalid_fee_balances FROM "UserReserve"
WHERE "scaledTreasuryFees" < 0 OR "scaledTreasuryFees" > "scaledATokenBalance";

SELECT count(*) AS negative_baselines FROM "UserReservePoints"
WHERE "lastDepositTokens" < 0 OR "lastDepositUsd" < 0 OR "lastEligibleDepositRaw" < 0
   OR "lastBorrowTokens" < 0 OR "lastBorrowUsd" < 0;

SELECT count(*) AS unmatched_atoken_debits FROM "PendingATokenDebit";
SELECT count(*) AS unmatched_reserve_cash FROM "PendingReserveCash";

WITH debts AS (
  SELECT "user_id", count(*) AS open_reserves FROM "UserReserve"
  WHERE "scaledDebt" > 0 GROUP BY "user_id"
)
SELECT count(*) AS incorrect_borrow_counts
FROM "User" u FULL JOIN debts d ON u."id" = d."user_id"
WHERE u."borrowedReservesCount" IS DISTINCT FROM coalesce(d.open_reserves, 0);
```

Compare the treasury's scaled balances for `0x909b176220b7e782c0f3ceccab4b19d2c433c6bb`
against each aToken's `scaledBalanceOf` at a matching block. Include any remaining WETH.
Check that `MintedToTreasury` amounts and protocol revenue agree across colors at the
same height, and that the treasury earned no automatic points from Tide 9 onward.

#### Check drawn Tides before switching traffic

Verify the frozen Tides against the candidate database after the first Tide 12
event. A score or rank change can leave row counts unchanged.

```bash
pnpm run verify:tides -- --docker "$CANDIDATE_DB" --tides 1-11
```

Run this from the indexer root with the draw repository and its dependencies in
`../neverland-tide-draw`. Set `CANDIDATE_ENDPOINT` to the idle color's GraphQL URL.
Use the same address exclusions as each draw, setting `BLACKLIST_PATH` to an absolute
path if one was used. The draw exporter writes relative to its working directory,
so run it in a new directory to preserve the original files.

```bash
(
  set -eu
  export INDEXER_ENDPOINT="${CANDIDATE_ENDPOINT:?Set the candidate GraphQL URL}"
  draw="$(cd ../neverland-tide-draw && pwd)"
  work="$(mktemp -d)"
  echo "Draw comparisons in $work"
  cd "$work"
  status=0
  for tide in 9 10 11; do
    "$draw/node_modules/.bin/tsx" "$draw/src/fetch-leaderboard.ts" "$tide"
    file="tides/$tide/leaderboard.json"
    jq -eS 'del(.timestamp)' "$draw/$file" > "draw-$tide.json"
    jq -eS 'del(.timestamp)' "$file" > "candidate-$tide.json"
    diff -u "draw-$tide.json" "candidate-$tide.json" > "tide-$tide.diff" || status=1
  done
  exit "$status"
)
```

Run the same comparison against the active endpoint in a separate directory to
distinguish existing differences from replay changes. On 2026-12-17 the active
endpoint reproduced the saved Tide 9 draw. Two Tide 10 totals differed at ranks
33 and 191. One Tide 11 total differed and ranks 1,672 and 1,673 were reversed.
The draw client rounds large JSON integers, so also compare the exact
`UserEpochStats` integers between colors before attributing any change to the replay.
Review every difference in membership, rank, raw point totals and components.
Keep the current color serving until discrepancies are reconciled. Preserve the
published draw inputs and results.

### First time

Use an empty installation. For an existing V2 stack, follow the
[isolated migration](#migrate-from-v2-to-v3) instead.

```bash
git clone <repo> && cd neverland-hyperindex
cp .env.production .env && $EDITOR .env     # fill secrets
pnpm run prod:up                            # postgres + hasura + indexer
pnpm run prod:up:tunnel                     # add the public Cloudflare tunnel
```

Then [verify the deploy](#5-verify-a-deploy).

### Public access through Cloudflare Tunnel

1. Create a tunnel in the Cloudflare Zero Trust dashboard (Networks → Tunnels).
2. Route the tunnel's public hostname to `http://hasura:8080`.
3. Set `CLOUDFLARE_TUNNEL_TOKEN` in `.env`.
4. Start it with `pnpm run prod:up:tunnel`.

The `cloudflared` service belongs to the `tunnel` Compose profile, so a bare `prod:up` or
`docker compose up -d` never opens a public tunnel. Follow its logs with
`pnpm run prod:logs:cloudflared`.

### Routine V3 update

Use this only for a standalone `docker-compose.prod.yml` stack that can reuse its
V3 data without a replay. For other installations,
[choose a deployment path](#choose-a-deployment-path).

```bash
pnpm run prod:update
```

This runs `git pull` and recreates only the `indexer` service. It applies changes
to the image and environment while preserving named volumes. Follow the startup with
`pnpm run prod:logs:indexer`. Use
`prod:restart:indexer` only when the image and container settings, including
values from `.env`, are unchanged.

`pnpm run prod:upgrade` (`zero-downtime-update.sh`) swaps volumes and stops the
serving stack. It cannot preserve a running V2 color for rollback.

### Full resync (destroys the database)

```bash
pnpm run prod:db:backup     # ALWAYS first
pnpm run prod:resync        # docker compose down -v && up -d
```

`down -v` deletes the Postgres volume. There is no undo. With prefill on, a resync preserves
the scores in the committed Tide files and recomputes subsequent Tides. With prefill off,
it recomputes every Tide.

### Persistent data, backup and restore

The production stack keeps its state in named Docker volumes, which Compose prefixes with the
project name:

- `postgres_data` — database files
- `node_modules` — cached dependencies
- `pnpm_store` — pnpm package cache

`pnpm run prod:db:backup` writes `backup-<timestamp>.sql` with `pg_dump`. To restore a dump:

```bash
cat backup.sql | docker exec -i neverland-postgres psql -U postgres envio
```

### Staging

`docker-compose.staging.yml` runs a separate stack for testing before a production deploy. It
mounts the same checkout but uses its own database (`envio_staging`), volumes and network, and
publishes Postgres, Hasura and metrics on `127.0.0.1`; see
[stack and endpoints](#stack-and-endpoints).

```bash
pnpm run staging:up       # start the staging stack
pnpm run staging:status   # service status
pnpm run staging:logs     # follow the staging indexer
pnpm run staging:health   # Hasura reachable from the staging indexer
pnpm run staging:down     # stop staging and DELETE its database volume (down -v)
```

### Envio hosted service

Production runs on the self-hosted stack above. Envio's hosted service is an alternative:

1. **Connect the repository.** Install the Envio Deployments GitHub App, then select the
   repository and its deployment branch.
2. **Configure environment variables** in the Envio dashboard, prefixed with `ENVIO_`. Hosted
   deployments read the dashboard, not `.env`. `ENVIO_API_TOKEN` is provided automatically.
3. **Deploy.** A push to the configured deployment branch triggers a deployment.
4. **Monitor** deployment status in the Envio Explorer, with logs and sync status in real time.
   Set up alerts for failures or performance issues, and use IP allowlisting for additional
   security.

---

## 5. Verify a deploy

```bash
pnpm run prod:ps                 # all services Up / healthy
pnpm run prod:progress           # block height advancing
pnpm run prod:logs:errors        # should be quiet
pnpm run prod:health             # hasura reachable from the indexer
```

Checks that actually catch the failure modes seen in practice:

```bash
# 1. Check the installed version (3.21.0).
docker exec neverland-indexer pnpm list envio --depth 0

# 2. Check the chain 143 threshold (10).
docker exec neverland-indexer grep -A3 'id: 143' /app/config.yaml

# 3. Expect 34,806 frozen rows after the first indexed event of Tide 12.
docker exec neverland-postgres psql -U postgres -d envio -tAc \
  'select count(*) from "UserEpochStats" where "epochNumber" between 1 and 11'

# 4. lag from chain head, in blocks
docker exec neverland-postgres psql -U postgres -d envio -tAc 'select "progressBlock" from "_meta" limit 1'
curl -s https://monad.hypersync.xyz/height
```

---

## 6. Troubleshooting

| symptom | cause | fix |
| ------- | ----- | --- |
| High request volume | Catch-up, retries or small head batches | Check the version and threshold above, then inspect progress, errors and requests by method |
| historic Tides show wrong points | ran with `PREFILL_HISTORIC_EPOCHS=false` | restore from backup, or resync with prefill on |
| prefill silently did nothing | `PREFILL_DATA_DIR` relative or empty; `data/*.json.gz` missing | set `/app/data`, confirm artifacts present |
| `apt-get` / `pnpm install` fails in container | host network/DNS/MTU issue on the docker network | check the bridge network can reach the internet |
| codegen fails with `Error loading shared library ld-linux-x86-64.so.2` | Alpine (musl) image; Envio's addon needs glibc | use the Debian image from `docker-compose.prod.yml` |
| Hasura unhealthy after resync | metadata references dropped tables | restart hasura after the indexer has created the schema |
| indexer not starting | Hasura or Postgres unhealthy, or a startup error | run the diagnostics below |
| slow sync | `ENVIO_API_TOKEN` missing or wrong, slow RPC, or host limits | check the token, RPC latency and CPU, RAM and disk I/O; look for bottlenecks with `LOG_LEVEL=debug` |
| out of memory | Docker memory limit too low | raise the limit (Docker Desktop: Settings → Resources); watch `envio_source_request_total` by method and tune `block_throttle` for head batching |
| handlers fall behind | batches too large for the handler work | lower `full_batch_size` in `config.yaml` (Envio default 5,000) and optimize the handler |
| missing data after a deploy | start block after the first event, contract missing from `config.yaml`, forward-only dynamic registration, or handler logic | check `start_block` and the contract entry; statically bootstrap addresses whose history predates their registration event; review the handler |
| local `pnpm run dev` fails | wrong Node or pnpm version, Docker not running, or `.env` misconfigured | `nvm use`; use the pnpm version in `package.json#packageManager`; start Docker; compare `.env` with `.env.example` |

Diagnostics for a production indexer that does not start:

```bash
pnpm run prod:logs:tail                                  # last 100 indexer log lines
docker compose -f docker-compose.prod.yml ps hasura      # Hasura healthy?
docker exec neverland-postgres psql -U postgres -d envio -c "SELECT 1"   # database reachable?
```

---

## 7. Notes for agents

- **Never** run `pnpm run prod:resync` or `prod:down` without an explicit instruction — `-v`
  destroys the database.
- Take `pnpm run prod:db:backup` before any destructive step.
- Do not enable `ENVIO_ENABLE_EXTERNAL_CALLS` / `ENVIO_ENABLE_ETH_CALLS`. Monad full nodes cannot
  serve archive-style historic state; handler paths are event-only by design.
- Keep the Envio version and lockfile in sync. The current version runs without patches.
- `ENVIO_KEEPER_FINAL_ONLY_FROM_EPOCH` stays disabled unless an operator approves a floor.
- The indexer container mounts the repo at `/app`. Editing the checkout affects the next restart.
