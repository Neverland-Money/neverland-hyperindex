# Deployment

How to deploy the Neverland HyperIndex indexer. Written for both humans and agents operating the
production host.

Runtime is Node **22.18.0** (`.nvmrc`), package manager **pnpm 10**, envio **2.32.12**, chain
**Monad mainnet (143)**.

---

## TL;DR

```bash
git pull
cp .env.production .env        # first time only, then fill in the real secrets
pnpm run prod:up               # or prod:up:tunnel to also expose the Cloudflare tunnel
pnpm run prod:progress         # verify it is advancing
```

The container itself runs `pnpm install --frozen-lockfile && pnpm run codegen && pnpm run start`.
**There is no manual patch step and no build step** — see below.

---

## 1. The envio patch — automatic, but the file must be committed

This repo patches `envio@2.32.12` to add `ENVIO_HEAD_DEBOUNCE_MS` (see
[docs/head-debounce-tiers.md](docs/head-debounce-tiers.md)). The patch is declared in
`pnpm-workspace.yaml`:

```yaml
patchedDependencies:
  envio@2.32.12: patches/envio@2.32.12.patch
```

**Applying it requires no action.** `pnpm install --frozen-lockfile` materializes the patched
package, and the `pnpm run codegen` that follows compiles it in. A normal deploy picks it up.

**But three files MUST be committed and present in the checkout:**

| file                          | if missing                                                |
| ----------------------------- | --------------------------------------------------------- |
| `patches/envio@2.32.12.patch` | `pnpm install --frozen-lockfile` **exits 254** (`ENOENT`) |
| `pnpm-lock.yaml`              | frozen-lockfile mismatch, install fails                   |
| `pnpm-workspace.yaml`         | patch silently not applied; indexer runs at ~170 RPM      |

The first case is a hard failure, verified: the container will crash-loop on start, not fall back
to unpatched envio. If you see `ENOENT ... patches/envio@2.32.12.patch` in `pnpm run
prod:logs:indexer`, the checkout is missing the patch file.

### Verifying the patch is live

```bash
docker exec neverland-indexer sh -c \
  'grep -c ENVIO_HEAD_DEBOUNCE_MS $(readlink -f /app/generated/node_modules/envio)/src/sources/SourceManager.res.js'
# expect: 1
```

`0` means the running indexer is stock envio and will burn ~170 RPM.

### If you ever modify the patch

It targets `src/sources/SourceManager.res` — the **ReScript source**, not the compiled
`.res.js`. `envio` is a `bs-dependency`, so `envio start` runs codegen and recompiles the source
over any `.res.js` edit, silently reverting it. Always `pnpm patch envio@2.32.12`, edit the
`.res`, `pnpm patch-commit`, then run `pnpm run codegen` once and confirm the marker survived
into the `.res.js`.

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

`PREFILL_DATA_DIR` is pinned to an absolute path because `envio start` runs the indexer from the
`generated/` subproject, so the process cwd is `/app/generated`; a bare relative `data` would
resolve to `/app/generated/data` and silently prefill nothing. **Do not set it to an empty
string** — empty is not nullish and would override the default.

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

| variable                      | value            | note                                     |
| ----------------------------- | ---------------- | ---------------------------------------- |
| `ENVIO_API_TOKEN`             | *(secret)*       | required; HyperSync access               |
| `CLOUDFLARE_TUNNEL_TOKEN`     | *(secret)*       | only for `prod:up:tunnel`                |
| `POSTGRES_PASSWORD`           | *(secret)*       |                                          |
| `HASURA_ADMIN_SECRET`         | *(secret)*       |                                          |
| `PREFILL_HISTORIC_EPOCHS`     | `true`           | default; see above                       |
| `PREFILL_DATA_DIR`            | `/app/data`      | absolute, never empty                    |
| `ENVIO_HEAD_DEBOUNCE_MS`      | `3000`           | **compose defaults to 0 — must be set**  |
| `ENVIO_ENABLE_EXTERNAL_CALLS` | `false`          | handlers are event-only; do not enable   |
| `ENVIO_ENABLE_ETH_CALLS`      | `false`          | Monad nodes cannot serve archive state   |
| `LOG_LEVEL`                   | `info`           |                                          |
| `METRICS_PORT`                | `9090`           | bound to 127.0.0.1 only                  |

### `ENVIO_HEAD_DEBOUNCE_MS` — read this

The compose fallback is `0`, which is **stock envio behaviour: ~170 RPM, i.e. 1.7x a 100 RPM
plan, permanently in overage.** An existing server `.env` predating this change has no such line
and will resolve to 0. Add it explicitly.

| tier         | value   | median RPM | p95 RPM | head lag |
| ------------ | ------- | ---------- | ------- | -------- |
| **best**     | `3000`  | ~46        | ~81     | ~1.5 s   |
| moderate     | `10000` | ~11        | ~15     | ~4.7 s   |
| light        | `20000` | ~9         | ~12     | ~9.2 s   |

Backfill is unaffected by this setting — it only applies once caught up to head. Full measurement
methodology in [docs/head-debounce-tiers.md](docs/head-debounce-tiers.md).

---

## 4. Deploy

### Treasury balances

Include the lending balance fix in the next planned blue/green deployment. Build the
idle color from the configured start blocks with historical prefill enabled. A restart
alone leaves the missing credits in the database. Keep the active color serving until
the candidate catches up and passes the usual `neverland-hyperindex-ops` validation.

For this release, pass the following expected changes to `bluegreen.sh validate`
in `neverland-hyperindex-ops`. The default tolerance for undeclared tables is five rows.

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
`PendingATokenDebit` is a new table. Every row should clear in the same transaction.
`PendingGatewayWithdrawal.scaledAmount` stores the shares sent to the gateway.
All six counts below should be zero on the candidate at a complete block.

```sql
SELECT count(*) AS negative_positions FROM "UserReserve"
WHERE "scaledATokenBalance" < 0 OR "currentATokenBalance" < 0
   OR "scaledDebt" < 0 OR "currentDebt" < 0;

SELECT count(*) AS inconsistent_deposits FROM "UserReserve"
WHERE ("scaledATokenBalance" = 0) <> ("currentATokenBalance" = 0);

SELECT count(*) AS invalid_fee_balances FROM "UserReserve"
WHERE "scaledTreasuryFees" < 0 OR "scaledTreasuryFees" > "scaledATokenBalance";

SELECT count(*) AS negative_baselines FROM "UserReservePoints"
WHERE "lastDepositTokens" < 0 OR "lastDepositUsd" < 0
   OR "lastBorrowTokens" < 0 OR "lastBorrowUsd" < 0;

SELECT count(*) AS unmatched_atoken_debits FROM "PendingATokenDebit";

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

```bash
git clone <repo> && cd neverland-hyperindex
cp .env.production .env && $EDITOR .env     # fill secrets, set ENVIO_HEAD_DEBOUNCE_MS=3000
pnpm run prod:up                            # postgres + hasura + indexer
pnpm run prod:up:tunnel                     # add the public Cloudflare tunnel
```

### Update to a new commit

```bash
git pull
pnpm run prod:restart:indexer   # re-runs install + codegen + start inside the container
```

Use `pnpm run prod:upgrade` (`zero-downtime-update.sh`) for the blue/green path when the schema
is unchanged.

### Full resync (destroys the database)

```bash
pnpm run prod:db:backup     # ALWAYS first
pnpm run prod:resync        # docker compose down -v && up -d
```

`down -v` deletes the Postgres volume. There is no undo. With prefill on, a resync preserves
the scores in the committed Tide files and recomputes subsequent Tides. With prefill off,
it recomputes every Tide.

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
# 1. patch live? (0 = stock envio, ~170 RPM)
docker exec neverland-indexer sh -c \
  'grep -c ENVIO_HEAD_DEBOUNCE_MS $(readlink -f /app/generated/node_modules/envio)/src/sources/SourceManager.res.js'

# 2. debounce actually passed into the container?
docker exec neverland-indexer sh -c 'echo $ENVIO_HEAD_DEBOUNCE_MS'    # expect 3000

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
| indexer crash-loops, `ENOENT ... patches/envio@2.32.12.patch` | `patches/` not committed or not pulled | commit/pull the patch file |
| RPM ~170, plan in overage | patch not applied, or `ENVIO_HEAD_DEBOUNCE_MS` unset/0 | run verify check 1 and 2 above |
| historic Tides show wrong points | ran with `PREFILL_HISTORIC_EPOCHS=false` | restore from backup, or resync with prefill on |
| prefill silently did nothing | `PREFILL_DATA_DIR` relative or empty; `data/*.json.gz` missing | set `/app/data`, confirm artifacts present |
| `apk add` / `pnpm install` fails in container | host network/DNS/MTU issue on the docker network | check the bridge network can reach the internet |
| Hasura unhealthy after resync | metadata references dropped tables | restart hasura after the indexer has created the schema |

---

## 7. Notes for agents

- **Never** run `pnpm run prod:resync` or `prod:down` without an explicit instruction — `-v`
  destroys the database.
- Take `pnpm run prod:db:backup` before any destructive step.
- Do not enable `ENVIO_ENABLE_EXTERNAL_CALLS` / `ENVIO_ENABLE_ETH_CALLS`. Monad full nodes cannot
  serve archive-style historic state; handler paths are event-only by design.
- Do not edit files under `node_modules/` to change envio behaviour — codegen overwrites them.
  Use `pnpm patch`.
- `ENVIO_KEEPER_FINAL_ONLY_FROM_EPOCH` stays disabled unless an operator approves a floor.
- The indexer container mounts the repo at `/app`. Editing the checkout affects the next restart.
