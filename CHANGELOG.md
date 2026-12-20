# Changelog

Notable changes to the indexer, and — where a change moves stored numbers — what it
affects and why. Entries that alter scoring or the schema carry a **Data impact** note:
whether a reindex is required, and which tides shift.

Newest first.

## 2.0.0 - 2026-12-20

### Breaking changes

- **Runtime.** Node 26.15.1 or later (`engines.node`), and the package is ESM
  (`"type": "module"`). The indexer runs stock Envio 3.21.0 instead of a patched
  Envio 2.32.12.
- **Container image.** The indexer containers use the glibc image
  `node:26.15.1-trixie-slim`; Alpine (musl) images fail at codegen. Blue/green deployments
  need the same image in the ops template first; see the
  [ops image prerequisite](DEPLOYMENT.md#ops-image-prerequisite).
- **Environment.** `TUI_OFF=true` is now `ENVIO_TUI=false`, and `ENVIO_PG_PUBLIC_SCHEMA` is
  now `ENVIO_PG_SCHEMA`. `ENVIO_HEAD_DEBOUNCE_MS` is retired with the Envio patch;
  `block_throttle` in `config.yaml` batches head queries instead.
- **Database.** A V2 database cannot be upgraded in place. Build a fresh V3 index on the
  idle color through blue/green ([migration](DEPLOYMENT.md#migrate-from-v2-to-v3)), and roll
  back only by switching traffic to the previous color ([rollback](DEPLOYMENT.md#rollback)).
- **API.** `chain_metadata.num_events_processed` changes from `Int` to `Float`.
- **Data semantics.** Utilization follows the on-chain definition, debt divided by cash plus
  debt, for reserves, markets and the protocol. Reserve cash (`availableLiquidity`) and
  lifetime cash totals follow Pool events, and a liquidation deducts seized collateral from
  cash only when it is paid out in underlying. `User.borrowedReservesCount` counts the
  reserves with open debt (`scaledDebt > 0`).

The entries below give the details and data impact of each change, including the GraphQL
schema removals and renames.

### Envio V3

Envio 3.21.0 groups Monad head queries with `block_throttle: 10`. The time
debounce and block quantization patches have been retired. The threshold
controls head batching. Historical synchronization can still hit a rate limit.

### Reserve cash accounting

Reserve cash and lifetime cash totals now follow Pool events. A repayment with
aTokens moves no cash. Liquidations add debt covered and deduct collateral only
when paid in underlying. Token logs still determine positions, token supply,
`totalLiquidity` and `totalSupplies`. Reserve history keeps the token log IDs.
The reserve sums the rounded balance changes of all transfer participants
who use the asset as collateral. Even when both do, the changes can differ
by one raw unit. A nonzero change creates a reserve history entry.

Reserve, pool and protocol utilization now divide debt by cash plus debt.
This keeps rates between zero and one when cash exceeds rounded token supply.

**Data impact.** Reindex from the configured start blocks with historical prefill
enabled. `PendingReserveCash` pairs token and Pool events in a transaction.
`UserReservePoints.lastEligibleDepositRaw` stores the eligible value of positions
with fee shares at each checkpoint. Full balances remain visible. At block
132,060,000 this changes one live Tide 12 USDT0 holder's score by
+0.000000205835653790 points. No rank changes.

Prefill recomputes open reserve counts from positive scaled debt. This corrects
214 live counters and preserves all frozen scores and payouts for Tides 1–11.
See the [rollback instructions](DEPLOYMENT.md#rollback).

### Treasury balances and rounding on withdrawals and repayments

Pool fee mints now credit the treasury's aToken position and balance history. They add
no underlying liquidity and award no supply points. `Pool.MintedToTreasury` continues
to book protocol revenue once. Closing withdrawals and repayments now stop at zero
when the reconstructed debit exceeds the indexed position by a few scaled units.
Withdrawals and repayments smaller than accrued interest emit `Mint`. The indexer
now records the underlying debit for these events. It pairs each aToken debit with
the pool action in the same transaction. Only `Pool.Withdraw` creates a redemption
and counts toward withdrawal points. Repaying with aTokens and liquidating collateral
no longer count as withdrawals. `RedeemUnderlying.to_id` and `ReserveTx.counterparty`
identify the receiver from the pool event. Gateway withdrawals retain the original
owner in `user_id`.

The daily repayment bonus now uses the amount in `Pool.Repay` and credits the
borrower, including when someone else pays. Liquidations reduce debt without
counting toward this bonus.

For lending core 1.1.0, the indexer reconstructs the rounded balance after each
mint or burn before converting it to scaled units. A full repayment closes the
reserve and a genuine one-unit loan stays open. Transfers now derive each
holder's balance from their remaining shares. Sending the last share clears the
deposit checkpoint even when the transfers rounded separately.

Self-transfers and zero-value transfers leave balances unchanged. Interest-only
mints still refresh the balance but no longer enroll a fee-only treasury. A real
transfer or loan registers its reserve even before leaderboard scoring begins.

**Data impact.** Include a fresh index in the [next blue/green deployment](DEPLOYMENT.md#treasury-balances).
The new `UserReserve.scaledTreasuryFees` field tracks the part of the full balance
excluded from scoring. Withdrawals and outgoing transfers consume fees first.
Ordinary deposits continue to earn points for eligible accounts.
`PendingGatewayWithdrawal.scaledAmount` records the shares the owner sent to
the gateway so the withdrawal debits the owner by that exact amount.

### Freeze settled Tides through Tide 11

Prefill keeps the existing Tide 1–8 files and adds the finalized indexer rows for
Tides 9–11. The snapshot at block **125,039,690** includes the final settlements
between Tides 11 and 12. It pairs the historical scoring state with corrected
lending balances. At the boundary, prefill counts open debts from live positions
for each user.
From Tide 9 onward, loading and verification require the next Tide's start time.
The loader also checks that the snapshot belongs to the last frozen Tide.
The export and verification commands reject empty, malformed and reversed ranges.
The snapshot export refuses any boundary except the last block before the next Tide.

The local replay at `82f6f2d` matched all 6,403 finalized rows for Tides 9–11
on the public index. Recomputing those Tides with the lending changes would
have changed 1,264 scores. At block 125,055,000 the prefilled replay preserved
all 34,806 frozen rows. Its 1,587 Tide 12 rows matched the corrected replay.

**Data impact.** Tide 12 starts with zero epoch points and accrues under the
corrected handlers. Its ranks can change. Published draws remain in
`neverland-tide-draw`. See the [draw comparison](DEPLOYMENT.md#check-drawn-tides-before-switching-traffic)
for existing differences between those draws and the active index.

### Schema: stable-rate borrowing removed entirely

Stable-rate borrowing is disabled across this market: all 18 deployed sTokens have never
emitted a stored event, and `STokenBalanceHistoryItem` and `StableTokenDelegatedAllowance`
both held zero rows. The whole surface is gone rather than gated — the `StableDebtToken`
contract and its five handlers, the `ReserveStableRateBorrowing` and `StableDebtTokenUpgraded`
events, both entities, 22 fields across `Reserve`, `UserReserve`, `Borrow`,
`ReserveParamsHistoryItem`, `ReserveConfigurationHistoryItem` and `ReserveRateSnapshot`, the
`sToken` `SubToken` row, and `abis/lending/StableDebtToken.json`.
Registering the 18 sTokens had also put 90 of 542 address/topic pairs (17%) in front of
HyperSync on every block, for data that cannot exist.

`totalDebt` in settlement and protocol aggregation drops its stable term. `ReserveDataUpdated`
keeps its `stableBorrowRate` parameter — it is an ABI field, simply no longer stored. The debt
fields left behind are normalized in the next entry.

**Data impact:** breaking for GraphQL consumers reading any removed field, and a full reindex
is required (Envio has no in-place migration; `envio dev --restart` clears the database).
Stored point totals are unaffected — no scoring path read stable debt.

### Schema: debt fields normalized to one name

With stable-rate borrowing gone there is only one kind of debt, so the schema no longer
distinguishes it. `currentTotalDebt` is deleted — it was assigned the identical expression as
`currentVariableDebt` at every write site — and the remaining amount fields drop the now
meaningless `Variable` qualifier, mirroring how the supply side names one concept:

| Before                        | After                 |
| ----------------------------- | --------------------- |
| `scaledVariableDebt`          | `scaledDebt`          |
| `currentVariableDebt`         | `currentDebt`         |
| `currentTotalDebt`            | _removed_             |
| `totalScaledVariableDebt`     | `totalScaledDebt`     |
| `totalCurrentVariableDebt`    | `totalCurrentDebt`    |
| `lifetimeScaledVariableDebt`  | `lifetimeScaledDebt`  |
| `lifetimeCurrentVariableDebt` | `lifetimeCurrentDebt` |

The same collapse applies wherever a name qualified against a stable counterpart that no
longer exists:

- `getCurrentBalancesFromScaled` returned `{ supply, variableDebt, totalDebt }` with the last
  two always equal; it now returns `{ supply, debt }`.
- `VariableTokenDelegatedAllowance` → `DelegatedAllowance`.
- `ReserveRateSnapshot.variableBorrowAPRRay` → `borrowAPRRay`, pairing with `liquidityAPRRay`.
- `Borrow.variableTokenDebt` → `scaledDebt`, which is what it always held.
- The `-variable` suffix on `BorrowAllowance` ids and the `variable` prefix on
  delegated-allowance ids are dropped.

Names that mirror on-chain identifiers are deliberately kept: `variableBorrowRate`,
`variableBorrowIndex`, `baseVariableBorrowRate` and `variableRateSlope1/2` appear in the
`ReserveDataUpdated` event and the `DefaultReserveInterestRateStrategy` ABI, and
`IsolationModeTotalDebtUpdated.totalDebt` is an event parameter. Renaming those would put the
schema out of step with the chain.

**Data impact:** breaking for GraphQL consumers reading any renamed field or entity, and
`BorrowAllowance` / `DelegatedAllowance` row ids change shape. Full reindex required. No
stored value changes — every renamed field carries the same number it did before, and the
deleted one was a duplicate.

### Schema: four dead Pool events and seven orphan entities removed

`MintUnbacked`, `BackUnbacked`, `SwapBorrowRateMode` and `RebalanceStableBorrowRate` had
handlers but no live use; their four entity types and two `Action` enum members are gone.
Separately, seven entity types with no writer anywhere in the codebase are deleted:
`EpochLeaderboardStats`, `SelfTransferredToken`, `SwapHistory`, `TopK`, `TopKEntry`,
`UsdEthPriceHistoryItem`, `UserLPBaseline`.

`IsolationModeTotalDebtUpdated` and `DustLock.Split` are deliberately kept. Ranking already
uses ORDER BY, so removing the materialized `TopK` types changes no result.

**Data impact:** breaking for consumers querying those types; full reindex required. No
stored value changes.

**Not a request-rate change.** Measured after a 17% filter reduction: mean 219.5 getLogs/min
across six windows against a 169/min baseline. These removals are justified by cleanliness,
not throughput.

### Tooling: `scripts/export-tides.ts`

Exports settled Tides to `data/tide-<n>.json` with every BigInt written as a quoted JSON
string, read out of Postgres through `COPY ... FORMAT csv` with every column cast to `::text`
so a `numeric` never round-trips through a float. `--verify` re-reads and compares field for
field with zero tolerance. Adds no dependency — `psql` is invoked directly.

### LP accrual: Uniswap V3 back on the per-swap fanout

Concentrated-range pools (Uniswap V3) settle each position on every swap and mutation
again, as production does. The lazy Fenwick moment accumulator that replaced it is gone:
`LPV3GrowthNode`, the `LPPoolGrowthKind` enum and `LPPoolEpochGrowth.kind` are deleted,
and `lpGrowthMath.ts` drops from 217 lines to 37.

Fungible pools (the UniswapV2 pair, Balancer AutoRange) keep the lazy scalar growth
clock, which was measured exact and is the live path. The two engines are chosen by pool
shape through `isFungibleLPPoolConfig`; a concentrated pool now owns no growth header and
no `UserLPEpochCursor` at all.

Why: lazy growth bought nothing in production for V3 — that pool's era ended at the
UniswapV2 cutover and every tide it touched is prefilled — while carrying the most
complex code in the indexer, and it measurably drifted from production on Tides 1-2.

**Data impact: requires a reindex.** Dropping `LPV3GrowthNode` and the `kind` column is a
breaking schema change; any environment holding V3-era growth rows must resync.

Fixed along the way, each independently able to corrupt LP points:

- Five V3 mutation sites settled correctly and then persisted the **stale**
  `position.accumulatedInRangeSeconds` instead of `settlement.newAccumulatedSeconds`.
  In-range seconds under-reported permanently; the burn path lost the final in-range span
  of a position's life irrecoverably.
- The legacy-V3 cutover advanced a Fenwick scalar clock where it must call
  `settleLPPoolPositions` — the single moment every V3 position is frozen for good.
- `settleUserLPPositions` settled every pool through the lazy path regardless of shape,
  so the entire V3 epoch close still ran on Fenwick.
- A position whose pool has no `LPPoolConfig` was scored against an unrelated market:
  `getEffectiveLPPoolConfig` falls back to the single active pool, and the ranged engine
  resolves its rate through it. Such positions now settle to nothing.
- Six V3 sites lost their `updatePoolLPStats` call, so pool TVL and position counts only
  refreshed on a tick-moving swap.

### Leaderboard: `ENVIO_LEADERBOARD_LIVE_EPOCH` removed

The backfill gate is gone from the code, `.env` and `.env.example`, along with the
`HISTORICAL_ACTIVE_FINAL_ONLY` keeper mode it drove. It skipped mid-epoch keeper reserve
sweeps for closed tides to speed up backfills, at the cost of corrupting the tides it
skipped.

**Data impact:** any environment that backfilled with it set has wrong values for every
tide below its floor and must resync.

### Reserve metadata: `KNOWN_TOKENS` is authoritative

For a listed asset the indexer takes symbol, name **and** decimals from the table and
ignores what the chain reports — a curated entry is a deliberate statement, and on-chain
discovery must not silently overwrite it. An asset missing from the table is derived from
`AToken.Initialized`, where name and symbol coincide.

Two bugs fixed:

- Symbol derivation matched only the canonical market's prefixes (`n` /
  `Neverland Interest Bearing`), so all three isolated Pendle markets came through
  unstripped: `npSHMON` resolved to `pSHMON` with name `Neverland Pendle SHMON`.
  Derivation is now prefix-agnostic.
- `PoolConfigurator.initReserves` initializes the aToken proxy **before** emitting
  `ReserveInitialized`, so `config.ts` writes last and was overwriting the derived values
  with its `'ERC20'`/`'Token ERC20'`/18 placeholders. An unlisted 6-decimal asset stayed
  at 18 decimals, mispricing it in TVL and LP value.

### Point-accrual blacklist from Tide 9

25 addresses — the 14 in `neverland-tide-draw/blacklist.json` plus the 12 Neverland
Foundation multisigs, with one address in both — stop accruing points entirely from the
start of Tide 9. Gated at six call sites covering every automatic accrual path. Manual
on-chain admin awards are deliberately **not** gated. See `ISSUES.md` §5.

**Data impact:** Tides 1-8 unaffected. These addresses hold points accrued between the
Tide 9 open and this landing; the next full resync corrects them.

### `PREFILL_HISTORIC_EPOCHS` — settled Tides are written, not recomputed

Off by default. When on, every `data/tide-<n>.json` present is written verbatim and the
leaderboard performs **no settlement** for the span those tides cover. Discovery is the file
listing, so adding or removing a tide file is the whole control surface.

Coverage is keyed on timestamp, running to the last prefilled tide's `endTime` inclusive.
Seven guards enforce it: `settlePointsForUser`, the four `awardDaily*Points`,
`updateUserEpochLPPoints`, and the Tide close in `freezeLPForEpochEnd` — the last one
matters because the LP holder sweep and the growth freeze would otherwise rewrite stored
values at the boundary. `PREFILL_DATA_DIR` relocates the directory for containers.

Verified against the real export: 8 tides, 28,403 rows, covered through 2026-08-28 04:00
UTC, with the boundary exact to the second.

Measured on a full resync with the flag on: all 8 tides written at block 37.3M — before the
leaderboard start block — and `UserEpochStats` for Tides 1-8 held at exactly 28,403 rows for
the entire span, with the sync reaching block 85.7M in 600s against ~2,200s for the same
point without prefill (~3.7x).

**Known limit: prefilled `LeaderboardEpoch` rows are not immutable.** The guards cover
settlement, not the epoch lifecycle, so `EpochStart` reopens each prefilled tide as the sync
enters its window (`isActive` true, `endTime` cleared) and `EpochEnd` closes it again. In the
measured run every tide converged back to precisely the value in `data/`, because the
on-chain timestamps agree with the export. They would not converge for a tide whose on-chain
dates are wrong — the case `EPOCH_DATES_OVERRIDES` exists to correct — and the stored epoch
envelope would then follow the chain rather than the file. Points are unaffected either way.

### Maintenance

Every manual figure now lives in `src/helpers/constants.ts` under section separators: LP
era pool identities and cutover transitions, fee and volume figures, multiplier and
cooldown caps, decimal fallbacks, leaderboard bucket sizing, shop literals. Four
duplicated definitions collapsed to one (`ZERO_ADDRESS`, `BASIS_POINTS`, `RAY`,
`DUST_TOKEN_ADDRESS`). Derived mathematical primitives stay with the math they serve.

---

## Reconciliation: why recomputed history no longer matches the draws

Comparing a clean full resync against the `neverland-tide-draw` leaderboards for Tides
1-8 shows a sharp split, and it is **not** a defect in the current code.

| tides | agreement                   | material differences                       |
| ----- | --------------------------- | ------------------------------------------ |
| 6-8   | 92% within float noise      | 40 total — 38 LP-model, 2 sub-1-point dust |
| 1-5   | median identical, long tail | 520-651 users per tide                     |

**Root cause of the 1-5 tail: `57e39c2` (2026-06-20) added `settleVpOwnerBeforeMutate`.**
Before it, a veDUST lock increase credited the whole elapsed period since the last
settlement at the **new, higher** VP. The fix settles first, so the old period is credited
at the old VP. It legitimately _reduces_ points for anyone who grew a lock mid-tide.

That commit landed between the Tide 5 draw (2026-05-31) and the Tide 6 draw (2026-06-30).
Tides 1-5 were drawn under the old over-crediting behavior; Tides 6-8 were drawn under
the current one. Hence VP-only differences for 303-406 users per tide in 1-5 (ours lower
in ~75-80% of cases, p10 ratio 0.74-0.83) and none at all in 6-8.

The Tide 6-8 differences have two separate causes, neither of them the Tide-close holder
sweep (zero of the users present only in our data are LP-only holders):

- **Row-count gap** — 5, 5 and 9 addresses appear in our data but not the draw. Almost all
  are blacklisted (4/5, 4/5, 9/9): `neverland-tide-draw` filters `blacklist.json`, and the
  indexer does not, since the new point-accrual blacklist only begins at Tide 9.
- **LP value differences** — 324, 274 and 145 common users. Production has never run the
  lazy scalar growth model at all: `LPPoolEpochGrowth` and `UserLPEpochCursor` do not
  exist in its schema. Tides 6-8 sit entirely in fungible eras (UniswapV2 pair, then
  Balancer AutoRange), which are exactly the pools this change moved from per-position
  settlement onto that model. Two different algorithms, so small bidirectional moves:
  median 7e-4 in Tides 6-7 and 2e-8 in Tide 8, consistent with the 0.2-1.5% mid-tail churn
  measured during rollout.

**Consequence.** Tides 1-8 are settled and paid. Recomputing them with today's code
produces _more correct_ numbers that are **not** the numbers distributed, and every future
correctness fix widens that gap. History must therefore be prefilled rather than
recomputed — this is the case for `PREFILL_HISTORIC_EPOCHS`.

**Decision:** `data/tide-1..8.json` is exported from a clean local resync — the current
engine's truth — not from the draw archives. A resync reproduces what the indexer believes
today, consistently and repeatably, and this changelog is the record of why those figures
differ from what was distributed. The paid rankings remain in
`neverland-tide-draw/tides/N/leaderboard.json`.

Two earlier attributions of this split were wrong and are recorded so they are not
retried: it is not `ENVIO_LEADERBOARD_LIVE_EPOCH` (introduced at epoch 7, so draws 1-6
predate it), and it is not the additive-multiplier change of `2112d22` (which explains
only 20-29 users per tide, against 303-406 for VP).
