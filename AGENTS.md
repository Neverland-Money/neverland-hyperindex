# AGENTS.md

This file provides guidance to coding agents (Codex, Claude Code and others) when working with code in this repository.

## What this is

An [Envio HyperIndex](https://docs.envio.dev/) indexer for the Neverland DeFi protocol on **Monad mainnet (chain id 143)**. It ingests on-chain events, runs TypeScript handlers over them, and writes entities to Postgres exposed via a Hasura/Envio GraphQL API. It indexes Aave-V3-style lending markets (those in the on-chain registry plus the isolated Pendle AUSD and Pendle shMON markets), DUST tokenomics + veDUST (`DustLock`) voting escrow, a points/leaderboard system (Tides), NFT partnership and special-edition multipliers, LP-position points, and a profile-item shop.

Runtime is Node **26.15.1** (`.nvmrc`, `engines.node >=26.15.1`), the package is ESM (`"type": "module"`), and the package manager is **pnpm 10.34.10** (`packageManager` in `package.json`). `dependencies` are only `envio` (**3.21.0**, stock, no patches) and `viem`. Dev tooling: TypeScript 7, Biome 2.6, c8, tsx and Husky.

## The codegen loop (read this first)

Three files are the source of truth, and they must stay in sync:

- **`config.yaml`** — which chains/contracts/events to index, start blocks, batch/reorg settings, `block_throttle`, optional `chains[].rpc` fallback or realtime sources, and `field_selection`. Maps each contract to a `handler:` file.
- **`schema.graphql`** — the entity/enum definitions that become the DB tables and the GraphQL API.
- **`src/handlers/*.ts`** — the event-handler logic.

Envio 3.21.0 generates `.envio/types.d.ts` (gitignored) from `config.yaml` and `schema.graphql`.
The tracked `envio-env.d.ts` loads those bindings; `pnpm run check:bindings` fails if it is
untracked or differs from what codegen writes. Import types from `envio` and use
`indexer.onEvent` from `src/handlers/registry.ts` for registrations. Run `pnpm run codegen`
after either input changes. `pnpm run type-check` runs codegen before `tsc --noEmit`.
Chain 143 uses native `block_throttle: 10` to batch head queries. Catch-up can fetch
larger ranges. The earlier V2/V3.9 debounce and quantization patches are retired.

## Common commands

```bash
pnpm install                       # install deps
pnpm run local:docker:up           # start local Postgres (Docker Desktop required)
pnpm run codegen                   # regenerate .envio/types.d.ts after config.yaml or schema.graphql edits
pnpm run check:bindings            # envio-env.d.ts tracked and unchanged
pnpm run dev                       # run local indexer with hot reload
pnpm run dev:restart               # clear local state and reindex from scratch
pnpm run type-check                # codegen + tsc --noEmit
pnpm run format / lint / lint:fix  # Biome (see biome.json)
pnpm run verify:tides              # compare frozen Tide files with a database (see DEPLOYMENT.md)
```

Node's test runner uses `tsx` to run TypeScript directly. Keep the test preload first
so local environment settings cannot enable production prefill during tests.

```bash
pnpm run test
pnpm run test:build                # type-check without emitting files
pnpm run test:coverage
pnpm run test:coverage:check       # enforce 100% lines/functions/branches/statements
node --import tsx --import ./src/__tests__/test-env-preload.ts --test src/__tests__/pool-events.test.ts
node --import tsx --import ./src/__tests__/test-env-preload.ts --test --test-name-pattern="colliding" src/__tests__/config-events.test.ts
```

`src/__tests__/test-env-preload.ts` assigns `PREFILL_HISTORIC_EPOCHS=false`, a sentinel
`PREFILL_DATA_DIR` and `NEVERLAND_TEST_ENV=1` before any module loads, so the repo `.env`
cannot leak in. The coverage scripts also load `coverage-preload.ts` so c8 merges the LP
growth modules' source maps. The suites run with `--test-concurrency=2`.

See `DEPLOYMENT.md` for production and staging commands.

## Quality gates

- **Pre-commit (Husky):** `pnpm run codegen`, `pnpm run check:bindings`, a check that codegen
  changed no tracked or unignored files, then `format:check`, `lint`, `type-check` and
  `test:coverage:check`.
- **CI (`.github/workflows/ci.yml`):** Node 26.15.1, `HUSKY=0`,
  `pnpm install --frozen-lockfile`, `format:check`, `lint`, `type-check`, then
  `check:bindings` and a clean `git diff` over the sources.
- **Coverage (`.c8rc.json`):** 100% lines, functions, branches and statements for `src/**/*.ts`.
  The only excluded handler is `src/handlers/lp.ts`; tests and `.d.ts` files are excluded too.
- **Biome:** formats TypeScript under `src/`, ABI JSON, and root JSON and YAML; lints TypeScript
  across the repo, including `scripts/`. Markdown is outside its scope.
- **TypeScript:** `strict` mode.
- **Renovate:** weekly, with major updates behind dependency-dashboard approval.
- `HUSKY=0` (CI and the indexer containers) skips installing the hook from `prepare`.

## Architecture / concepts that span multiple files

### V3 handler scope

Use `where` in the registration options to filter indexed parameters. Block
handlers run on every configured chain by default, so narrow their scope with
`where` when needed. This single-chain project has no block handlers.
`pnpm run dev` keeps existing data. `pnpm run dev:restart` clears the local database.

### Always-on two-phase preload execution

Every handler runs **twice per event**: first a concurrent _preload_ pass to discover and batch DB reads (writes are no-ops), then a sequential pass with in-memory data. Consequences when editing handlers:

- Guard side effects with `isPreload(context)` (`context.isPreload === true`). In `src/handlers/shared.ts`, cache-invalidation and other write-time-only logic is gated behind `if (isPreload(context)) return;`.
- There is a **block-scoped read cache** in `shared.ts` for global singletons (`LeaderboardConfig`, `LeaderboardState`, active epoch, NFT registry, VP tiers). Mutation handlers must invalidate it; the cache also resets when the `context` identity changes (so test mocks don't leak across cases).

### Dynamic contract registration is forward-only

Register new contracts with `indexer.contractRegister({ contract, event }, callback)` and `context.chain.<Contract>.add(address)`: `PoolAddressesProviderRegistry.AddressesProviderRegistered → PoolAddressesProvider`, `PoolAddressesProvider.ProxyCreated → Pool/PoolConfigurator`, `PoolConfigurator.ReserveInitialized → AToken/VariableDebtToken`, `LeaderboardConfig.LPPoolConfigured → UniswapV2Pair/BalancerAutoRangePool`, `NFTPartnershipRegistry.PartnershipAdded` (and `PartnershipAddedLegacy`) `→ PartnerNFT`. A dynamically added contract is indexed **only from the triggering block onward — no backfill.** When history predates the registration event, statically bootstrap the address in `config.yaml`; Envio dedupes on `(contractName, address)`, so the later registration event becomes a harmless no-op.

⚠️ Envio does **not** dedupe across _different_ contract names. Statically-configured NFT collections (`STATIC_NFT_COLLECTION_ADDRESSES` in `helpers/constants.ts`) must never be re-registered as the dynamic `PartnerNFT`, or each `Transfer` fires two handlers and double-counts NFT balances. Keep that list in sync with the static NFT entries in `config.yaml`.

### Entity keying (pool-parametric, DRY across markets)

The lending layer is written to support multiple Aave markets from the same handlers. Reserves/positions/points key by `${asset}-${poolId}` (poolId = `PoolAddressesProvider` address) and resolve token roles via per-token `SubToken` rows. This is why the isolated pools — `neverland-pendle-ausd` (shares the AUSD asset with canonical) and `neverland-pendle-shmon` (shares WMON) — coexist without collisions and their lending activity rolls into the **same** leaderboard automatically; scoring never filters by market. Each isolated market's `PoolAddressesProvider` is statically bootstrapped in `config.yaml` because neither is registered in the on-chain registry yet and dynamic registration is forward-only. Regression-pinned by `config-events.test.ts`; a new isolated market adds its provider there and to `config.yaml`.

### Lending accounting

Reserve cash, `availableLiquidity` and lifetime cash totals follow Pool events, while token logs determine positions, token supply, `totalLiquidity` and `totalSupplies`. `PendingATokenDebit` and `PendingReserveCash` link a token log to the Pool action in the same transaction and should always clear. Utilization is debt divided by cash plus debt for reserves, markets (`PoolStats`) and the protocol. `User.borrowedReservesCount` is the number of reserves with `scaledDebt > 0` (`helpers/openDebt.ts`). Treasury fee mints are identified by the caller (`ATokenTreasury`), are tracked in `UserReserve.scaledTreasuryFees`, and earn no deposit points. `CHANGELOG.md` records each change's data impact.

### Leaderboard / points / settlement

Points scoring is epoch-based and pool-agnostic: `settlePointsForUser` walks a user's flat `UserReserveList` and aggregates into one `UserEpochStats` keyed `${user}:${epoch}`. Config-driven per-hour rates (deposit/borrow/LP/VP) live in `helpers/points.ts`; combined multipliers (NFT decay + special editions + VP tiers, capped) in `shared.ts` and `helpers/leaderboard.ts`. Points are fixed-point with 18 decimals (`POINTS_SCALE`). The `LeaderboardKeeper` contract drives on-chain settlement/sync events (`leaderboardKeeper.ts`); every Keeper settlement is applied in full (the old `ENVIO_LEADERBOARD_LIVE_EPOCH` gate is gone). Some epoch-1 values are **bootstrapped** from `helpers/constants.ts` (`EPOCH_1_*_OVERRIDE`, `BOOTSTRAP_*`) rather than events; this is gated by `ENVIO_DISABLE_BOOTSTRAP`.

### Tides, prefill and frozen data

Tides 1–11 were drawn and paid from `data/tide-1.json.gz` … `data/tide-11.json.gz` and the matching `data/prefill-snapshot.json.gz` (last block 125,039,690; Tide 12 opens at 125,039,691). `PREFILL_HISTORIC_EPOCHS=true` is the default and what production runs: settled Tides load verbatim from those files and later Tides are scored from events. `false` recomputes every Tide and can restate published points, so use it only for isolated replays or regenerating artifacts.

- Never modify, rename or delete an existing Tide file. Extending prefill adds the next drawn Tide's file and replaces the snapshot in the same change (see "Extending prefill" in `DEPLOYMENT.md`).
- Apply accounting fixes to live state and future Tides only; never correct paid Tide data.
- Before a no-prefill replay, keep all four LP contracts registered in `config.yaml`.
- `ISSUES.md` records accepted decisions and known issues; `.coderabbit/instructions/frozen-tides.md` enforces these rules in review.

### LP points "eras" (cutovers)

The active LP-points pool has changed over time and is gated by block-number cutovers in `src/handlers/lp.ts` (`applyStaticLPPoolCutover`), using the `LP_*_CUTOVER_BLOCK`/`_TIMESTAMP` constants: UniswapV3 → UniswapV2 pair → Balancer AutoRange V3 → back to the UniswapV2 pair. All four LP contracts stay registered in `config.yaml`; the handler decides which era accrues points for a given block. `lp.ts` is large and coverage-excluded — tread carefully and lean on `lp-events.test.ts` / `lp-coverage.test.ts`.

Two different accrual engines run side by side, chosen by pool shape (`isFungibleLPPoolConfig`, i.e. `positionManager === pool`):

- **Concentrated range (Uniswap V3)** — per-swap fanout. `UniswapV3Pool.Swap` walks the pool's position index (`updatePositionsInRangeStatus`), and every mutation settles the touched position first (`settleLPPosition`). Accrual state lives on the position row itself (`lastInRangeTimestamp` / `accumulatedInRangeSeconds`); points come from `valueUsd x rate x in-range seconds`. There is no pool-wide growth header — `advanceLPPoolGrowth` returns immediately for these pools.
- **Fungible share (UniswapV2 pair, Balancer AutoRange)** — lazy scalar growth. One `LPPoolEpochGrowth.scalarGrowthX128` clock per pool per Tide, advanced in O(1), with each holder reading its share off a `UserLPEpochCursor` when touched.

### Event-only in production — no external RPC reads

`shouldUseEthCalls()` in `shared.ts` is **hardcoded to `false`**: Monad full nodes can't serve archive-style historic state, so handlers must never depend on external chain reads. A `viem` public client exists (`helpers/viem.ts`) and there are opt-in env gates (`ENVIO_ENABLE_EXTERNAL_CALLS`, `ENVIO_ENABLE_ETH_CALLS`, `ENVIO_ENABLE_NFT_CHAIN_SYNC`, `ENVIO_ENABLE_LP_CHAIN_SYNC`), but handler paths remain event-only whatever they are set to. Do not introduce handler logic that requires live `eth_call`. `DEBUG_LP_POINTS=true` enables verbose LP tracing; use `context.log` for other handler logging.

## Deployment and containers

The indexer containers use `node:26.15.1-trixie-slim`: Envio's native addon needs glibc, so Alpine (musl) images fail at codegen. Compose installs `curl` (healthcheck and ops scripts), installs pnpm 10, then runs `pnpm install --frozen-lockfile && pnpm run codegen && pnpm run start` with `HUSKY=0`. There is no patch or build step. Only the compose `environment:` entries reach the container (no `env_file`), and the repo is bind-mounted at `/app`, so editing the checkout affects the next restart. Blue/green deployments in the ops repository render each color from a template that must use the same glibc image. A V2 database cannot be upgraded in place; follow the isolated migration in `DEPLOYMENT.md`.

Never run `pnpm run prod:resync`, `prod:down` or `staging:down` without an explicit instruction (`down -v` destroys the database), and take `pnpm run prod:db:backup` before any destructive step. `DEPLOYMENT.md` is the runbook.

## Code review (CodeRabbit)

`.coderabbit.yaml` applies `AGENTS.md` to every review as a code guideline, `ISSUES.md` to handlers, helpers, tests and the export/parity scripts, `DEPLOYMENT.md` to prefill, settlement, LP, compose and shell files, and `README.md` to `config.yaml`, `schema.graphql`, `package.json`, workflows and scripts. Path-scoped review instructions live in `.coderabbit/instructions/`: `behavior-tests.md`, `frozen-tides.md`, `indexing.md` and `settlement.md`. Update them when a convention here changes.

## Handler map

`src/handlers/`: `config.ts` (addresses-provider registry, pool/configurator/vault discovery, EMode), `pool.ts` (lending events), `tokenization.ts` (aToken/debt-token balances), `rewards.ts` (RewardsController, DustToken, RevenueReward), `dustlock.ts` (veDUST locks), `leaderboard.ts` + `leaderboardKeeper.ts` (epochs, config, settlement), `nft.ts` (partnership multipliers), `lp.ts` (LP positions/points), `lpGrowth.ts` + `lpEntityHelpers.ts` (fungible-share LP growth clocks), `profileShop.ts`, `specialEditions.ts`, `registry.ts` (the `indexer` pass-through that records handlers for tests), and `shared.ts` (the shared engine: caching, settlement, multipliers, protocol aggregation glue). `src/helpers/` holds pure logic (`math.ts` ray/wad, `points.ts`, `leaderboard.ts`, `uniswapV3.ts`, `protocolAggregation.ts`, `constants.ts`, `entityHelpers.ts`, `lpGrowthMath.ts`, `openDebt.ts` (open-debt counting for `borrowedReservesCount`), `prefill.ts` (historic Tide prefill), `viem.ts`, `testnetTiers.ts`).

## Testing pattern

`src/__tests__/v3-test-helpers.ts` supplies the in-memory `TestHelpers` adapter.
It imports the handler modules, then looks up real handlers registered through
`src/handlers/registry.ts`. Only tests record callbacks (`NEVERLAND_TEST_ENV=1`).
Use `TestHelpers.MockDb.createMockDb()`, create a mock event, call
`processEvent({ event, mockDb })`, and inspect the returned database. The adapter
discards preload writes and applies the sequential pass to a copy. Use `createTestIndexer()` from
`envio` under `node:test` for native event routing, same-block discovery and indexed topic
filter tests, following `envio-routing.test.ts`.
A full sync is needed to validate chain data and SQL persistence.
