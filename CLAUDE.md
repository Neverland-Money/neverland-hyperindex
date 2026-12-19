# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

An [Envio HyperIndex](https://docs.envio.dev/) indexer for the Neverland DeFi protocol on **Monad mainnet (chain id 143)**. It ingests on-chain events, runs TypeScript handlers over them, and writes entities to Postgres exposed via a Hasura/Envio GraphQL API. It indexes an Aave-V3-style lending market, DUST tokenomics + veDUST (`DustLock`) voting escrow, a points/leaderboard system, NFT partnership multipliers, LP-position points, and a profile-item shop.

Runtime is Node **22.18.0** (`.nvmrc`), package manager **pnpm 10** (see `packageManager` in `package.json`). `dependencies` are only `envio` and `viem`.

## The codegen loop (read this first)

Three files are the source of truth, and they must stay in sync:

- **`config.yaml`** — which chains/contracts/events to index, start blocks, batch/reorg settings, and `field_selection`. Maps each contract to a `handler:` file.
- **`schema.graphql`** — the entity/enum definitions that become the DB tables and the GraphQL API.
- **`src/handlers/*.ts`** — the event-handler logic.

Envio 3.21.0 generates `.envio/types.d.ts` from `config.yaml` and `schema.graphql`.
The tracked `envio-env.d.ts` loads those bindings. Import types from `envio` and use
`indexer.onEvent` from `src/handlers/registry.ts` for registrations. Run `pnpm run codegen`
after either input changes. `pnpm run type-check` runs codegen before `tsc --noEmit`.
Chain 143 uses native `block_throttle: 10` to batch head queries. Catch-up can fetch
larger ranges.

## Common commands

```bash
pnpm install                       # install deps
pnpm run local:docker:up           # start local Postgres (Docker Desktop required)
pnpm run codegen                   # regenerate .envio/types.d.ts after config.yaml or schema.graphql edits
pnpm run dev                       # run local indexer with hot reload
pnpm run dev:restart               # clear local state and reindex from scratch
pnpm run type-check                # codegen + tsc --noEmit
pnpm run format / lint / lint:fix  # Biome (see biome.json)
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

The Husky pre-commit hook runs codegen, the source cleanliness check, formatting, lint,
type-checking and coverage. The only handler excluded from coverage in `.c8rc.json`
is `src/handlers/lp.ts`. CI checks formatting, lint and source cleanliness. See
`README.md` for production and staging commands.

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

Register new contracts with `indexer.contractRegister({ contract, event }, callback)` and `context.chain.<Contract>.add(address)` (e.g. `PoolAddressesProvider.ProxyCreated → Pool/PoolConfigurator`, `PoolConfigurator.ReserveInitialized → AToken/debt tokens`, `LeaderboardConfig.LPPoolConfigured → LP contracts`, `NFTPartnershipRegistry.PartnershipAdded → PartnerNFT`). A dynamically added contract is indexed **only from the triggering block onward — no backfill.** When history predates the registration event, statically bootstrap the address in `config.yaml`; Envio dedupes on `(contractName, address)`, so the later registration event becomes a harmless no-op. See `docs/isolated-pool-indexing.md`.

⚠️ Envio does **not** dedupe across _different_ contract names. Statically-configured NFT collections (`STATIC_NFT_COLLECTION_ADDRESSES` in `helpers/constants.ts`) must never be re-registered as the dynamic `PartnerNFT`, or each `Transfer` fires two handlers and double-counts NFT balances. Keep that list in sync with the static NFT entries in `config.yaml`.

### Entity keying (pool-parametric, DRY across markets)

The lending layer is written to support multiple Aave markets from the same handlers. Reserves/positions/points key by `${asset}-${poolId}` (poolId = `PoolAddressesProvider` address) and resolve token roles via per-token `SubToken` rows. This is why the isolated pools — `neverland-pendle-ausd` (shares the AUSD asset with canonical) and `neverland-pendle-shmon` (shares WMON) — coexist without collisions and their lending activity rolls into the **same** leaderboard automatically; scoring never filters by market. Each isolated market's `PoolAddressesProvider` is statically bootstrapped in `config.yaml` because neither is registered in the on-chain registry yet and dynamic registration is forward-only. Regression-pinned by `config-events.test.ts`; runbook in `docs/isolated-pool-indexing.md`.

### Leaderboard / points / settlement

Points scoring is epoch-based and pool-agnostic: `settlePointsForUser` walks a user's flat `UserReserveList` and aggregates into one `UserEpochStats` keyed `${user}:${epoch}`. Config-driven per-hour rates (deposit/borrow/LP/VP) live in `helpers/points.ts`; combined multipliers (NFT decay + VP tiers, capped) in `shared.ts` and `helpers/leaderboard.ts`. The `LeaderboardKeeper` contract drives on-chain settlement/sync events (`leaderboardKeeper.ts`). Some epoch-1 values are **bootstrapped** from `helpers/constants.ts` (`EPOCH_1_*_OVERRIDE`, `BOOTSTRAP_*`) rather than events; this is gated by `ENVIO_DISABLE_BOOTSTRAP`.

### LP points "eras" (cutovers)

The active LP-points pool has changed over time and is gated by block-number cutovers in `src/handlers/lp.ts` (`applyStaticLPPoolCutover`), using the `LP_*_CUTOVER_BLOCK`/`_TIMESTAMP` constants: UniswapV3 → UniswapV2 pair → Balancer AutoRange V3 → back to the UniswapV2 pair. All four LP contracts stay registered in `config.yaml`; the handler decides which era accrues points for a given block. `lp.ts` is large and coverage-excluded — tread carefully and lean on `lp-events.test.ts` / `lp-coverage.test.ts`.

Two different accrual engines run side by side, chosen by pool shape (`isFungibleLPPoolConfig`, i.e. `positionManager === pool`):

- **Concentrated range (Uniswap V3)** — per-swap fanout. `UniswapV3Pool.Swap` walks the pool's position index (`updatePositionsInRangeStatus`), and every mutation settles the touched position first (`settleLPPosition`). Accrual state lives on the position row itself (`lastInRangeTimestamp` / `accumulatedInRangeSeconds`); points come from `valueUsd x rate x in-range seconds`. There is no pool-wide growth header — `advanceLPPoolGrowth` returns immediately for these pools.
- **Fungible share (UniswapV2 pair, Balancer AutoRange)** — lazy scalar growth. One `LPPoolEpochGrowth.scalarGrowthX128` clock per pool per Tide, advanced in O(1), with each holder reading its share off a `UserLPEpochCursor` when touched.

### Event-only in production — no external RPC reads

`shouldUseEthCalls()` in `shared.ts` is **hardcoded to `false`**: Monad full nodes can't serve archive-style historic state, so handlers must never depend on external chain reads. A `viem` public client exists (`helpers/viem.ts`), but handler paths remain event-only even if external-call environment variables are set. Do not introduce handler logic that requires live `eth_call`. `DEBUG_LP_POINTS=true` enables verbose LP tracing.

## Handler map

`src/handlers/`: `config.ts` (addresses-provider registry, pool/configurator/vault discovery, EMode), `pool.ts` (lending events), `tokenization.ts` (aToken/debt-token balances), `rewards.ts` (RewardsController, DustToken, RevenueReward), `dustlock.ts` (veDUST locks), `leaderboard.ts` + `leaderboardKeeper.ts` (epochs, config, settlement), `nft.ts` (partnership multipliers), `lp.ts` (LP positions/points), `lpGrowth.ts` + `lpEntityHelpers.ts` (fungible-share LP growth clocks), `profileShop.ts`, `specialEditions.ts`, and `shared.ts` (the shared engine: caching, settlement, multipliers, protocol aggregation glue). `src/helpers/` holds pure logic (`math.ts` ray/wad, `points.ts`, `leaderboard.ts`, `uniswapV3.ts`, `protocolAggregation.ts`, `constants.ts`, `entityHelpers.ts`, `lpGrowthMath.ts`, `prefill.ts` (historic Tide prefill), `viem.ts`, `testnetTiers.ts`).

## Testing pattern

`src/__tests__/v3-test-helpers.ts` supplies the in-memory `TestHelpers` adapter.
It imports the handler modules, then looks up real handlers registered through
`src/handlers/registry.ts`. Only tests record callbacks (`NEVERLAND_TEST_ENV=1`).
Use `TestHelpers.MockDb.createMockDb()`, create a mock event, call
`processEvent({ event, mockDb })`, and inspect the returned database. The adapter
discards preload writes and applies the sequential pass to a copy. Use `createTestIndexer()` from
`envio` for native event routing and filter tests, following `envio-routing.test.ts`.
A full sync is needed to validate chain data and SQL persistence.
