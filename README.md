<p>
  <a id="readme-top"></a>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/hero-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/hero-light.svg">
    <img src=".github/assets/hero-light.svg" alt="Neverland HyperIndex: the Envio indexer for Neverland on Monad, with the Neverland stars and a schematic GraphQL query panel" width="100%">
  </picture>
</p>

<p>
  <a href="./README.md"><img src="https://img.shields.io/badge/Neverland%20HyperIndex-v2.0.0%20%C2%B7%20Envio%203.21%20%C2%B7%20Monad%20143-1C4192?style=for-the-badge&labelColor=4B1F7A" alt="Neverland HyperIndex v2.0.0 · Envio 3.21 · Monad 143"></a>
</p>

<p>
  <img src="https://img.shields.io/badge/TypeScript-%234B1F7A.svg?style=for-the-badge&logo=typescript&logoColor=white" height="22" alt="TypeScript"/>
  <img src="https://img.shields.io/badge/GraphQL-%234B1F7A.svg?style=for-the-badge&logo=graphql&logoColor=white" height="22" alt="GraphQL"/>
  <img src="https://img.shields.io/badge/Hasura-%234B1F7A.svg?style=for-the-badge&logo=hasura&logoColor=white" height="22" alt="Hasura"/>
  <img src="https://img.shields.io/badge/PostgreSQL-%234B1F7A.svg?style=for-the-badge&logo=postgresql&logoColor=white" height="22" alt="PostgreSQL"/>
  <br>
  <img src="https://img.shields.io/badge/Node.js-%234B1F7A.svg?style=for-the-badge&logo=node.js&logoColor=white" height="22" alt="Node.js"/>
  <img src="https://img.shields.io/badge/pnpm-%234B1F7A.svg?style=for-the-badge&logo=pnpm&logoColor=white" height="22" alt="pnpm"/>
  <img src="https://img.shields.io/badge/Docker-%234B1F7A.svg?style=for-the-badge&logo=docker&logoColor=white" height="22" alt="Docker"/>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-BUSL--1.1-1C4192?style=for-the-badge&labelColor=4B1F7A" height="22" alt="License: BUSL-1.1"/></a>
</p>

<p>
  <a href="#what-it-indexes"><b>Data</b></a> ·
  <a href="#how-it-works"><b>How it works</b></a> ·
  <a href="#query-the-data"><b>Query</b></a> ·
  <a href="#quick-start"><b>Quick start</b></a> ·
  <a href="#development"><b>Development</b></a> ·
  <a href="#documentation"><b>Docs</b></a> ·
  <a href="#license-and-notices"><b>License</b></a>
</p>

The Envio HyperIndex indexer for Neverland on Monad: lending markets, DUST and veDUST, Tides and leaderboard points, NFT partnerships, LP points, and the profile shop.

This repository contains the event configuration, GraphQL schema and TypeScript handlers that turn Neverland's on-chain events on Monad mainnet (chain 143) into queryable data. The indexer writes to PostgreSQL, and Hasura serves the result as a GraphQL API for analytics and product surfaces such as markets, charts, positions and the leaderboard.

## What it indexes

| Area                      | What you can query                                                                                                                                                                                                                            |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Lending markets           | Reserves, rates, caps and E-Mode; supplies, withdrawals, borrows, repayments, liquidations and flash loans; each user's positions. Covers the markets in Neverland's on-chain registry and the isolated Pendle AUSD and Pendle shMON markets. |
| Market and protocol stats | TVL, supplies, borrows, utilization and revenue per market and for the whole protocol, with time series, a per-reserve transaction feed and hourly rate history.                                                                              |
| DUST and veDUST           | DUST transfers, veDUST locks with merges, splits and withdrawals, revenue rewards, emissions, self-repaying loans and user vaults.                                                                                                            |
| Tides and points          | Leaderboard epochs (Tides), each user's points by source, voting-power tiers, multipliers, Keeper settlements and lifetime totals.                                                                                                            |
| NFT partnerships          | Partner collections, holdings and their static or decaying boosts, plus special-edition boosts.                                                                                                                                               |
| LP points                 | LP positions, in-range status, and pool fee and volume stats across the Uniswap V3, Uniswap V2 and Balancer AutoRange eras.                                                                                                                   |
| Profile shop              | Shop items and prices, purchases, gifts and each user's inventory.                                                                                                                                                                            |

> [!TIP]
> Send queries to the public endpoint at `https://index.neverland.money/v1/graphql`, or [run the indexer locally](#quick-start) and explore the data in the Hasura console.

## How it works

```mermaid
flowchart LR
  chain["Monad<br/>Neverland contracts"]
  hypersync["HyperSync<br/>event stream"]
  subgraph indexer [Indexer]
    direction TB
    config["config.yaml<br/>contracts and events"]
    handlers["TypeScript handlers<br/>positions, points, aggregates"]
  end
  postgres["PostgreSQL<br/>schema.graphql entities"]
  hasura["Hasura<br/>GraphQL API"]
  clients["Apps, dashboards<br/>and your queries"]
  chain --> hypersync
  hypersync --> handlers
  config --> handlers
  handlers --> postgres
  postgres --> hasura
  hasura --> clients

  classDef step fill:#12002C,stroke:#862FE2,stroke-width:2px,color:#F5F5F7
  class chain,hypersync,config,handlers,postgres,hasura,clients step
  style indexer fill:none,stroke:#862FE2,stroke-width:1.5px,stroke-dasharray:4 3,color:#862FE2
  linkStyle default stroke:#862FE2,stroke-width:2px
```

Envio's HyperSync streams the events that `config.yaml` lists; Envio cites it as up to 2000x faster than standard RPC. The handlers in `src/handlers/` turn each event into the entities defined in `schema.graphql`, Envio writes them to PostgreSQL, and Hasura generates the GraphQL API from those tables.

The handlers read events only, never live contract state, because Monad full nodes cannot serve archive-style historic state. New markets, tokens, LP pools and partner collections are picked up from on-chain registration events. Every reserve and position is keyed by asset and market, so the isolated Pendle markets share assets with the main market without collisions, and activity in every market counts toward the same leaderboard.

Settled Tides 1–11 load from committed files in `data/`, so a rebuild keeps their published scores, and later Tides are computed from events. [Deployment](./DEPLOYMENT.md#2-prefill-with-or-without) explains this prefill, and [AGENTS.md](./AGENTS.md) covers the handler architecture.

## Query the data

| Endpoint               | URL                                        |
| ---------------------- | ------------------------------------------ |
| Production             | `https://index.neverland.money/v1/graphql` |
| Local (`pnpm run dev`) | `http://localhost:8080/v1/graphql`         |

Send a GraphQL `POST` request; requests without credentials use Hasura's read-only `public` role. A few conventions apply throughout:

- Every entity in [`schema.graphql`](./schema.graphql) is a root query field, with `<Entity>_by_pk(id:)` for a single row. Filter with `where`, sort with `order_by`, and page with `limit` and `offset`. The production API has no `_aggregate` fields, so count rows on the client.
- Addresses are lowercase hex strings. A market's ID is its `PoolAddressesProvider` address, a reserve is `<asset>-<market>`, a user's Tide stats are `<user>:<tide>`, and an NFT holding is `<user>:<collection>`. Singletons use fixed IDs: `ProtocolStats` is `"1"`, `LeaderboardState` and `NFTMultiplierConfig` are `"current"`, and `LeaderboardConfig` is `"global"`.
- `BigInt` fields arrive as JSON numbers that can exceed JavaScript's safe integer range, so parse responses with a big-number-aware JSON parser before doing math.
- `*Usd` fields are floats in US dollars. `*E8` fields and the LP USD fields (`valueUsd`, `totalValueUsd`, `volumeUsd24h`, `feesUsd24h`) are USD × 10⁸. Points use 18 decimals, `*Bps` multipliers use 10,000 = 1x, and rates such as `liquidityRate` and `*Ray` fields are annual rates in ray (10²⁷). Token amounts are raw units of the token's `decimals`, and timestamps are Unix seconds.

### Protocol and market totals

```graphql
query Markets {
  ProtocolStats_by_pk(id: "1") {
    tvlUsd
    suppliesUsd
    borrowsUsd
    utilizationRate
    totalRevenueUsd
    uniqueUsers
    updatedAt
  }
  PoolStats(order_by: { tvlUsd: desc }) {
    id
    tvlUsd
    borrowsUsd
    utilizationRate
    totalRevenueUsd
    reserveCount
  }
}
```

Each `PoolStats.id` is a market's `PoolAddressesProvider` address.

### Reserves in a market

```graphql
query Reserves($market: String!) {
  Reserve(
    where: { pool_id: { _eq: $market }, isListed: { _eq: true }, isDropped: { _eq: false } }
    order_by: { symbol: asc }
  ) {
    id
    symbol
    decimals
    priceInUsd
    liquidityRate
    variableBorrowRate
    utilizationRate
    availableLiquidity
    totalCurrentDebt
    supplyCap
    borrowCap
  }
}
```

Pass a `PoolStats.id` as `market`.

### Tide leaderboard

```graphql
query TideLeaderboard($tide: numeric!) {
  LeaderboardState_by_pk(id: "current") {
    currentEpochNumber
    isActive
  }
  UserEpochStats(
    where: { epochNumber: { _eq: $tide } }
    order_by: { totalPointsWithMultiplier: desc }
    limit: 10
  ) {
    user_id
    totalPointsWithMultiplier
    totalPoints
    depositPoints
    borrowPoints
    lpPoints
    totalMultiplierBps
  }
}
```

Rank users by `totalPointsWithMultiplier`; the `rank` field is not populated.

### One wallet

```graphql
query Wallet($user: String!) {
  UserLeaderboardState_by_pk(id: $user) {
    lifetimePoints
    votingPower
    nftMultiplier
    specialEditionMultiplier
    vpMultiplier
    combinedMultiplier
  }
  UserReserve(where: { user_id: { _eq: $user } }) {
    reserve_id
    currentATokenBalance
    currentDebt
    usageAsCollateralEnabledOnUser
  }
  DustLockToken(where: { owner: { _eq: $user } }) {
    id
    lockedAmount
    end
    isPermanent
  }
}
```

Pass the wallet address in lowercase. Position balances reflect the last indexed event for each position.

<details>
<summary><b>More examples: history, NFT partnerships, LP points, leaderboard settings and the shop</b></summary>

```graphql
query ReserveHistory($reserve: String!, $since: Int!) {
  ReserveRateSnapshot(
    where: { reserve: { _eq: $reserve }, hourStart: { _gte: $since } }
    order_by: { hourStart: asc }
  ) {
    hourStart
    liquidityAPRRay
    borrowAPRRay
  }
  ReserveTx(where: { reserve: { _eq: $reserve } }, order_by: { timestamp: desc }, limit: 20) {
    kind
    user
    amount
    timestamp
    txHash
  }
}

query MarketHistory($market: String!, $since: Int!) {
  PoolStatsSnapshot(
    where: { pool_id: { _eq: $market }, timestamp: { _gte: $since } }
    order_by: { timestamp: asc }
  ) {
    timestamp
    tvlUsd
    borrowsUsd
    utilizationRate
    totalRevenueUsd
  }
}

query Partnerships($user: String!) {
  NFTPartnership(where: { active: { _eq: true } }) {
    collection
    name
    staticBoostBps
    startTimestamp
    endTimestamp
  }
  NFTMultiplierConfig_by_pk(id: "current") {
    firstBonus
    decayRatio
  }
  UserNFTOwnership(where: { user_id: { _eq: $user }, hasNFT: { _eq: true } }) {
    partnership_id
    balance
    lastCheckedAt
  }
}

query LPPoints($user: String!) {
  LPPoolConfig(where: { isActive: { _eq: true } }) {
    pool
    positionManager
    token0
    token1
    fee
    lpRateBps
  }
  LPPoolState {
    pool
    currentTick
    token0Price
    token1Price
    lastUpdate
  }
  LPPoolFeeStats {
    pool
    volumeUsd24h
    feesUsd24h
    feeAprBps
  }
  UserLPPosition(where: { user_id: { _eq: $user } }) {
    tokenId
    pool
    isInRange
    valueUsd
    lastSettledAt
  }
}

query LeaderboardSettings {
  LeaderboardConfig_by_pk(id: "global") {
    depositRateBps
    borrowRateBps
    vpRateBps
    lpRateBps
    cooldownSeconds
  }
  VotingPowerTier(where: { isActive: { _eq: true } }, order_by: { tierIndex: asc }) {
    tierIndex
    minVotingPower
    multiplierBps
  }
  LeaderboardBlacklist(where: { isBlacklisted: { _eq: true } }) {
    user_id
    lastUpdate
  }
}

query Shop($user: String!) {
  ProfileShopItem(where: { available: { _eq: true } }, order_by: { price: asc }) {
    itemSlug
    category
    price
    totalQuantityPurchased
  }
  ProfileShopUserItem(where: { user_id: { _eq: $user } }) {
    itemSlug
    category
    permanentOwned
    consumableQuantity
  }
}
```

</details>

## Reading the data

**Market aggregates and history.** `ProtocolStats` holds the total across all markets. `PoolStats` holds one row per market, such as the main market and the isolated Pendle AUSD and Pendle shMON markets, and `PoolStatsSnapshot` and `ProtocolStatsSnapshot` are their time series.

- `totalRevenueUsd`, `supplyRevenueUsd` and `protocolRevenueUsd` are cumulative since genesis. A window such as 24 hours, 7 days or month to date is the difference between two snapshot rows, not a sum of rows. The per-market rows add up to the `ProtocolStats` total only on an index built from genesis.
- A snapshot is written for each second in which a market saw activity, so the series is sparse. For a daily or weekly series, take the last row at or before each period boundary and carry it forward. Summing the rows inside a period reads zero on a quiet day.
- `utilizationRate` is debt divided by available cash plus debt, or zero for an empty market. A reserve values its scaled debt at the latest borrow index from either a debt token event or `ReserveDataUpdated`, and its cash balance is `availableLiquidity`. Markets and the protocol use the booked USD totals `borrowsE8` and `availableE8`, which can lag a reserve index update until the next debt event. History follows the same rules, and only a reindex refreshes past rates.

**Charts and transaction feeds.** `ReserveTx` is one feed of supplies, withdrawals (`RedeemUnderlying`), borrows, repayments and liquidations per reserve. Its `reserve` field is the plain `<asset>-<market>` string, so you can filter and page without joins, and a liquidation attaches to the debt reserve with the liquidator as `counterparty`. `ReserveRateSnapshot` keeps hourly last-value buckets of reserve rates, and hours without events have no bucket. Both replace the GoldSky charts subgraph, and the Neverland app's Pro feed and APR charts query them directly. Historical rows for these entities and the per-market stats exist only on an index rebuilt from the release that introduced them.

**Points and multipliers.** Points accrue per Tide from deposits, borrows, voting power and LP positions at configured hourly rates, plus daily action bonuses. `UserEpochStats` holds one row per user per Tide, and `UserPoints` and `UserLeaderboardState.lifetimePoints` hold lifetime totals. Tides 1–11 are frozen: their scores come from the committed files in `data/`.

- Multipliers are basis points, where 10,000 = 1x.
- An NFT collection with a positive `staticBoostBps` adds that fixed boost, for example 2,000 for +20%. The other collections share a decay series: the first adds `firstBonus` (for example 1,000 for +10%), and each next one adds the previous bonus × `decayRatio` / 10,000 (for example 9,000 for 90% of the previous). The NFT multiplier is capped at 50,000.
- `combinedMultiplier` is `nftMultiplier` + `specialEditionMultiplier` + `vpMultiplier` − 20,000, clamped between 10,000 (1x) and 100,000 (10x).

## Quick start

Use Node 26.15.1 from [`.nvmrc`](./.nvmrc), pnpm 10.34.10 from `package.json#packageManager`, and Docker for the local database. Node 25 and later do not bundle Corepack, so install pnpm directly:

```bash
nvm use
npm install -g pnpm@10.34.10
pnpm install
cp .env.example .env
```

Set `ENVIO_API_TOKEN` in `.env` for HyperSync access, or rely on the Envio CLI login. The [environment reference](./DEPLOYMENT.md#3-environment) covers every variable. Then start the indexer:

```bash
pnpm run local:docker:up   # local Postgres and Hasura
pnpm run codegen           # generate types from config.yaml and schema.graphql
pnpm run dev               # index with hot reload
```

`pnpm run dev` keeps the local database between runs, and `pnpm run dev:restart` clears it and reindexes from scratch. While it runs, the Hasura console is at `http://localhost:8080` (admin secret `testing`) and the GraphQL API at `http://localhost:8080/v1/graphql`. A full sync from the configured start blocks takes a while. Set `DEBUG_LP_POINTS=true` for verbose LP point tracing.

## Development

| Command                                          | Purpose                                                          |
| ------------------------------------------------ | ---------------------------------------------------------------- |
| `pnpm run codegen`                               | Generate Envio types from `config.yaml` and `schema.graphql`.    |
| `pnpm run dev`                                   | Run the indexer locally with hot reload, keeping its database.   |
| `pnpm run dev:restart`                           | Clear local state and reindex from scratch.                      |
| `pnpm run start`                                 | Start the indexer in production mode.                            |
| `pnpm run stop`                                  | Stop the local environment and remove its database.              |
| `pnpm run local:docker:up` / `local:docker:down` | Start or stop local Postgres and Hasura.                         |
| `pnpm run type-check`                            | Regenerate the Envio bindings, then run the TypeScript compiler. |
| `pnpm run format` / `format:check`               | Apply or check Biome formatting.                                 |
| `pnpm run lint` / `lint:fix`                     | Check TypeScript with Biome, or apply safe fixes.                |
| `pnpm run test`                                  | Run the tests with Node's test runner and `tsx`.                 |
| `pnpm run test:build`                            | Type-check handlers and tests without emitting files.            |
| `pnpm run test:coverage`                         | Generate a coverage report.                                      |
| `pnpm run test:coverage:check`                   | Enforce 100% lines, functions, branches and statements.          |

Biome formats TypeScript under `src/`, ABI JSON, and root JSON and YAML files, and it lints TypeScript across the repository, including `scripts/`. `biome.json` excludes generated bindings, build output and lockfiles.

Tests run the real handlers against in-memory snapshots, and the native routing tests use [Envio's `createTestIndexer()`](https://docs.envio.dev/docs/HyperIndex/testing). To run one file, load the test environment first so local prefill settings cannot affect the fixtures:

```bash
node --import tsx --import ./src/__tests__/test-env-preload.ts --test src/__tests__/pool-events.test.ts
```

After changing `schema.graphql` or `config.yaml`, run `pnpm run codegen`, update the handlers, and rerun the tests. A full local sync is the way to validate SQL persistence and data parity.

| Path                                                    | Contents                                                                   |
| ------------------------------------------------------- | -------------------------------------------------------------------------- |
| `config.yaml`                                           | Chain, contracts, events, start blocks and the handler for each contract.  |
| `schema.graphql`                                        | The entities and enums behind the database tables and the GraphQL API.     |
| `src/handlers/`                                         | Event handlers by domain, plus the shared settlement and caching engine.   |
| `src/helpers/`                                          | Pure logic: ray and wad math, points, Uniswap V3 math, prefill, constants. |
| `src/__tests__/`                                        | Test suites, fixtures and the in-memory test adapter.                      |
| `abis/`                                                 | Contract ABIs for lending, leaderboard, helpers, Uniswap and Balancer.     |
| `data/`                                                 | Frozen Tide files and the prefill snapshot.                                |
| `scripts/`                                              | Tide export and verification, parity checks and operator helpers.          |
| `docker-compose.prod.yml`, `docker-compose.staging.yml` | Self-hosted production and staging stacks.                                 |

To contribute, fork the repository, create a feature branch, and open a pull request once `pnpm run test:coverage:check` passes. The Husky pre-commit hook runs codegen, the source cleanliness check, formatting, lint, type-checking and the coverage gate, and CI checks formatting, lint, types and source cleanliness. Sources under `src/` need 100% statement, branch, function and line coverage, with `src/handlers/lp.ts` as the only excluded handler, and TypeScript runs in strict mode. [`AGENTS.md`](./AGENTS.md) describes the architecture and working conventions.

## Documentation

| Guide                                        | Read it for                                                                                  |
| -------------------------------------------- | -------------------------------------------------------------------------------------------- |
| [Deployment](./DEPLOYMENT.md)                | Self-hosting, blue/green migration, prefill, staging, verification and troubleshooting.      |
| [Environment](./DEPLOYMENT.md#3-environment) | Every variable for local, self-hosted and hosted deployments.                                |
| [Changelog](./CHANGELOG.md)                  | Notable changes and their data impact.                                                       |
| [AGENTS.md](./AGENTS.md)                     | Architecture, the codegen loop, quality gates, Tide rules, handler map and testing patterns. |
| [schema.graphql](./schema.graphql)           | Every entity and field in the API.                                                           |
| [Envio HyperIndex](https://docs.envio.dev/)  | The indexing framework, configuration and CLI.                                               |

For help, ask framework questions in [Envio's Discord](https://discord.gg/envio), protocol questions in [Neverland's Discord](https://discord.com/invite/neverland), or check this repository's [issues](https://github.com/Neverland-Money/neverland-hyperindex/issues).

## License and notices

See [LICENSE](./LICENSE) for the Business Source License 1.1 terms. The Additional Use Grant permits non-commercial use and excludes production deployment outside the Neverland Foundation without written permission. The Change License is MIT, effective on the Change Date of December 27, 2028. Alternative licensing inquiries can be sent to `legal@neverland.money`. Files generated by Envio HyperIndex are covered by the HyperIndex EULA, which requires credit to HyperIndex. ABIs under `abis/`, including Aave v3 interfaces, keep their upstream licenses, and dependencies keep their own licenses and notices.

<p>
  <a href="https://neverland.money"><img src="https://img.shields.io/badge/Website-neverland.money-1C4192?style=for-the-badge&labelColor=4B1F7A&logo=safari&logoColor=white" height="22" alt="Website"/></a>
  <a href="https://app.neverland.money"><img src="https://img.shields.io/badge/App-app.neverland.money-1C4192?style=for-the-badge&labelColor=4B1F7A&logo=ethereum&logoColor=white" height="22" alt="App"/></a>
  <a href="https://discord.com/invite/neverland"><img src="https://img.shields.io/badge/Discord-Join%20Server-1C4192?style=for-the-badge&labelColor=4B1F7A&logo=discord&logoColor=white" height="22" alt="Discord"/></a>
  <a href="https://x.com/Neverland_Money"><img src="https://img.shields.io/badge/X-%40Neverland__Money-1C4192?style=for-the-badge&labelColor=4B1F7A&logo=x&logoColor=white" height="22" alt="X"/></a>
</p>

<p><sub><a href="#readme-top">Back to top</a></sub></p>
