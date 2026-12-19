# Neverland HyperIndex

HyperIndex for Neverland Protocol. This indexer tracks lending, rewards, NFT partnerships, leaderboards, and protocol configuration events to power analytics and product surfaces.

## Overview

The Neverland indexer provides real-time data aggregation for the Neverland DeFi protocol, including:

- **Lending Protocol**: Track supplies, borrows, interest rates, and reserve dynamics
- **Tokenomics**: Monitor DUST token emissions, veDUST voting escrow locks, and governance power
- **Rewards System**: Monitor reward distributions, emission schedules, and configuration history
- **NFT Partnerships**: Index partnership NFTs with static boost and geometric decay multipliers
- **Leaderboard**: Track user points, rankings, and competitive metrics
- **Protocol Configuration**: Capture parameter updates and governance changes

## Architecture

Built with [Envio HyperIndex](https://www.envio.dev/), this indexer leverages:

- **HyperSync**: Up to 2000x faster blockchain data access
- **PostgreSQL**: Reliable data storage with full query capabilities
- **GraphQL API**: Real-time querying interface for frontend applications
- **TypeScript**: Type-safe handlers and generated bindings

## Requirements

- Node.js 26.15.1 (see `.nvmrc`)
- pnpm 10 (use the version pinned by `packageManager` in `package.json`)
- Docker Desktop (for local development only)

## Quickstart

### Local Development

```bash
# Install dependencies
pnpm install

# Start local dependencies (Postgres and Hasura)
pnpm run local:docker:up

# Generate types and bindings
pnpm run codegen

# Start the indexer in development mode
pnpm run dev
```

### Environment Setup

Create a `.env` file in the project root (see `.env.example`):

```bash
# Required for HyperSync access (self-hosted only)
ENVIO_API_TOKEN=your-envio-api-token

# Optional: Custom RPC endpoint used by the current docker-compose files.
# HyperIndex V3 RPC sources should otherwise be configured in config.yaml.
# RPC_URL_143=https://rpc-mainnet.monadinfra.com

# Optional: Envio runtime settings
# ENVIO_TUI=false

# Optional: Logging
# LOG_LEVEL=debug
# METRICS_PORT=9090

# Optional: External read controls (both default off)
# ENVIO_ENABLE_EXTERNAL_CALLS=true  # master gate for all external calls
# ENVIO_ENABLE_ETH_CALLS=true       # opt-in to eth_call reads (also requires above)

# Optional: LP debug logging
# DEBUG_LP_POINTS=true
```

> **Note**: For production deployments to Envio's hosted service, environment variables are configured through the Envio dashboard instead of a `.env` file.

### Historical Keeper backfills

`ENVIO_KEEPER_FINAL_ONLY_FROM_EPOCH` is disabled when empty. A malformed non-empty
value fails loudly, and the floor must never be backdated merely because a Tide
is closed. Enable it only when every Tide from that floor forward has an archived
ceremony manifest proving that every active-phase raw Keeper user appears both in
the manifest users and in the indexed `UserEpochFinalization` rows after replay.
Set `ENVIO_LEADERBOARD_LIVE_EPOCH` to the current live Tide for the same replay.

## Common Scripts

### Development Commands

- `pnpm run codegen`: Generate Envio bindings and types from schema and config
- `pnpm run dev`: Run the local indexer with hot reload and keep its existing database
- `pnpm run dev:restart`: Clear local state and reindex from scratch
- `pnpm run start`: Start the indexer in production mode
- `pnpm run stop`: Stop the local environment and remove its database
- `pnpm run local:docker:up`: Start local Postgres and Hasura for development
- `pnpm run local:docker:down`: Stop local Postgres and Hasura

### Code Quality

Biome formats TypeScript under `src/`, ABI JSON, and root JSON and YAML files.
It lints TypeScript across the repository, including `scripts/`. The configuration
in `biome.json` excludes generated bindings, build output and lockfiles.

| Command | Purpose |
| --- | --- |
| `pnpm run format` | Apply Biome formatting |
| `pnpm run format:check` | Check formatting without writing files |
| `pnpm run lint` | Check TypeScript with Biome |
| `pnpm run lint:fix` | Apply safe Biome lint fixes |
| `pnpm run type-check` | Regenerate Envio bindings and run the TypeScript compiler |

### Testing

Run `pnpm run codegen` after changing the schema or config. Envio writes project
types to `.envio/types.d.ts`. Import types from `envio` and register events through
`src/handlers/registry.ts`. The test adapter in `src/__tests__/v3-test-helpers.ts`
runs those handlers against in-memory snapshots. The native routing tests in
`src/__tests__/envio-routing.test.ts` use [Envio's `createTestIndexer()`](https://docs.envio.dev/docs/HyperIndex/testing)
under `node:test` to simulate same-block discovery and indexed topic filters.
Use a full local sync to validate SQL persistence and data parity.

For one file, load the test environment before the handlers so production prefill
settings cannot affect the fixtures.

```bash
node --import tsx --import ./src/__tests__/test-env-preload.ts --test src/__tests__/pool-events.test.ts
```

- `pnpm run test:build`: Type-check handlers and tests without emitting files
- `pnpm run test`: Run the TypeScript tests directly with Node and `tsx`
- `pnpm run test:coverage`: Generate coverage report
- `pnpm run test:coverage:check`: Enforce 100% lines/functions/branches/statements

## Project Structure

```
neverland-hyperindex/
├── .github/                        # GitHub workflows and templates
├── .husky/                         # Git hooks
├── abis/                           # Contract ABIs
│   ├── helpers/                    # Utility contract ABIs
│   ├── leaderboard/                # Leaderboard contract ABIs
│   └── lending/                    # Lending protocol ABIs
├── src/
│   ├── __tests__/                  # Test suite (unit/integration/e2e)
│   ├── handlers/                   # Event handlers
│   │   ├── config.ts               # Protocol configuration events
│   │   ├── dustlock.ts             # Dust lock events
│   │   ├── leaderboard.ts          # Leaderboard and points events
│   │   ├── leaderboardKeeper.ts    # Leaderboard keeper/settlement events
│   │   ├── lp.ts                   # LP position tracking (Uniswap V3)
│   │   ├── nft.ts                  # NFT partnership events
│   │   ├── pool.ts                 # Lending protocol events
│   │   ├── rewards.ts              # Rewards distribution events
│   │   ├── shared.ts               # Shared handler utilities
│   │   └── tokenization.ts         # Tokenization events
│   ├── helpers/                    # Shared utilities
│   │   ├── constants.ts            # Constant values
│   │   ├── entityHelpers.ts        # Database entity helpers
│   │   ├── leaderboard.ts          # Leaderboard calculation logic
│   │   ├── math.ts                 # Mathematical operations (ray/wad)
│   │   ├── points.ts               # Points calculation logic
│   │   ├── protocolAggregation.ts  # Protocol-level aggregations
│   │   ├── uniswapV3.ts            # Uniswap V3 math helpers
│   │   └── viem.ts                 # Viem utilities
│   └── types/                      # TypeScript type definitions
│       └── shims.d.ts              # Type shims
├── .env.example                    # Environment variables template
├── .gitignore                      # Git ignore file
├── LICENSE                         # License file
├── README.md                       # Project documentation
├── config.yaml                     # Indexer configuration
├── package.json                    # Project dependencies and scripts
├── pnpm-workspace.yaml             # pnpm workspace configuration
├── schema.graphql                  # GraphQL schema definition
└── tsconfig.json                   # TypeScript configuration
```

## Configuration

### Network Configuration

Envio **3.21.0** reads `chains` in `config.yaml`. On Monad (143), `block_throttle: 10`
waits for ten new blocks before fetching near head. Catch-up can span larger ranges.
A fixed `end_block` flushes the last partial range. Throughput and requests per minute
still vary with block time, reorgs and contract discovery. See [deployment](DEPLOYMENT.md)
for patch retirement and verification.

The indexer is configured to track Neverland Protocol on Monad. Update `config.yaml` to:

- Add new contracts or events
- Adjust start blocks, batch sizes, and reorg depth
- Configure multiple networks (for multichain support)
- Add `chains[].rpc` fallback or realtime sources when needed

### Schema Updates

When modifying `schema.graphql`:

1. Run `pnpm run codegen` to regenerate types
2. Update handlers to use new entities
3. Run tests to ensure compatibility

## Deployment

### Envio Hosted Service (Recommended)

1. **Connect GitHub Repository**
   - Install the Envio Deployments GitHub App
   - Select your repository and configure deployment branch

2. **Configure Environment Variables**
   - Navigate to the Envio dashboard
   - Add required environment variables (prefixed with `ENVIO_`)
   - No need for `ENVIO_API_TOKEN` - provided automatically

3. **Deploy**

   ```bash
   git push origin main  # Triggers automatic deployment
   ```

4. **Monitor**
   - View deployment status in the Envio Explorer
   - Check logs and sync status in real-time

### Self-Hosting

For an existing V2 deployment, follow the [V3 migration runbook](DEPLOYMENT.md#migrate-from-v2-to-v3)
before pulling this release. Replay into a separate checkout with an empty database
and isolated Hasura metadata. Keep V2 serving until validation and cutover.

#### Architecture

The self-hosted stack includes:

- **PostgreSQL 16**: Data storage with persistent volumes
- **Hasura GraphQL Engine**: Auto-generated GraphQL API layer
- **Envio Indexer**: Event processing and data aggregation
- **Cloudflare Tunnel** (optional): Secure external access without exposing ports

#### Quick Start for a New Installation

Use these commands only for an empty stack. Running them on the active V2
checkout would reuse its database and Hasura metadata.

1. **Create environment file** (`.env`):

```bash
# Required
ENVIO_API_TOKEN=your-envio-api-token

# Database credentials
POSTGRES_USER=postgres
POSTGRES_PASSWORD=your-secure-password
POSTGRES_DB=envio

# Hasura admin secret
HASURA_ADMIN_SECRET=your-admin-secret

# RPC endpoint (optional, defaults to public Monad RPC)
# This is consumed by the current docker-compose files. Prefer config.yaml
# `chains[].rpc` for new HyperIndex V3 RPC source configuration.
RPC_URL_143=https://rpc-mainnet.monadinfra.com

# Cloudflare Tunnel token (optional, for external access)
CLOUDFLARE_TUNNEL_TOKEN=your-tunnel-token

# Optional: Feature flags
ENVIO_ENABLE_EXTERNAL_CALLS=false
ENVIO_ENABLE_ETH_CALLS=false
DEBUG_LP_POINTS=false

# Optional: Logging
LOG_LEVEL=info
METRICS_PORT=9090
```

2. **Deploy production stack**:

```bash
docker compose -f docker-compose.prod.yml up -d
```

3. **Verify deployment**:

```bash
# Check service health
docker compose -f docker-compose.prod.yml ps

# View logs
docker compose -f docker-compose.prod.yml logs -f indexer

# Access Hasura console (local only)
open http://localhost:8080/console
```

#### Staging Environment

For testing before production deployment:

```bash
# Deploy staging (uses separate database and ports)
docker compose -f docker-compose.staging.yml up -d

# Staging runs on:
# - PostgreSQL: port 5433
# - Hasura: port 8081
# - Metrics: port 9091
```

#### Service Endpoints

**Production:**

- GraphQL API: `http://localhost:8080/v1/graphql`
- Hasura Console: `http://localhost:8080/console`
- Metrics: `http://localhost:9090`
- PostgreSQL: `localhost:5432`

**Staging:**

- GraphQL API: `http://localhost:8081/v1/graphql`
- Hasura Console: `http://localhost:8081/console`
- Metrics: `http://localhost:9091`
- PostgreSQL: `localhost:5433`

#### External Access with Cloudflare Tunnel

For secure public access without exposing ports:

1. Create a Cloudflare Tunnel in your Cloudflare dashboard
2. Configure tunnel to route to `http://hasura:8080`
3. Add `CLOUDFLARE_TUNNEL_TOKEN` to `.env`
4. Tunnel automatically starts with the stack

#### Persistent Data

Data is stored in Docker volumes:

- `postgres_data`: Database files
- `node_modules`: Cached dependencies
- `pnpm_store`: pnpm package cache

To backup database:

```bash
docker exec neverland-postgres pg_dump -U postgres envio > backup.sql
```

To restore:

```bash
cat backup.sql | docker exec -i neverland-postgres psql -U postgres envio
```

#### Updating the Indexer

Use this path only for compatible V3 updates that require no replay, with
Postgres and Hasura already running. For V2, follow the
[isolated migration](DEPLOYMENT.md#migrate-from-v2-to-v3).

```bash
# Pull latest code
git pull origin main

# Reload the bind-mounted source and preserve the database
docker compose -f docker-compose.prod.yml up -d --no-deps --force-recreate indexer

# View startup logs
docker compose -f docker-compose.prod.yml logs -f indexer
```

#### Full Reset (Clean Resync)

To resync from genesis:

```bash
# Stop services
docker compose -f docker-compose.prod.yml down

# Remove database volume (WARNING: deletes all indexed data)
docker volume rm neverland-envio_postgres_data

# Restart
docker compose -f docker-compose.prod.yml up -d
```

#### Troubleshooting

**Indexer not starting:**

```bash
# Check logs
docker compose -f docker-compose.prod.yml logs indexer

# Verify Hasura is healthy
docker compose -f docker-compose.prod.yml ps hasura

# Check database connection
docker exec neverland-postgres psql -U postgres -d envio -c "SELECT 1"
```

**Slow sync performance:**

- Verify `ENVIO_API_TOKEN` is set correctly
- Check RPC endpoint latency
- Monitor system resources (CPU, RAM, disk I/O)
- Review `LOG_LEVEL=debug` for bottlenecks

**Out of memory:**

- Increase Docker memory limit (Settings → Resources)
- Monitor `envio_source_request_total` by method and tune `block_throttle` for head batching

### Per-market aggregates and history

`PoolStats` carries one row per market (keyed by `PoolAddressesProvider` address)
and `PoolStatsSnapshot` is its time series, the per-market analogue of
`ProtocolStatsSnapshot`. Both are queried for the per-market breakdown (Global
Markets, Isolated Pendle AUSD, Isolated Pendle shMON) rather than the all-pool
grand total that `ProtocolStats` holds.

Two things to know before querying them:

- `totalRevenueUsd` / `supplyRevenueUsd` / `protocolRevenueUsd` on `PoolStats` are
  **cumulative since genesis**, matching the `ProtocolStats` trio. Any window
  (24h, 7d, MTD) is the difference between two `PoolStatsSnapshot` rows, not a
  sum of rows. The per-pool rows sum back to the `ProtocolStats` total only on an
  index built from genesis — see the reindex note below.
- `utilizationRate` is debt divided by available cash plus debt, or zero for an
  empty market. A reserve values its scaled debt at the latest borrow index
  from either a debt token event or `ReserveDataUpdated`. Its cash balance is
  `availableLiquidity`. Pools and the protocol use the booked USD totals
  `borrowsE8` and `availableE8`. These can lag a reserve index update until the
  next debt event. The same rules apply to history. Reindex to refresh past rates.

As with the entities below, historical rows only exist after a reindex from the
release that introduced them.

### GoldSky charts-subgraph replacement entities

`ReserveTx` (unified per-reserve transaction feed) and `ReserveRateSnapshot`
(hourly rate buckets) are first-class indexer entities written by the
Supply/RedeemUnderlying/Borrow/Repay/LiquidationCall and ReserveDataUpdated
handlers — the migrated `neverland-app` Pro feed and APR charts query them
directly. Historical rows only exist after a reindex from the release that
introduced them. For the V3 cutover, use the [isolated migration](DEPLOYMENT.md#migrate-from-v2-to-v3).

## Querying the Indexer

Once deployed, query your indexed data using GraphQL:

```graphql
query {
  ProtocolStats(where: { id: { _eq: "1" } }) {
    tvlUsd
    suppliesUsd
    borrowsUsd
    totalRevenueUsd
    updatedAt
  }
}

query {
  LeaderboardState {
    currentEpochNumber
    isActive
  }
  UserEpochStats(where: { epochNumber: { _eq: "1" } }, order_by: { totalPoints: desc }, limit: 10) {
    user_id
    totalPoints
    lpPoints
    depositPoints
    borrowPoints
    rank
    lastUpdatedAt
  }
  LeaderboardBlacklist(where: { isBlacklisted: { _eq: true } }) {
    user_id
    lastUpdate
  }
}

query {
  LPPoolConfig(where: { pool: { _eq: "0x..." } }) {
    pool
    token0
    token1
    fee
    lpRateBps
    isActive
  }
  LPPoolState(where: { pool: { _eq: "0x..." } }) {
    currentTick
    token0Price
    token1Price
    lastUpdate
  }
  LPPoolFeeStats(where: { pool: { _eq: "0x..." } }) {
    volumeUsd24h
    feesUsd24h
    feeAprBps
    lastUpdate
  }
  UserLPPosition(where: { user_id: { _eq: "0x..." } }) {
    tokenId
    pool
    isInRange
    valueUsd
    lastSettledAt
  }
}

query {
  # Get all active NFT partnerships with multiplier configuration
  NFTPartnership(where: { active: { _eq: true } }) {
    id
    collection
    name
    active
    staticBoostBps # null = decay, 0 = decay, >0 = static boost (e.g., 2000 = 20%)
    startTimestamp
    endTimestamp
  }

  # Get decay configuration for collections without static boost
  NFTMultiplierConfig(where: { id: { _eq: "current" } }) {
    firstBonus # First NFT bonus (e.g., 1000 = 10%)
    decayRatio # Decay ratio (e.g., 9000 = 90% of previous)
    lastUpdate
  }

  # Get user's NFT holdings and calculated multiplier
  UserLeaderboardState(where: { id: { _eq: "0x..." } }) {
    nftCount
    nftMultiplier # Combined static + decay multiplier
    vpMultiplier
    combinedMultiplier # (nftMultiplier * vpMultiplier) / 10000, capped at 100000
    votingPower
    lifetimePoints
  }

  # Get user's specific NFT ownership
  UserNFTOwnership(where: { user_id: { _eq: "0x..." }, hasNFT: { _eq: true } }) {
    partnership_id
    balance
    hasNFT
    lastCheckedAt
  }
}
```

## Monitoring and Debugging

### Local Development

- Access the GraphQL Playground at `http://localhost:4000/graphql`
- View database logs in the console
- Use `context.log()` in handlers for custom logging
- Enable `DEBUG_LP_POINTS=true` for verbose LP point tracing

### Production

- Monitor deployment health in the Envio dashboard
- Set up alerts for failures or performance issues
- Use IP whitelisting for additional security

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Ensure `pnpm run test:coverage:check` passes
5. Submit a pull request

## Quality Gates

This project maintains high code quality standards:

- **Pre-commit hooks**: Enforce code generation cleanliness, formatting, linting, type checks, and the coverage gate
- **CI**: Enforce formatting, linting, type checks, and generated-source cleanliness
- **Test Coverage**: Require 100% statements, branches, functions, and lines for included sources; `src/handlers/lp.ts` is the sole executable coverage exception
- **Type Safety**: Strict TypeScript configuration

## Troubleshooting

### Common Issues

**Indexer not starting:**

- Check Node.js and pnpm versions
- Verify Docker is running (for local development)
- Ensure `.env` file is properly configured

**Missing data after deployment:**

- Verify the starting block number
- Check if contracts are correctly configured
- Review handler logic for data processing

**Performance issues:**

- Adjust `full_batch_size` in config.yaml
- Optimize handler logic
- Consider using unordered multichain mode

### Getting Help

- Join the [Envio Discord](https://discord.gg/envio) for community support
- Check the [Envio Documentation](https://docs.envio.dev/)
- Review existing issues in the repository

## License

See `LICENSE` for licensing information.
