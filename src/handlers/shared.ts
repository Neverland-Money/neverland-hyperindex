/**
 * Shared helper functions used across all event handlers
 */

import {
  AUSD_ADDRESS,
  BASIS_POINTS,
  isPointAccrualBlacklisted,
  DEFAULT_BORROW_RATE_BPS,
  DEFAULT_COOLDOWN_SECONDS,
  DEFAULT_DEPOSIT_RATE_BPS,
  DUST_LOCK_START_BLOCK,
  EARNAUSD_ADDRESS,
  LEADERBOARD_START_BLOCK,
  MAX_COMBINED_MULTIPLIER,
  MAX_MULTIPLIER,
  MAX_SCHEDULED_TRANSITIONS,
  MAX_VP_MULTIPLIER,
  MAX_VP_TIERS,
  POINTS_SCALE,
  SECONDS_PER_DAY,
  USDC_ADDRESS,
  USDT0_ADDRESS,
  WBTC_ADDRESS,
  WETH_ADDRESS,
  WMON_ADDRESS,
  SHMON_ADDRESS,
  ZERO_ADDRESS,
  normalizeAddress,
  usesDirectionalRounding,
  toScaledPoints,
  EPOCH_1_START_TIME_OVERRIDE,
  EPOCH_1_END_TIME_OVERRIDE,
  EPOCH_1_START_BLOCK_OVERRIDE,
  BOOTSTRAP_CONFIG,
  BOOTSTRAP_VP_TIERS,
  BOOTSTRAP_NFT_PARTNERSHIPS,
  BOOTSTRAP_NFT_MULTIPLIER_CONFIG,
  BOOTSTRAP_LP_POOL_CONFIGS,
  getEpochDatesOverride,
  VP_OWNERSHIP_WEIGHTING_FROM,
} from '../helpers/constants';
import { calculateVotingPower, getCurrentDay } from '../helpers/points';
import {
  RAY,
  calculateCompoundedInterest,
  calculateLinearInterest,
  tokenBalance,
  pow10,
  rayMul,
  toDecimal,
} from '../helpers/math';
import { createDefaultUser } from '../helpers/entityHelpers';
import {
  isPrefilledTimestamp,
  prefillHistoricEpochsIfNeeded,
  setUserEpochStats,
} from '../helpers/prefill';
import { updateAllTimeLeaderboard, updateLeaderboard } from '../helpers/leaderboard';
import { getTestnetBonusBps } from '../helpers/testnetTiers';
import type {
  LeaderboardEpoch,
  LeaderboardState,
  PriceOracleAsset,
  Reserve,
  EvmOnEventContext as handlerContext,
} from 'envio';

// ESM resolves the shared and LP bindings before any event handler runs.
// Keep calls inside handlers so neither module reads the other during initialization.
import {
  applyStaticLPPoolCutover,
  preloadStaticLPPoolFreezeProjection,
  settleUserLPPositions,
} from './lp';
import { freezeLPGrowthForEpoch } from './lpGrowth';

const HOURS_PER_DAY_BI = BigInt(SECONDS_PER_DAY / 3600);
const E8_DIVISOR = 1e8;
const VP_DECIMALS = 1e18;

// ============================================
// Block-scoped read cache for global singletons
// ============================================
//
// Within a single block the keeper can settle thousands of users back-to-back.
// Each settlement re-reads LeaderboardConfig, LeaderboardState, the active
// epoch, the NFT registry and the VP tier list. These are global and never
// change inside a block unless one of the mutation handlers runs first, in
// which case we explicitly invalidate. This trims tens of thousands of DB
// reads per heavy block.
type CachedTier = {
  id: string;
  tierIndex: bigint;
  minVotingPower: bigint;
  multiplierBps: bigint;
  isActive: boolean;
};

type GlobalCache = {
  blockKey: string | null;
  config?: Awaited<ReturnType<handlerContext['LeaderboardConfig']['get']>>;
  state?: Awaited<ReturnType<handlerContext['LeaderboardState']['get']>>;
  epoch: Map<string, Awaited<ReturnType<handlerContext['LeaderboardEpoch']['get']>>>;
  registryState?: Awaited<ReturnType<handlerContext['NFTPartnershipRegistryState']['get']>>;
  multiplierConfig?: Awaited<ReturnType<handlerContext['NFTMultiplierConfig']['get']>>;
  partnership: Map<string, Awaited<ReturnType<handlerContext['NFTPartnership']['get']>>>;
  vpTiers?: CachedTier[]; // sorted ascending by tierIndex, only active tiers
};

const globalCache: GlobalCache = {
  blockKey: null,
  epoch: new Map(),
  partnership: new Map(),
};

let lastContextRef: object | null = null;

function syncCacheForContext(context: handlerContext): void {
  // The runtime reuses the same context across handlers in a block, but tests
  // build a fresh mock per case. If identity changes drop the cache so values
  // from a prior test/block don't leak in.
  const ref = context as unknown as object;
  if (lastContextRef !== ref) {
    lastContextRef = ref;
    invalidateGlobalCache();
  }
}

function ensureBlockCache(context: handlerContext, blockNumber: bigint | undefined): void {
  syncCacheForContext(context);
  if (blockNumber === undefined) return;
  const key = blockNumber.toString();
  if (globalCache.blockKey === key) return;
  globalCache.blockKey = key;
  globalCache.config = undefined;
  globalCache.state = undefined;
  globalCache.epoch.clear();
  globalCache.registryState = undefined;
  globalCache.multiplierConfig = undefined;
  globalCache.partnership.clear();
  globalCache.vpTiers = undefined;
}

export function invalidateGlobalCache(): void {
  globalCache.blockKey = null;
  globalCache.config = undefined;
  globalCache.state = undefined;
  globalCache.epoch.clear();
  globalCache.registryState = undefined;
  globalCache.multiplierConfig = undefined;
  globalCache.partnership.clear();
  globalCache.vpTiers = undefined;
}

export function invalidateLeaderboardConfigCache(): void {
  globalCache.config = undefined;
}

export function invalidateLeaderboardStateCache(): void {
  globalCache.state = undefined;
  globalCache.epoch.clear();
}

export function invalidateNFTRegistryCache(): void {
  globalCache.registryState = undefined;
  globalCache.partnership.clear();
}

export function invalidateNFTMultiplierConfigCache(): void {
  globalCache.multiplierConfig = undefined;
}

export function invalidateNFTPartnershipCache(collection?: string): void {
  if (collection) {
    globalCache.partnership.delete(normalizeAddress(collection));
  } else {
    globalCache.partnership.clear();
  }
}

export function invalidateVotingPowerTiersCache(): void {
  globalCache.vpTiers = undefined;
}

// When blockKey is null no handler has bound the cache to a block yet (tests,
// or pre-block paths). In that case go straight to the DB without populating
// the cache, otherwise stale entries from a prior test would leak in.
function cacheActive(): boolean {
  return globalCache.blockKey !== null;
}

// HyperIndex V3 preload optimization runs every handler twice: once
// concurrently for the whole batch (writes are no-op, reads get batched into a
// single round-trip), then sequentially with the in-memory store. Our
// module-scoped cache MUST stay out of the preload phase: concurrent writes
// would leak values across unrelated handlers and processing-phase reads would
// see stale data. So in preload we delegate to context.X.get/set so Envio's
// batcher can do its thing, and only memoize in the sequential processing
// phase.
function isPreload(context: handlerContext): boolean {
  return context.isPreload === true;
}

async function getCachedLeaderboardConfig(context: handlerContext) {
  if (isPreload(context)) return await context.LeaderboardConfig.get('global');
  syncCacheForContext(context);
  if (!cacheActive()) return await context.LeaderboardConfig.get('global');
  if (globalCache.config === undefined) {
    globalCache.config = await context.LeaderboardConfig.get('global');
  }
  return globalCache.config;
}

async function getCachedLeaderboardState(context: handlerContext) {
  if (isPreload(context)) return await context.LeaderboardState.get('current');
  syncCacheForContext(context);
  if (!cacheActive()) return await context.LeaderboardState.get('current');
  if (globalCache.state === undefined) {
    globalCache.state = await context.LeaderboardState.get('current');
  }
  return globalCache.state;
}

async function getCachedEpoch(context: handlerContext, epochNumber: bigint) {
  const key = epochNumber.toString();
  if (isPreload(context)) return await context.LeaderboardEpoch.get(key);
  syncCacheForContext(context);
  if (!cacheActive()) return await context.LeaderboardEpoch.get(key);
  let epoch = globalCache.epoch.get(key);
  if (epoch === undefined) {
    epoch = await context.LeaderboardEpoch.get(key);
    globalCache.epoch.set(key, epoch);
  }
  return epoch;
}

async function getCachedNFTRegistryState(context: handlerContext) {
  if (isPreload(context)) return await context.NFTPartnershipRegistryState.get('current');
  syncCacheForContext(context);
  if (!cacheActive()) return await context.NFTPartnershipRegistryState.get('current');
  if (globalCache.registryState === undefined) {
    globalCache.registryState = await context.NFTPartnershipRegistryState.get('current');
  }
  return globalCache.registryState;
}

async function getCachedNFTMultiplierConfig(context: handlerContext) {
  if (isPreload(context)) return await context.NFTMultiplierConfig.get('current');
  syncCacheForContext(context);
  if (!cacheActive()) return await context.NFTMultiplierConfig.get('current');
  if (globalCache.multiplierConfig === undefined) {
    globalCache.multiplierConfig = await context.NFTMultiplierConfig.get('current');
  }
  return globalCache.multiplierConfig;
}

async function getCachedNFTPartnership(context: handlerContext, collection: string) {
  const id = normalizeAddress(collection);
  if (isPreload(context)) return await context.NFTPartnership.get(id);
  syncCacheForContext(context);
  if (!cacheActive()) return await context.NFTPartnership.get(id);
  let partnership = globalCache.partnership.get(id);
  if (partnership === undefined) {
    partnership = await context.NFTPartnership.get(id);
    globalCache.partnership.set(id, partnership);
  }
  return partnership;
}

async function getCachedVotingPowerTiers(context: handlerContext): Promise<CachedTier[]> {
  const preload = isPreload(context);
  if (!preload) syncCacheForContext(context);
  if (!preload && cacheActive() && globalCache.vpTiers !== undefined) return globalCache.vpTiers;
  const index = context.VotingPowerTierIndex
    ? await context.VotingPowerTierIndex.get('current')
    : undefined;
  let ids = index?.activeTierIds;
  if (!ids || ids.length === 0) {
    // Backwards compat: no index entity yet (older state, or partial test mock
    // that wrote directly to VotingPowerTier without touching the index). Scan
    // 0..MAX_VP_TIERS once; subsequent calls in the same block hit the cache.
    // Issued as one wave rather than 20 chained awaits: this branch is the
    // steady state (BOOTSTRAP_VP_TIERS is empty), and getCachedVotingPowerTiers
    // deliberately bypasses the cache under preload, so the sequential form
    // costs a 20-deep await chain on every settle. Promise.all preserves index
    // order, so the ids collected here are identical to the sequential build.
    const candidates = await Promise.all(
      Array.from({ length: MAX_VP_TIERS }, (_, i) => context.VotingPowerTier.get(i.toString()))
    );
    ids = candidates.filter(tier => tier && tier.isActive).map(tier => tier!.id);
  }
  if (ids.length === 0) {
    if (!preload && cacheActive()) globalCache.vpTiers = [];
    return [];
  }
  // Batch all tier reads via Promise.all so the preload phase folds them into
  // a single round-trip instead of N sequential awaits.
  const fetched = await Promise.all(ids.map(id => context.VotingPowerTier.get(id)));
  const tiers: CachedTier[] = [];
  for (const tier of fetched) {
    if (!tier || !tier.isActive) continue;
    tiers.push({
      id: tier.id,
      tierIndex: tier.tierIndex,
      minVotingPower: tier.minVotingPower,
      multiplierBps: tier.multiplierBps,
      isActive: tier.isActive,
    });
  }
  tiers.sort((a, b) => Number(a.tierIndex - b.tierIndex));
  if (!preload && cacheActive()) globalCache.vpTiers = tiers;
  return tiers;
}

// VotingPowerTierIndex maintenance helpers
export async function addTierToIndex(
  context: handlerContext,
  tierId: string,
  timestamp: number
): Promise<void> {
  const index = await context.VotingPowerTierIndex.get('current');
  const existing = index?.activeTierIds ?? [];
  if (existing.includes(tierId)) {
    if (index) {
      context.VotingPowerTierIndex.set({ ...index, lastUpdate: timestamp });
    }
    if (!isPreload(context)) invalidateVotingPowerTiersCache();
    return;
  }
  context.VotingPowerTierIndex.set({
    id: 'current',
    activeTierIds: [...existing, tierId],
    lastUpdate: timestamp,
  });
  if (!isPreload(context)) invalidateVotingPowerTiersCache();
}

export async function removeTierFromIndex(
  context: handlerContext,
  tierId: string,
  timestamp: number
): Promise<void> {
  const index = await context.VotingPowerTierIndex.get('current');
  if (!index) return;
  const next = index.activeTierIds.filter(id => id !== tierId);
  context.VotingPowerTierIndex.set({
    id: 'current',
    activeTierIds: next,
    lastUpdate: timestamp,
  });
  if (!isPreload(context)) invalidateVotingPowerTiersCache();
}

export async function touchTierIndex(context: handlerContext, timestamp: number): Promise<void> {
  const index = await context.VotingPowerTierIndex.get('current');
  if (index) {
    context.VotingPowerTierIndex.set({ ...index, lastUpdate: timestamp });
  }
  if (!isPreload(context)) invalidateVotingPowerTiersCache();
}

// Cache-aware write helpers so handlers don't have to remember to invalidate.
type LeaderboardConfigInput = Parameters<handlerContext['LeaderboardConfig']['set']>[0];
type LeaderboardEpochInput = Parameters<handlerContext['LeaderboardEpoch']['set']>[0];
type LeaderboardStateInput = Parameters<handlerContext['LeaderboardState']['set']>[0];
type NFTRegistryStateInput = Parameters<handlerContext['NFTPartnershipRegistryState']['set']>[0];
type NFTMultiplierConfigInput = Parameters<handlerContext['NFTMultiplierConfig']['set']>[0];
type NFTPartnershipInput = Parameters<handlerContext['NFTPartnership']['set']>[0];

export type ScheduledEpochTransitionProjection = {
  state: LeaderboardState | undefined;
  epoch: LeaderboardEpoch | undefined;
  closedEpochNumbers: readonly bigint[];
  transitioned: boolean;
};

export function writeLeaderboardConfig(
  context: handlerContext,
  config: LeaderboardConfigInput
): void {
  context.LeaderboardConfig.set(config);
  if (isPreload(context)) return;
  invalidateLeaderboardConfigCache();
}

export function writeLeaderboardEpoch(context: handlerContext, epoch: LeaderboardEpochInput): void {
  context.LeaderboardEpoch.set(epoch);
  if (isPreload(context)) return;
  globalCache.epoch.delete(epoch.epochNumber.toString());
}

export function writeLeaderboardState(context: handlerContext, state: LeaderboardStateInput): void {
  context.LeaderboardState.set(state);
  if (isPreload(context)) return;
  invalidateLeaderboardStateCache();
}

export function writeNFTRegistryState(context: handlerContext, state: NFTRegistryStateInput): void {
  context.NFTPartnershipRegistryState.set(state);
  if (isPreload(context)) return;
  invalidateNFTRegistryCache();
}

export function writeNFTMultiplierConfig(
  context: handlerContext,
  config: NFTMultiplierConfigInput
): void {
  context.NFTMultiplierConfig.set(config);
  if (isPreload(context)) return;
  invalidateNFTMultiplierConfigCache();
}

export function writeNFTPartnership(
  context: handlerContext,
  partnership: NFTPartnershipInput
): void {
  context.NFTPartnership.set(partnership);
  if (isPreload(context)) return;
  invalidateNFTPartnershipCache(partnership.collection);
}

export function shouldUseEthCalls(): boolean {
  // Monad production indexing is event-only: full nodes cannot serve archive-style
  // historic reads, so handler paths must never depend on external chain state.
  return false;
}

// ============================================
// User & Protocol Helpers
// ============================================

export async function getOrCreateUser(context: handlerContext, userId: string) {
  const normalizedUserId = normalizeAddress(userId);
  let user = await context.User.get(normalizedUserId);
  if (!user) {
    user = createDefaultUser(normalizedUserId);
    context.User.set(user);

    let ps = await context.ProtocolStats.get('1');
    if (ps) {
      context.ProtocolStats.set({
        ...ps,
        uniqueUsers: ps.uniqueUsers + 1,
      });
    }
  }
  return user;
}

export async function getOrCreateProtocolStats(context: handlerContext, timestamp: number) {
  let ps = await context.ProtocolStats.get('1');
  if (!ps) {
    ps = {
      id: '1',
      tvlUsd: 0,
      suppliesUsd: 0,
      borrowsUsd: 0,
      availableUsd: 0,
      combinedTvlUsd: 0,
      combinedSuppliesUsd: 0,
      combinedBorrowsUsd: 0,
      combinedAvailableUsd: 0,
      tvlE8: 0n,
      suppliesE8: 0n,
      borrowsE8: 0n,
      availableE8: 0n,
      combinedTvlE8: 0n,
      combinedSuppliesE8: 0n,
      combinedBorrowsE8: 0n,
      combinedAvailableE8: 0n,
      utilizationRate: 0,
      totalRevenueUsd: 0,
      supplyRevenueUsd: 0,
      protocolRevenueUsd: 0,
      updatedAt: timestamp,
      totalTransactions: 0n,
      totalSelfRepayVolume: 0n,
      totalSelfRepayCount: 0n,
      totalDustTransfers: 0n,
      uniqueUsers: 0,
      lastTxTimestamp: timestamp,
      lastTxHash: '0x',
    };
    context.ProtocolStats.set(ps);
  }
  return ps;
}

// Bootstrap leaderboard state on first event when epoch 1 override is set
export async function bootstrapLeaderboardIfNeeded(
  context: handlerContext,
  timestamp: number
): Promise<void> {
  // Skip bootstrap if override is 0 or if disabled via env var (for testing)
  if (EPOCH_1_START_TIME_OVERRIDE <= 0 || process.env.ENVIO_DISABLE_BOOTSTRAP === 'true') return;

  // Check if already bootstrapped
  const existingState = await context.LeaderboardState.get('current');
  if (existingState && existingState.currentEpochNumber > 0n) return;

  // Bootstrap LeaderboardEpoch 1
  const startBlock = BigInt(EPOCH_1_START_BLOCK_OVERRIDE);
  const epoch1 = await context.LeaderboardEpoch.get('1');
  if (!epoch1) {
    writeLeaderboardEpoch(context, {
      id: '1',
      epochNumber: 1n,
      startBlock,
      startTime: EPOCH_1_START_TIME_OVERRIDE,
      endBlock: undefined,
      endTime: undefined,
      isActive: true,
      duration: undefined,
      scheduledStartTime: EPOCH_1_START_TIME_OVERRIDE,
      scheduledEndTime: EPOCH_1_END_TIME_OVERRIDE,
    });
  }

  // Bootstrap LeaderboardState
  writeLeaderboardState(context, {
    id: 'current',
    currentEpochNumber: 1n,
    isActive: true,
  });

  // Bootstrap VotingPowerTiers + index
  const bootstrapTierIds: string[] = [];
  for (let i = 0; i < BOOTSTRAP_VP_TIERS.length; i++) {
    const [minVotingPower, multiplierBps] = BOOTSTRAP_VP_TIERS[i];
    const id = i.toString();
    bootstrapTierIds.push(id);
    context.VotingPowerTier.set({
      id,
      tierIndex: BigInt(i),
      minVotingPower,
      multiplierBps,
      createdAt: EPOCH_1_START_TIME_OVERRIDE,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
      isActive: true,
    });
  }
  if (context.VotingPowerTierIndex) {
    context.VotingPowerTierIndex.set({
      id: 'current',
      activeTierIds: bootstrapTierIds,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }
  // These two entities are written raw above rather than through a write*()
  // helper, so nothing invalidated the tier cache. Inert while
  // BOOTSTRAP_VP_TIERS is empty, but the moment tiers are configured a stale
  // cached list would silently score users against the wrong multipliers.
  if (!isPreload(context)) invalidateVotingPowerTiersCache();

  // Bootstrap NFT Partnerships
  const activeCollections: string[] = [];
  for (const partnership of BOOTSTRAP_NFT_PARTNERSHIPS) {
    const id = normalizeAddress(partnership.collection);
    activeCollections.push(id);
    writeNFTPartnership(context, {
      id,
      collection: id,
      name: partnership.name,
      active: true,
      staticBoostBps: partnership.staticBoostBps,
      startTimestamp: partnership.startTimestamp,
      endTimestamp: partnership.endTimestamp,
      addedAt: EPOCH_1_START_TIME_OVERRIDE,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }

  // Bootstrap NFTPartnershipRegistryState
  if (activeCollections.length > 0) {
    writeNFTRegistryState(context, {
      id: 'current',
      activeCollections,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }

  // Bootstrap NFTMultiplierConfig
  if (BOOTSTRAP_NFT_PARTNERSHIPS.length > 0) {
    writeNFTMultiplierConfig(context, {
      id: 'global',
      firstBonus: BOOTSTRAP_NFT_MULTIPLIER_CONFIG.firstBonus,
      decayRatio: BOOTSTRAP_NFT_MULTIPLIER_CONFIG.decayRatio,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }

  // Bootstrap LP Pool Configs
  const poolIds: string[] = [];
  for (const poolConfig of BOOTSTRAP_LP_POOL_CONFIGS) {
    const poolId = normalizeAddress(poolConfig.pool);
    poolIds.push(poolId);
    context.LPPoolConfig.set({
      id: poolId,
      pool: poolId,
      positionManager: normalizeAddress(poolConfig.positionManager),
      token0: normalizeAddress(poolConfig.token0),
      token1: normalizeAddress(poolConfig.token1),
      fee: poolConfig.fee,
      lpRateBps: poolConfig.lpRateBps,
      isActive: true,
      enabledAtEpoch: 1n,
      enabledAtTimestamp: EPOCH_1_START_TIME_OVERRIDE,
      disabledAtEpoch: undefined,
      disabledAtTimestamp: undefined,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }

  // Bootstrap LPPoolRegistry
  if (poolIds.length > 0) {
    context.LPPoolRegistry.set({
      id: 'global',
      poolIds,
      lastUpdate: EPOCH_1_START_TIME_OVERRIDE,
    });
  }

  // Bootstrap LeaderboardConfig
  writeLeaderboardConfig(context, {
    id: 'global',
    depositRateBps: BOOTSTRAP_CONFIG.depositRateBps,
    borrowRateBps: BOOTSTRAP_CONFIG.borrowRateBps,
    vpRateBps: BOOTSTRAP_CONFIG.vpRateBps,
    lpRateBps: BOOTSTRAP_CONFIG.lpRateBps,
    supplyDailyBonus: BOOTSTRAP_CONFIG.supplyDailyBonus,
    borrowDailyBonus: BOOTSTRAP_CONFIG.borrowDailyBonus,
    repayDailyBonus: BOOTSTRAP_CONFIG.repayDailyBonus,
    withdrawDailyBonus: BOOTSTRAP_CONFIG.withdrawDailyBonus,
    cooldownSeconds: BOOTSTRAP_CONFIG.cooldownSeconds,
    minDailyBonusUsd: BOOTSTRAP_CONFIG.minDailyBonusUsd,
    lastUpdate: timestamp,
  });
}

export async function recordProtocolTransaction(
  context: handlerContext,
  txHash: string,
  timestamp: number,
  blockNumber?: bigint
  // logIndex?: number,
  // eventLabel?: string
): Promise<ScheduledEpochTransitionProjection> {
  // Bootstrap leaderboard on first event if epoch 1 override is set
  if (blockNumber !== undefined) {
    ensureBlockCache(context, blockNumber);
    await prefillHistoricEpochsIfNeeded(context, timestamp);
    await bootstrapLeaderboardIfNeeded(context, timestamp);
    await applyStaticLPPoolCutover(context, timestamp, blockNumber);
  }

  const transitionProjection = await applyScheduledEpochTransitions(
    context,
    timestamp,
    blockNumber
  );
  if (isPreload(context) && transitionProjection.closedEpochNumbers.length > 0) {
    await preloadStaticLPPoolFreezeProjection(context, transitionProjection.closedEpochNumbers);
  }
  let ps = await getOrCreateProtocolStats(context, timestamp);
  if (ps.lastTxHash !== txHash) {
    const updatedPs = {
      ...ps,
      totalTransactions: ps.totalTransactions + 1n,
      lastTxHash: txHash,
      lastTxTimestamp: timestamp,
    };
    context.ProtocolStats.set(updatedPs);

    // Create periodic snapshots
    if (blockNumber !== undefined) {
      await maybeCreateProtocolSnapshot(context, updatedPs, txHash, timestamp, blockNumber);
    }
  }
  return transitionProjection;
}

async function maybeCreateProtocolSnapshot(
  context: handlerContext,
  ps: {
    tvlUsd: number;
    suppliesUsd: number;
    borrowsUsd: number;
    availableUsd: number;
    tvlE8: bigint;
    suppliesE8: bigint;
    borrowsE8: bigint;
    availableE8: bigint;
    utilizationRate: number;
    totalRevenueUsd: number;
    supplyRevenueUsd: number;
    protocolRevenueUsd: number;
    totalTransactions: bigint;
    uniqueUsers: number;
  },
  txHash: string,
  timestamp: number,
  blockNumber: bigint
): Promise<void> {
  // Store one snapshot per timestamp; later events in the same second overwrite.
  const snapshotId = `${timestamp}`;
  context.ProtocolStatsSnapshot.set({
    id: snapshotId,
    timestamp,
    blockNumber,
    txHash,
    tvlUsd: ps.tvlUsd,
    suppliesUsd: ps.suppliesUsd,
    borrowsUsd: ps.borrowsUsd,
    availableUsd: ps.availableUsd,
    tvlE8: ps.tvlE8,
    suppliesE8: ps.suppliesE8,
    borrowsE8: ps.borrowsE8,
    availableE8: ps.availableE8,
    utilizationRate: ps.utilizationRate,
    totalRevenueUsd: ps.totalRevenueUsd,
    supplyRevenueUsd: ps.supplyRevenueUsd,
    protocolRevenueUsd: ps.protocolRevenueUsd,
    totalTransactions: ps.totalTransactions,
    uniqueUsers: ps.uniqueUsers,
  });
}

async function freezeLPForEpochEnd(
  context: handlerContext,
  epochNumber: bigint,
  endTime: number
): Promise<void> {
  const lpPoolRegistry = (
    context as unknown as {
      LPPoolRegistry?: handlerContext['LPPoolRegistry'];
    }
  ).LPPoolRegistry;
  if (!lpPoolRegistry) return;

  // Settle every LP holder once, at the Tide boundary, BEFORE freezing growth.
  //
  // Lazy growth converts into points only when a user is touched. A holder whose sole
  // activity is holding an LP position is never touched by a market event, and the keeper's
  // closing ceremony is threshold-filtered, so a sub-threshold LP-only holder would accrue
  // growth into a cursor and then never score - absent from a CLOSED Tide that the
  // pre-rewrite indexer credits.
  //
  // This runs in BOTH Envio passes so preload batches the same reads the ordered pass makes.
  // It is O(positions) once per Tide boundary (~29.5 days), not per market event: market
  // handlers remain strictly position-count invariant, which is the property that matters.
  //
  // Both steps run even when the closing Tide is prefilled, because neither can write points
  // into it. Suppression already lives one level down: every LP points write in lp.ts funnels
  // through updateUserEpochLPPoints, which returns early on isPrefilledTimestamp, and
  // setUserEpochStats refuses any write to a prefilled epoch. What the sweep contributes here
  // is CURSOR state -- each holder's UserLPEpochCursor settled up to the boundary -- and
  // freezeLPGrowthForEpoch contributes the frozen pool-level header. The next Tide reads both
  // as the baseline its accrual starts from.
  //
  // Skipping them left LP-only holders stranded: never touched by a market event, never
  // settled at the boundary, so they accrued growth into a cursor and then never scored --
  // exactly the failure the comment above describes. Measured: 14 of the 19 users present in
  // production's live Tide but absent locally held LP positions, and none of them had been
  // keeper-settled in that Tide.
  await settleAllLPHolders(context, endTime);

  await freezeLPGrowthForEpoch(context, epochNumber, endTime);
}

/**
 * Settle every LP holder with live liquidity, at `timestamp`.
 *
 * Fungible pools advance one scalar growth clock and each holder reads its share off a cursor
 * only WHEN TOUCHED. A holder whose sole activity is holding the position is never touched by a
 * market event, and the keeper's ceremony is threshold-filtered, so without an explicit sweep it
 * accrues growth into its cursor and never scores. Called at a Tide boundary (so a closing Tide
 * credits everyone) and on the keeper's BatchComplete (so the OPEN Tide reflects them too --
 * otherwise an untouched LP-only holder is absent from the live leaderboard until the Tide
 * closes). Bounded work: only holders with liquidity > 0 are settled.
 */
export async function settleAllLPHolders(
  context: handlerContext,
  timestamp: number
): Promise<void> {
  const registry = await context.LPPoolRegistry.get('global');
  if (!registry || registry.poolIds.length === 0) return;

  // Both reads are issued as one wave each rather than chained awaits: the preload pass only
  // batches reads registered in the same tick, so the chained form costs one query per pool
  // and then one per indexed position on every keeper BatchComplete.
  const poolIds = [...new Set(registry.poolIds.map(normalizeAddress))];
  const indexes = await Promise.all(poolIds.map(poolId => context.LPPoolPositionIndex.get(poolId)));
  const positionIds = new Set<string>();
  for (const index of indexes) {
    for (const positionId of index?.positionIds ?? []) positionIds.add(positionId);
  }
  if (positionIds.size === 0) return;

  const positions = await Promise.all(
    [...positionIds].map(positionId => context.UserLPPosition.get(positionId))
  );
  const holders = new Set<string>();
  for (const position of positions) {
    if (position && position.liquidity > 0n) holders.add(normalizeAddress(position.user_id));
  }
  if (holders.size === 0) return;

  for (const holder of [...holders].sort()) {
    await settleUserLPPositions(context, holder, timestamp);
  }
}

export async function applyScheduledEpochTransitions(
  context: handlerContext,
  timestamp: number,
  blockNumber?: bigint
): Promise<ScheduledEpochTransitionProjection> {
  if (blockNumber !== undefined) ensureBlockCache(context, blockNumber);
  const state = await getCachedLeaderboardState(context);
  const projectedEpochs = new Map<string, LeaderboardEpoch | undefined>();
  const readProjectedEpoch = async (epochNumber: bigint) => {
    const key = epochNumber.toString();
    if (projectedEpochs.has(key)) return projectedEpochs.get(key);
    const epoch = await getCachedEpoch(context, epochNumber);
    projectedEpochs.set(key, epoch);
    return epoch;
  };
  const writeProjectedEpoch = (epoch: LeaderboardEpochInput) => {
    projectedEpochs.set(epoch.epochNumber.toString(), epoch as LeaderboardEpoch);
    writeLeaderboardEpoch(context, epoch);
  };
  let currentEpochNumber = state?.currentEpochNumber ?? 0n;
  let isActive = state?.isActive ?? false;
  const closedEpochNumbers: bigint[] = [];
  let updated = false;

  if (currentEpochNumber === 0n) {
    isActive = false;
  }

  for (let i = 0; i < MAX_SCHEDULED_TRANSITIONS; i += 1) {
    if (isActive) {
      const epoch = await readProjectedEpoch(currentEpochNumber);
      if (!epoch) break;

      const scheduledEndTime = epoch.scheduledEndTime ?? 0;
      if (scheduledEndTime > 0 && scheduledEndTime <= timestamp) {
        const endTime =
          epoch.endTime !== undefined && epoch.endTime > 0
            ? Math.min(epoch.endTime, scheduledEndTime)
            : scheduledEndTime;
        const duration =
          epoch.startTime > 0 && endTime >= epoch.startTime
            ? BigInt(endTime - epoch.startTime)
            : undefined;
        const endBlock =
          epoch.endBlock && epoch.endBlock > 0n
            ? epoch.endBlock
            : blockNumber !== undefined
              ? blockNumber
              : epoch.endBlock;

        writeProjectedEpoch({
          ...epoch,
          endBlock,
          endTime,
          isActive: false,
          duration,
        });
        closedEpochNumbers.push(currentEpochNumber);
        await freezeLPForEpochEnd(context, currentEpochNumber, endTime);

        isActive = false;
        updated = true;
        continue;
      }

      // An overridden epoch ends on its own overridden end and nothing else. The
      // branch below would otherwise cut it short when the next epoch is given an
      // earlier start - which startNewEpoch permits, since it accepts a
      // retrospective timestamp. Its dates are owned by EPOCH_DATES_OVERRIDES, so
      // the next tide waits for the end handled above.
      if (getEpochDatesOverride(currentEpochNumber)) break;

      const nextEpochNumber = currentEpochNumber + 1n;
      const nextEpoch = await readProjectedEpoch(nextEpochNumber);
      const scheduledStartTime = nextEpoch?.scheduledStartTime ?? 0;

      if (scheduledStartTime > 0 && scheduledStartTime <= timestamp) {
        const endTime =
          epoch.endTime !== undefined && epoch.endTime > 0
            ? Math.min(epoch.endTime, scheduledStartTime)
            : scheduledStartTime;
        const duration =
          epoch.startTime > 0 && endTime >= epoch.startTime
            ? BigInt(endTime - epoch.startTime)
            : undefined;
        const endBlock =
          epoch.endBlock && epoch.endBlock > 0n
            ? epoch.endBlock
            : blockNumber !== undefined
              ? blockNumber
              : epoch.endBlock;

        writeProjectedEpoch({
          ...epoch,
          endBlock,
          endTime,
          isActive: false,
          duration,
        });
        closedEpochNumbers.push(currentEpochNumber);
        await freezeLPForEpochEnd(context, currentEpochNumber, endTime);

        // A tide never starts before the previous one ended (see the gap branch
        // below for why a scheduled start can land inside a running tide).
        const startTime = Math.max(
          nextEpoch && nextEpoch.startTime > 0
            ? Math.min(nextEpoch.startTime, scheduledStartTime)
            : scheduledStartTime,
          endTime
        );
        const startBlock =
          nextEpoch?.startBlock && nextEpoch.startBlock > 0n
            ? nextEpoch.startBlock
            : blockNumber !== undefined
              ? blockNumber
              : (nextEpoch?.startBlock ?? 0n);

        if (nextEpoch) {
          writeProjectedEpoch({
            ...nextEpoch,
            startBlock,
            startTime,
            endBlock: undefined,
            endTime: undefined,
            isActive: true,
            duration: undefined,
          });
        }

        currentEpochNumber = nextEpochNumber;
        isActive = true;
        updated = true;
        continue;
      }

      break;
    }

    const nextEpochNumber = currentEpochNumber === 0n ? 1n : currentEpochNumber + 1n;
    const nextEpoch = await readProjectedEpoch(nextEpochNumber);
    if (!nextEpoch) break;

    const scheduledStartTime = nextEpoch.scheduledStartTime ?? 0;
    if (scheduledStartTime > 0 && scheduledStartTime <= timestamp) {
      // A tide never starts before the previous one ended. startNewEpoch accepts
      // a retrospective timestamp, so the next epoch can be scheduled to start
      // inside the tide still running - floor the effective start at that end so
      // the two cannot overlap and double-credit accrual. scheduledStartTime
      // keeps whatever was actually scheduled on-chain.
      const previousEnd =
        currentEpochNumber > 0n
          ? ((await readProjectedEpoch(currentEpochNumber))?.endTime ?? 0)
          : 0;
      const startTime = Math.max(
        nextEpoch.startTime > 0
          ? Math.min(nextEpoch.startTime, scheduledStartTime)
          : scheduledStartTime,
        previousEnd
      );
      const startBlock =
        nextEpoch.startBlock > 0n
          ? nextEpoch.startBlock
          : blockNumber !== undefined
            ? blockNumber
            : nextEpoch.startBlock;

      writeProjectedEpoch({
        ...nextEpoch,
        startBlock,
        startTime,
        endBlock: undefined,
        endTime: undefined,
        isActive: true,
        duration: undefined,
      });

      currentEpochNumber = nextEpochNumber;
      isActive = true;
      updated = true;
      continue;
    }

    break;
  }

  let projectedState = state;
  if (updated) {
    projectedState = {
      id: 'current',
      currentEpochNumber,
      isActive,
    };
    writeLeaderboardState(context, projectedState);
  }
  return {
    state: projectedState,
    epoch: currentEpochNumber > 0n ? projectedEpochs.get(currentEpochNumber.toString()) : undefined,
    closedEpochNumbers,
    transitioned: updated,
  };
}

// ============================================
// Token List Helpers
// ============================================

export async function updateUserTokenList(
  context: handlerContext,
  userAddress: string,
  tokenId: bigint,
  timestamp: number,
  action: 'add' | 'remove'
): Promise<void> {
  const normalizedUser = normalizeAddress(userAddress);
  let userTokens = await context.UserTokenList.get(normalizedUser);
  let tokenIds: bigint[] = [...(userTokens?.tokenIds ?? [])];

  if (action === 'add') {
    let alreadyExists = false;
    for (const existing of tokenIds) {
      if (existing === tokenId) {
        alreadyExists = true;
        break;
      }
    }
    if (!alreadyExists) {
      tokenIds = [...tokenIds, tokenId];
      // Stamp acquisition so VP accrual can weight this token by the slice of
      // the window this user actually held it. Only on a genuinely new hold: a
      // duplicate add must not reset the clock and quietly cut the holder's
      // credit, while a token that left and came back is new again here and so
      // starts a fresh claim rather than reviving the old one.
      context.UserTokenOwnership.set({
        id: `${normalizedUser}:${tokenId}`,
        user_id: normalizedUser,
        tokenId,
        acquiredAt: timestamp,
      });
    }
  } else {
    tokenIds = tokenIds.filter((id: bigint) => id !== tokenId);
  }

  context.UserTokenList.set({
    id: normalizedUser,
    user_id: normalizedUser,
    tokenIds,
    lastUpdate: timestamp,
  });
}

export type ReserveCashAction = 'supply' | 'borrow' | 'repayment';

export function pendingReserveCashId(
  txHash: string,
  reserveId: string,
  action: ReserveCashAction
): string {
  return `${txHash}:${reserveId}:${action}`;
}

export function pendingATokenDebitId(txHash: string, holder: string, reserveId: string): string {
  return `${txHash}:${normalizeAddress(holder)}-${reserveId}`;
}

export async function addReserveToUserList(
  context: handlerContext,
  userAddress: string,
  reserveId: string,
  timestamp: number
): Promise<void> {
  const normalizedUser = normalizeAddress(userAddress);
  const normalizedReserveId = reserveId.toLowerCase();
  let userReserves = await context.UserReserveList.get(normalizedUser);
  const reserveIds = userReserves?.reserveIds || [];

  if (!reserveIds.includes(normalizedReserveId)) {
    const nextIds = [...reserveIds, normalizedReserveId];
    context.UserReserveList.set({
      id: normalizedUser,
      user_id: normalizedUser,
      reserveIds: nextIds,
      lastUpdate: timestamp,
    });
    return;
  }

  if (userReserves) {
    context.UserReserveList.set({
      ...userReserves,
      lastUpdate: timestamp,
    });
  }
}

// ============================================
// Voting Power Helpers
// ============================================

async function calculateTokenVotingPower(
  token: { lockedAmount: bigint; end: number; isPermanent: boolean },
  currentTimestamp: number
): Promise<bigint> {
  return calculateVotingPower(token.lockedAmount, token.end, token.isPermanent, currentTimestamp);
}

export async function calculateAverageTokenVotingPower(
  token: { lockedAmount: bigint; end: number; isPermanent: boolean },
  startTimestamp: number,
  endTimestamp: number
): Promise<bigint> {
  if (endTimestamp <= startTimestamp) {
    return calculateTokenVotingPower(token, endTimestamp);
  }

  if (token.lockedAmount === 0n) return 0n;
  if (token.isPermanent) return token.lockedAmount;
  if (token.end <= startTimestamp) return 0n;

  const effectiveEnd = Math.min(endTimestamp, token.end);
  const vpStart = await calculateTokenVotingPower(token, startTimestamp);
  const vpEnd = await calculateTokenVotingPower(token, effectiveEnd);
  const activeDuration = effectiveEnd - startTimestamp;
  const totalDuration = endTimestamp - startTimestamp;

  const avgOverActive = (vpStart + vpEnd) / 2n;
  if (endTimestamp <= token.end || totalDuration === activeDuration) {
    return avgOverActive;
  }

  return (avgOverActive * BigInt(activeDuration)) / BigInt(totalDuration);
}

export async function calculateCurrentVPFromStorage(
  context: handlerContext,
  userAddress: string,
  currentTimestamp: number
): Promise<bigint> {
  const normalizedUser = normalizeAddress(userAddress);
  const userTokens = await context.UserTokenList.get(normalizedUser);
  if (!userTokens || !userTokens.tokenIds) {
    return 0n;
  }

  let totalVP = 0n;
  for (const tokenId of userTokens.tokenIds) {
    const token = await context.DustLockToken.get(tokenId.toString());
    if (!token) continue;

    const vp = await calculateTokenVotingPower(token, currentTimestamp);
    totalVP += vp;
  }

  return totalVP;
}

async function calculateAverageVPFromStorage(
  context: handlerContext,
  userAddress: string,
  startTimestamp: number,
  endTimestamp: number
): Promise<bigint> {
  const normalizedUser = normalizeAddress(userAddress);
  const userTokens = await context.UserTokenList.get(normalizedUser);
  if (!userTokens || !userTokens.tokenIds) {
    return 0n;
  }

  // From the cutover on, a token only earns for the part of the window its
  // current holder actually owned it. Before it, windows are scored exactly as
  // they were when those tides were settled and paid.
  const weightByOwnership = startTimestamp >= VP_OWNERSHIP_WEIGHTING_FROM;
  const windowSeconds = BigInt(endTimestamp - startTimestamp);

  let totalVP = 0n;
  for (const tokenId of userTokens.tokenIds) {
    const token = await context.DustLockToken.get(tokenId.toString());
    if (!token) continue;

    let heldFrom = startTimestamp;
    if (weightByOwnership) {
      const ownership = await context.UserTokenOwnership.get(`${normalizedUser}:${tokenId}`);
      // No record means the token predates ownership tracking, so treat it as
      // held for the whole window rather than penalizing a long-time holder.
      if (ownership && ownership.acquiredAt > heldFrom) heldFrom = ownership.acquiredAt;
      if (heldFrom >= endTimestamp) continue;
    }

    const vp = await calculateAverageTokenVotingPower(token, heldFrom, endTimestamp);
    if (heldFrom === startTimestamp) {
      totalVP += vp;
      continue;
    }
    // The caller multiplies this average by the FULL window, so scale the held
    // slice back onto it: average over [heldFrom, end] * held / window.
    totalVP += (vp * BigInt(endTimestamp - heldFrom)) / windowSeconds;
  }

  return totalVP;
}

export async function getOrCreateUserLeaderboardState(
  context: handlerContext,
  userId: string,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  let state = await context.UserLeaderboardState.get(normalizedUserId);
  if (!state) {
    state = {
      id: normalizedUserId,
      user_id: normalizedUserId,
      nftCount: 0n,
      nftMultiplier: 10000n,
      specialEditionCount: 0n,
      specialEditionMultiplier: 10000n,
      votingPower: 0n,
      vpTierIndex: 0n,
      vpMultiplier: 10000n,
      combinedMultiplier: 10000n,
      totalEpochsParticipated: 0n,
      lifetimePoints: 0n,
      currentEpochId: undefined,
      currentEpochRank: undefined,
      lastUpdate: timestamp,
    };
    context.UserLeaderboardState.set(state);
  }
  return state;
}

// Single pass over the cached active tier list. Tiers are pre-sorted ascending
// by tierIndex (== ascending minVotingPower contract invariant). When the user
// has no tiers configured we short-circuit: that's the steady-state today.
async function resolveVPTier(
  context: handlerContext,
  votingPower: bigint
): Promise<{ multiplier: bigint; tierIndex: bigint }> {
  const tiers = await getCachedVotingPowerTiers(context);
  if (tiers.length === 0) {
    return { multiplier: BASIS_POINTS, tierIndex: 0n };
  }
  let multiplier = BASIS_POINTS;
  let tierIndex = 0n;
  for (const tier of tiers) {
    if (votingPower >= tier.minVotingPower) {
      multiplier = tier.multiplierBps;
      tierIndex = tier.tierIndex;
    } else {
      break;
    }
  }
  if (multiplier > MAX_VP_MULTIPLIER) multiplier = MAX_VP_MULTIPLIER;
  return { multiplier, tierIndex };
}

export async function calculateVPMultiplier(
  context: handlerContext,
  votingPower: bigint
): Promise<bigint> {
  return (await resolveVPTier(context, votingPower)).multiplier;
}

export async function findVPTierIndex(
  context: handlerContext,
  votingPower: bigint
): Promise<bigint> {
  return (await resolveVPTier(context, votingPower)).tierIndex;
}

export async function calculateNFTMultiplierFromUser(
  context: handlerContext,
  userId: string
): Promise<bigint> {
  const MIN_MULTIPLIER_BPS = BASIS_POINTS;
  const normalizedUserId = normalizeAddress(userId);

  // Check if NFTPartnershipRegistryState exists (may be missing in tests)
  if (!context.NFTPartnershipRegistryState) {
    const state = await context.UserLeaderboardState.get(normalizedUserId);
    if (!state || state.nftCount === 0n) {
      return MIN_MULTIPLIER_BPS;
    }
    return calculateNFTMultiplierFromCount(context, state.nftCount);
  }

  const registryState = await getCachedNFTRegistryState(context);
  const activeCollections = registryState?.activeCollections ?? [];
  if (activeCollections.length === 0) {
    // Fallback: use nftCount from UserLeaderboardState when no active collections
    const state = await context.UserLeaderboardState.get(normalizedUserId);
    if (!state || state.nftCount === 0n) {
      return MIN_MULTIPLIER_BPS;
    }
    return calculateNFTMultiplierFromCount(context, state.nftCount);
  }

  let staticBoostTotal = 0n;
  let decayCollectionCount = 0n;

  // Parallel-fan all ownership reads so the preload batcher can fold them
  // into one round-trip per partnership across concurrent handlers, instead
  // of `activeCollections.length` sequential awaits per user settle.
  const normalizedCollections = activeCollections.map(c => normalizeAddress(c));
  const ownerships = await Promise.all(
    normalizedCollections.map(c => context.UserNFTOwnership.get(`${normalizedUserId}:${c}`))
  );
  const ownedCollections: string[] = [];
  for (let i = 0; i < normalizedCollections.length; i++) {
    const ownership = ownerships[i];
    if (ownership && ownership.hasNFT) ownedCollections.push(normalizedCollections[i]);
  }
  // Only resolve partnerships for collections the user actually owns.
  const partnerships = await Promise.all(
    ownedCollections.map(c => getCachedNFTPartnership(context, c))
  );
  for (const partnership of partnerships) {
    if (!partnership || !partnership.active) continue;
    if (partnership.staticBoostBps && partnership.staticBoostBps > 0n) {
      staticBoostTotal += partnership.staticBoostBps;
    } else {
      decayCollectionCount++;
    }
  }

  const config = await getCachedNFTMultiplierConfig(context);
  const firstBonus = config?.firstBonus ?? BOOTSTRAP_NFT_MULTIPLIER_CONFIG.firstBonus;
  const decayRatio = config?.decayRatio ?? BOOTSTRAP_NFT_MULTIPLIER_CONFIG.decayRatio;

  let decayBoostTotal = 0n;
  let currentBonus = firstBonus;

  for (let i = 0n; i < decayCollectionCount; i++) {
    decayBoostTotal += currentBonus;
    currentBonus = (currentBonus * decayRatio) / BASIS_POINTS;
  }

  let totalMultiplier = MIN_MULTIPLIER_BPS + staticBoostTotal + decayBoostTotal;

  const MAX_NFT_MULTIPLIER = 50000n;
  if (totalMultiplier > MAX_NFT_MULTIPLIER) {
    totalMultiplier = MAX_NFT_MULTIPLIER;
  }

  return totalMultiplier;
}

export async function calculateNFTMultiplierFromCount(
  context: handlerContext,
  collectionCount: bigint
): Promise<bigint> {
  const MIN_MULTIPLIER_BPS = BASIS_POINTS;

  if (collectionCount <= 0n) {
    return MIN_MULTIPLIER_BPS;
  }

  // Load NFT multiplier configuration (use bootstrap values if not yet configured)
  const config = await getCachedNFTMultiplierConfig(context);
  const firstBonus = config?.firstBonus ?? BOOTSTRAP_NFT_MULTIPLIER_CONFIG.firstBonus;
  const decayRatio = config?.decayRatio ?? BOOTSTRAP_NFT_MULTIPLIER_CONFIG.decayRatio;

  let totalMultiplier = MIN_MULTIPLIER_BPS;
  let currentBonus = firstBonus;

  for (let i = 0n; i < collectionCount; i++) {
    totalMultiplier = totalMultiplier + currentBonus;
    currentBonus = (currentBonus * decayRatio) / BASIS_POINTS;
  }

  const MAX_NFT_MULTIPLIER = 50000n;
  if (totalMultiplier > MAX_NFT_MULTIPLIER) {
    totalMultiplier = MAX_NFT_MULTIPLIER;
  }

  return totalMultiplier;
}

function historyValueAt<T>(
  timestamps: readonly number[] | undefined,
  values: readonly T[] | undefined,
  timestamp: number,
  fallback: T
): T {
  if (!timestamps || !values || timestamps.length === 0 || values.length === 0) {
    return fallback;
  }
  const len = Math.min(timestamps.length, values.length);
  for (let i = len - 1; i >= 0; i--) {
    if (timestamps[i] <= timestamp) {
      return values[i];
    }
  }
  return fallback;
}

function pushTimelineValue<T>(timestamps: number[], values: T[], timestamp: number, value: T) {
  timestamps.push(timestamp);
  values.push(value);
}

export function composeCombinedMultiplierBps(
  nftMultiplier: bigint,
  specialEditionMultiplier: bigint,
  vpMultiplier: bigint
): bigint {
  // calculateNFTMultiplierFromUser sums each collection's boost on top of BASIS_POINTS.
  // e.g. NFT 14500 (+45%) joined with SE 12000 (+20%) => 16500 (+65%). -2n to remove the
  // double-counted BASIS_POINTS from each multiplier. The final combined multiplier is
  // clamped to [BASIS_POINTS, MAX_COMBINED_MULTIPLIER] to avoid any future sub-1x input.
  let combinedMultiplierBps =
    nftMultiplier + specialEditionMultiplier + vpMultiplier - 2n * BASIS_POINTS;
  // Multipliers are bonuses-only (each >= 1x), so the join can never fall below 1x; clamp
  // defensively against any future sub-1x input rather than emitting a penalty multiplier.
  if (combinedMultiplierBps < BASIS_POINTS) {
    combinedMultiplierBps = BASIS_POINTS;
  }
  if (combinedMultiplierBps > MAX_COMBINED_MULTIPLIER) {
    combinedMultiplierBps = MAX_COMBINED_MULTIPLIER;
  }
  return combinedMultiplierBps;
}

export async function getOrCreateSpecialEditionRegistryState(
  context: handlerContext,
  timestamp: number
) {
  let state = await context.SpecialEditionRegistryState.get('current');
  if (!state) {
    state = {
      id: 'current',
      editionIds: [],
      lastUpdate: timestamp,
    };
    context.SpecialEditionRegistryState.set(state);
  }
  return state;
}

export async function getOrCreateUserSpecialEditionAggregate(
  context: handlerContext,
  userId: string,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  let aggregate = await context.UserSpecialEditionAggregate.get(normalizedUserId);
  if (!aggregate) {
    aggregate = {
      id: normalizedUserId,
      user_id: normalizedUserId,
      specialEditionCount: 0n,
      specialEditionMultiplier: BASIS_POINTS,
      updatedAt: timestamp,
    };
    context.UserSpecialEditionAggregate.set(aggregate);
  }
  return aggregate;
}

export async function getOrCreateUserSpecialEditionState(
  context: handlerContext,
  userId: string,
  editionId: bigint,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  const id = `${normalizedUserId}:${editionId.toString()}`;
  let state = await context.UserSpecialEditionState.get(id);
  if (!state) {
    state = {
      id,
      user_id: normalizedUserId,
      editionId,
      tokenCount: 0n,
      countTimestamps: [timestamp],
      tokenCountHistory: [0n],
      updatedAt: timestamp,
    };
    context.UserSpecialEditionState.set(state);
  }
  return state;
}

async function calculateSpecialEditionMultiplierAt(
  context: handlerContext,
  userId: string,
  timestamp: number
): Promise<bigint> {
  if (
    !context.SpecialEditionRegistryState ||
    !context.SpecialEditionConfig ||
    !context.UserSpecialEditionState
  ) {
    return BASIS_POINTS;
  }

  const normalizedUserId = normalizeAddress(userId);
  const registry = await context.SpecialEditionRegistryState.get('current');
  const editionIds = registry?.editionIds ?? [];
  let boostTotal = 0n;

  for (const editionId of editionIds) {
    const config = await context.SpecialEditionConfig.get(editionId.toString());
    if (!config || !config.exists) continue;

    const enabled = historyValueAt(
      config.changeTimestamps,
      config.enabledHistory,
      timestamp,
      config.enabled ? 1n : 0n
    );
    if (enabled === 0n) continue;

    const boostBps = historyValueAt(
      config.changeTimestamps,
      config.boostBpsHistory,
      timestamp,
      config.perTokenBoostBps
    );
    if (boostBps <= 0n) continue;

    const userEdition = await context.UserSpecialEditionState.get(
      `${normalizedUserId}:${editionId.toString()}`
    );
    const count = userEdition
      ? historyValueAt(
          userEdition.countTimestamps,
          userEdition.tokenCountHistory,
          timestamp,
          userEdition.tokenCount
        )
      : 0n;
    if (count > 0n) {
      boostTotal += count * boostBps;
    }
  }

  return BASIS_POINTS + boostTotal;
}

export async function calculateSpecialEditionMultiplierFromUser(
  context: handlerContext,
  userId: string,
  timestamp: number
): Promise<bigint> {
  return calculateSpecialEditionMultiplierAt(context, userId, timestamp);
}

async function collectSpecialEditionMultiplierBoundaries(
  context: handlerContext,
  userId: string,
  startTimestamp: number,
  endTimestamp: number
): Promise<number[]> {
  const boundaries = new Set<number>([startTimestamp, endTimestamp]);
  if (
    endTimestamp <= startTimestamp ||
    !context.SpecialEditionRegistryState ||
    !context.SpecialEditionConfig ||
    !context.UserSpecialEditionState
  ) {
    return Array.from(boundaries).sort((a, b) => a - b);
  }

  const normalizedUserId = normalizeAddress(userId);
  const registry = await context.SpecialEditionRegistryState.get('current');
  const editionIds = registry?.editionIds ?? [];

  for (const editionId of editionIds) {
    const config = await context.SpecialEditionConfig.get(editionId.toString());
    for (const ts of config?.changeTimestamps ?? []) {
      if (ts > startTimestamp && ts < endTimestamp) boundaries.add(ts);
    }

    const userEdition = await context.UserSpecialEditionState.get(
      `${normalizedUserId}:${editionId.toString()}`
    );
    for (const ts of userEdition?.countTimestamps ?? []) {
      if (ts > startTimestamp && ts < endTimestamp) boundaries.add(ts);
    }
  }

  // Taking delivery of a veDUST token steps this user's voting power at that
  // instant, so the multiplier has to be evaluated separately either side of it.
  // Without this boundary the segment spanning an acquisition scores a single
  // blended tier across its whole length - under-crediting the part where the
  // token was genuinely held. Gated exactly like the weighting itself, so
  // windows that are not ownership-weighted gain no boundary either.
  if (
    startTimestamp >= VP_OWNERSHIP_WEIGHTING_FROM &&
    context.UserTokenList &&
    context.UserTokenOwnership
  ) {
    const userTokens = await context.UserTokenList.get(normalizedUserId);
    for (const tokenId of userTokens?.tokenIds ?? []) {
      const ownership = await context.UserTokenOwnership.get(`${normalizedUserId}:${tokenId}`);
      const acquiredAt = ownership?.acquiredAt;
      if (acquiredAt !== undefined && acquiredAt > startTimestamp && acquiredAt < endTimestamp) {
        boundaries.add(acquiredAt);
      }
    }
  }

  return Array.from(boundaries).sort((a, b) => a - b);
}

export async function calculateAverageSpecialEditionMultiplierBps(
  context: handlerContext,
  userId: string,
  startTimestamp: number,
  endTimestamp: number
): Promise<bigint> {
  if (endTimestamp <= startTimestamp) {
    return calculateSpecialEditionMultiplierAt(context, userId, endTimestamp);
  }
  if (
    !context.SpecialEditionRegistryState ||
    !context.SpecialEditionConfig ||
    !context.UserSpecialEditionState
  ) {
    return BASIS_POINTS;
  }

  const normalizedUserId = normalizeAddress(userId);
  const sorted = await collectSpecialEditionMultiplierBoundaries(
    context,
    normalizedUserId,
    startTimestamp,
    endTimestamp
  );
  let weighted = 0n;
  let durationTotal = 0n;
  for (let i = 0; i < sorted.length - 1; i++) {
    const start = sorted[i];
    const end = sorted[i + 1];

    const duration = BigInt(end - start);
    const multiplier = await calculateSpecialEditionMultiplierAt(context, normalizedUserId, start);
    weighted += multiplier * duration;
    durationTotal += duration;
  }

  return weighted / durationTotal;
}

export async function refreshUserSpecialEditionState(
  context: handlerContext,
  userId: string,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  if (
    !context.SpecialEditionRegistryState ||
    !context.SpecialEditionConfig ||
    !context.UserSpecialEditionState ||
    !context.UserSpecialEditionAggregate
  ) {
    return {
      specialEditionCount: 0n,
      specialEditionMultiplier: BASIS_POINTS,
    };
  }

  const registry = await context.SpecialEditionRegistryState.get('current');
  const editionIds = registry?.editionIds ?? [];
  let specialEditionCount = 0n;

  for (const editionId of editionIds) {
    const state = await context.UserSpecialEditionState.get(
      `${normalizedUserId}:${editionId.toString()}`
    );
    if (state && state.tokenCount > 0n) {
      specialEditionCount += state.tokenCount;
    }
  }

  const specialEditionMultiplier = await calculateSpecialEditionMultiplierAt(
    context,
    normalizedUserId,
    timestamp
  );
  const aggregate = await getOrCreateUserSpecialEditionAggregate(
    context,
    normalizedUserId,
    timestamp
  );
  if (
    aggregate.specialEditionCount !== specialEditionCount ||
    aggregate.specialEditionMultiplier !== specialEditionMultiplier
  ) {
    context.UserSpecialEditionAggregate.set({
      ...aggregate,
      specialEditionCount,
      specialEditionMultiplier,
      updatedAt: timestamp,
    });
  }

  return { specialEditionCount, specialEditionMultiplier };
}

export async function applyUserSpecialEditionDelta(
  context: handlerContext,
  userId: string,
  editionId: bigint,
  delta: bigint,
  timestamp: number,
  txHash: string,
  reason: string,
  logIndex: number
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  if (normalizedUserId === ZERO_ADDRESS) return;
  if (
    !context.UserSpecialEditionState ||
    !context.UserSpecialEditionAggregate ||
    !context.SpecialEditionRegistryState ||
    !context.SpecialEditionConfig
  ) {
    return;
  }

  const userEdition = await getOrCreateUserSpecialEditionState(
    context,
    normalizedUserId,
    editionId,
    timestamp
  );
  const nextCount =
    delta < 0n && userEdition.tokenCount < -delta ? 0n : userEdition.tokenCount + delta;
  const countTimestamps = [...userEdition.countTimestamps];
  const tokenCountHistory = [...userEdition.tokenCountHistory];
  pushTimelineValue(countTimestamps, tokenCountHistory, timestamp, nextCount);

  context.UserSpecialEditionState.set({
    ...userEdition,
    tokenCount: nextCount,
    countTimestamps,
    tokenCountHistory,
    updatedAt: timestamp,
  });

  const aggregate = await refreshUserSpecialEditionState(context, normalizedUserId, timestamp);
  const leaderboardState = await getOrCreateUserLeaderboardState(
    context,
    normalizedUserId,
    timestamp
  );
  const combinedMultiplier = composeCombinedMultiplierBps(
    leaderboardState.nftMultiplier,
    aggregate.specialEditionMultiplier,
    leaderboardState.vpMultiplier
  );

  const updatedState = {
    ...leaderboardState,
    specialEditionCount: aggregate.specialEditionCount,
    specialEditionMultiplier: aggregate.specialEditionMultiplier,
    combinedMultiplier,
    lastUpdate: timestamp,
  };
  context.UserLeaderboardState.set(updatedState);
  createMultiplierSnapshot(context, updatedState, timestamp, txHash, reason, logIndex);
  context.UserSpecialEditionHistory.set({
    id: `${normalizedUserId}:${editionId.toString()}:${timestamp}:${txHash}:${logIndex}`,
    user_id: normalizedUserId,
    editionId,
    tokenCount: nextCount,
    specialEditionCount: aggregate.specialEditionCount,
    specialEditionMultiplier: aggregate.specialEditionMultiplier,
    timestamp,
    txHash,
    logIndex,
    changeReason: reason,
  });
}

export function createVPHistoryEntry(
  context: handlerContext,
  userAddress: string,
  tokenId: bigint,
  votingPower: bigint,
  timestamp: number,
  txHash: string,
  eventType: string,
  logIndex: number
): void {
  const normalizedUser = normalizeAddress(userAddress);
  const historyId = `${normalizedUser}:${timestamp}:${txHash}:${logIndex}`;
  context.UserVotingPowerHistory.set({
    id: historyId,
    user: normalizedUser,
    tokenId,
    votingPower,
    timestamp,
    txHash,
    eventType,
  });
}

export async function updateUserVotingPower(
  context: handlerContext,
  userAddress: string,
  tokenId: bigint,
  newVotingPower: bigint,
  timestamp: number,
  txHash: string,
  eventType: string,
  logIndex: number
): Promise<void> {
  const normalizedUser = normalizeAddress(userAddress);
  const state = await getOrCreateUserLeaderboardState(context, normalizedUser, timestamp);
  const oldVP = state.votingPower;

  const vpMultiplier = await calculateVPMultiplier(context, newVotingPower);
  const vpTierIndex = await findVPTierIndex(context, newVotingPower);

  const combinedMultiplier = composeCombinedMultiplierBps(
    state.nftMultiplier,
    state.specialEditionMultiplier ?? BASIS_POINTS,
    vpMultiplier
  );

  const updatedState = {
    ...state,
    votingPower: newVotingPower,
    vpMultiplier,
    vpTierIndex,
    combinedMultiplier,
    lastUpdate: timestamp,
  };

  context.UserLeaderboardState.set(updatedState);

  if (oldVP !== newVotingPower) {
    createMultiplierSnapshot(context, updatedState, timestamp, txHash, eventType, logIndex);
  }

  createVPHistoryEntry(
    context,
    normalizedUser,
    tokenId,
    newVotingPower,
    timestamp,
    txHash,
    eventType,
    logIndex
  );
}

// ============================================
// Price Oracle Helpers
// ============================================

export async function getAssetPriceUSD(
  context: handlerContext,
  assetAddress: string,
  timestamp?: number
): Promise<number> {
  const normalizedAsset = normalizeAddress(assetAddress);
  let priceOracle = await context.PriceOracleAsset.get(normalizedAsset);
  if (!priceOracle) {
    await ensureAssetPrice(context, normalizedAsset, timestamp ?? 0);
    priceOracle = await context.PriceOracleAsset.get(normalizedAsset);
    if (!priceOracle) return 0;
  }

  // Use lastPriceUsd if available, otherwise calculate from priceInEth
  if (priceOracle.lastPriceUsd && priceOracle.lastPriceUsd > 0) {
    return priceOracle.lastPriceUsd;
  }

  const USD_PRECISION = 1e8;
  return Number(priceOracle.priceInEth) / USD_PRECISION;
}

export async function ensureAssetPrice(
  context: handlerContext,
  assetAddress: string,
  timestamp: number
): Promise<void> {
  const normalizedAsset = normalizeAddress(assetAddress);
  const existing = await context.PriceOracleAsset.get(normalizedAsset);
  if (existing && existing.lastUpdateTimestamp > 0) return;

  let seedTimestamp = timestamp;
  if (timestamp > 0) {
    type LeaderboardStores = Pick<handlerContext, 'LeaderboardState' | 'LeaderboardEpoch'>;
    const stores: Partial<LeaderboardStores> = context;
    const state = await stores.LeaderboardState?.get('current');
    if (state && state.currentEpochNumber > 0n) {
      const epoch = await stores.LeaderboardEpoch?.get(state.currentEpochNumber.toString());
      if (epoch?.startTime && epoch.startTime > 0 && epoch.startTime < seedTimestamp) {
        // Seed the price timestamp at epoch start so first settlement accrues from epoch start.
        seedTimestamp = epoch.startTime;
      }
    }
  }

  const assetLc = normalizedAsset;
  let priceInEth = 100000000n; // default $1.00 (1e8)

  if (assetLc === USDC_ADDRESS || assetLc === USDT0_ADDRESS) {
    priceInEth = 100000000n;
  } else if (assetLc === AUSD_ADDRESS || assetLc === EARNAUSD_ADDRESS) {
    priceInEth = 100000000n;
  } else if (assetLc === WETH_ADDRESS) {
    priceInEth = 445000000000n;
  } else if (assetLc === WBTC_ADDRESS) {
    priceInEth = 12000000000000n;
  } else if (assetLc === SHMON_ADDRESS) {
    priceInEth = 22000000000n;
  } else if (assetLc === WMON_ADDRESS) {
    priceInEth = 320000000n;
  }

  const lastPriceUsd = Number(priceInEth) / 1e8;

  context.PriceOracleAsset.set({
    id: normalizedAsset,
    oracle_id: existing?.oracle_id || '',
    priceSource: existing?.priceSource || '',
    dependentAssets: existing?.dependentAssets || [],
    priceType: existing?.priceType || '',
    platform: existing?.platform || '',
    priceInEth,
    isFallbackRequired: false,
    lastUpdateTimestamp: seedTimestamp,
    priceCacheExpiry: existing?.priceCacheExpiry || 0,
    fromChainlinkSourcesRegistry: existing?.fromChainlinkSourcesRegistry || false,
    lastPriceUsd,
    cumulativeUsdPriceHours: existing?.cumulativeUsdPriceHours || 0,
    resetTimestamp: existing?.resetTimestamp || 0,
    resetCumulativeUsdPriceHours: existing?.resetCumulativeUsdPriceHours || 0,
  });
}

export function createMultiplierSnapshot(
  context: handlerContext,
  state: {
    id: string;
    nftCount: bigint;
    nftMultiplier: bigint;
    specialEditionCount?: bigint;
    specialEditionMultiplier?: bigint;
    votingPower: bigint;
    vpMultiplier: bigint;
    combinedMultiplier: bigint;
  },
  timestamp: number,
  txHash: string,
  changeReason: string,
  logIndex?: number
): void {
  const snapshotId = `${state.id}:${timestamp}:${txHash}:${logIndex ?? 0}`;
  context.UserMultiplierSnapshot.set({
    id: snapshotId,
    user_id: state.id,
    timestamp,
    nftCount: state.nftCount,
    nftMultiplier: state.nftMultiplier,
    specialEditionCount: state.specialEditionCount ?? 0n,
    specialEditionMultiplier: state.specialEditionMultiplier ?? BASIS_POINTS,
    votingPower: state.votingPower,
    vpMultiplier: state.vpMultiplier,
    combinedMultiplier: state.combinedMultiplier,
    changeReason,
    txHash,
  });
}

export async function recalculateUserTotalVP(
  context: handlerContext,
  userAddress: string,
  timestamp: number,
  txHash: string,
  eventType: string,
  logIndex: number,
  blockNumber?: bigint
): Promise<void> {
  if (blockNumber !== undefined && Number(blockNumber) < DUST_LOCK_START_BLOCK) {
    return;
  }

  const userTokens = await context.UserTokenList.get(userAddress);
  if (!userTokens || !userTokens.tokenIds || userTokens.tokenIds.length === 0) {
    const state = await getOrCreateUserLeaderboardState(context, userAddress, timestamp);

    context.UserLeaderboardState.set({
      ...state,
      votingPower: 0n,
      vpMultiplier: BASIS_POINTS,
      vpTierIndex: 0n,
      combinedMultiplier: composeCombinedMultiplierBps(
        state.nftMultiplier,
        state.specialEditionMultiplier ?? BASIS_POINTS,
        BASIS_POINTS
      ),
      lastUpdate: timestamp,
    });
    return;
  }

  let totalVotingPower = 0n;
  let maxVotingPower = 0n;
  let maxTokenId = 0n;

  for (const tokenId of userTokens.tokenIds) {
    const token = await context.DustLockToken.get(tokenId.toString());
    if (!token) continue;

    const vp = await calculateTokenVotingPower(token, timestamp);
    totalVotingPower += vp;

    if (vp > maxVotingPower) {
      maxVotingPower = vp;
      maxTokenId = tokenId;
    }
  }

  const state = await getOrCreateUserLeaderboardState(context, userAddress, timestamp);
  const oldVP = state.votingPower;

  const vpMultiplier = await calculateVPMultiplier(context, totalVotingPower);
  const vpTierIndex = await findVPTierIndex(context, totalVotingPower);

  const combinedMultiplier = composeCombinedMultiplierBps(
    state.nftMultiplier,
    state.specialEditionMultiplier ?? BASIS_POINTS,
    vpMultiplier
  );

  const updatedState = {
    ...state,
    votingPower: totalVotingPower,
    vpMultiplier,
    vpTierIndex,
    combinedMultiplier,
    lastUpdate: timestamp,
  };

  context.UserLeaderboardState.set(updatedState);

  // Compare oldVP to totalVotingPower (not maxVotingPower) to avoid false snapshots for multi-token users
  if (oldVP !== totalVotingPower) {
    createMultiplierSnapshot(context, updatedState, timestamp, txHash, eventType, logIndex);
  }

  if (maxTokenId > 0n) {
    createVPHistoryEntry(
      context,
      userAddress,
      maxTokenId,
      maxVotingPower,
      timestamp,
      txHash,
      eventType,
      logIndex
    );
  }
}

// ============================================
// Points Settlement Helpers
// ============================================

export async function getOrCreateUserReservePoints(
  context: handlerContext,
  userId: string,
  reserveId: string,
  _timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  const normalizedReserveId = reserveId.toLowerCase();
  const id = `${normalizedUserId}:${normalizedReserveId}`;
  let urp = await context.UserReservePoints.get(id);
  if (!urp) {
    urp = {
      id,
      user_id: normalizedUserId,
      reserve_id: normalizedReserveId,
      lastUpdateTimestamp: 0,
      lastDepositUsd: 0,
      lastBorrowUsd: 0,
      lastDepositIndex: 0,
      lastBorrowIndex: 0,
      lastDepositTokens: 0,
      lastEligibleDepositRaw: undefined,
      lastBorrowTokens: 0,
      depositPoints: 0n,
      borrowPoints: 0n,
      totalPoints: 0n,
      resetTimestamp: 0,
      resetDepositIndex: 0,
      resetBorrowIndex: 0,
    };
    context.UserReservePoints.set(urp);
  }
  return urp;
}

export async function getOrCreateUserEpochStats(
  context: handlerContext,
  userId: string,
  epochNumber: bigint,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  const id = `${normalizedUserId}:${epochNumber}`;
  let stats = await context.UserEpochStats.get(id);
  if (!stats) {
    stats = {
      id,
      user_id: normalizedUserId,
      epochNumber,
      depositPoints: 0n,
      borrowPoints: 0n,
      lpPoints: 0n,
      dailySupplyPoints: 0n,
      dailyBorrowPoints: 0n,
      dailyRepayPoints: 0n,
      dailyWithdrawPoints: 0n,
      dailyVPPoints: 0n,
      dailyLPPoints: 0n,
      manualAwardPoints: 0n,
      depositMultiplierBps: BASIS_POINTS,
      borrowMultiplierBps: BASIS_POINTS,
      vpMultiplierBps: BASIS_POINTS,
      lpMultiplierBps: BASIS_POINTS,
      depositPointsWithMultiplier: 0n,
      borrowPointsWithMultiplier: 0n,
      vpPointsWithMultiplier: 0n,
      lpPointsWithMultiplier: 0n,
      lastSupplyPointsDay: -1,
      lastBorrowPointsDay: -1,
      lastRepayPointsDay: -1,
      lastWithdrawPointsDay: -1,
      lastVPPointsDay: -1,
      lastVPAccrualTimestamp: 0,
      totalPoints: 0n,
      totalPointsWithMultiplier: 0n,
      totalMultiplierBps: BASIS_POINTS,
      lastAppliedMultiplierBps: BASIS_POINTS,
      testnetBonusBps: 0n,
      rank: 0,
      firstSeenAt: timestamp,
      lastUpdatedAt: 0,
    };
    setUserEpochStats(context, stats);
  }
  return stats;
}

export async function getOrCreateUserDailyActivity(
  context: handlerContext,
  userId: string,
  day: number,
  timestamp: number
) {
  const normalizedUserId = normalizeAddress(userId);
  const state = await context.LeaderboardState.get('current');
  const epochNumber = state && state.isActive ? state.currentEpochNumber.toString() : '0';
  const id = `${normalizedUserId}:${epochNumber}:${day}`;
  let activity = await context.UserDailyActivity.get(id);
  if (!activity) {
    activity = {
      id,
      user_id: normalizedUserId,
      day,
      hasSupplied: false,
      hasBorrowed: false,
      hasRepaid: false,
      hasWithdrawn: false,
      supplyTimestamp: undefined,
      borrowTimestamp: undefined,
      repayTimestamp: undefined,
      withdrawTimestamp: undefined,
      updatedAt: timestamp,
      dailySupplyUsdHighwater: 0,
      dailyBorrowUsdHighwater: 0,
      dailyRepayUsdHighwater: 0,
      dailyWithdrawUsdHighwater: 0,
    };
    context.UserDailyActivity.set(activity);
  }
  return activity;
}

function recomputeEpochTotalPoints(stats: {
  depositPoints: bigint;
  borrowPoints: bigint;
  lpPoints: bigint;
  dailySupplyPoints: bigint;
  dailyBorrowPoints: bigint;
  dailyRepayPoints: bigint;
  dailyWithdrawPoints: bigint;
  dailyVPPoints: bigint;
  dailyLPPoints: bigint;
  manualAwardPoints: bigint;
}): bigint {
  return (
    stats.depositPoints +
    stats.borrowPoints +
    stats.lpPoints +
    stats.dailySupplyPoints +
    stats.dailyBorrowPoints +
    stats.dailyRepayPoints +
    stats.dailyWithdrawPoints +
    stats.dailyVPPoints +
    stats.dailyLPPoints +
    stats.manualAwardPoints
  );
}

export async function updateLifetimePoints(
  context: handlerContext,
  userId: string,
  epochStats: {
    epochNumber: bigint;
    lastUpdatedAt: number;
  }
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  let userPoints = await context.UserPoints.get(normalizedUserId);
  if (!userPoints) {
    userPoints = {
      id: normalizedUserId,
      user_id: normalizedUserId,
      lifetimeDepositPoints: 0n,
      lifetimeBorrowPoints: 0n,
      lifetimeDailySupplyPoints: 0n,
      lifetimeDailyBorrowPoints: 0n,
      lifetimeDailyRepayPoints: 0n,
      lifetimeDailyWithdrawPoints: 0n,
      lifetimeDailyVPPoints: 0n,
      lifetimeTotalPoints: 0n,
      epochsParticipated: [],
      lifetimeEpochsIncluded: [],
      lastUpdatedAt: epochStats.lastUpdatedAt,
    };
    context.UserPoints.set(userPoints);

    const user = await context.User.get(normalizedUserId);
    if (user) {
      context.User.set({
        ...user,
        points_id: userPoints.id,
      });
    }
  }

  const existingEpochs = userPoints.epochsParticipated || [];
  const hasEpoch = existingEpochs.some(epoch => epoch === epochStats.epochNumber);
  const epochs = hasEpoch ? existingEpochs : [...existingEpochs, epochStats.epochNumber];

  let lifetimeDeposit = 0n;
  let lifetimeBorrow = 0n;
  let lifetimeDailySupply = 0n;
  let lifetimeDailyBorrow = 0n;
  let lifetimeDailyRepay = 0n;
  let lifetimeDailyWithdraw = 0n;
  let lifetimeDailyVP = 0n;
  let lifetimeTotal = 0n;

  for (const epoch of epochs) {
    const stats = await context.UserEpochStats.get(`${normalizedUserId}:${epoch}`);
    if (!stats) continue;

    lifetimeDeposit += stats.depositPoints;
    lifetimeBorrow += stats.borrowPoints;
    lifetimeDailySupply += stats.dailySupplyPoints;
    lifetimeDailyBorrow += stats.dailyBorrowPoints;
    lifetimeDailyRepay += stats.dailyRepayPoints;
    lifetimeDailyWithdraw += stats.dailyWithdrawPoints;
    lifetimeDailyVP += stats.dailyVPPoints;
    lifetimeTotal += stats.totalPoints;
  }

  context.UserPoints.set({
    ...userPoints,
    lifetimeDepositPoints: lifetimeDeposit,
    lifetimeBorrowPoints: lifetimeBorrow,
    lifetimeDailySupplyPoints: lifetimeDailySupply,
    lifetimeDailyBorrowPoints: lifetimeDailyBorrow,
    lifetimeDailyRepayPoints: lifetimeDailyRepay,
    lifetimeDailyWithdrawPoints: lifetimeDailyWithdraw,
    lifetimeDailyVPPoints: lifetimeDailyVP,
    lifetimeTotalPoints: lifetimeTotal,
    epochsParticipated: epochs,
    lifetimeEpochsIncluded: epochs,
    lastUpdatedAt: epochStats.lastUpdatedAt,
  });

  if (lifetimeTotal > 0n) {
    const userState = await getOrCreateUserLeaderboardState(
      context,
      normalizedUserId,
      epochStats.lastUpdatedAt
    );
    context.UserLeaderboardState.set({
      ...userState,
      lifetimePoints: lifetimeTotal,
      lastUpdate: epochStats.lastUpdatedAt,
    });

    // Only update all-time leaderboard if leaderboard is active
    const leaderboardState = await context.LeaderboardState.get('current');
    if (leaderboardState && leaderboardState.currentEpochNumber > 0n) {
      await updateAllTimeLeaderboard(
        context,
        normalizedUserId,
        Number(lifetimeTotal) / 1e18,
        epochStats.lastUpdatedAt
      );
    }
  }
}

type VotingPowerState = {
  votingPower: bigint;
  vpMultiplier: bigint;
  vpTierIndex: bigint;
  combinedMultiplierBps: bigint;
};

export async function refreshUserVotingPowerState(
  context: handlerContext,
  userId: string,
  timestamp: number
): Promise<VotingPowerState> {
  const normalizedUserId = normalizeAddress(userId);
  const state = await getOrCreateUserLeaderboardState(context, normalizedUserId, timestamp);
  const currentVP = await calculateCurrentVPFromStorage(context, normalizedUserId, timestamp);
  const { multiplier: vpMultiplier, tierIndex: vpTierIndex } = await resolveVPTier(
    context,
    currentVP
  );

  // Recalculate NFT multiplier from actual ownership to handle static boosts
  const nftMultiplier = await calculateNFTMultiplierFromUser(context, normalizedUserId);
  const specialEdition = await refreshUserSpecialEditionState(context, normalizedUserId, timestamp);

  const combinedMultiplierBps = composeCombinedMultiplierBps(
    nftMultiplier,
    specialEdition.specialEditionMultiplier,
    vpMultiplier
  );

  if (
    state.votingPower !== currentVP ||
    state.vpMultiplier !== vpMultiplier ||
    state.vpTierIndex !== vpTierIndex ||
    state.nftMultiplier !== nftMultiplier ||
    state.specialEditionCount !== specialEdition.specialEditionCount ||
    state.specialEditionMultiplier !== specialEdition.specialEditionMultiplier ||
    state.combinedMultiplier !== combinedMultiplierBps
  ) {
    context.UserLeaderboardState.set({
      ...state,
      votingPower: currentVP,
      vpMultiplier,
      vpTierIndex,
      nftMultiplier,
      specialEditionCount: specialEdition.specialEditionCount,
      specialEditionMultiplier: specialEdition.specialEditionMultiplier,
      combinedMultiplier: combinedMultiplierBps,
      lastUpdate: timestamp,
    });
  }

  return {
    votingPower: currentVP,
    vpMultiplier,
    vpTierIndex,
    combinedMultiplierBps,
  };
}

export async function calculateAverageCombinedMultiplierBps(
  context: handlerContext,
  userId: string,
  startTimestamp: number,
  endTimestamp: number
): Promise<bigint> {
  const normalizedUserId = normalizeAddress(userId);

  // Recalculate NFT multiplier from actual ownership to handle static boosts
  const nftMultiplier = await calculateNFTMultiplierFromUser(context, userId);
  const boundaries = await collectSpecialEditionMultiplierBoundaries(
    context,
    normalizedUserId,
    startTimestamp,
    endTimestamp
  );

  let weighted = 0n;
  let durationTotal = 0n;
  for (let i = 0; i < boundaries.length - 1; i++) {
    const start = boundaries[i];
    const end = boundaries[i + 1];

    const averageVP = await calculateAverageVPFromStorage(context, normalizedUserId, start, end);
    const vpMultiplier = await calculateVPMultiplier(context, averageVP);
    const specialEditionMultiplier = await calculateSpecialEditionMultiplierAt(
      context,
      normalizedUserId,
      start
    );
    const combinedMultiplierBps = composeCombinedMultiplierBps(
      nftMultiplier,
      specialEditionMultiplier,
      vpMultiplier
    );
    const duration = BigInt(end - start);
    weighted += combinedMultiplierBps * duration;
    durationTotal += duration;
  }

  if (durationTotal > 0n) {
    return weighted / durationTotal;
  }

  const currentVP = await calculateCurrentVPFromStorage(context, normalizedUserId, endTimestamp);
  const vpMultiplier = await calculateVPMultiplier(context, currentVP);
  const specialEditionMultiplier = await calculateSpecialEditionMultiplierAt(
    context,
    normalizedUserId,
    endTimestamp
  );
  return composeCombinedMultiplierBps(nftMultiplier, specialEditionMultiplier, vpMultiplier);
}

export async function applyMultipliersForUser(
  context: handlerContext,
  userId: string,
  rawPoints: number,
  timestamp: number,
  precomputed?: { combinedMultiplierBps: bigint }
): Promise<number> {
  const normalizedUserId = normalizeAddress(userId);
  const combinedMultiplierBps =
    precomputed?.combinedMultiplierBps ??
    (await refreshUserVotingPowerState(context, normalizedUserId, timestamp)).combinedMultiplierBps;
  let multiplier = Number(combinedMultiplierBps) / 10000;

  if (multiplier > MAX_MULTIPLIER) {
    multiplier = MAX_MULTIPLIER;
  }

  return rawPoints * multiplier;
}

export function applyCombinedMultiplierScaled(
  rawPointsScaled: bigint,
  combinedMultiplierBps: bigint
): bigint {
  let effectiveMultiplierBps = combinedMultiplierBps;
  const maxMultiplierBps = BigInt(MAX_MULTIPLIER * 10000);
  if (effectiveMultiplierBps > maxMultiplierBps) {
    effectiveMultiplierBps = maxMultiplierBps;
  }
  // rawPointsScaled * multiplierBps / 10000
  return (rawPointsScaled * effectiveMultiplierBps) / 10000n;
}

export function computeTotalPointsWithMultiplier(
  stats: {
    depositPointsWithMultiplier: bigint;
    borrowPointsWithMultiplier: bigint;
    vpPointsWithMultiplier: bigint;
    lpPointsWithMultiplier: bigint;
    dailySupplyPoints: bigint;
    dailyBorrowPoints: bigint;
    dailyRepayPoints: bigint;
    dailyWithdrawPoints: bigint;
    dailyLPPoints: bigint;
    manualAwardPoints: bigint;
  },
  userId?: string,
  epochNumber?: bigint
): bigint {
  const basePoints =
    stats.depositPointsWithMultiplier +
    stats.borrowPointsWithMultiplier +
    stats.vpPointsWithMultiplier +
    stats.lpPointsWithMultiplier +
    stats.dailySupplyPoints +
    stats.dailyBorrowPoints +
    stats.dailyRepayPoints +
    stats.dailyWithdrawPoints +
    stats.dailyLPPoints +
    stats.manualAwardPoints;

  // Apply testnet tier bonus for epoch 1 only
  if (epochNumber === 1n && userId) {
    const testnetBonusBps = getTestnetBonusBps(normalizeAddress(userId));
    if (testnetBonusBps > 0n) {
      // bonus is additive: base * (10000 + bonusBps) / 10000
      return (basePoints * (10000n + testnetBonusBps)) / 10000n;
    }
  }

  return basePoints;
}

export function getReserveNormalizedIncome(
  reserve: {
    liquidityIndex: bigint;
    liquidityRate: bigint;
    lastUpdateTimestamp: number;
  },
  timestamp: number
): bigint {
  if (reserve.liquidityIndex === 0n) {
    return 0n;
  }

  const lastUpdate = BigInt(reserve.lastUpdateTimestamp);
  const now = BigInt(timestamp);
  if (now <= lastUpdate) {
    return reserve.liquidityIndex;
  }

  const cumulated = calculateLinearInterest(reserve.liquidityRate, lastUpdate, now);
  return rayMul(RAY + cumulated, reserve.liquidityIndex);
}

export function getReserveNormalizedVariableDebt(
  reserve: {
    variableBorrowIndex: bigint;
    variableBorrowRate: bigint;
    lastUpdateTimestamp: number;
  },
  timestamp: number
): bigint {
  if (reserve.variableBorrowIndex === 0n) {
    return 0n;
  }

  const lastUpdate = BigInt(reserve.lastUpdateTimestamp);
  const now = BigInt(timestamp);
  if (now <= lastUpdate) {
    return reserve.variableBorrowIndex;
  }

  const cumulated = calculateCompoundedInterest(reserve.variableBorrowRate, lastUpdate, now);
  return rayMul(cumulated, reserve.variableBorrowIndex);
}

// Preserve the last index available at epoch end before either a Pool update
// or a configurator event advances the reserve's timestamp past it.
export async function maybeStoreEpochEndReserveSnapshot(
  context: handlerContext,
  reserve: Reserve,
  timestamp: number,
  { updatesIndices = false }: { updatesIndices?: boolean } = {}
): Promise<void> {
  const reserveId = reserve.id;
  const state = await context.LeaderboardState.get('current');
  if (!state || state.currentEpochNumber === 0n || state.isActive) {
    return;
  }

  const epoch = await context.LeaderboardEpoch.get(state.currentEpochNumber.toString());
  if (!epoch || epoch.endTime === undefined) return;

  const epochEndTime = epoch.endTime;
  // A rate update in the closing second supplies that second's indices. A
  // configuration change supplies none, and re-listing even resets them to zero.
  if (timestamp < epochEndTime || (timestamp === epochEndTime && updatesIndices)) return;
  if (reserve.lastUpdateTimestamp > epochEndTime) return;

  const snapshotId = `epochEnd:${state.currentEpochNumber.toString()}:${reserveId}`;
  const existing = await context.ReserveParamsHistoryItem.get(snapshotId);
  if (existing) return;

  const liquidityIndexAtEnd = getReserveNormalizedIncome(reserve, epochEndTime);
  const variableBorrowIndexAtEnd = getReserveNormalizedVariableDebt(reserve, epochEndTime);

  // Snapshot reserve indices at epoch end for accurate gap settlements.
  context.ReserveParamsHistoryItem.set({
    id: snapshotId,
    reserve_id: reserveId,
    variableBorrowRate: reserve.variableBorrowRate,
    variableBorrowIndex: variableBorrowIndexAtEnd,
    utilizationRate: reserve.utilizationRate,
    liquidityIndex: liquidityIndexAtEnd,
    liquidityRate: reserve.liquidityRate,
    totalLiquidity: reserve.totalLiquidity,
    totalATokenSupply: reserve.totalATokenSupply,
    totalLiquidityAsCollateral: reserve.totalLiquidityAsCollateral,
    availableLiquidity: reserve.availableLiquidity,
    priceInEth: reserve.priceInUsdE8,
    priceInUsd: reserve.priceInUsd,
    timestamp: epochEndTime,
    accruedToTreasury: reserve.accruedToTreasury,
    totalScaledDebt: reserve.totalScaledDebt,
    totalCurrentDebt: reserve.totalCurrentDebt,
    lifetimeScaledDebt: reserve.lifetimeScaledDebt,
    lifetimeCurrentDebt: reserve.lifetimeCurrentDebt,
    lifetimeLiquidity: reserve.lifetimeLiquidity,
    lifetimeRepayments: reserve.lifetimeRepayments,
    lifetimeWithdrawals: reserve.lifetimeWithdrawals,
    lifetimeBorrows: reserve.lifetimeBorrows,
    lifetimeLiquidated: reserve.lifetimeLiquidated,
    lifetimeFlashLoans: reserve.lifetimeFlashLoans,
    lifetimeFlashLoanPremium: reserve.lifetimeFlashLoanPremium,
    lifetimeFlashLoanLPPremium: reserve.lifetimeFlashLoanLPPremium,
    lifetimeFlashLoanProtocolPremium: reserve.lifetimeFlashLoanProtocolPremium,
    lifetimeReserveFactorAccrued: reserve.lifetimeReserveFactorAccrued,
    lifetimePortalLPFee: reserve.lifetimePortalLPFee,
    lifetimePortalProtocolFee: reserve.lifetimePortalProtocolFee,
    lifetimeSuppliersInterestEarned: reserve.lifetimeSuppliersInterestEarned,
  });
}

type IndexOverride = {
  liquidityIndex: bigint;
  variableBorrowIndex: bigint;
};

async function getEpochEndIndexOverride(
  context: handlerContext,
  reserveId: string,
  epochNumber: bigint,
  balanceTimestamp: number,
  reserveLastUpdateTimestamp: number
): Promise<IndexOverride | undefined> {
  /* c8 ignore start */
  if (balanceTimestamp >= reserveLastUpdateTimestamp) {
    return undefined;
  }
  /* c8 ignore end */

  const snapshotId = `epochEnd:${epochNumber.toString()}:${reserveId}`;
  const snapshot = await context.ReserveParamsHistoryItem.get(snapshotId);
  if (!snapshot || snapshot.timestamp !== balanceTimestamp) {
    return undefined;
  }

  return {
    liquidityIndex: snapshot.liquidityIndex,
    variableBorrowIndex: snapshot.variableBorrowIndex,
  };
}

export function getCurrentBalancesFromScaled(
  reserve: {
    liquidityIndex: bigint;
    liquidityRate: bigint;
    variableBorrowIndex: bigint;
    variableBorrowRate: bigint;
    lastUpdateTimestamp: number;
  },
  userReserve: {
    scaledATokenBalance: bigint;
    scaledTreasuryFees?: bigint;
    scaledDebt: bigint;
    currentATokenBalance: bigint;
    currentDebt: bigint;
  },
  timestamp: number,
  indexOverride?: IndexOverride,
  directional = false
): { supply: bigint; debt: bigint; eligibleSupply: bigint | undefined } {
  const historical = timestamp < reserve.lastUpdateTimestamp && !indexOverride;
  const liquidityIndex = historical
    ? 0n
    : (indexOverride?.liquidityIndex ?? getReserveNormalizedIncome(reserve, timestamp));
  const variableBorrowIndex = historical
    ? 0n
    : (indexOverride?.variableBorrowIndex ?? getReserveNormalizedVariableDebt(reserve, timestamp));
  const rounding = directional ? 'floor' : 'half-up';

  const supply =
    userReserve.scaledATokenBalance > 0n && liquidityIndex > 0n
      ? tokenBalance(userReserve.scaledATokenBalance, liquidityIndex, rounding)
      : userReserve.currentATokenBalance;

  const debt =
    userReserve.scaledDebt > 0n && variableBorrowIndex > 0n
      ? tokenBalance(userReserve.scaledDebt, variableBorrowIndex, directional ? 'ceil' : 'half-up')
      : userReserve.currentDebt;

  // Rounding the full balance first would also prorate its rounding error.
  // For a missing historical index the caller can use the saved checkpoint.
  const fees = userReserve.scaledTreasuryFees;
  let eligibleSupply: bigint | undefined = supply;
  if (fees) {
    const ordinary = userReserve.scaledATokenBalance - fees;
    if (ordinary <= 0n) eligibleSupply = 0n;
    else
      eligibleSupply =
        liquidityIndex > 0n ? tokenBalance(ordinary, liquidityIndex, rounding) : undefined;
  }
  return { supply, debt, eligibleSupply };
}

export async function updatePriceOracleIndex(
  context: handlerContext,
  oracleAsset: PriceOracleAsset,
  timestamp: number
) {
  const idxBefore = oracleAsset.cumulativeUsdPriceHours;
  let cumulativeUsdPriceHours = oracleAsset.cumulativeUsdPriceHours;
  const priceUsd =
    oracleAsset.lastPriceUsd > 0
      ? oracleAsset.lastPriceUsd
      : Number(oracleAsset.priceInEth) / E8_DIVISOR;

  let resetTimestamp = oracleAsset.resetTimestamp || 0;
  let resetCumulativeUsdPriceHours = oracleAsset.resetCumulativeUsdPriceHours || 0;

  const state = await context.LeaderboardState.get('current');
  const currentEpoch =
    state && state.isActive
      ? await context.LeaderboardEpoch.get(state.currentEpochNumber.toString())
      : null;
  const epochStartTs = currentEpoch?.startTime || 0;
  const isFirstUpdateInEpoch =
    epochStartTs > 0 && resetTimestamp < epochStartTs && timestamp >= epochStartTs;

  if (oracleAsset.lastUpdateTimestamp > 0 && priceUsd > 0) {
    let accumulateFromTs = oracleAsset.lastUpdateTimestamp;

    // If this is the first update in a new epoch and the last update was after epoch start,
    // backfill from epoch start instead (assume current price was valid since epoch start)
    if (isFirstUpdateInEpoch && oracleAsset.lastUpdateTimestamp > epochStartTs) {
      accumulateFromTs = epochStartTs;
    }

    const dtSeconds = timestamp - accumulateFromTs;
    if (dtSeconds > 0) {
      cumulativeUsdPriceHours += priceUsd * (dtSeconds / 3600);
    }
  }

  if (currentEpoch && isFirstUpdateInEpoch) {
    let baseline = idxBefore;
    if (
      oracleAsset.lastUpdateTimestamp > 0 &&
      oracleAsset.lastUpdateTimestamp < epochStartTs &&
      priceUsd > 0
    ) {
      const secondsToStart = epochStartTs - oracleAsset.lastUpdateTimestamp;
      if (secondsToStart > 0) {
        baseline += priceUsd * (secondsToStart / 3600);
      }
    }

    resetTimestamp = epochStartTs;
    resetCumulativeUsdPriceHours = baseline;
  }

  const updated = {
    ...oracleAsset,
    cumulativeUsdPriceHours,
    resetTimestamp,
    resetCumulativeUsdPriceHours,
    lastUpdateTimestamp: timestamp,
  };

  context.PriceOracleAsset.set(updated);

  return { updated, idxBefore };
}

type AccrueOptions = {
  skipPointAccrual?: boolean;
  combinedMultiplierBps?: bigint;
};

export async function accruePointsForUserReserve(
  context: handlerContext,
  userId: string,
  reserveId: string,
  timestamp: number,
  blockNumber: bigint,
  options?: AccrueOptions
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  const normalizedReserveId = reserveId.toLowerCase();
  const reserve = await context.Reserve.get(normalizedReserveId);
  if (!reserve) return;

  const userReserveId = `${normalizedUserId}-${normalizedReserveId}`;
  const userReserve = await context.UserReserve.get(userReserveId);
  if (!userReserve) return;

  const leaderboardState = await context.LeaderboardState.get('current');
  if (!leaderboardState || leaderboardState.currentEpochNumber === 0n) {
    return;
  }

  const isActiveEpoch = leaderboardState.isActive;
  let targetEpochNumber = leaderboardState.currentEpochNumber;
  let epochEndTime = 0;

  if (!isActiveEpoch) {
    const targetEpoch = await context.LeaderboardEpoch.get(targetEpochNumber.toString());
    if (!targetEpoch || targetEpoch.endTime === undefined) return;
    epochEndTime = targetEpoch.endTime;
  }

  const skipPointAccrual = options?.skipPointAccrual ?? false;
  const balanceTimestamp =
    !skipPointAccrual && !isActiveEpoch && epochEndTime > 0 && timestamp > epochEndTime
      ? epochEndTime
      : timestamp;
  let urp = await getOrCreateUserReservePoints(
    context,
    normalizedUserId,
    normalizedReserveId,
    timestamp
  );
  const isEpochOver = !isActiveEpoch && epochEndTime > 0 && timestamp > epochEndTime;
  if (!skipPointAccrual && isEpochOver && urp.lastUpdateTimestamp >= epochEndTime) {
    return;
  }
  const indexOverride =
    balanceTimestamp < reserve.lastUpdateTimestamp
      ? await getEpochEndIndexOverride(
          context,
          normalizedReserveId,
          targetEpochNumber,
          balanceTimestamp,
          reserve.lastUpdateTimestamp
        )
      : undefined;
  const {
    supply: currentSupplyBI,
    eligibleSupply,
    debt: currentBorrowBI,
  } = getCurrentBalancesFromScaled(
    reserve,
    userReserve,
    balanceTimestamp,
    indexOverride,
    usesDirectionalRounding(reserve.pool_id, Number(blockNumber))
  );

  await ensureAssetPrice(context, reserve.underlyingAsset, timestamp);
  const oracleAsset = await context.PriceOracleAsset.get(reserve.price);
  if (!oracleAsset) return;

  const { updated: updatedOracle, idxBefore } = await updatePriceOracleIndex(
    context,
    oracleAsset,
    timestamp
  );

  let idx = updatedOracle.cumulativeUsdPriceHours;

  // Cap the price index at epoch end so gap settlements don't earn extra points.
  if (!isActiveEpoch && epochEndTime > 0 && timestamp > epochEndTime) {
    const lastPriceUsd = updatedOracle.lastPriceUsd;
    if (lastPriceUsd > 0) {
      const gapSeconds = timestamp - epochEndTime;
      const gapAccumulation = lastPriceUsd * (gapSeconds / 3600);
      idx = Math.max(0, idx - gapAccumulation);
    }
  }

  if (targetEpochNumber === 0n) return;

  const epochStatsId = `${normalizedUserId}:${targetEpochNumber}`;
  let epochStats = await context.UserEpochStats.get(epochStatsId);
  if (!epochStats) {
    /* c8 ignore next */
    if (!isActiveEpoch && currentSupplyBI === 0n && currentBorrowBI === 0n) {
      return;
    }

    epochStats = {
      id: epochStatsId,
      user_id: normalizedUserId,
      epochNumber: targetEpochNumber,
      depositPoints: 0n,
      borrowPoints: 0n,
      lpPoints: 0n,
      dailySupplyPoints: 0n,
      dailyBorrowPoints: 0n,
      dailyRepayPoints: 0n,
      dailyWithdrawPoints: 0n,
      dailyVPPoints: 0n,
      dailyLPPoints: 0n,
      manualAwardPoints: 0n,
      depositMultiplierBps: BASIS_POINTS,
      borrowMultiplierBps: BASIS_POINTS,
      vpMultiplierBps: BASIS_POINTS,
      lpMultiplierBps: BASIS_POINTS,
      depositPointsWithMultiplier: 0n,
      borrowPointsWithMultiplier: 0n,
      vpPointsWithMultiplier: 0n,
      lpPointsWithMultiplier: 0n,
      lastSupplyPointsDay: -1,
      lastBorrowPointsDay: -1,
      lastRepayPointsDay: -1,
      lastWithdrawPointsDay: -1,
      lastVPPointsDay: -1,
      lastVPAccrualTimestamp: 0,
      totalPoints: 0n,
      totalPointsWithMultiplier: 0n,
      totalMultiplierBps: BASIS_POINTS,
      lastAppliedMultiplierBps: BASIS_POINTS,
      testnetBonusBps: 0n,
      rank: 0,
      firstSeenAt: timestamp,
      lastUpdatedAt: timestamp,
    };
  }

  const targetEpoch = await context.LeaderboardEpoch.get(targetEpochNumber.toString());
  if (!targetEpoch) return;
  const epochStartTs = targetEpoch.startTime;

  const config = await context.LeaderboardConfig.get('global');
  const depositRateBps = config?.depositRateBps ?? DEFAULT_DEPOSIT_RATE_BPS;
  const borrowRateBps = config?.borrowRateBps ?? DEFAULT_BORROW_RATE_BPS;

  if (urp.resetTimestamp < epochStartTs) {
    const useResetBaseline =
      updatedOracle.resetTimestamp >= epochStartTs &&
      updatedOracle.resetTimestamp <= epochStartTs + 60;

    const baselineIndex = useResetBaseline ? updatedOracle.resetCumulativeUsdPriceHours : idxBefore;
    urp = {
      ...urp,
      resetTimestamp: epochStartTs,
      resetDepositIndex: baselineIndex,
      resetBorrowIndex: baselineIndex,
    };
  }

  let depositPointsScaled = 0n;
  let borrowPointsScaled = 0n;

  const currentDepositTokens = toDecimal(currentSupplyBI, reserve.decimals);
  const currentBorrowTokens = toDecimal(currentBorrowBI, reserve.decimals);
  const useEpochBaseline = urp.lastUpdateTimestamp < epochStartTs;
  const toScaledTokens = (tokens: number, decimals: number): bigint => {
    if (!Number.isFinite(tokens) || tokens <= 0) return 0n;
    const scale = Math.pow(10, decimals);
    return BigInt(Math.floor(tokens * scale));
  };

  // The public token and USD fields always include fees. Persist an exact
  // checkpoint for mixed positions so a later index cannot reprice accrual.
  const eligibleDepositRaw = eligibleSupply ?? urp.lastEligibleDepositRaw ?? 0n;
  const depositTokensScaledForAccrual = useEpochBaseline
    ? eligibleDepositRaw
    : userReserve.scaledTreasuryFees
      ? (urp.lastEligibleDepositRaw ?? eligibleDepositRaw)
      : toScaledTokens(urp.lastDepositTokens, reserve.decimals);
  const borrowTokensScaledForAccrual = useEpochBaseline
    ? currentBorrowBI
    : toScaledTokens(urp.lastBorrowTokens, reserve.decimals);
  // First settle in a new epoch: treat current balances as the epoch-entry baseline.
  const fallbackPriceUsdE8 =
    updatedOracle.priceInEth > 0n
      ? updatedOracle.priceInEth
      : updatedOracle.lastPriceUsd > 0
        ? BigInt(Math.floor(updatedOracle.lastPriceUsd * 1e8))
        : 0n;
  const fallbackDeltaE8 =
    useEpochBaseline && fallbackPriceUsdE8 > 0n && balanceTimestamp > epochStartTs
      ? (fallbackPriceUsdE8 * BigInt(balanceTimestamp - epochStartTs)) / 3600n
      : 0n;
  const decimalsScale = pow10(reserve.decimals);
  const pointsDenominator = decimalsScale * 10n ** 8n * BASIS_POINTS * HOURS_PER_DAY_BI;

  if (depositTokensScaledForAccrual > 0n) {
    const lastIndex = Math.max(urp.lastDepositIndex, urp.resetDepositIndex);
    let deltaE8 = idx > lastIndex ? BigInt(Math.floor((idx - lastIndex) * 1e8)) : 0n;
    if (useEpochBaseline && deltaE8 === 0n && fallbackDeltaE8 > 0n) {
      deltaE8 = fallbackDeltaE8;
    }
    if (deltaE8 > 0n) {
      depositPointsScaled =
        (depositTokensScaledForAccrual * deltaE8 * depositRateBps * POINTS_SCALE) /
        pointsDenominator;
    }
  }

  if (borrowTokensScaledForAccrual > 0n) {
    const lastIndex = Math.max(urp.lastBorrowIndex, urp.resetBorrowIndex);
    let deltaE8 = idx > lastIndex ? BigInt(Math.floor((idx - lastIndex) * 1e8)) : 0n;
    if (useEpochBaseline && deltaE8 === 0n && fallbackDeltaE8 > 0n) {
      deltaE8 = fallbackDeltaE8;
    }
    if (deltaE8 > 0n) {
      borrowPointsScaled =
        (borrowTokensScaledForAccrual * deltaE8 * borrowRateBps * POINTS_SCALE) / pointsDenominator;
    }
  }

  let currentDepositUsd = 0;
  let currentBorrowUsd = 0;

  if (updatedOracle.priceInEth > 0n) {
    const priceUsd = Number(updatedOracle.priceInEth) / E8_DIVISOR;
    currentDepositUsd = currentDepositTokens * priceUsd;
    currentBorrowUsd = currentBorrowTokens * priceUsd;
  }

  if (skipPointAccrual) {
    depositPointsScaled = 0n;
    borrowPointsScaled = 0n;
  }

  const updatedUrp = {
    ...urp,
    depositPoints: urp.depositPoints + depositPointsScaled,
    borrowPoints: urp.borrowPoints + borrowPointsScaled,
    lastDepositTokens: currentDepositTokens,
    lastEligibleDepositRaw: userReserve.scaledTreasuryFees ? eligibleDepositRaw : undefined,
    lastBorrowTokens: currentBorrowTokens,
    lastDepositUsd: currentDepositUsd,
    lastBorrowUsd: currentBorrowUsd,
    lastDepositIndex: idx,
    lastBorrowIndex: idx,
    lastUpdateTimestamp: timestamp,
  };

  context.UserReservePoints.set({
    ...updatedUrp,
    totalPoints: updatedUrp.depositPoints + updatedUrp.borrowPoints,
  });

  if (!skipPointAccrual && (depositPointsScaled > 0n || borrowPointsScaled > 0n)) {
    epochStats = {
      ...epochStats,
      depositPoints: epochStats.depositPoints + depositPointsScaled,
      borrowPoints: epochStats.borrowPoints + borrowPointsScaled,
      totalPoints: recomputeEpochTotalPoints({
        ...epochStats,
        depositPoints: epochStats.depositPoints + depositPointsScaled,
        borrowPoints: epochStats.borrowPoints + borrowPointsScaled,
      }),
      lastUpdatedAt: timestamp,
    };

    const accrualStartTimestamp = useEpochBaseline ? epochStartTs : urp.lastUpdateTimestamp;
    const accrualEndTimestamp = balanceTimestamp;
    const combinedMultiplierBps =
      accrualEndTimestamp > accrualStartTimestamp
        ? await calculateAverageCombinedMultiplierBps(
            context,
            normalizedUserId,
            accrualStartTimestamp,
            accrualEndTimestamp
          )
        : (options?.combinedMultiplierBps ??
          (await refreshUserVotingPowerState(context, normalizedUserId, timestamp))
            .combinedMultiplierBps);

    let depositPointsWithMultiplier = epochStats.depositPointsWithMultiplier;
    let borrowPointsWithMultiplier = epochStats.borrowPointsWithMultiplier;
    let depositMultiplierBps = epochStats.depositMultiplierBps;
    let borrowMultiplierBps = epochStats.borrowMultiplierBps;

    if (depositPointsScaled > 0n) {
      depositPointsWithMultiplier += applyCombinedMultiplierScaled(
        depositPointsScaled,
        combinedMultiplierBps
      );
      depositMultiplierBps = combinedMultiplierBps;
    }

    if (borrowPointsScaled > 0n) {
      borrowPointsWithMultiplier += applyCombinedMultiplierScaled(
        borrowPointsScaled,
        combinedMultiplierBps
      );
      borrowMultiplierBps = combinedMultiplierBps;
    }

    const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
      {
        ...epochStats,
        depositPointsWithMultiplier,
        borrowPointsWithMultiplier,
        vpPointsWithMultiplier: epochStats.vpPointsWithMultiplier,
      },
      normalizedUserId,
      targetEpochNumber
    );

    const testnetBonusBps = targetEpochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
    epochStats = {
      ...epochStats,
      depositMultiplierBps,
      borrowMultiplierBps,
      depositPointsWithMultiplier,
      borrowPointsWithMultiplier,
      totalPointsWithMultiplier,
      totalMultiplierBps: combinedMultiplierBps,
      lastAppliedMultiplierBps: combinedMultiplierBps,
      testnetBonusBps,
    };

    setUserEpochStats(context, epochStats);
    await updateLifetimePoints(context, normalizedUserId, epochStats);

    const finalPoints = Number(totalPointsWithMultiplier) / 1e18;
    await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
  }
}

export async function syncUserReservePointsBaseline(
  context: handlerContext,
  userId: string,
  reserveId: string,
  timestamp: number,
  blockNumber: bigint
): Promise<void> {
  if (Number(blockNumber) < LEADERBOARD_START_BLOCK) return;

  // Update baseline after a balance change without accruing points.
  const normalizedUserId = normalizeAddress(userId);
  const normalizedReserveId = reserveId.toLowerCase();
  await accruePointsForUserReserve(
    context,
    normalizedUserId,
    normalizedReserveId,
    timestamp,
    blockNumber,
    {
      skipPointAccrual: true,
    }
  );
}

export async function settlePointsForUser(
  context: handlerContext,
  userId: string,
  reserveId: string | null,
  timestamp: number,
  blockNumber: bigint,
  options?: {
    ignoreCooldown?: boolean;
    skipLPSync?: boolean;
  }
): Promise<void> {
  ensureBlockCache(context, blockNumber);
  const normalizedUserId = normalizeAddress(userId);
  // Blacklisted from Tide 9 on: accrue nothing and touch nothing. Multiplier state is
  // deliberately not refreshed either -- it only feeds points this address cannot earn.
  if (isPointAccrualBlacklisted(normalizedUserId, timestamp)) return;
  const normalizedReserveId = reserveId ? reserveId.toLowerCase() : null;
  // Inside a prefilled Tide the stored figures are authoritative; recomputing would overwrite
  // settled, paid history with today's arithmetic. The user's IDENTITY state is still built,
  // because that is what live settlement reads once the prefilled span ends: a user whose only
  // activity fell inside a prefilled Tide would otherwise never gain a UserReserveList or a
  // UserLeaderboardState, and the first live Tide could not see them. Measured before this:
  // 4,164 of 11,554 users present in the prefilled Tides had no UserLeaderboardState at all.
  //
  // Neither call below carries points. addReserveToUserList maintains an id list;
  // refreshUserVotingPowerState creates the state row with neutral 10000 bps multipliers and
  // zero lifetime points, then updates only voting-power and multiplier fields. The epoch
  // figures keep coming from disk, and setUserEpochStats still refuses writes for a prefilled
  // epoch. This mirrors the two early returns below, which already refresh voting-power state
  // before bailing out.
  if (isPrefilledTimestamp(timestamp)) {
    if (normalizedReserveId) {
      await addReserveToUserList(context, normalizedUserId, normalizedReserveId, timestamp);
    }
    await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
    return;
  }
  const leaderboardState = await getCachedLeaderboardState(context);
  // Allow settlements during gap; accrual is capped at the epoch end.
  if (Number(blockNumber) < LEADERBOARD_START_BLOCK) {
    await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
    return;
  }

  if (!leaderboardState || leaderboardState.currentEpochNumber === 0n) {
    await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
    return;
  }

  const epoch = await getCachedEpoch(context, leaderboardState.currentEpochNumber);
  if (!epoch) return;

  const balanceTimestamp =
    !leaderboardState.isActive && epoch.endTime && timestamp > epoch.endTime
      ? epoch.endTime
      : timestamp;

  if (!options?.skipLPSync) {
    await settleUserLPPositions(context, normalizedUserId, timestamp, blockNumber);
  }
  const vpState = await refreshUserVotingPowerState(context, normalizedUserId, timestamp);

  const config = await getCachedLeaderboardConfig(context);
  const cooldownSeconds = config?.cooldownSeconds ?? DEFAULT_COOLDOWN_SECONDS;

  let epochStats = await getOrCreateUserEpochStats(
    context,
    normalizedUserId,
    leaderboardState.currentEpochNumber,
    timestamp
  );
  const previousEpochUpdatedAt = epochStats.lastUpdatedAt;

  const ignoreCooldown = options?.ignoreCooldown ?? false;
  let inCooldown = false;
  if (!ignoreCooldown && leaderboardState.isActive && previousEpochUpdatedAt > 0) {
    const elapsed = timestamp - previousEpochUpdatedAt;
    if (elapsed < cooldownSeconds) {
      inCooldown = true;
    }
  }

  if (normalizedReserveId) {
    await addReserveToUserList(context, normalizedUserId, normalizedReserveId, timestamp);
  }

  const userReserveList = await context.UserReserveList.get(normalizedUserId);
  const reserveIds =
    userReserveList?.reserveIds ?? (normalizedReserveId ? [normalizedReserveId] : []);

  let totalSupplyUsd = 0;
  let totalBorrowUsd = 0;

  if (reserveIds.length > 0) {
    for (const userReserveId of reserveIds) {
      const fullUserReserveId = `${normalizedUserId}-${userReserveId}`;
      const userReserve = await context.UserReserve.get(fullUserReserveId);
      if (!userReserve) continue;

      const reserve = await context.Reserve.get(userReserveId);
      if (!reserve) continue;

      const indexOverride =
        balanceTimestamp < reserve.lastUpdateTimestamp
          ? await getEpochEndIndexOverride(
              context,
              userReserveId,
              leaderboardState.currentEpochNumber,
              balanceTimestamp,
              reserve.lastUpdateTimestamp
            )
          : undefined;
      const {
        supply: currentSupplyBI,
        eligibleSupply,
        debt: currentDebtBI,
      } = getCurrentBalancesFromScaled(
        reserve,
        userReserve,
        balanceTimestamp,
        indexOverride,
        usesDirectionalRounding(reserve.pool_id, Number(blockNumber))
      );

      const hasSupply = currentSupplyBI > 0n;
      const hasDebt = currentDebtBI > 0n;
      if (!hasSupply && !hasDebt) continue;

      const shouldSettle =
        ignoreCooldown ||
        !inCooldown ||
        (normalizedReserveId ? userReserveId === normalizedReserveId : false);
      if (shouldSettle) {
        await accruePointsForUserReserve(
          context,
          normalizedUserId,
          userReserveId,
          timestamp,
          blockNumber,
          {
            combinedMultiplierBps: vpState.combinedMultiplierBps,
          }
        );
      }

      await ensureAssetPrice(context, reserve.underlyingAsset, timestamp);
      const priceOracleAsset = await context.PriceOracleAsset.get(reserve.price);
      if (!priceOracleAsset || priceOracleAsset.priceInEth === 0n) continue;

      const priceUsd = Number(priceOracleAsset.priceInEth) / E8_DIVISOR;
      const supplyTokens = toDecimal(
        eligibleSupply ??
          (await context.UserReservePoints.get(`${normalizedUserId}:${userReserveId}`))
            ?.lastEligibleDepositRaw ??
          0n,
        reserve.decimals
      );
      const borrowTokens = toDecimal(currentDebtBI, reserve.decimals);
      totalSupplyUsd += supplyTokens * priceUsd;
      totalBorrowUsd += borrowTokens * priceUsd;
    }

    const currentDay = getCurrentDay(timestamp);
    const activity = await getOrCreateUserDailyActivity(
      context,
      normalizedUserId,
      currentDay,
      timestamp
    );

    context.UserDailyActivity.set({
      ...activity,
      dailySupplyUsdHighwater: Math.max(totalSupplyUsd, activity.dailySupplyUsdHighwater),
      dailyBorrowUsdHighwater: Math.max(totalBorrowUsd, activity.dailyBorrowUsdHighwater),
      updatedAt: timestamp,
    });
  }

  const epochStatsId = `${normalizedUserId}:${leaderboardState.currentEpochNumber}`;
  const storedEpochStats = await context.UserEpochStats.get(epochStatsId);
  if (storedEpochStats) {
    epochStats = storedEpochStats;
  }

  const shouldSettleVp = ignoreCooldown || !inCooldown || normalizedReserveId !== null;
  const vpRateBps = config?.vpRateBps ?? 0n;
  if (shouldSettleVp && vpRateBps > 0n) {
    const vpAccrualStart = Math.max(epoch.startTime, epochStats.lastVPAccrualTimestamp);
    const vpAccrualEnd = balanceTimestamp;

    if (vpAccrualEnd > vpAccrualStart) {
      const averageVP = await calculateAverageVPFromStorage(
        context,
        normalizedUserId,
        vpAccrualStart,
        vpAccrualEnd
      );

      if (averageVP > 0n) {
        const avgVpUnits = Number(averageVP) / VP_DECIMALS;
        const vpDailyRate = Number(vpRateBps) / 10000;
        const vpRatePerSecond = vpDailyRate / SECONDS_PER_DAY;
        const vpPointsEarned = avgVpUnits * vpRatePerSecond * (vpAccrualEnd - vpAccrualStart);

        if (vpPointsEarned > 0) {
          // Convert to scaled BigInt
          const vpPointsScaled = toScaledPoints(vpPointsEarned);

          const combinedMultiplierBps = await calculateAverageCombinedMultiplierBps(
            context,
            normalizedUserId,
            vpAccrualStart,
            vpAccrualEnd
          );

          const nextDailyVpPoints = epochStats.dailyVPPoints + vpPointsScaled;
          const nextVpPointsWithMultiplier =
            epochStats.vpPointsWithMultiplier +
            applyCombinedMultiplierScaled(vpPointsScaled, combinedMultiplierBps);

          const baseStats = {
            ...epochStats,
            dailyVPPoints: nextDailyVpPoints,
            vpPointsWithMultiplier: nextVpPointsWithMultiplier,
            vpMultiplierBps: combinedMultiplierBps,
            totalMultiplierBps: combinedMultiplierBps,
            lastAppliedMultiplierBps: combinedMultiplierBps,
            lastVPAccrualTimestamp: vpAccrualEnd,
            lastUpdatedAt: timestamp,
          };

          const totalPoints = recomputeEpochTotalPoints(baseStats);
          const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
            baseStats,
            normalizedUserId,
            leaderboardState.currentEpochNumber
          );

          const testnetBonusBps =
            leaderboardState.currentEpochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
          const updatedStats = {
            ...baseStats,
            totalPoints,
            totalPointsWithMultiplier,
            testnetBonusBps,
          };

          setUserEpochStats(context, updatedStats);
          await updateLifetimePoints(context, normalizedUserId, updatedStats);

          const finalPoints = Number(updatedStats.totalPointsWithMultiplier) / 1e18;
          await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
        }
      }
    }
  }
}

export async function settlePointsForAllReserves(
  context: handlerContext,
  userId: string,
  timestamp: number,
  blockNumber: bigint,
  options?: {
    ignoreCooldown?: boolean;
    skipLPSync?: boolean;
  }
): Promise<void> {
  await settlePointsForUser(
    context,
    normalizeAddress(userId),
    null,
    timestamp,
    blockNumber,
    options
  );
}

export async function awardDailySupplyPoints(
  context: handlerContext,
  userId: string,
  timestamp: number,
  _blockNumber?: bigint
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  if (isPointAccrualBlacklisted(normalizedUserId, timestamp)) return;
  if (isPrefilledTimestamp(timestamp)) return;
  const leaderboardState = await context.LeaderboardState.get('current');
  if (
    !leaderboardState ||
    leaderboardState.currentEpochNumber === 0n ||
    !leaderboardState.isActive
  ) {
    return;
  }

  const epochNumber = leaderboardState.currentEpochNumber;
  const epoch = await context.LeaderboardEpoch.get(epochNumber.toString());
  if (!epoch) return;
  const currentDay = getCurrentDay(timestamp);

  const config = await context.LeaderboardConfig.get('global');
  if (!config || config.supplyDailyBonus === 0) return;

  const epochStats = await getOrCreateUserEpochStats(
    context,
    normalizedUserId,
    epochNumber,
    timestamp
  );
  const activity = await getOrCreateUserDailyActivity(
    context,
    normalizedUserId,
    currentDay,
    timestamp
  );

  context.UserDailyActivity.set({
    ...activity,
    hasSupplied: true,
    supplyTimestamp: activity.hasSupplied ? activity.supplyTimestamp : timestamp,
    updatedAt: timestamp,
  });

  if (epochStats.lastSupplyPointsDay === currentDay) return;

  // Check anti-dust threshold
  if (activity.dailySupplyUsdHighwater < config.minDailyBonusUsd) return;

  const dailyBonus = config.supplyDailyBonus;
  const dailyBonusScaled = toScaledPoints(dailyBonus);
  const updatedStats = {
    ...epochStats,
    dailySupplyPoints: epochStats.dailySupplyPoints + dailyBonusScaled,
    lastSupplyPointsDay: currentDay,
    lastUpdatedAt: timestamp,
  };
  const totalPoints = recomputeEpochTotalPoints(updatedStats);
  const vpState = await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
  const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
    updatedStats,
    normalizedUserId,
    epochNumber
  );

  const testnetBonusBps = epochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
  setUserEpochStats(context, {
    ...updatedStats,
    totalPoints,
    totalPointsWithMultiplier,
    totalMultiplierBps: vpState.combinedMultiplierBps,
    lastAppliedMultiplierBps: vpState.combinedMultiplierBps,
    testnetBonusBps,
  });

  await updateLifetimePoints(context, normalizedUserId, {
    epochNumber: epochStats.epochNumber,
    lastUpdatedAt: timestamp,
  });

  const finalPoints = Number(totalPointsWithMultiplier) / 1e18;
  await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
}

export async function awardDailyBorrowPoints(
  context: handlerContext,
  userId: string,
  timestamp: number,
  _blockNumber?: bigint
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  if (isPointAccrualBlacklisted(normalizedUserId, timestamp)) return;
  if (isPrefilledTimestamp(timestamp)) return;
  const leaderboardState = await context.LeaderboardState.get('current');
  if (
    !leaderboardState ||
    leaderboardState.currentEpochNumber === 0n ||
    !leaderboardState.isActive
  ) {
    return;
  }

  const epochNumber = leaderboardState.currentEpochNumber;
  const epoch = await context.LeaderboardEpoch.get(epochNumber.toString());
  if (!epoch) return;
  const currentDay = getCurrentDay(timestamp);

  const config = await context.LeaderboardConfig.get('global');
  if (!config || config.borrowDailyBonus === 0) return;

  const epochStats = await getOrCreateUserEpochStats(
    context,
    normalizedUserId,
    epochNumber,
    timestamp
  );
  const activity = await getOrCreateUserDailyActivity(
    context,
    normalizedUserId,
    currentDay,
    timestamp
  );

  context.UserDailyActivity.set({
    ...activity,
    hasBorrowed: true,
    borrowTimestamp: activity.hasBorrowed ? activity.borrowTimestamp : timestamp,
    updatedAt: timestamp,
  });

  if (epochStats.lastBorrowPointsDay === currentDay) return;

  // Check anti-dust threshold
  if (activity.dailyBorrowUsdHighwater < config.minDailyBonusUsd) return;

  const dailyBonus = config.borrowDailyBonus;
  const dailyBonusScaled = toScaledPoints(dailyBonus);
  const updatedStats = {
    ...epochStats,
    dailyBorrowPoints: epochStats.dailyBorrowPoints + dailyBonusScaled,
    lastBorrowPointsDay: currentDay,
    lastUpdatedAt: timestamp,
  };
  const totalPoints = recomputeEpochTotalPoints(updatedStats);
  const vpState = await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
  const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
    updatedStats,
    normalizedUserId,
    epochNumber
  );

  const testnetBonusBps = epochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
  setUserEpochStats(context, {
    ...updatedStats,
    totalPoints,
    totalPointsWithMultiplier,
    totalMultiplierBps: vpState.combinedMultiplierBps,
    lastAppliedMultiplierBps: vpState.combinedMultiplierBps,
    testnetBonusBps,
  });

  await updateLifetimePoints(context, normalizedUserId, {
    epochNumber: epochStats.epochNumber,
    lastUpdatedAt: timestamp,
  });

  const finalPoints = Number(totalPointsWithMultiplier) / 1e18;
  await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
}

export async function awardDailyRepayPoints(
  context: handlerContext,
  userId: string,
  timestamp: number,
  _blockNumber?: bigint
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  if (isPointAccrualBlacklisted(normalizedUserId, timestamp)) return;
  if (isPrefilledTimestamp(timestamp)) return;
  const leaderboardState = await context.LeaderboardState.get('current');
  if (!leaderboardState || leaderboardState.currentEpochNumber === 0n || !leaderboardState.isActive)
    return;

  const epochNumber = leaderboardState.currentEpochNumber;
  const epoch = await context.LeaderboardEpoch.get(epochNumber.toString());
  if (!epoch) return;
  const currentDay = getCurrentDay(timestamp);

  const config = await context.LeaderboardConfig.get('global');
  if (!config || config.repayDailyBonus === 0) return;

  const epochStats = await getOrCreateUserEpochStats(
    context,
    normalizedUserId,
    epochNumber,
    timestamp
  );
  const activity = await getOrCreateUserDailyActivity(
    context,
    normalizedUserId,
    currentDay,
    timestamp
  );

  context.UserDailyActivity.set({
    ...activity,
    hasRepaid: true,
    repayTimestamp: activity.hasRepaid ? activity.repayTimestamp : timestamp,
    updatedAt: timestamp,
  });

  if (epochStats.lastRepayPointsDay === currentDay) return;

  if (activity.dailyRepayUsdHighwater < config.minDailyBonusUsd) return;

  const dailyBonus = config.repayDailyBonus;
  const dailyBonusScaled = toScaledPoints(dailyBonus);

  const updatedStats = {
    ...epochStats,
    dailyRepayPoints: epochStats.dailyRepayPoints + dailyBonusScaled,
    lastRepayPointsDay: currentDay,
    lastUpdatedAt: timestamp,
  };
  const totalPoints = recomputeEpochTotalPoints(updatedStats);
  const vpState = await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
  const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
    updatedStats,
    normalizedUserId,
    epochNumber
  );

  const testnetBonusBps = epochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
  setUserEpochStats(context, {
    ...updatedStats,
    totalPoints,
    totalPointsWithMultiplier,
    totalMultiplierBps: vpState.combinedMultiplierBps,
    lastAppliedMultiplierBps: vpState.combinedMultiplierBps,
    testnetBonusBps,
  });

  await updateLifetimePoints(context, normalizedUserId, {
    epochNumber: epochStats.epochNumber,
    lastUpdatedAt: timestamp,
  });

  const finalPoints = Number(totalPointsWithMultiplier) / 1e18;
  await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
}

export async function awardDailyWithdrawPoints(
  context: handlerContext,
  userId: string,
  timestamp: number,
  _blockNumber?: bigint
): Promise<void> {
  const normalizedUserId = normalizeAddress(userId);
  if (isPointAccrualBlacklisted(normalizedUserId, timestamp)) return;
  if (isPrefilledTimestamp(timestamp)) return;
  const leaderboardState = await context.LeaderboardState.get('current');
  if (!leaderboardState || leaderboardState.currentEpochNumber === 0n || !leaderboardState.isActive)
    return;

  const epochNumber = leaderboardState.currentEpochNumber;
  const epoch = await context.LeaderboardEpoch.get(epochNumber.toString());
  if (!epoch) return;
  const currentDay = getCurrentDay(timestamp);

  const config = await context.LeaderboardConfig.get('global');
  if (!config || config.withdrawDailyBonus === 0) return;

  const epochStats = await getOrCreateUserEpochStats(
    context,
    normalizedUserId,
    epochNumber,
    timestamp
  );
  const activity = await getOrCreateUserDailyActivity(
    context,
    normalizedUserId,
    currentDay,
    timestamp
  );

  context.UserDailyActivity.set({
    ...activity,
    hasWithdrawn: true,
    withdrawTimestamp: activity.hasWithdrawn ? activity.withdrawTimestamp : timestamp,
    updatedAt: timestamp,
  });

  if (epochStats.lastWithdrawPointsDay === currentDay) return;

  if (activity.dailyWithdrawUsdHighwater < config.minDailyBonusUsd) return;

  const dailyBonus = config.withdrawDailyBonus;
  const dailyBonusScaled = toScaledPoints(dailyBonus);

  const updatedStats = {
    ...epochStats,
    dailyWithdrawPoints: epochStats.dailyWithdrawPoints + dailyBonusScaled,
    lastWithdrawPointsDay: currentDay,
    lastUpdatedAt: timestamp,
  };
  const totalPoints = recomputeEpochTotalPoints(updatedStats);
  const vpState = await refreshUserVotingPowerState(context, normalizedUserId, timestamp);
  const totalPointsWithMultiplier = computeTotalPointsWithMultiplier(
    updatedStats,
    normalizedUserId,
    epochNumber
  );

  const testnetBonusBps = epochNumber === 1n ? getTestnetBonusBps(normalizedUserId) : 0n;
  setUserEpochStats(context, {
    ...updatedStats,
    totalPoints,
    totalPointsWithMultiplier,
    totalMultiplierBps: vpState.combinedMultiplierBps,
    lastAppliedMultiplierBps: vpState.combinedMultiplierBps,
    testnetBonusBps,
  });

  await updateLifetimePoints(context, normalizedUserId, {
    epochNumber: epochStats.epochNumber,
    lastUpdatedAt: timestamp,
  });

  const finalPoints = Number(totalPointsWithMultiplier) / 1e18;
  await updateLeaderboard(context, normalizedUserId, finalPoints, timestamp);
}

export { ZERO_ADDRESS };
