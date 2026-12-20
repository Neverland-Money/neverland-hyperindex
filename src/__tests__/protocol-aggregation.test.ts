import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  BASIS_POINTS,
  BOOTSTRAP_CONFIG,
  DEFAULT_DEPOSIT_RATE_BPS,
  EPOCH_1_START_TIME_OVERRIDE,
  KNOWN_GATEWAYS,
  LEADERBOARD_START_BLOCK,
  POINT_ACCRUAL_BLACKLIST_FROM,
  POINTS_SCALE,
  SECONDS_PER_DAY,
  usesDirectionalRounding,
} from '../helpers/constants';
import { createDefaultReserve } from '../helpers/entityHelpers';
import { applyTokenChange, calculateGrowth } from '../helpers/math';
import {
  updateProtocolStatsIncremental,
  updateReserveUsdValues,
} from '../helpers/protocolAggregation';
import {
  processCashWithdrawal,
  processEvents,
  TestHelpers,
  type MockDb,
  type MockEvent,
} from './v3-test-helpers';

import type { EvmOnEventContext as handlerContext } from 'envio';

process.env.ENVIO_ENABLE_EXTERNAL_CALLS = 'false';
process.env.ENVIO_ENABLE_ETH_CALLS = 'false';

const RAY = 10n ** 27n;
const DECIMALS = 6;
const UNIT = 10n ** 6n;

const ADDRESSES = {
  pool: '0x0000000000000000000000000000000000001001',
  assetA: '0x0000000000000000000000000000000000001002',
  assetB: '0x0000000000000000000000000000000000001003',
  aTokenA: '0x0000000000000000000000000000000000001004',
  vTokenA: '0x0000000000000000000000000000000000001005',
  aTokenB: '0x0000000000000000000000000000000000001006',
  vTokenB: '0x0000000000000000000000000000000000001007',
  user: '0x0000000000000000000000000000000000001008',
};

type TestHelpersApi = typeof TestHelpers;

function loadTestHelpers(): TestHelpersApi {
  return TestHelpers;
}

function createEventDataFactory() {
  let counter = 1;
  return (blockNumber: number, timestamp: number, srcAddress: string) => {
    const txHash = `0x${counter.toString(16).padStart(64, '0')}`;
    const mockEventData = {
      block: { number: blockNumber, timestamp },
      logIndex: counter,
      srcAddress,
      transaction: { hash: txHash },
    };
    counter += 1;
    return { mockEventData };
  };
}

function seedPool(mockDb: MockDb, pool: string, timestamp: number): MockDb {
  let nextDb = mockDb;
  nextDb = nextDb.entities.Protocol.set({ id: '1' });
  nextDb = nextDb.entities.Pool.set({
    id: pool,
    addressProviderId: 0n,
    protocol_id: '1',
    pool: undefined,
    poolCollateralManager: undefined,
    poolConfiguratorImpl: undefined,
    poolConfigurator: undefined,
    poolDataProviderImpl: undefined,
    poolImpl: undefined,
    proxyPriceProvider: undefined,
    bridgeProtocolFee: undefined,
    flashloanPremiumToProtocol: undefined,
    flashloanPremiumTotal: undefined,
    active: true,
    paused: false,
    lastUpdateTimestamp: timestamp,
  });
  return nextDb;
}

function seedReserve(
  mockDb: MockDb,
  params: {
    asset: string;
    pool: string;
    aToken: string;
    vToken: string;
    priceE8: bigint;
    timestamp: number;
    totalATokenSupply?: bigint;
    totalLiquidity?: bigint;
    availableLiquidity?: bigint;
    liquidityRate?: bigint;
    lastUpdateTimestamp?: number;
  }
) {
  const reserveId = `${params.asset}-${params.pool}`;
  const reserve = {
    ...createDefaultReserve(reserveId, params.pool, params.asset),
    decimals: DECIMALS,
    totalATokenSupply: params.totalATokenSupply ?? 0n,
    totalLiquidity: params.totalLiquidity ?? 0n,
    availableLiquidity: params.availableLiquidity ?? 0n,
    liquidityRate: params.liquidityRate ?? 0n,
    liquidityIndex: RAY,
    variableBorrowIndex: RAY,
    lastUpdateTimestamp: params.lastUpdateTimestamp ?? params.timestamp,
    isActive: true,
    borrowingEnabled: true,
  };

  let nextDb = mockDb;
  nextDb = nextDb.entities.Reserve.set(reserve);
  nextDb = nextDb.entities.SubToken.set({
    id: params.aToken,
    pool_id: params.pool,
    tokenContractImpl: undefined,
    underlyingAssetAddress: params.asset,
    underlyingAssetDecimals: DECIMALS,
  });
  nextDb = nextDb.entities.SubToken.set({
    id: params.vToken,
    pool_id: params.pool,
    tokenContractImpl: undefined,
    underlyingAssetAddress: params.asset,
    underlyingAssetDecimals: DECIMALS,
  });
  nextDb = nextDb.entities.PriceOracleAsset.set({
    id: params.asset,
    oracle_id: '',
    priceSource: '',
    dependentAssets: [],
    priceType: '',
    platform: '',
    priceInEth: params.priceE8,
    isFallbackRequired: false,
    lastUpdateTimestamp: params.timestamp,
    priceCacheExpiry: 0,
    fromChainlinkSourcesRegistry: false,
    lastPriceUsd: Number(params.priceE8) / 1e8,
    cumulativeUsdPriceHours: 0,
    resetTimestamp: 0,
    resetCumulativeUsdPriceHours: 0,
  });

  return { mockDb: nextDb, reserveId };
}

function toE8(amount: bigint, priceE8: bigint): bigint {
  const decimalsBI = 10n ** BigInt(DECIMALS);
  return (amount * priceE8) / decimalsBI;
}

function toUsd(e8: bigint): number {
  return Number(e8) / 1e8;
}

function assertApprox(actual: number, expected: number, epsilon = 1e-6) {
  assert.ok(Math.abs(actual - expected) < epsilon, `expected ${expected} got ${actual}`);
}

test('a price batch preloads both observations before writing them in log order', async () => {
  const mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();
  const reads: bigint[] = [];
  const prices = [100000000n, 200000000n];
  const events = prices.map(price => {
    const event = TestHelpers.AToken.PriceObserved.createMockEvent({
      asset: ADDRESSES.assetA,
      oracle: ADDRESSES.pool,
      baseUnit: 100000000n,
      ok: true,
      ...eventData(1, 1001, ADDRESSES.aTokenA),
    });
    // The handler reads the price once per pass, including the read-only preload.
    Object.defineProperty(event.params, 'price', {
      get() {
        reads.push(price);
        return price;
      },
    });
    return event;
  });

  const result = await processEvents({ events, mockDb });
  assert.deepEqual(reads.slice(0, 2).sort(), prices);
  assert.deepEqual(reads.slice(2), prices);
  assert.equal(mockDb.entities.PriceOracleAsset.get(ADDRESSES.assetA), undefined);
  assert.equal(
    result.mockDb.entities.PriceOracleAsset.get(ADDRESSES.assetA)?.priceInEth,
    prices[1]
  );
});

test('a failed preload is retried in order and a failed write rejects the batch', async () => {
  const mockDb = TestHelpers.MockDb.createMockDb();
  const event = TestHelpers.AToken.PriceObserved.createMockEvent({
    asset: ADDRESSES.assetA,
    oracle: ADDRESSES.pool,
    baseUnit: 100000000n,
    ok: true,
    ...createEventDataFactory()(1, 1001, ADDRESSES.aTokenA),
  });
  let reads = 0;
  Object.defineProperty(event.params, 'price', {
    get() {
      reads += 1;
      if (reads === 1) throw new Error('unavailable during preload');
      if (reads > 2) throw new Error('missing during processing');
      return 200000000n;
    },
  });

  const batch = { mockDb, events: [event] };
  const result = await processEvents(batch);
  assert.equal(
    result.mockDb.entities.PriceOracleAsset.get(ADDRESSES.assetA)?.priceInEth,
    200000000n
  );
  await assert.rejects(processEvents(batch), /missing during processing/);
  assert.equal(reads, 4);
});

test('protocol stats aggregate supplies across reserves', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 1000);

  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 1000,
  }));

  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetB,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenB,
    vToken: ADDRESSES.vTokenB,
    priceE8: 150000000n,
    timestamp: 1000,
  }));

  const supplyA = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 1000n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 1001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supplyA, mockDb });
  mockDb = await poolAction(mockDb, supplyA, 'Supply', 1000n * UNIT);

  const supplyB = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 500n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(2, 1002, ADDRESSES.aTokenB),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supplyB, mockDb });
  mockDb = await poolAction(mockDb, supplyB, 'Supply', 500n * UNIT, ADDRESSES.assetB);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);

  const suppliesA = toE8(1000n * UNIT, 200000000n);
  const suppliesB = toE8(500n * UNIT, 150000000n);
  const expectedSuppliesE8 = suppliesA + suppliesB;
  const expectedSuppliesUsd = toUsd(expectedSuppliesE8);

  assert.equal(stats?.suppliesE8, expectedSuppliesE8);
  assert.equal(stats?.tvlE8, expectedSuppliesE8);
  assertApprox(stats?.suppliesUsd ?? 0, expectedSuppliesUsd);
  assertApprox(stats?.tvlUsd ?? 0, expectedSuppliesUsd);
  assertApprox(stats?.availableUsd ?? 0, expectedSuppliesUsd);

  const combinedStats = stats as typeof stats & {
    combinedSuppliesE8?: bigint;
    combinedTvlE8?: bigint;
    combinedAvailableE8?: bigint;
    combinedSuppliesUsd?: number;
    combinedTvlUsd?: number;
    combinedAvailableUsd?: number;
  };
  assert.equal(combinedStats?.combinedSuppliesE8, expectedSuppliesE8);
  assert.equal(combinedStats?.combinedTvlE8, expectedSuppliesE8);
  assert.equal(combinedStats?.combinedAvailableE8, expectedSuppliesE8);
  assertApprox(combinedStats?.combinedSuppliesUsd ?? 0, expectedSuppliesUsd);
  assertApprox(combinedStats?.combinedTvlUsd ?? 0, expectedSuppliesUsd);
  assertApprox(combinedStats?.combinedAvailableUsd ?? 0, expectedSuppliesUsd);
});

test('aggregation helpers return early when data is missing', async () => {
  const noopStore = {
    get: async () => undefined,
    set: () => {},
  };
  const contextMissingReserve = {
    Reserve: noopStore,
    PriceOracleAsset: noopStore,
  } as unknown as handlerContext;

  await updateReserveUsdValues(contextMissingReserve, 'missing', 'asset', {
    number: 0,
    timestamp: 0,
  });

  const contextMissingOracle = {
    Reserve: {
      get: async () => ({
        id: 'reserve',
        decimals: 6,
        totalLiquidity: 0n,
        availableLiquidity: 0n,
        totalATokenSupply: 0n,
        totalCurrentDebt: 0n,
        lifetimeSuppliersInterestEarned: 0n,
        lifetimeReserveFactorAccrued: 0n,
      }),
      set: () => {},
    },
    PriceOracleAsset: noopStore,
  } as unknown as handlerContext;

  await updateReserveUsdValues(contextMissingOracle, 'reserve', 'asset', {
    number: 0,
    timestamp: 0,
  });

  // No ProtocolStats row: the delta is refused rather than applied, which is
  // the signal updateReserveUsdValues uses to skip the pool row too.
  const applied = await updateProtocolStatsIncremental(
    { ProtocolStats: noopStore } as unknown as handlerContext,
    {
      oldSuppliesUsd: 0,
      oldBorrowsUsd: 0,
      oldAvailableUsd: 0,
      newSuppliesUsd: 0,
      newBorrowsUsd: 0,
      newAvailableUsd: 0,
      oldSuppliesE8: 0n,
      oldBorrowsE8: 0n,
      oldAvailableE8: 0n,
      newSuppliesE8: 0n,
      newBorrowsE8: 0n,
      newAvailableE8: 0n,
      oldSuppliersInterestEarned: 0n,
      oldProtocolAccrued: 0n,
      newSuppliersInterestEarned: 0n,
      newProtocolAccrued: 0n,
      priceE8: 0n,
      decimals: 0,
    },
    0
  );
  assert.equal(applied, false);
});

test('borrows and available update after a debt mint and Pool borrow', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 2000);
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 2000,
  }));

  const supply = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 1000n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 2001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supply, mockDb });
  mockDb = await poolAction(mockDb, supply, 'Supply', 1000n * UNIT);

  const borrow = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 300n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(2, 2002, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: borrow, mockDb });
  mockDb = await poolAction(mockDb, borrow, 'Borrow', 300n * UNIT);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);

  const suppliesE8 = toE8(1000n * UNIT, 200000000n);
  const borrowsE8 = toE8(300n * UNIT, 200000000n);
  const availableE8 = toE8(700n * UNIT, 200000000n);

  assert.equal(stats?.suppliesE8, suppliesE8);
  assert.equal(stats?.borrowsE8, borrowsE8);
  assert.equal(stats?.availableE8, availableE8);
  assertApprox(stats?.suppliesUsd ?? 0, toUsd(suppliesE8));
  assertApprox(stats?.borrowsUsd ?? 0, toUsd(borrowsE8));
  assertApprox(stats?.availableUsd ?? 0, toUsd(availableE8));
});

const TIDE_9_BLOCK = 99_809_560;
const TIDE_9_START = POINT_ACCRUAL_BLACKLIST_FROM;

function seedActiveMarket(initialLiquidity = 100n * UNIT) {
  const pool = seedPool(TestHelpers.MockDb.createMockDb(), ADDRESSES.pool, TIDE_9_START);
  const { mockDb: seeded, reserveId } = seedReserve(pool, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: TIDE_9_START,
    totalATokenSupply: initialLiquidity,
    totalLiquidity: initialLiquidity,
    availableLiquidity: initialLiquidity,
  });
  let mockDb = seeded.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 9n,
    isActive: true,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({
    id: '9',
    epochNumber: 9n,
    startBlock: BigInt(TIDE_9_BLOCK),
    startTime: TIDE_9_START,
    isActive: true,
    scheduledStartTime: TIDE_9_START,
    scheduledEndTime: 0,
  });
  return { mockDb, reserveId };
}

test('treasury mints open a position and book revenue once', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket(0n);
  const eventData = createEventDataFactory();

  // A fee mint alone must not enroll a new user, even for an unlisted treasury.
  const treasury = '0x00000000000000000000000000000000000000aa';
  let mockDb = seeded.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: TIDE_9_START,
  });

  // The Pool mints aTokens against accrued fees. The underlying is already in the pool.
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: 50n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb });

  const positionId = `${treasury}-${reserveId}`;
  assert.equal(mockDb.entities.UserReserve.get(positionId)?.scaledATokenBalance, 50n * UNIT);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalATokenSupply, 50n * UNIT);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 0n);
  assert.equal(mockDb.entities.ProtocolStats.get('1')?.uniqueUsers, 0);
  assert.equal(mockDb.entities.UserReserveList.get(treasury), undefined);
  assert.deepEqual(mockDb.entities.UserDailyActivity.getAll(), []);
  assert.deepEqual(mockDb.entities.UserEpochStats.getAll(), []);
  assertApprox(mockDb.entities.ProtocolStats.get('1')?.protocolRevenueUsd ?? 0, 0);

  // Pool.MintedToTreasury is the single owner of revenue.
  const minted = TestHelpers.Pool.MintedToTreasury.createMockEvent({
    reserve: ADDRESSES.assetA,
    amountMinted: 50n * UNIT,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.MintedToTreasury.processEvent({ event: minted, mockDb });

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);

  const protocolRevenueE8 = toE8(50n * UNIT, 200000000n);
  const protocolRevenueUsd = toUsd(protocolRevenueE8);

  assertApprox(stats?.protocolRevenueUsd ?? 0, protocolRevenueUsd);
  assertApprox(stats?.supplyRevenueUsd ?? 0, 0);
  assertApprox(stats?.totalRevenueUsd ?? 0, protocolRevenueUsd);

  // The position created by the first fee mint is still outside the scoring list.
  const secondFee = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + SECONDS_PER_DAY, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: secondFee, mockDb });
  assert.equal(mockDb.entities.UserReserve.get(positionId)?.scaledATokenBalance, 51n * UNIT);
  assert.equal(mockDb.entities.UserReserveList.get(treasury), undefined);
  assert.deepEqual(mockDb.entities.UserEpochStats.getAll(), []);
});

async function seedTreasuryFees() {
  const { mockDb, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const treasury = '0x00000000000000000000000000000000000000aa';
  const configured = mockDb.entities.LeaderboardConfig.set({
    id: 'global',
    ...BOOTSTRAP_CONFIG,
    supplyDailyBonus: 1,
    withdrawDailyBonus: 1,
    lastUpdate: TIDE_9_START,
  });
  const seeded = configured.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: TIDE_9_START,
  });
  const event = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: 50n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  const funded = await TestHelpers.AToken.Mint.processEvent({ event, mockDb: seeded });
  assert.equal(funded.entities.User.get(treasury), undefined);
  return { funded, treasury, reserveId, eventData };
}

test('an eligible treasury earns no points while holding and withdrawing fees', async () => {
  const { funded, treasury, reserveId, eventData } = await seedTreasuryFees();
  let mockDb = funded;
  for (const [day, amount, remaining] of [
    [1, 20n, 30],
    [2, 30n, 0],
  ] as const) {
    const timestamp = TIDE_9_START + day * SECONDS_PER_DAY;
    const event = TestHelpers.AToken.Burn.createMockEvent({
      from: treasury,
      target: treasury,
      value: amount * UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(TIDE_9_BLOCK + day, timestamp, ADDRESSES.aTokenA),
    });
    mockDb = await processCashWithdrawal(mockDb, event, ADDRESSES.pool, ADDRESSES.assetA);
    const baseline = mockDb.entities.UserReservePoints.get(`${treasury}:${reserveId}`);
    assert.equal(baseline?.lastDepositUsd, 2 * remaining);
    assert.equal(baseline?.depositPoints, 0n);
    assert.equal(mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.totalPoints, 0n);
    const activityId = `${treasury}:9:${Math.floor(timestamp / SECONDS_PER_DAY)}`;
    assert.equal(mockDb.entities.UserDailyActivity.get(activityId)?.dailySupplyUsdHighwater, 0);
    assert.equal(mockDb.entities.UserDailyActivity.get(activityId)?.dailyWithdrawUsdHighwater, 0);
  }
});

for (const [action, tokenLog] of [
  ['Repay', 'Burn'],
  ['Repay', 'Mint'],
  ['Withdraw', 'Mint'],
  ['LiquidationCall', 'Mint'],
  ['LiquidationCall', 'Burn'],
] as const) {
  test(`aToken debit via ${tokenLog} follows Pool.${action} for redemptions and withdrawal points`, async () => {
    const { mockDb: seeded, reserveId } = seedActiveMarket();
    const eventData = createEventDataFactory();
    const user = ADDRESSES.user;
    const repaying = action === 'Repay';
    const withdrawing = action === 'Withdraw';
    const useBurn = tokenLog === 'Burn';
    const receiver = '0x0000000000000000000000000000000000001009';
    let mockDb = seeded.entities.LeaderboardConfig.set({
      id: 'global',
      ...BOOTSTRAP_CONFIG,
      withdrawDailyBonus: 1,
      repayDailyBonus: 1,
      minDailyBonusUsd: 5,
      lastUpdate: TIDE_9_START,
    });
    const supply = TestHelpers.AToken.Mint.createMockEvent({
      caller: user,
      onBehalfOf: user,
      value: 50n * UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supply, mockDb });
    const borrow = TestHelpers.VariableDebtToken.Mint.createMockEvent({
      caller: user,
      onBehalfOf: user,
      value: 10n * UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
    });
    mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: borrow, mockDb });
    const timestamp = TIDE_9_START + SECONDS_PER_DAY;
    const { mockEventData } = eventData(TIDE_9_BLOCK + 1, timestamp, ADDRESSES.aTokenA);
    const amount = 6n * UNIT;
    const index = useBurn ? RAY : (6n * RAY) / 5n;
    const reserve = mockDb.entities.Reserve.get(reserveId);
    assert.ok(reserve);
    mockDb = mockDb.entities.Reserve.set({ ...reserve, liquidityIndex: index });
    if (!withdrawing) {
      const event = TestHelpers.VariableDebtToken.Burn.createMockEvent({
        from: user,
        target: user,
        value: amount,
        balanceIncrease: 0n,
        index: RAY,
        mockEventData: { ...mockEventData, srcAddress: ADDRESSES.vTokenA, logIndex: 1 },
      });
      mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event, mockDb });
    }

    // Each action debits six. With ten accrued, the aToken only reports a net Mint of four.
    const tokenEvent = useBurn ? TestHelpers.AToken.Burn : TestHelpers.AToken.Mint;
    const debit = tokenEvent.createMockEvent({
      ...(useBurn
        ? {
            from: user,
            target: repaying ? ADDRESSES.aTokenA : receiver,
            value: amount,
            balanceIncrease: 0n,
          }
        : { caller: user, onBehalfOf: user, value: 4n * UNIT, balanceIncrease: 10n * UNIT }),
      index,
      mockEventData,
    });
    mockDb = await tokenEvent.processEvent({ event: debit, mockDb });
    const poolContract = '0x0000000000000000000000000000000000001010';
    mockDb = mockDb.entities.ContractToPoolMapping.set({
      id: poolContract,
      pool_id: ADDRESSES.pool,
    });
    const poolData = { ...mockEventData, srcAddress: poolContract, logIndex: 4 };
    if (repaying) {
      const event = TestHelpers.Pool.Repay.createMockEvent({
        reserve: ADDRESSES.assetA,
        user,
        repayer: user,
        amount,
        useATokens: true,
        mockEventData: poolData,
      });
      mockDb = await TestHelpers.Pool.Repay.processEvent({ event, mockDb });
      assert.equal(mockDb.entities.Repay.getAll()[0].amount, amount);
      assert.equal(mockDb.entities.UserEpochStats.get(`${user}:9`)?.dailyRepayPoints, POINTS_SCALE);
    } else if (withdrawing) {
      const event = TestHelpers.Pool.Withdraw.createMockEvent({
        reserve: ADDRESSES.assetA,
        user,
        to: receiver,
        amount,
        mockEventData: poolData,
      });
      mockDb = await TestHelpers.Pool.Withdraw.processEvent({ event, mockDb });
    } else {
      const event = TestHelpers.Pool.LiquidationCall.createMockEvent({
        collateralAsset: ADDRESSES.assetA,
        debtAsset: ADDRESSES.assetA,
        user,
        debtToCover: amount,
        liquidatedCollateralAmount: amount,
        liquidator: receiver,
        receiveAToken: false,
        mockEventData: poolData,
      });
      mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({ event, mockDb });
      assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeLiquidated, amount);
    }

    const position = mockDb.entities.UserReserve.get(`${user}-${reserveId}`);
    assert.equal(position?.scaledATokenBalance, (useBurn ? 44n : 45n) * UNIT);
    assert.equal(position?.currentATokenBalance, (useBurn ? 44n : 54n) * UNIT);
    assert.equal(position?.scaledDebt, (withdrawing ? 10n : 4n) * UNIT);
    assert.equal(
      mockDb.entities.Reserve.get(reserveId)?.availableLiquidity,
      reserve.availableLiquidity - (withdrawing ? amount : 0n)
    );
    assert.equal(mockDb.entities.RedeemUnderlying.getAll().length, withdrawing ? 1 : 0);
    const redeemId = `${debit.transaction.hash}:${debit.logIndex}:${user}-${reserveId}`;
    assert.equal(
      mockDb.entities.RedeemUnderlying.get(redeemId)?.to_id,
      withdrawing ? receiver : undefined
    );
    assert.equal(
      mockDb.entities.ReserveTx.get(redeemId)?.counterparty,
      withdrawing ? receiver : undefined
    );
    assert.equal(
      mockDb.entities.Reserve.get(reserveId)?.lifetimeWithdrawals,
      withdrawing ? amount : 0n
    );
    const historyId = `${debit.transaction.hash}-${debit.logIndex}`;
    assert.equal(
      mockDb.entities.ReserveParamsHistoryItem.get(historyId)?.lifetimeWithdrawals,
      withdrawing ? amount : 0n
    );
    const activityId = `${user}:9:${Math.floor(timestamp / SECONDS_PER_DAY)}`;
    const activity = mockDb.entities.UserDailyActivity.get(activityId);
    assert.equal(activity?.dailyRepayUsdHighwater, repaying ? 12 : 0);
    assert.equal(activity?.hasRepaid, repaying);
    assert.equal(
      mockDb.entities.UserEpochStats.get(`${user}:9`)?.dailyRepayPoints,
      repaying ? POINTS_SCALE : 0n
    );
    assert.equal(activity?.dailyWithdrawUsdHighwater, withdrawing ? 12 : 0);
    assert.equal(
      mockDb.entities.UserEpochStats.get(`${user}:9`)?.dailyWithdrawPoints,
      withdrawing ? POINTS_SCALE : 0n
    );
    assert.deepEqual(mockDb.entities.PendingATokenDebit.getAll(), []);
  });
}

test('a treasury withdrawal smaller than its interest reduces fees through Mint', async () => {
  const { funded, treasury, reserveId, eventData } = await seedTreasuryFees();
  const index = (6n * RAY) / 5n;
  const seeded = funded.entities.Reserve.set({
    ...funded.entities.Reserve.get(reserveId),
    liquidityIndex: index,
  });
  // 50 in fees grew to 60. Withdrawing six emits the net increase of four.
  const event = TestHelpers.AToken.Mint.createMockEvent({
    caller: treasury,
    onBehalfOf: treasury,
    value: 4n * UNIT,
    balanceIncrease: 10n * UNIT,
    index,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + SECONDS_PER_DAY, ADDRESSES.aTokenA),
  });
  const debited = await TestHelpers.AToken.Mint.processEvent({ event, mockDb: seeded });
  const withdraw = TestHelpers.Pool.Withdraw.createMockEvent({
    reserve: ADDRESSES.assetA,
    user: treasury,
    to: treasury,
    amount: 6n * UNIT,
    mockEventData: {
      srcAddress: ADDRESSES.pool,
      block: event.block,
      transaction: event.transaction,
      logIndex: event.logIndex + 1,
    },
  });
  const mockDb = await TestHelpers.Pool.Withdraw.processEvent({ event: withdraw, mockDb: debited });
  const position = mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 45n * UNIT);
  assert.equal(position?.scaledTreasuryFees, 45n * UNIT);
  assert.equal(position?.currentATokenBalance, 54n * UNIT);
  assert.equal(mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.totalPoints, 0n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeWithdrawals, 6n * UNIT);
  assert.equal(mockDb.entities.RedeemUnderlying.getAll()[0].amount, 6n * UNIT);
  assert.equal(mockDb.entities.ReserveTx.getAll()[0].counterparty, treasury);
});

test('a treasury self-transfer refreshes interest without enrolling a fee-only position', async () => {
  const { funded, treasury, reserveId, eventData } = await seedTreasuryFees();
  const index = (6n * RAY) / 5n;
  const seeded = funded.entities.Reserve.set({
    ...funded.entities.Reserve.get(reserveId),
    liquidityIndex: index,
  });
  const { mockEventData } = eventData(
    TIDE_9_BLOCK + 1,
    TIDE_9_START + SECONDS_PER_DAY,
    ADDRESSES.aTokenA
  );
  const interest = TestHelpers.AToken.Mint.createMockEvent({
    caller: treasury,
    onBehalfOf: treasury,
    value: 10n * UNIT,
    balanceIncrease: 10n * UNIT,
    index,
    mockEventData,
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: interest, mockDb: seeded });
  const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
    from: treasury,
    to: treasury,
    value: 10n * UNIT,
    index,
    mockEventData: { ...mockEventData, logIndex: mockEventData.logIndex + 1 },
  });
  mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
  const position = mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 50n * UNIT);
  assert.equal(position?.scaledTreasuryFees, 50n * UNIT);
  assert.equal(position?.currentATokenBalance, 60n * UNIT);
  assert.equal(mockDb.entities.User.get(treasury), undefined);
  assert.equal(mockDb.entities.ProtocolStats.get('1')?.uniqueUsers, 0);
  assert.equal(mockDb.entities.UserReserveList.get(treasury), undefined);
  assert.deepEqual(mockDb.entities.UserEpochStats.getAll(), []);
  assert.deepEqual(mockDb.entities.UserDailyActivity.getAll(), []);
  const historyId = `${treasury}-${reserveId}:${interest.transaction.hash}:${interest.logIndex}`;
  assert.equal(
    mockDb.entities.ATokenBalanceHistoryItem.get(historyId)?.currentATokenBalance,
    60n * UNIT
  );
});

for (const action of ['incoming transfer', 'outgoing transfer', 'borrow']) {
  test(`a treasury's first ${action} enrolls its fee position before scoring starts`, async () => {
    const block = LEADERBOARD_START_BLOCK - 2;
    // Use whole oracle hours so the daily points calculation is exact.
    const timestamp = EPOCH_1_START_TIME_OVERRIDE - 3600;
    const eventData = createEventDataFactory();
    const treasury = '0x00000000000000000000000000000000000000aa';
    const pool = seedPool(TestHelpers.MockDb.createMockDb(), ADDRESSES.pool, timestamp);
    const { mockDb: seeded, reserveId } = seedReserve(pool, {
      asset: ADDRESSES.assetA,
      pool: ADDRESSES.pool,
      aToken: ADDRESSES.aTokenA,
      vToken: ADDRESSES.vTokenA,
      priceE8: 200000000n,
      timestamp,
    });
    let mockDb = seeded.entities.ATokenTreasury.set({
      id: ADDRESSES.aTokenA,
      treasury,
      poolContract: ADDRESSES.pool,
      updatedAt: timestamp,
    });
    const fee = TestHelpers.AToken.Mint.createMockEvent({
      caller: ADDRESSES.pool,
      onBehalfOf: treasury,
      value: UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(block, timestamp, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.Mint.processEvent({ event: fee, mockDb });
    assert.equal(mockDb.entities.UserReserveList.get(treasury), undefined);
    if (action === 'incoming transfer') {
      const supply = TestHelpers.AToken.Mint.createMockEvent({
        caller: ADDRESSES.user,
        onBehalfOf: ADDRESSES.user,
        value: UNIT,
        balanceIncrease: 0n,
        index: RAY,
        ...eventData(block, timestamp, ADDRESSES.aTokenA),
      });
      mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supply, mockDb });
      const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
        from: ADDRESSES.user,
        to: treasury,
        value: UNIT,
        index: RAY,
        ...eventData(block + 1, timestamp + 1, ADDRESSES.aTokenA),
      });
      mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
    } else if (action === 'outgoing transfer') {
      const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
        from: treasury,
        to: ADDRESSES.user,
        value: UNIT,
        index: RAY,
        ...eventData(block + 1, timestamp + 1, ADDRESSES.aTokenA),
      });
      mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
    } else {
      const event = TestHelpers.VariableDebtToken.Mint.createMockEvent({
        caller: treasury,
        onBehalfOf: treasury,
        value: UNIT,
        balanceIncrease: 0n,
        index: RAY,
        ...eventData(block + 1, timestamp + 1, ADDRESSES.vTokenA),
      });
      mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event, mockDb });
    }
    assert.deepEqual(mockDb.entities.UserReserveList.get(treasury)?.reserveIds, [reserveId]);
    assert.deepEqual(mockDb.entities.UserEpochStats.getAll(), []);

    // A keeper settlement supplies no reserve ID. It can only see enrolled positions.
    const nextDay = EPOCH_1_START_TIME_OVERRIDE + SECONDS_PER_DAY;
    const settlement = TestHelpers.LeaderboardKeeper.UserSettled.createMockEvent({
      user: treasury,
      timestamp: BigInt(nextDay),
      ...eventData(LEADERBOARD_START_BLOCK + 1, nextDay, ADDRESSES.pool),
    });
    mockDb = await TestHelpers.LeaderboardKeeper.UserSettled.processEvent({
      event: settlement,
      mockDb,
    });
    const deposit =
      action === 'incoming transfer'
        ? (2n * BOOTSTRAP_CONFIG.depositRateBps * POINTS_SCALE) / BASIS_POINTS
        : 0n;
    const borrow =
      action === 'borrow'
        ? (2n * BOOTSTRAP_CONFIG.borrowRateBps * POINTS_SCALE) / BASIS_POINTS
        : 0n;
    const stats = mockDb.entities.UserEpochStats.get(`${treasury}:1`);
    assert.equal(stats?.depositPoints, deposit);
    assert.equal(stats?.borrowPoints, borrow);
    const nextFee = TestHelpers.AToken.Mint.createMockEvent({
      caller: ADDRESSES.pool,
      onBehalfOf: treasury,
      value: UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(LEADERBOARD_START_BLOCK + 2, nextDay + SECONDS_PER_DAY, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.Mint.processEvent({ event: nextFee, mockDb });
    const updated = mockDb.entities.UserEpochStats.get(`${treasury}:1`);
    assert.equal(updated?.depositPoints, 2n * deposit);
    assert.equal(updated?.borrowPoints, 2n * borrow);
  });
}

for (const outgoing of [true, false]) {
  test(`a treasury first registers when it ${outgoing ? 'sends' : 'receives'} aTokens after a fee mint`, async () => {
    const { funded, treasury, reserveId, eventData } = await seedTreasuryFees();
    const deposit = TestHelpers.AToken.Mint.createMockEvent({
      caller: ADDRESSES.user,
      onBehalfOf: ADDRESSES.user,
      value: 10n * UNIT,
      balanceIncrease: 0n,
      index: RAY,
      ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
    });
    let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: deposit, mockDb: funded });
    const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
      from: outgoing ? treasury : ADDRESSES.user,
      to: outgoing ? ADDRESSES.user : treasury,
      value: 10n * UNIT,
      index: RAY,
      ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + SECONDS_PER_DAY, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
    assert.ok(mockDb.entities.User.get(treasury));
    assert.equal(mockDb.entities.ProtocolStats.get('1')?.uniqueUsers, 2);
    const baseline = mockDb.entities.UserReservePoints.get(`${treasury}:${reserveId}`);
    assert.equal(baseline?.lastDepositTokens, outgoing ? 40 : 60);
    assert.equal(baseline?.depositPoints, 0n);
    const position = mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`);
    assert.equal(position?.scaledTreasuryFees, (outgoing ? 40n : 50n) * UNIT);
  });
}

test('a fee mint preserves the points and collateral of an eligible treasury deposit', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const treasury = '0x00000000000000000000000000000000000000aa';
  let mockDb = seeded.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: TIDE_9_START,
  });
  const deposit = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: treasury,
    value: 50n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: deposit, mockDb });
  mockDb = await poolAction(mockDb, deposit, 'Supply', 50n * UNIT);

  const enable = TestHelpers.Pool.ReserveUsedAsCollateralEnabled.createMockEvent({
    reserve: ADDRESSES.assetA,
    user: treasury,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralEnabled.processEvent({
    event: enable,
    mockDb,
  });
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, 50n * UNIT);

  const fee = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: 10n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + SECONDS_PER_DAY, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: fee, mockDb });
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, 60n * UNIT);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 150n * UNIT);

  // Only the original 50 tokens at $2 were held for the preceding day.
  const earned = (100n * DEFAULT_DEPOSIT_RATE_BPS * POINTS_SCALE) / BASIS_POINTS;
  const baseline = mockDb.entities.UserReservePoints.get(`${treasury}:${reserveId}`);
  assert.equal(baseline?.depositPoints, earned);
  assert.equal(mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.depositPoints, earned);
  assert.equal(baseline?.lastDepositUsd, 120);
  const day = Math.floor(fee.block.timestamp / SECONDS_PER_DAY);
  const activity = mockDb.entities.UserDailyActivity.get(`${treasury}:9:${day}`);
  assert.equal(activity?.dailySupplyUsdHighwater, 100);
  assert.equal(activity?.hasSupplied, false);

  // Collecting the fee a day later must leave the ordinary deposit earning at $100.
  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: treasury,
    target: treasury,
    value: 10n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 2, TIDE_9_START + 2 * SECONDS_PER_DAY, ADDRESSES.aTokenA),
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, 50n * UNIT);
  assert.equal(mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.depositPoints, 2n * earned);
  const nextDay = mockDb.entities.UserDailyActivity.get(`${treasury}:9:${day + 1}`);
  assert.equal(nextDay?.dailySupplyUsdHighwater, 100);
  assert.equal(nextDay?.dailyWithdrawUsdHighwater, 0);
  assert.equal(mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`)?.scaledTreasuryFees, 0n);

  // An interest-only Mint must still settle an already enrolled deposit.
  const index = (6n * RAY) / 5n;
  const priorReserve = mockDb.entities.Reserve.get(reserveId);
  assert.ok(priorReserve);
  mockDb = mockDb.entities.Reserve.set({
    ...priorReserve,
    liquidityIndex: index,
  });
  const interest = TestHelpers.AToken.Mint.createMockEvent({
    caller: treasury,
    onBehalfOf: treasury,
    value: 10n * UNIT,
    balanceIncrease: 10n * UNIT,
    index,
    ...eventData(TIDE_9_BLOCK + 3, TIDE_9_START + 3 * SECONDS_PER_DAY, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: interest, mockDb });
  assert.equal(mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.depositPoints, 3n * earned);
  assert.equal(
    mockDb.entities.UserReservePoints.get(`${treasury}:${reserveId}`)?.lastDepositUsd,
    120
  );
});

test('a mixed treasury withdrawal counts only the ordinary deposit toward the daily bonus', async () => {
  const { funded, treasury, eventData } = await seedTreasuryFees();
  const deposit = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: treasury,
    value: 10n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: deposit, mockDb: funded });

  // The first 50 tokens are fees. The remaining five are worth $10.
  const timestamp = TIDE_9_START + SECONDS_PER_DAY;
  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: treasury,
    target: treasury,
    value: 55n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 1, timestamp, ADDRESSES.aTokenA),
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);
  const activityId = `${treasury}:9:${Math.floor(timestamp / SECONDS_PER_DAY)}`;
  assert.equal(mockDb.entities.UserDailyActivity.get(activityId)?.dailyWithdrawUsdHighwater, 10);
  assert.equal(
    mockDb.entities.UserEpochStats.get(`${treasury}:9`)?.dailyWithdrawPoints,
    POINTS_SCALE
  );
});

test('treasury mints preserve an existing deposit through partial and full withdrawals', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const treasury = '0x909b176220b7e782c0f3ceccab4b19d2c433c6bb';
  const positionId = `${treasury}-${reserveId}`;
  const pointsId = `${treasury}:${reserveId}`;
  let mockDb = seeded.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: TIDE_9_START,
  });

  // Eight tokens supplied on behalf of the treasury earn two before the fee mint.
  const deposit = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: treasury,
    value: 8n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: deposit, mockDb });
  mockDb = await poolAction(mockDb, deposit, 'Supply', 8n * UNIT);
  const index = (5n * RAY) / 4n;
  const priorReserve = mockDb.entities.Reserve.get(reserveId);
  assert.ok(priorReserve);
  mockDb = mockDb.entities.Reserve.set({
    ...priorReserve,
    liquidityIndex: index,
  });
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: 52n * UNIT,
    balanceIncrease: 2n * UNIT,
    index,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb });

  const historyId = `${positionId}:${mint.transaction.hash}:${mint.logIndex}`;
  const history = mockDb.entities.ATokenBalanceHistoryItem.get(historyId);
  assert.equal(history?.scaledATokenBalance, 48n * UNIT);
  assert.equal(history?.currentATokenBalance, 60n * UNIT);
  assert.equal(mockDb.entities.UserReservePoints.get(pointsId)?.lastDepositUsd, 120);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 108n * UNIT);
  assert.equal(mockDb.entities.UserDailyActivity.getAll()[0].dailySupplyUsdHighwater, 16);

  for (const [step, amount, scaled, current] of [
    [2, 20n, 32n, 40n],
    [3, 40n, 0n, 0n],
  ] as const) {
    const burn = TestHelpers.AToken.Burn.createMockEvent({
      from: treasury,
      target: treasury,
      value: amount * UNIT,
      balanceIncrease: 0n,
      index,
      ...eventData(TIDE_9_BLOCK + step, TIDE_9_START + step, ADDRESSES.aTokenA),
    });
    mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);
    const position = mockDb.entities.UserReserve.get(positionId);
    assert.equal(position?.scaledATokenBalance, scaled * UNIT);
    assert.equal(position?.currentATokenBalance, current * UNIT);
    const points = mockDb.entities.UserReservePoints.get(pointsId);
    assert.equal(points?.lastDepositUsd, 2 * Number(current));
    assert.equal(points?.totalPoints, 0n);
  }
  assert.deepEqual(mockDb.entities.UserEpochStats.getAll(), []);
});

test('transferring the last scaled aToken clears the deposit checkpoint and history', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const user = ADDRESSES.user;
  const receiver = '0x0000000000000000000000000000000000001009';
  const eventData = createEventDataFactory();
  const index = (5n * RAY) / 4n;
  const priorReserve = seeded.entities.Reserve.get(reserveId);
  assert.ok(priorReserve);
  let mockDb = seeded.entities.Reserve.set({
    ...priorReserve,
    liquidityIndex: index,
  });
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 5n,
    balanceIncrease: 0n,
    index,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb });
  // Four shares together are worth five. Rounding each transfer on its
  // own leaves one token with the sender after all four shares have moved.
  for (let i = 1; i <= 4; i++) {
    const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
      from: user,
      to: receiver,
      value: 1n,
      index,
      ...eventData(TIDE_9_BLOCK + i, TIDE_9_START + i, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
    for (const [owner, scaled] of [
      [user, 4 - i],
      [receiver, i],
    ] as const) {
      const id = `${owner}-${reserveId}`;
      const historyId = `${id}:${event.transaction.hash}:${event.logIndex}`;
      const expected = BigInt(Math.floor(scaled * 1.25));
      const position = mockDb.entities.UserReserve.get(id);
      assert.equal(position?.scaledATokenBalance, BigInt(scaled));
      assert.equal(position?.currentATokenBalance, expected);
      assert.equal(
        mockDb.entities.ATokenBalanceHistoryItem.get(historyId)?.currentATokenBalance,
        expected
      );
    }
  }
  assert.equal(mockDb.entities.UserReservePoints.get(`${user}:${reserveId}`)?.lastDepositUsd, 0);
  assert.equal(
    mockDb.entities.UserReservePoints.get(`${receiver}:${reserveId}`)?.lastDepositTokens,
    0.000005
  );
});

test('a gateway withdrawal debits the exact shares transferred by the owner', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const user = ADDRESSES.user;
  const gateway = KNOWN_GATEWAYS[0];
  const eventData = createEventDataFactory();
  const index = (5n * RAY) / 4n;
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 5n,
    balanceIncrease: 0n,
    index,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb: seeded });
  const { mockEventData } = eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.aTokenA);
  const transfer = TestHelpers.AToken.BalanceTransfer.createMockEvent({
    from: user,
    to: gateway,
    value: 1n,
    index,
    mockEventData,
  });
  mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event: transfer, mockDb });
  // The gateway burns its only share for one. The owner's four shares became
  // three, reducing the owner's rounded balance by two.
  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: gateway,
    target: gateway,
    value: 1n,
    balanceIncrease: 0n,
    index,
    mockEventData: { ...mockEventData, logIndex: mockEventData.logIndex + 1 },
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);
  const position = mockDb.entities.UserReserve.get(`${user}-${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 3n);
  assert.equal(position?.currentATokenBalance, 3n);
  assert.equal(mockDb.entities.RedeemUnderlying.getAll()[0].amount, 1n);
  assert.deepEqual(mockDb.entities.PendingGatewayWithdrawal.getAll(), []);
});

test('a rounded withdrawal leaves a zero position and records the full amount', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const positionId = `${user}-${reserveId}`;
  // Six scaled units display as 6 at index 1.1 and 7 at 1.2.
  // Dividing the two deltas independently used to credit only five.
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 6n,
    balanceIncrease: 0n,
    index: (11n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb: seeded });
  assert.equal(mockDb.entities.UserReserve.get(positionId)?.scaledATokenBalance, 6n);
  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 6n,
    balanceIncrease: 1n,
    index: (12n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.aTokenA),
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);

  const position = mockDb.entities.UserReserve.get(positionId);
  const historyId = `${positionId}:${burn.transaction.hash}:${burn.logIndex}`;
  const history = mockDb.entities.ATokenBalanceHistoryItem.get(historyId);
  const points = mockDb.entities.UserReservePoints.get(`${user}:${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 0n);
  assert.equal(position?.currentATokenBalance, 0n);
  assert.equal(history?.scaledATokenBalance, 0n);
  assert.equal(history?.currentATokenBalance, 0n);
  assert.equal(points?.lastDepositTokens, 0);
  assert.equal(points?.lastDepositUsd, 0);
  assert.equal(mockDb.entities.RedeemUnderlying.getAll()[0].amount, 7n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeWithdrawals, 7n);
});

test('a partial withdrawal debits the token delta and records the Pool amount', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const positionId = `${user}-${reserveId}`;
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 6n,
    balanceIncrease: 0n,
    index: (11n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb: seeded });
  mockDb = await poolAction(mockDb, mint, 'Supply', 7n);
  // Six shares display as 7 at index 1.2. Paying out 5 burns five shares, so the
  // rounded balance falls by 6 in the token log while the Pool reports 5.
  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 5n,
    balanceIncrease: 1n,
    index: (12n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.aTokenA),
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA, 5n);

  assertCashHistory(mockDb, burn, reserveId);
  const position = mockDb.entities.UserReserve.get(positionId);
  assert.equal(position?.scaledATokenBalance, 1n);
  assert.equal(position?.currentATokenBalance, 1n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 100n * UNIT + 2n);
  assert.equal(mockDb.entities.RedeemUnderlying.getAll()[0].amount, 5n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeWithdrawals, 5n);
});

test('a liquidation smaller than accrued interest reduces debt through Mint without a repayment bonus', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const liquidator = '0x0000000000000000000000000000000000001009';
  const { mockDb: withCollateral } = seedReserve(seeded, {
    asset: ADDRESSES.assetB,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenB,
    vToken: ADDRESSES.vTokenB,
    priceE8: 100000000n,
    timestamp: TIDE_9_START,
  });
  let mockDb = withCollateral.entities.LeaderboardConfig.set({
    id: 'global',
    ...BOOTSTRAP_CONFIG,
    repayDailyBonus: 1,
    minDailyBonusUsd: 5,
    lastUpdate: TIDE_9_START,
  });
  mockDb = mockDb.entities.ContractToPoolMapping.set({
    id: ADDRESSES.pool,
    pool_id: ADDRESSES.pool,
  });
  const borrow = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 50n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: borrow, mockDb });
  mockDb = await poolAction(mockDb, borrow, 'Borrow', 50n * UNIT);
  const timestamp = TIDE_9_START + SECONDS_PER_DAY;
  const { mockEventData } = eventData(TIDE_9_BLOCK + 1, timestamp, ADDRESSES.vTokenA);
  const repayment = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 4n * UNIT,
    balanceIncrease: 10n * UNIT,
    index: (6n * RAY) / 5n,
    mockEventData,
  });
  mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: repayment, mockDb });
  const event = TestHelpers.Pool.LiquidationCall.createMockEvent({
    collateralAsset: ADDRESSES.assetB,
    debtAsset: ADDRESSES.assetA,
    user,
    debtToCover: 6n * UNIT,
    liquidatedCollateralAmount: 13n * UNIT,
    liquidator,
    receiveAToken: true,
    mockEventData: { ...mockEventData, srcAddress: ADDRESSES.pool, logIndex: 3 },
  });
  mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({ event, mockDb });
  assert.equal(mockDb.entities.UserReserve.get(`${user}-${reserveId}`)?.scaledDebt, 45n * UNIT);
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.equal(reserve?.totalScaledDebt, 45n * UNIT);
  assert.equal(reserve?.lifetimeRepayments, 6n * UNIT);
  assert.equal(reserve?.lifetimeBorrows, 50n * UNIT);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 1);
  const activityId = `${user}:9:${Math.floor(timestamp / SECONDS_PER_DAY)}`;
  const activity = mockDb.entities.UserDailyActivity.get(activityId);
  assert.equal(activity?.dailyRepayUsdHighwater, 0);
  assert.equal(activity?.hasRepaid, false);
  assert.equal(mockDb.entities.UserEpochStats.get(`${user}:9`)?.dailyRepayPoints, 0n);

  // Only confirmed repayments count. The borrower crosses $5 on the second one.
  for (const [amount, volume, points] of [
    [UNIT, 2, 0n],
    [2n * UNIT, 6, POINTS_SCALE],
    [3n * UNIT, 12, POINTS_SCALE],
  ] as const) {
    const repay = TestHelpers.Pool.Repay.createMockEvent({
      reserve: ADDRESSES.assetA,
      user,
      repayer: liquidator,
      amount,
      useATokens: false,
      ...eventData(TIDE_9_BLOCK + 2, timestamp + 1, ADDRESSES.pool),
    });
    mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repay, mockDb });
    assert.equal(mockDb.entities.UserDailyActivity.get(activityId)?.dailyRepayUsdHighwater, volume);
    assert.equal(mockDb.entities.UserDailyActivity.get(activityId)?.hasRepaid, true);
    assert.equal(mockDb.entities.UserEpochStats.get(`${user}:9`)?.dailyRepayPoints, points);
    assert.equal(mockDb.entities.UserEpochStats.get(`${liquidator}:9`), undefined);
  }
});

test('debt reconstruction switches separately at each lending core upgrade', () => {
  const pendle = '0xb80397a931fcfda3ac999a3a5639c328dc72a58f';
  const index = (101n * RAY) / 100n;
  for (const [market, cutover] of [
    [pendle, 85_339_000],
    [ADDRESSES.pool, 85_624_557],
  ] as const) {
    const legacy = usesDirectionalRounding(market, cutover - 1);
    const upgraded = usesDirectionalRounding(market, cutover);
    assert.equal(legacy, false);
    assert.equal(upgraded, true);
    assert.equal(applyTokenChange(0n, 31n, index, 'half-up'), 31n);
    assert.equal(applyTokenChange(31n, -31n, index, 'half-up'), 0n);
    assert.equal(applyTokenChange(0n, 31n, index, 'ceil'), 30n);
  }
});

test('settlement values balances with the rounding of the block on each side of the upgrade', async () => {
  const cutover = 85_624_557;
  const other = '0x0000000000000000000000000000000000001009';
  const timestamp = TIDE_9_START + 3600;
  const activityId = `${ADDRESSES.user}:9:${Math.floor(timestamp / SECONDS_PER_DAY)}`;
  // Three shares at 1.5 hold 4.5 tokens: half-up gives 5, the upgrade floors to 4.
  // Three debt shares at 1.1 owe 3.3: half-up gives 3, the upgrade rounds up to 4.
  for (const [block, supplyUnits, debtUnits] of [
    [cutover - 1, 5, 3],
    [cutover, 4, 4],
  ] as const) {
    assert.equal(usesDirectionalRounding(ADDRESSES.pool, block), block >= cutover);
    const { mockDb: seeded, reserveId } = seedActiveMarket();
    const reserve = seeded.entities.Reserve.get(reserveId);
    assert.ok(reserve);
    let mockDb = seeded.entities.Reserve.set({
      ...reserve,
      liquidityIndex: (15n * RAY) / 10n,
      variableBorrowIndex: (11n * RAY) / 10n,
      lastUpdateTimestamp: timestamp,
    });
    mockDb = mockDb.entities.UserReserve.set({
      id: `${ADDRESSES.user}-${reserveId}`,
      pool_id: ADDRESSES.pool,
      user_id: ADDRESSES.user,
      reserve_id: reserveId,
      scaledATokenBalance: 3n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 4n,
      scaledDebt: 3n,
      currentDebt: 4n,
      liquidityRate: 0n,
      variableBorrowIndex: (11n * RAY) / 10n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: timestamp,
    });
    // Sending one share settles the sender on its balance before the transfer.
    const transfer = TestHelpers.AToken.BalanceTransfer.createMockEvent({
      from: ADDRESSES.user,
      to: other,
      value: 1n,
      index: (15n * RAY) / 10n,
      ...createEventDataFactory()(block, timestamp, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event: transfer, mockDb });
    const activity = mockDb.entities.UserDailyActivity.get(activityId);
    assertApprox(activity?.dailySupplyUsdHighwater ?? 0, (supplyUnits / 1e6) * 2, 1e-12);
    assertApprox(activity?.dailyBorrowUsdHighwater ?? 0, (debtUnits / 1e6) * 2, 1e-12);
  }
});

test('partial repayments through Mint and Burn preserve a real one-unit loan', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const id = `${user}-${reserveId}`;
  let mockDb = seeded;
  // At 1.01, 30 shares owe 31. At 1.2 they owe 36. Paying down one
  // share leaves 35, so the token emits a net Mint of four.
  for (const [value, balanceIncrease, index, offset, expected] of [
    [31n, 0n, (101n * RAY) / 100n, 0, 30n],
    [4n, 5n, (12n * RAY) / 10n, 1, 29n],
  ] as const) {
    const priorReserve = mockDb.entities.Reserve.get(reserveId);
    assert.ok(priorReserve);
    mockDb = mockDb.entities.Reserve.set({
      ...priorReserve,
      variableBorrowIndex: index,
    });
    const event = TestHelpers.VariableDebtToken.Mint.createMockEvent({
      caller: user,
      onBehalfOf: user,
      value,
      balanceIncrease,
      index,
      ...eventData(TIDE_9_BLOCK + offset, TIDE_9_START + offset, ADDRESSES.vTokenA),
    });
    mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event, mockDb });
    assert.equal(mockDb.entities.UserReserve.get(id)?.scaledDebt, expected);
  }
  const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 33n,
    balanceIncrease: 0n,
    index: (12n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK + 2, TIDE_9_START + 2, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });
  const historyId = `${id}:${burn.transaction.hash}:${burn.logIndex}`;
  assert.equal(mockDb.entities.VTokenBalanceHistoryItem.get(historyId)?.scaledDebt, 1n);
  assert.equal(mockDb.entities.UserReserve.get(id)?.currentDebt, 2n);
  assert.equal(
    mockDb.entities.UserReservePoints.get(`${user}:${reserveId}`)?.lastBorrowUsd,
    0.000004
  );
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalScaledDebt, 1n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 1);
});

test('a full repayment closes the reserve even when the two rounded deltas differ by one', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const id = `${user}-${reserveId}`;
  // Borrowing 101000030 credits 100000030 scaled units. The event reports
  // ceil(100000030 * 1.01) = 101000031. Dividing that delta half-up adds one.
  const mint = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 101000031n,
    balanceIncrease: 0n,
    index: (101n * RAY) / 100n,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
  });
  let mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({
    event: mint,
    mockDb: seeded,
  });
  assert.equal(mockDb.entities.UserReserve.get(id)?.scaledDebt, 100000030n);
  assert.equal(mockDb.entities.UserReserve.get(id)?.currentDebt, 101000031n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 1);
  const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 101000031n,
    balanceIncrease: 1000000n,
    index: (102n * RAY) / 100n,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });
  assert.equal(mockDb.entities.UserReserve.get(id)?.scaledDebt, 0n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 0);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalScaledDebt, 0n);
  assert.equal(mockDb.entities.UserReservePoints.get(`${user}:${reserveId}`)?.lastBorrowUsd, 0);
  const historyId = `${id}:${burn.transaction.hash}:${burn.logIndex}`;
  assert.equal(mockDb.entities.VTokenBalanceHistoryItem.get(historyId)?.currentDebt, 0n);
});

test('closing a debt never drives a zero stored debt count below zero', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const mint = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 100n,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
  });
  let mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({
    event: mint,
    mockDb: seeded,
  });
  const opened = mockDb.entities.User.get(user);
  assert.equal(opened?.borrowedReservesCount, 1);
  // A stored count that already reads zero must stay zero when the position closes.
  mockDb = mockDb.entities.User.set({ ...opened!, borrowedReservesCount: 0 });
  const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 100n,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });
  assert.equal(mockDb.entities.UserReserve.get(`${user}-${reserveId}`)?.scaledDebt, 0n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 0);
});

test('a rounded repayment preserves the debt of other borrowers', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const other = '0x0000000000000000000000000000000000001009';
  const positionId = `${user}-${reserveId}`;
  let mockDb = seeded;
  // Debt rounds up. Six scaled units display as 7 at index 1.1 and 8 at 1.2.
  for (const [borrower, value] of [
    [other, 11n],
    [user, 7n],
  ] as const) {
    const mint = TestHelpers.VariableDebtToken.Mint.createMockEvent({
      caller: borrower,
      onBehalfOf: borrower,
      value,
      balanceIncrease: 0n,
      index: (11n * RAY) / 10n,
      ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
    });
    mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: mint, mockDb });
  }
  const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 7n,
    balanceIncrease: 1n,
    index: (12n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });

  mockDb = await poolAction(mockDb, burn, 'Repay', 8n);
  const position = mockDb.entities.UserReserve.get(positionId);
  const historyId = `${positionId}:${burn.transaction.hash}:${burn.logIndex}`;
  const history = mockDb.entities.VTokenBalanceHistoryItem.get(historyId);
  const points = mockDb.entities.UserReservePoints.get(`${user}:${reserveId}`);
  assert.equal(position?.scaledDebt, 0n);
  assert.equal(position?.currentDebt, 0n);
  assert.equal(history?.scaledDebt, 0n);
  assert.equal(history?.currentDebt, 0n);
  assert.equal(points?.lastBorrowTokens, 0);
  assert.equal(points?.lastBorrowUsd, 0);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 0);
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.equal(reserve?.totalScaledDebt, 10n);
  assert.equal(reserve?.totalCurrentDebt, 12n);
  assert.equal(reserve?.lifetimeRepayments, 8n);

  // A dust repayment against the closed position cannot close a different debt.
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetB,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenB,
    vToken: ADDRESSES.vTokenB,
    priceE8: 100000000n,
    timestamp: TIDE_9_START,
  }));
  const borrow = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 2, TIDE_9_START + 2, ADDRESSES.vTokenB),
  });
  mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: borrow, mockDb });
  const dust = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 1n,
    balanceIncrease: 0n,
    index: (12n * RAY) / 10n,
    ...eventData(TIDE_9_BLOCK + 3, TIDE_9_START + 3, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: dust, mockDb });
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 1);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalScaledDebt, 10n);
});

test('an OTC return supplied onBehalfOf the treasury is a deposit, not revenue', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000);
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 3000,
  }));

  const treasury = '0x00000000000000000000000000000000000000aa';
  mockDb = mockDb.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: 3000,
  });

  // Returning OTC funds is supply(onBehalfOf = treasury) sent by someone else,
  // so the aTokens land on the treasury while the caller is the supplier. That
  // is real liquidity being returned to the protocol, NOT premium being
  // recognized - recipient-based detection would have swallowed it as revenue
  // and lost the treasury's position.
  const otcReturn = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: treasury,
    value: 250n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 3001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: otcReturn, mockDb });
  mockDb = await poolAction(mockDb, otcReturn, 'Supply', 250n * UNIT);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assertApprox(stats?.protocolRevenueUsd ?? 0, 0);

  const reserve = mockDb.entities.Reserve.get(`${ADDRESSES.assetA}-${ADDRESSES.pool}`);
  assert.equal(reserve?.availableLiquidity, 250n * UNIT, 'the returned funds are liquidity');
  assert.equal(reserve?.lifetimeReserveFactorAccrued, 0n, 'and are not protocol revenue');

  const position = mockDb.entities.UserReserve.get(
    `${treasury}-${ADDRESSES.assetA}-${ADDRESSES.pool}`
  );
  assert.ok(position, 'the treasury keeps a real position for what it is owed');
});

test('a deposit made by the treasury after a fee mint adds liquidity and registers the user', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000);
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 3000,
  }));

  const treasury = '0x00000000000000000000000000000000000000aa';
  mockDb = mockDb.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: 3000,
  });

  const fee = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.pool,
    onBehalfOf: treasury,
    value: 5n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 3000, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: fee, mockDb });

  const deposit = TestHelpers.AToken.Mint.createMockEvent({
    caller: treasury,
    onBehalfOf: treasury,
    value: 50n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 3001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: deposit, mockDb });
  mockDb = await poolAction(mockDb, deposit, 'Supply', 50n * UNIT);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assertApprox(stats?.protocolRevenueUsd ?? 0, 0);
  assertApprox(stats?.totalRevenueUsd ?? 0, 0);

  const reserveId = `${ADDRESSES.assetA}-${ADDRESSES.pool}`;
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.equal(reserve?.availableLiquidity, 50n * UNIT, 'a real deposit adds liquidity');
  assert.equal(reserve?.lifetimeReserveFactorAccrued, 0n, 'and books no protocol revenue');
  assert.equal(stats?.uniqueUsers, 1);
  assert.deepEqual(mockDb.entities.UserReserveList.get(treasury)?.reserveIds, [reserveId]);
  assert.equal(
    mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`)?.scaledATokenBalance,
    55n * UNIT
  );
});

test('reserve interest accrual updates supply revenue', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 4000);
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 4000,
    totalATokenSupply: 1000n * UNIT,
    totalLiquidity: 1000n * UNIT,
    availableLiquidity: 1000n * UNIT,
    liquidityRate: RAY / 10n,
    lastUpdateTimestamp: 4000,
  }));

  const nextTimestamp = 4000 + 86400;
  const expectedGrowth = calculateGrowth(
    1000n * UNIT,
    RAY / 10n,
    BigInt(4000),
    BigInt(nextTimestamp)
  );
  const expectedRevenueUsd = toUsd(toE8(expectedGrowth, 200000000n));

  const update = TestHelpers.Pool.ReserveDataUpdated.createMockEvent({
    reserve: ADDRESSES.assetA,
    liquidityRate: RAY / 10n,
    stableBorrowRate: 0n,
    variableBorrowRate: 0n,
    liquidityIndex: RAY,
    variableBorrowIndex: RAY,
    ...eventData(1, nextTimestamp, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({ event: update, mockDb });

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);
  assertApprox(stats?.supplyRevenueUsd ?? 0, expectedRevenueUsd);
  assertApprox(stats?.protocolRevenueUsd ?? 0, 0);
  assertApprox(stats?.totalRevenueUsd ?? 0, expectedRevenueUsd);
});

test('withdrawals reduce supplies and available', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = seedPool(mockDb, ADDRESSES.pool, 5000);
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 5000,
  }));

  const supply = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 1000n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 5001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supply, mockDb });
  mockDb = await poolAction(mockDb, supply, 'Supply', 1000n * UNIT);

  const burn = TestHelpers.AToken.Burn.createMockEvent({
    from: ADDRESSES.user,
    target: ADDRESSES.user,
    value: 200n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(2, 5002, ADDRESSES.aTokenA),
  });
  mockDb = await processCashWithdrawal(mockDb, burn, ADDRESSES.pool, ADDRESSES.assetA);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);

  const suppliesE8 = toE8(800n * UNIT, 200000000n);
  assert.equal(stats?.suppliesE8, suppliesE8);
  assertApprox(stats?.suppliesUsd ?? 0, toUsd(suppliesE8));
  assertApprox(stats?.availableUsd ?? 0, toUsd(suppliesE8));
});

test('per-pool stats split by pool while protocol total sums all pools', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  const poolB = '0x0000000000000000000000000000000000002001';

  mockDb = seedPool(mockDb, ADDRESSES.pool, 6000);
  mockDb = seedPool(mockDb, poolB, 6000);

  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetA,
    pool: ADDRESSES.pool,
    aToken: ADDRESSES.aTokenA,
    vToken: ADDRESSES.vTokenA,
    priceE8: 200000000n,
    timestamp: 6000,
  }));
  ({ mockDb } = seedReserve(mockDb, {
    asset: ADDRESSES.assetB,
    pool: poolB,
    aToken: ADDRESSES.aTokenB,
    vToken: ADDRESSES.vTokenB,
    priceE8: 150000000n,
    timestamp: 6000,
  }));

  const supplyA = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 1000n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(1, 6001, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supplyA, mockDb });

  const supplyB = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 500n * UNIT,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(2, 6002, ADDRESSES.aTokenB),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: supplyB, mockDb });

  const suppliesAE8 = toE8(1000n * UNIT, 200000000n);
  const suppliesBE8 = toE8(500n * UNIT, 150000000n);

  // Each pool's stats carry ONLY that market's supplies.
  const poolStatsA = mockDb.entities.PoolStats.get(ADDRESSES.pool);
  const poolStatsB = mockDb.entities.PoolStats.get(poolB);
  assert.ok(poolStatsA, 'PoolStats for pool A should exist');
  assert.ok(poolStatsB, 'PoolStats for pool B should exist');

  assert.equal(poolStatsA?.suppliesE8, suppliesAE8);
  assert.equal(poolStatsA?.tvlE8, suppliesAE8);
  assertApprox(poolStatsA?.suppliesUsd ?? 0, toUsd(suppliesAE8));
  assertApprox(poolStatsA?.tvlUsd ?? 0, toUsd(suppliesAE8));

  assert.equal(poolStatsB?.suppliesE8, suppliesBE8);
  assert.equal(poolStatsB?.tvlE8, suppliesBE8);
  assertApprox(poolStatsB?.suppliesUsd ?? 0, toUsd(suppliesBE8));
  assertApprox(poolStatsB?.tvlUsd ?? 0, toUsd(suppliesBE8));

  // Protocol total = sum across all pools (== PoolStats A + B).
  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.ok(stats);
  assert.equal(stats?.tvlE8, suppliesAE8 + suppliesBE8);
  assertApprox(stats?.tvlUsd ?? 0, toUsd(suppliesAE8 + suppliesBE8));
  assert.equal(stats?.tvlE8, (poolStatsA?.tvlE8 ?? 0n) + (poolStatsB?.tvlE8 ?? 0n));
});

const ROUNDING_INDEX = (12n * RAY) / 10n;

// Emit the Pool leg after its token log without conflating the two amounts.
async function poolAction(
  mockDb: MockDb,
  token: MockEvent,
  action: 'Supply' | 'Borrow' | 'Repay',
  amount: bigint,
  reserve = ADDRESSES.assetA,
  useATokens = false,
  pool = ADDRESSES.pool
) {
  const mockEventData = {
    block: token.block,
    transaction: token.transaction,
    srcAddress: pool,
    logIndex: (token.logIndex ?? 0) + 1,
  };
  const user = token.params.onBehalfOf ?? token.params.from;
  const event = TestHelpers.Pool[action].createMockEvent({
    user: token.params.caller ?? user,
    reserve,
    amount,
    mockEventData,
    ...(action === 'Repay'
      ? { repayer: user, useATokens }
      : { onBehalfOf: user, referralCode: 0, interestRateMode: 2, borrowRate: 0n }),
  });
  return TestHelpers.Pool[action].processEvent({ event, mockDb });
}

function assertCashHistory(mockDb: MockDb, token: MockEvent, reserveId: string) {
  assert.ok(token.transaction);
  const reserve = mockDb.entities.Reserve.get(reserveId);
  const history = mockDb.entities.ReserveParamsHistoryItem.get(
    `${token.transaction.hash}-${token.logIndex}`
  );
  assert.ok(history && reserve);
  for (const field of [
    'availableLiquidity',
    'lifetimeLiquidity',
    'lifetimeWithdrawals',
    'lifetimeBorrows',
    'lifetimeRepayments',
    'lifetimeLiquidated',
    'utilizationRate',
  ] as const) {
    assert.equal(history[field], reserve[field], field);
  }
  assert.deepEqual(mockDb.entities.PendingReserveCash.getAll(), []);
}

test('supply books seven units of cash while the token balance increases by six', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket(0n);
  const event = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 6n,
    balanceIncrease: 0n,
    index: ROUNDING_INDEX,
    ...createEventDataFactory()(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  const minted = await TestHelpers.AToken.Mint.processEvent({ event, mockDb: seeded });
  const supplied = await poolAction(minted, event, 'Supply', 7n);
  assertCashHistory(supplied, event, reserveId);
  const reserve = supplied.entities.Reserve.get(reserveId);
  assert.equal(reserve?.availableLiquidity, 7n);
  assert.equal(reserve?.lifetimeLiquidity, 7n);
  assert.equal(reserve?.totalATokenSupply, 6n);
  assert.equal(reserve?.totalSupplies, 6n);
  assert.equal(reserve?.totalLiquidity, 6n);
  assert.equal(reserve?.utilizationRate, 0);
  assert.equal(supplied.entities.PoolStats.get(ADDRESSES.pool)?.utilizationRate, 0);
  assert.equal(supplied.entities.ProtocolStats.get('1')?.utilizationRate, 0);
  assert.equal(
    supplied.entities.UserReserve.get(`${ADDRESSES.user}-${reserveId}`)?.scaledATokenBalance,
    5n
  );
  assert.equal(supplied.entities.ProtocolStats.get('1')?.availableE8, 1400n);
  assert.equal(minted.entities.Reserve.get(reserveId)?.availableLiquidity, 0n);
});

test('reserve utilization revalues scaled debt at the latest index without rebooking debt', async () => {
  for (const [block, debt] of [
    [85_624_556, 1],
    [85_624_557, 2],
  ] as const) {
    const { mockDb: seeded, reserveId } = seedActiveMarket(99n);
    const eventData = createEventDataFactory();
    const reserve = seeded.entities.Reserve.get(reserveId);
    assert.ok(reserve);
    let mockDb = seeded.entities.Reserve.set({
      ...reserve,
      totalScaledDebt: 1n,
      totalCurrentDebt: 1n,
    });
    const update = TestHelpers.Pool.ReserveDataUpdated.createMockEvent({
      reserve: ADDRESSES.assetA,
      liquidityIndex: RAY,
      variableBorrowIndex: ROUNDING_INDEX,
      ...eventData(block, TIDE_9_START, ADDRESSES.pool),
    });
    mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({ event: update, mockDb });
    assertApprox(mockDb.entities.Reserve.get(reserveId)?.utilizationRate, debt / (99 + debt));

    // The following supply adds one unit of cash. No debt token event follows it.
    const mint = TestHelpers.AToken.Mint.createMockEvent({
      caller: ADDRESSES.user,
      onBehalfOf: ADDRESSES.user,
      value: 1n,
      index: RAY,
      ...eventData(block, TIDE_9_START, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb });
    mockDb = await poolAction(mockDb, mint, 'Supply', 1n);
    assertCashHistory(mockDb, mint, reserveId);
    assertApprox(mockDb.entities.Reserve.get(reserveId)?.utilizationRate, debt / (100 + debt));
    assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalCurrentDebt, 1n);
    assert.equal(mockDb.entities.ReserveAggregate.get(reserveId)?.borrowsE8, 200n);
  }
});

test('Pool borrow and cash repay use five even when debt increases by six then falls by four', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket(100n);
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const id = `${user}-${reserveId}`;
  const mint = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 6n,
    balanceIncrease: 0n,
    index: ROUNDING_INDEX,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
  });
  let mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({
    event: mint,
    mockDb: seeded,
  });
  mockDb = await poolAction(mockDb, mint, 'Borrow', 5n);
  assertCashHistory(mockDb, mint, reserveId);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 95n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeBorrows, 5n);
  const usage = 6 / (95 + 6);
  assertApprox(mockDb.entities.Reserve.get(reserveId)?.utilizationRate, usage);
  assertApprox(mockDb.entities.PoolStats.get(ADDRESSES.pool)?.utilizationRate, usage);
  assertApprox(mockDb.entities.ProtocolStats.get('1')?.utilizationRate, usage);
  assert.equal(mockDb.entities.UserReserve.get(id)?.scaledDebt, 5n);
  assert.equal(mockDb.entities.ProtocolStats.get('1')?.availableE8, 19000n);
  const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 4n,
    balanceIncrease: 0n,
    index: ROUNDING_INDEX,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });
  mockDb = await poolAction(mockDb, burn, 'Repay', 5n);
  assertCashHistory(mockDb, burn, reserveId);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 100n);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeRepayments, 5n);
  assert.equal(mockDb.entities.UserReserve.get(id)?.scaledDebt, 1n);
  assert.equal(mockDb.entities.UserReserve.get(id)?.currentDebt, 2n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 1);
  assert.equal(mockDb.entities.ProtocolStats.get('1')?.availableE8, 20000n);
});

test('repaying five with aTokens burns six deposit units without moving reserve cash', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket(100n);
  const eventData = createEventDataFactory();
  const user = ADDRESSES.user;
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 7n,
    balanceIncrease: 0n,
    index: ROUNDING_INDEX,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  let mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb: seeded });
  mockDb = await poolAction(mockDb, mint, 'Supply', 8n);
  const debt = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: user,
    onBehalfOf: user,
    value: 5n,
    balanceIncrease: 0n,
    index: RAY,
    ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA),
  });
  mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({ event: debt, mockDb });
  mockDb = await poolAction(mockDb, debt, 'Borrow', 5n);
  const before = mockDb.entities.Reserve.get(reserveId)?.availableLiquidity;
  const { mockEventData } = eventData(TIDE_9_BLOCK + 2, TIDE_9_START + 2, ADDRESSES.vTokenA);
  const repayment = TestHelpers.VariableDebtToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 5n,
    balanceIncrease: 0n,
    index: RAY,
    mockEventData,
  });
  mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: repayment, mockDb });
  const debit = TestHelpers.AToken.Burn.createMockEvent({
    from: user,
    target: user,
    value: 6n,
    balanceIncrease: 0n,
    index: ROUNDING_INDEX,
    mockEventData: { ...mockEventData, srcAddress: ADDRESSES.aTokenA, logIndex: 4 },
  });
  mockDb = await TestHelpers.AToken.Burn.processEvent({ event: debit, mockDb });
  mockDb = await poolAction(mockDb, debit, 'Repay', 5n, ADDRESSES.assetA, true);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, before);
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeRepayments, 0n);
  const row = mockDb.entities.UserReserve.get(`${user}-${reserveId}`);
  assert.equal(row?.scaledATokenBalance, 1n);
  assert.equal(row?.scaledDebt, 0n);
  assert.equal(mockDb.entities.User.get(user)?.borrowedReservesCount, 0);
  assert.equal(mockDb.entities.PendingATokenDebit.getAll().length, 0);
  assert.deepEqual(mockDb.entities.PendingReserveCash.getAll(), []);
});

test('liquidation books exact debt cash and only pays out collateral for an underlying payout', async () => {
  for (const receiveAToken of [false, true]) {
    const { mockDb: seeded, reserveId } = seedActiveMarket(100n);
    const { mockDb: both, reserveId: collateralId } = seedReserve(seeded, {
      pool: ADDRESSES.pool,
      asset: ADDRESSES.assetB,
      aToken: ADDRESSES.aTokenB,
      vToken: ADDRESSES.vTokenB,
      priceE8: 100000000n,
      timestamp: TIDE_9_START,
      availableLiquidity: 50n,
      totalLiquidity: 50n,
    });
    const eventData = createEventDataFactory();
    const user = ADDRESSES.user;
    const debt = TestHelpers.VariableDebtToken.Mint.createMockEvent({
      caller: user,
      onBehalfOf: user,
      value: 6n,
      balanceIncrease: 0n,
      index: ROUNDING_INDEX,
      ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
    });
    let mockDb = await TestHelpers.VariableDebtToken.Mint.processEvent({
      event: debt,
      mockDb: both,
    });
    mockDb = await poolAction(mockDb, debt, 'Borrow', 5n);
    const { mockEventData } = eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.vTokenA);
    const burn = TestHelpers.VariableDebtToken.Burn.createMockEvent({
      from: user,
      target: user,
      value: 4n,
      balanceIncrease: 0n,
      index: ROUNDING_INDEX,
      mockEventData,
    });
    mockDb = await TestHelpers.VariableDebtToken.Burn.processEvent({ event: burn, mockDb });
    if (!receiveAToken) {
      const collateral = TestHelpers.AToken.Burn.createMockEvent({
        from: user,
        target: ADDRESSES.pool,
        value: 12n,
        balanceIncrease: 0n,
        index: ROUNDING_INDEX,
        mockEventData: { ...mockEventData, srcAddress: ADDRESSES.aTokenB, logIndex: 3 },
      });
      mockDb = await TestHelpers.AToken.Burn.processEvent({ event: collateral, mockDb });
    }
    const call = TestHelpers.Pool.LiquidationCall.createMockEvent({
      user,
      liquidator: ADDRESSES.pool,
      collateralAsset: ADDRESSES.assetB,
      debtAsset: ADDRESSES.assetA,
      liquidatedCollateralAmount: 11n,
      debtToCover: 5n,
      receiveAToken,
      mockEventData: { ...mockEventData, srcAddress: ADDRESSES.pool, logIndex: 4 },
    });
    mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({ event: call, mockDb });
    assertCashHistory(mockDb, burn, reserveId);
    if (!receiveAToken) assertCashHistory(mockDb, { ...burn, logIndex: 3 }, collateralId);
    assert.equal(mockDb.entities.Reserve.get(reserveId)?.availableLiquidity, 100n);
    assert.equal(mockDb.entities.Reserve.get(reserveId)?.lifetimeRepayments, 5n);
    assert.equal(
      mockDb.entities.Reserve.get(collateralId)?.availableLiquidity,
      receiveAToken ? 50n : 39n
    );
    assert.equal(mockDb.entities.Reserve.get(collateralId)?.lifetimeLiquidated, 11n);
    assert.equal(mockDb.entities.UserReserve.get(`${user}-${reserveId}`)?.currentDebt, 2n);
  }
});

// At 1.5 RAY the two rounded balance changes can cancel, lose a unit or gain one.
for (const { enabled, shares, balances, before, after } of [
  { enabled: 'sender', shares: [2n, 1n], balances: [1n, 3n], before: 3n, after: 1n },
  { enabled: 'recipient', shares: [2n, 1n], balances: [1n, 3n], before: 1n, after: 3n },
  { enabled: 'neither', shares: [2n, 2n], balances: [1n, 4n], before: 0n, after: 0n },
  { enabled: 'both', shares: [2n, 1n], balances: [1n, 3n], before: 4n, after: 4n },
  { enabled: 'both', shares: [2n, 2n], balances: [1n, 4n], before: 6n, after: 5n },
  { enabled: 'both', shares: [3n, 1n], balances: [3n, 3n], before: 5n, after: 6n },
] as const) {
  test(`transfer with ${enabled} enabled moves collateral from ${before} to ${after}`, async () => {
    const { mockDb: seeded, reserveId } = seedActiveMarket();
    const eventData = createEventDataFactory();
    const from = ADDRESSES.user;
    const to = '0x0000000000000000000000000000000000001009';
    let mockDb = seeded;
    // The stored current balances use the old index. Revalue both sides at 1.5.
    for (const [side, user, value] of [
      ['sender', from, shares[0]],
      ['recipient', to, shares[1]],
    ] as const) {
      const event = TestHelpers.AToken.Mint.createMockEvent({
        caller: user,
        onBehalfOf: user,
        value,
        balanceIncrease: 0n,
        index: RAY,
        ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
      });
      mockDb = await TestHelpers.AToken.Mint.processEvent({ event, mockDb });
      if (enabled === 'both' || enabled === side) {
        const position = mockDb.entities.UserReserve.get(`${user}-${reserveId}`);
        assert.ok(position);
        mockDb = mockDb.entities.UserReserve.set({
          ...position,
          usageAsCollateralEnabledOnUser: true,
        });
      }
    }
    const reserve = mockDb.entities.Reserve.get(reserveId);
    assert.ok(reserve);
    mockDb = mockDb.entities.Reserve.set({ ...reserve, totalLiquidityAsCollateral: before });
    const transfer = TestHelpers.AToken.BalanceTransfer.createMockEvent({
      from,
      to,
      value: 1n,
      index: (3n * RAY) / 2n,
      ...eventData(TIDE_9_BLOCK + 1, TIDE_9_START + 1, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.BalanceTransfer.processEvent({ event: transfer, mockDb });
    assert.deepEqual(
      [from, to].map(
        user => mockDb.entities.UserReserve.get(`${user}-${reserveId}`)?.currentATokenBalance
      ),
      balances
    );
    assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, after);
    const historyId = `${transfer.transaction.hash}-${transfer.logIndex}`;
    const history = mockDb.entities.ReserveParamsHistoryItem.get(historyId);
    assert.equal(history?.totalLiquidityAsCollateral, before === after ? undefined : after);
    if (enabled === 'both') {
      // The rounding residue changes collateral alone. It does not update pool cash or TVL.
      const poolSnapshotId = `${ADDRESSES.pool}-${transfer.block.timestamp}`;
      assert.equal(mockDb.entities.PoolStatsSnapshot.get(poolSnapshotId), undefined);
    }
  });
}

test('zero-value BalanceTransfer creates no users, reserve lists or positions', async () => {
  const { mockDb, reserveId } = seedActiveMarket();
  const from = ADDRESSES.user;
  const to = '0x0000000000000000000000000000000000001009';
  const event = TestHelpers.AToken.BalanceTransfer.createMockEvent({
    from,
    to,
    value: 0n,
    index: RAY,
    ...createEventDataFactory()(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  const result = await TestHelpers.AToken.BalanceTransfer.processEvent({ event, mockDb });
  for (const address of [from, to]) {
    assert.equal(result.entities.User.get(address), undefined);
    assert.equal(result.entities.UserReserveList.get(address), undefined);
    assert.equal(result.entities.UserReserve.get(`${address}-${reserveId}`), undefined);
  }
});

for (const [market, block] of [
  ['0xb80397a931fcfda3ac999a3a5639c328dc72a58f', 85_339_000],
  [ADDRESSES.pool, 85_624_557],
] as const) {
  test(`VariableDebtToken.Mint switches rounding at block ${block}`, async () => {
    for (const [height, expected] of [
      [block - 1, 31n],
      [block, 30n],
    ] as const) {
      const pool = seedPool(TestHelpers.MockDb.createMockDb(), market, 3000);
      const { mockDb, reserveId } = seedReserve(pool, {
        asset: ADDRESSES.assetA,
        pool: market,
        aToken: ADDRESSES.aTokenA,
        vToken: ADDRESSES.vTokenA,
        priceE8: 200000000n,
        timestamp: 3000,
      });
      const event = TestHelpers.VariableDebtToken.Mint.createMockEvent({
        caller: ADDRESSES.user,
        onBehalfOf: ADDRESSES.user,
        value: 31n,
        balanceIncrease: 0n,
        index: (101n * RAY) / 100n,
        ...createEventDataFactory()(height, 3001, ADDRESSES.vTokenA),
      });
      const result = await TestHelpers.VariableDebtToken.Mint.processEvent({ event, mockDb });
      assert.equal(
        result.entities.UserReserve.get(`${ADDRESSES.user}-${reserveId}`)?.scaledDebt,
        expected
      );
    }
  });
}

test('treasury accrual keeps the eligible share value at each checkpoint', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const treasury = '0x00000000000000000000000000000000000000aa';
  let mockDb = seeded.entities.ATokenTreasury.set({
    id: ADDRESSES.aTokenA,
    treasury,
    poolContract: ADDRESSES.pool,
    updatedAt: TIDE_9_START,
  });
  const mint = async (caller: string, value: bigint, index: bigint, day: number) => {
    const reserve = mockDb.entities.Reserve.get(reserveId);
    assert.ok(reserve);
    mockDb = mockDb.entities.Reserve.set({ ...reserve, liquidityIndex: index });
    const event = TestHelpers.AToken.Mint.createMockEvent({
      caller,
      onBehalfOf: treasury,
      value,
      balanceIncrease: 0n,
      index,
      ...eventData(TIDE_9_BLOCK + day, TIDE_9_START + day * SECONDS_PER_DAY, ADDRESSES.aTokenA),
    });
    mockDb = await TestHelpers.AToken.Mint.processEvent({ event, mockDb });
  };
  await mint(ADDRESSES.user, 6n, ROUNDING_INDEX, 0);
  await mint(ADDRESSES.pool, 1n, ROUNDING_INDEX, 0);
  const position = mockDb.entities.UserReserve.get(`${treasury}-${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 6n);
  assert.equal(position?.scaledTreasuryFees, 1n);
  const checkpoint = () => mockDb.entities.UserReservePoints.get(`${treasury}:${reserveId}`);
  assert.equal(checkpoint()?.lastDepositTokens, 7e-6);
  assert.equal(checkpoint()?.lastDepositUsd, 14e-6);
  const day = Math.floor(TIDE_9_START / SECONDS_PER_DAY);
  const highwater = (offset: number, epoch = 9) =>
    mockDb.entities.UserDailyActivity.get(`${treasury}:${epoch}:${day + offset}`)
      ?.dailySupplyUsdHighwater;

  // Five ordinary shares at 1.2 are worth six, even with one fee share.
  await mint(treasury, 0n, ROUNDING_INDEX, 1);
  const earned = (12n * DEFAULT_DEPOSIT_RATE_BPS * POINTS_SCALE) / (UNIT * BASIS_POINTS);
  assert.equal(highwater(1), 12e-6);
  assert.equal(checkpoint()?.depositPoints, earned);
  // A higher index affects today's high-water mark, not yesterday's earnings.
  await mint(treasury, 0n, 2n * RAY, 2);
  assert.equal(highwater(2), 20e-6);
  assert.equal(checkpoint()?.depositPoints, 2n * earned);
  assert.equal(checkpoint()?.lastDepositTokens, 12e-6);
  assert.equal(checkpoint()?.lastEligibleDepositRaw, 10n);

  // After the epoch closes the reserve has already advanced. A missing
  // end-of-epoch snapshot must not reprice the last eligible checkpoint.
  const epoch = mockDb.entities.LeaderboardEpoch.get('9');
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.ok(epoch && reserve);
  const endTime = TIDE_9_START + 2 * SECONDS_PER_DAY + 3600;
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 9n,
    isActive: false,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({ ...epoch, isActive: false, endTime });
  mockDb = mockDb.entities.Reserve.set({ ...reserve, lastUpdateTimestamp: endTime + 1 });
  await mint(treasury, 0n, 3n * RAY, 3);
  assert.equal(highwater(3, 0), 20e-6);
  assert.equal(
    checkpoint()?.depositPoints,
    2n * earned + (20n * DEFAULT_DEPOSIT_RATE_BPS * POINTS_SCALE) / (UNIT * BASIS_POINTS * 24n)
  );
  assert.equal(checkpoint()?.lastEligibleDepositRaw, 15n);
});

test('a configuration change after epoch end preserves mixed deposits without a saved eligible balance', async () => {
  const { mockDb: seeded, reserveId } = seedActiveMarket();
  const eventData = createEventDataFactory();
  const reserve = seeded.entities.Reserve.get(reserveId);
  const epoch = seeded.entities.LeaderboardEpoch.get('9');
  assert.ok(reserve && epoch);
  let mockDb = seeded.entities.Reserve.set({
    ...reserve,
    isListed: true,
    liquidityIndex: ROUNDING_INDEX,
  });
  const mint = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 7n,
    index: ROUNDING_INDEX,
    ...eventData(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: mint, mockDb });

  // Model an older prefill image. Five ordinary shares and one fee share are
  // known from token logs, but only the full balance is in the checkpoint.
  const position = mockDb.entities.UserReserve.get(`${ADDRESSES.user}-${reserveId}`);
  assert.equal(position?.scaledATokenBalance, 6n);
  mockDb = mockDb.entities.UserReserve.set({ ...position, scaledTreasuryFees: 1n });
  const checkpoint = () => mockDb.entities.UserReservePoints.get(`${ADDRESSES.user}:${reserveId}`);
  assert.equal(checkpoint()?.lastDepositTokens, 7e-6);
  assert.equal(checkpoint()?.lastEligibleDepositRaw, undefined);
  const endTime = TIDE_9_START + SECONDS_PER_DAY;
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 9n,
    isActive: false,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({ ...epoch, isActive: false, endTime });

  const borrowing = TestHelpers.PoolConfigurator.ReserveBorrowing.createMockEvent({
    asset: ADDRESSES.assetA,
    enabled: false,
    ...eventData(TIDE_9_BLOCK + 1, endTime + 1, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.PoolConfigurator.ReserveBorrowing.processEvent({
    event: borrowing,
    mockDb,
  });
  const update = TestHelpers.Pool.ReserveDataUpdated.createMockEvent({
    reserve: ADDRESSES.assetA,
    liquidityIndex: 2n * RAY,
    variableBorrowIndex: RAY,
    ...eventData(TIDE_9_BLOCK + 2, endTime + 2, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({ event: update, mockDb });
  const settle = TestHelpers.AToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 0n,
    index: 2n * RAY,
    ...eventData(TIDE_9_BLOCK + 3, endTime + 3600, ADDRESSES.aTokenA),
  });
  mockDb = await TestHelpers.AToken.Mint.processEvent({ event: settle, mockDb });
  // One day at 5 × 1.2 units and $2, before the index rose to 2.
  const earned = (12n * DEFAULT_DEPOSIT_RATE_BPS * POINTS_SCALE) / (UNIT * BASIS_POINTS);
  assert.equal(checkpoint()?.depositPoints, earned);
  assert.equal(mockDb.entities.UserEpochStats.get(`${ADDRESSES.user}:9`)?.depositPoints, earned);
  const day = Math.floor((endTime + 3600) / SECONDS_PER_DAY);
  assert.equal(
    mockDb.entities.UserDailyActivity.get(`${ADDRESSES.user}:0:${day}`)?.dailySupplyUsdHighwater,
    12e-6
  );
  assert.equal(checkpoint()?.lastEligibleDepositRaw, 10n);
});

test('an interest-only debt mint leaves no pending borrow or cash movement', async () => {
  const { mockDb, reserveId } = seedActiveMarket(100n);
  const event = TestHelpers.VariableDebtToken.Mint.createMockEvent({
    caller: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    value: 1n,
    balanceIncrease: 1n,
    index: ROUNDING_INDEX,
    ...createEventDataFactory()(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.vTokenA),
  });
  const result = await TestHelpers.VariableDebtToken.Mint.processEvent({ event, mockDb });
  assert.deepEqual(result.entities.PendingReserveCash.getAll(), []);
  assert.equal(result.entities.Reserve.get(reserveId)?.lifetimeBorrows, 0n);
  assert.equal(result.entities.Reserve.get(reserveId)?.availableLiquidity, 100n);
});

test('liquidation in one reserve keeps both cash legs', async () => {
  for (const receiveAToken of [false, true]) {
    const { mockDb, reserveId } = seedActiveMarket(100n);
    const event = TestHelpers.Pool.LiquidationCall.createMockEvent({
      user: ADDRESSES.user,
      liquidator: ADDRESSES.pool,
      collateralAsset: ADDRESSES.assetA,
      debtAsset: ADDRESSES.assetA,
      liquidatedCollateralAmount: 11n,
      debtToCover: 5n,
      receiveAToken,
      ...createEventDataFactory()(TIDE_9_BLOCK, TIDE_9_START, ADDRESSES.pool),
    });
    const result = await TestHelpers.Pool.LiquidationCall.processEvent({ event, mockDb });
    const reserve = result.entities.Reserve.get(reserveId);
    assert.equal(reserve?.lifetimeRepayments, 5n);
    assert.equal(reserve?.lifetimeLiquidated, 11n);
    assert.equal(reserve?.availableLiquidity, receiveAToken ? 105n : 94n);
    assert.equal(
      result.entities.ProtocolStats.get('1')?.availableE8,
      receiveAToken ? 21000n : 18800n
    );
  }
});
