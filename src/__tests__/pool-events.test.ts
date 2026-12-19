import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createDefaultReserve } from '../helpers/entityHelpers';
import { FLASH_LOAN_PREMIUM_TO_TREASURY_BLOCK } from '../helpers/constants';
import { TestHelpers, type MockDb } from './v3-test-helpers';

process.env.ENVIO_ENABLE_EXTERNAL_CALLS = 'false';
process.env.ENVIO_ENABLE_ETH_CALLS = 'false';

const RAY = 10n ** 27n;
const DECIMALS = 6;
const UNIT = 10n ** 6n;

const ADDRESSES = {
  pool: '0x0000000000000000000000000000000000003001',
  collateral: '0x0000000000000000000000000000000000003002',
  debt: '0x0000000000000000000000000000000000003003',
  user: '0x0000000000000000000000000000000000003004',
  liquidator: '0x0000000000000000000000000000000000003005',
  flashTarget: '0x0000000000000000000000000000000000003006',
  collateralAlt: '0x0000000000000000000000000000000000003007',
  vault: '0x0000000000000000000000000000000000003008',
  vaultFactory: '0x0000000000000000000000000000000000003009',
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

function seedPool(
  mockDb: MockDb,
  pool: string,
  timestamp: number,
  flashloanPremiumToProtocol: bigint | undefined
) {
  return mockDb.entities.Pool.set({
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
    flashloanPremiumToProtocol,
    flashloanPremiumTotal: undefined,
    active: true,
    paused: false,
    lastUpdateTimestamp: timestamp,
  });
}

function seedReserve(
  mockDb: MockDb,
  asset: string,
  pool: string,
  timestamp: number,
  totals: {
    totalATokenSupply?: bigint;
    totalLiquidity?: bigint;
    availableLiquidity?: bigint;
    lifetimeLiquidated?: bigint;
  } = {}
) {
  const reserveId = `${asset}-${pool}`;
  const reserve = {
    ...createDefaultReserve(reserveId, pool, asset),
    decimals: DECIMALS,
    totalATokenSupply: totals.totalATokenSupply ?? 0n,
    totalLiquidity: totals.totalLiquidity ?? 0n,
    availableLiquidity: totals.availableLiquidity ?? 0n,
    lifetimeLiquidated: totals.lifetimeLiquidated ?? 0n,
    liquidityIndex: RAY,
    variableBorrowIndex: RAY,
    lastUpdateTimestamp: timestamp,
    isActive: true,
    borrowingEnabled: true,
  };

  let nextDb = mockDb.entities.Reserve.set(reserve);
  nextDb = nextDb.entities.PriceOracleAsset.set({
    id: asset,
    oracle_id: '',
    priceSource: '',
    dependentAssets: [],
    priceType: '',
    platform: '',
    priceInEth: 100000000n,
    isFallbackRequired: false,
    lastUpdateTimestamp: timestamp,
    priceCacheExpiry: 0,
    fromChainlinkSourcesRegistry: false,
    lastPriceUsd: 1,
    cumulativeUsdPriceHours: 0,
    resetTimestamp: 0,
    resetCumulativeUsdPriceHours: 0,
  });
  return nextDb;
}

function setAssetPrice(mockDb: MockDb, asset: string, priceUsd: number, timestamp: number) {
  const priceInEth = BigInt(Math.round(priceUsd * 1e8));
  return mockDb.entities.PriceOracleAsset.set({
    id: asset,
    oracle_id: '',
    priceSource: '',
    dependentAssets: [],
    priceType: '',
    platform: '',
    priceInEth,
    isFallbackRequired: false,
    lastUpdateTimestamp: timestamp,
    priceCacheExpiry: 0,
    fromChainlinkSourcesRegistry: false,
    lastPriceUsd: priceUsd,
    cumulativeUsdPriceHours: 0,
    resetTimestamp: 0,
    resetCumulativeUsdPriceHours: 0,
  });
}

test('flashloan splits the premium before the treasury-routing upgrade', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 1000, 5000n);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 1000, {
    totalATokenSupply: 1000n * UNIT,
    totalLiquidity: 1000n * UNIT,
    availableLiquidity: 1000n * UNIT,
  });

  const flash = TestHelpers.Pool.FlashLoan.createMockEvent({
    target: ADDRESSES.flashTarget,
    initiator: ADDRESSES.user,
    asset: ADDRESSES.collateral,
    amount: 500n * UNIT,
    interestRateMode: 0n,
    premium: 100n * UNIT,
    referralCode: 0n,
    ...eventData(1, 1001, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.FlashLoan.processEvent({ event: flash, mockDb });

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.ok(reserve);
  // The repayment transfers amount + premium to the aToken, so the underlying
  // is here now.
  assert.equal(reserve?.availableLiquidity, 1100n * UNIT);
  // Only the LP half moves the supply: it reached holders through a
  // liquidityIndex bump, which emits no Mint, so nothing else records it. The
  // protocol half is minted later by mintToTreasury and must not be counted here
  // as well.
  assert.equal(reserve?.totalATokenSupply, 1050n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoans, 500n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoanPremium, 100n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoanProtocolPremium, 50n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoanLPPremium, 50n * UNIT);

  const flashId = `${flash.transaction.hash}-${flash.logIndex}`;
  const flashEntity = mockDb.entities.FlashLoan.get(flashId);
  assert.ok(flashEntity);
  assert.equal(flashEntity?.protocolFee, 50n * UNIT);
  assert.equal(flashEntity?.lpFee, 50n * UNIT);
});

test('flashloan routes the whole premium to the protocol after the upgrade', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 1000, 5000n);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 1000, {
    totalATokenSupply: 1000n * UNIT,
    totalLiquidity: 1000n * UNIT,
    availableLiquidity: 1000n * UNIT,
  });

  // At the upgrade block. flashloanPremiumToProtocol is still 5000 on the pool
  // row, exactly as it is on chain, where it is retained for ABI and storage
  // stability and no longer routes anything.
  const flash = TestHelpers.Pool.FlashLoan.createMockEvent({
    target: ADDRESSES.flashTarget,
    initiator: ADDRESSES.user,
    asset: ADDRESSES.collateral,
    amount: 500n * UNIT,
    interestRateMode: 0n,
    premium: 100n * UNIT,
    referralCode: 0n,
    ...eventData(FLASH_LOAN_PREMIUM_TO_TREASURY_BLOCK, 1001, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.FlashLoan.processEvent({ event: flash, mockDb });

  const reserve = mockDb.entities.Reserve.get(`${ADDRESSES.collateral}-${ADDRESSES.pool}`);
  assert.ok(reserve);
  assert.equal(reserve?.availableLiquidity, 1100n * UNIT);
  // No LP share and no liquidityIndex bump, so the supply does not move here at
  // all; the whole premium is minted later to the treasury.
  assert.equal(reserve?.totalATokenSupply, 1000n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoanProtocolPremium, 100n * UNIT);
  assert.equal(reserve?.lifetimeFlashLoanLPPremium, 0n);

  const flashEntity = mockDb.entities.FlashLoan.get(`${flash.transaction.hash}-${flash.logIndex}`);
  assert.ok(flashEntity);
  assert.equal(flashEntity?.protocolFee, 100n * UNIT);
  assert.equal(flashEntity?.lpFee, 0n);
});

test('liquidations update reserve totals and create event record', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 2000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 2000);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 2000);

  const liquidation = TestHelpers.Pool.LiquidationCall.createMockEvent({
    collateralAsset: ADDRESSES.collateral,
    debtAsset: ADDRESSES.debt,
    user: ADDRESSES.user,
    debtToCover: 200n * UNIT,
    liquidatedCollateralAmount: 150n * UNIT,
    liquidator: ADDRESSES.liquidator,
    receiveAToken: false,
    ...eventData(2, 2010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({
    event: liquidation,
    mockDb,
  });

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.equal(reserve?.lifetimeLiquidated, 150n * UNIT);

  const liquidationId = `${liquidation.transaction.hash}-${liquidation.logIndex}`;
  const record = mockDb.entities.LiquidationCall.get(liquidationId);
  assert.ok(record);
  assert.equal(record?.collateralAmount, 150n * UNIT);
  assert.equal(record?.principalAmount, 200n * UNIT);

  const feedRow = mockDb.entities.ReserveTx.get(liquidationId);
  assert.ok(feedRow);
  assert.equal(feedRow?.kind, 'LiquidationCall');
  assert.equal(feedRow?.reserve, `${ADDRESSES.debt}-${ADDRESSES.pool}`);
  assert.equal(feedRow?.user, ADDRESSES.user);
  assert.equal(feedRow?.counterparty, ADDRESSES.liquidator);
  assert.equal(feedRow?.amount, 200n * UNIT);

  assert.ok(mockDb.entities.User.get(ADDRESSES.user));
  assert.ok(mockDb.entities.User.get(ADDRESSES.liquidator));
});

test('liquidations scope reserves and record asset prices', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 2000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 2000);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 2000);
  mockDb = seedReserve(mockDb, ADDRESSES.collateralAlt, ADDRESSES.pool, 2000);

  mockDb = setAssetPrice(mockDb, ADDRESSES.collateral, 2.5, 2000);
  mockDb = setAssetPrice(mockDb, ADDRESSES.debt, 0.75, 2000);
  mockDb = setAssetPrice(mockDb, ADDRESSES.collateralAlt, 4, 2000);

  const liquidationOne = TestHelpers.Pool.LiquidationCall.createMockEvent({
    collateralAsset: ADDRESSES.collateral,
    debtAsset: ADDRESSES.debt,
    user: ADDRESSES.user,
    debtToCover: 200n * UNIT,
    liquidatedCollateralAmount: 150n * UNIT,
    liquidator: ADDRESSES.liquidator,
    receiveAToken: false,
    ...eventData(12, 2010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({
    event: liquidationOne,
    mockDb,
  });

  const collateralId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const debtId = `${ADDRESSES.debt}-${ADDRESSES.pool}`;
  const collateralReserve = mockDb.entities.Reserve.get(collateralId);
  const debtReserve = mockDb.entities.Reserve.get(debtId);
  assert.equal(collateralReserve?.lifetimeLiquidated, 150n * UNIT);
  assert.equal(debtReserve?.lifetimeLiquidated, 0n);

  const liquidationOneId = `${liquidationOne.transaction.hash}-${liquidationOne.logIndex}`;
  const recordOne = mockDb.entities.LiquidationCall.get(liquidationOneId);
  assert.ok(recordOne);
  assert.equal(recordOne?.collateralAssetPriceUSD, 2.5);
  assert.equal(recordOne?.borrowAssetPriceUSD, 0.75);

  const liquidationTwo = TestHelpers.Pool.LiquidationCall.createMockEvent({
    collateralAsset: ADDRESSES.collateralAlt,
    debtAsset: ADDRESSES.debt,
    user: ADDRESSES.user,
    debtToCover: 100n * UNIT,
    liquidatedCollateralAmount: 90n * UNIT,
    liquidator: ADDRESSES.liquidator,
    receiveAToken: false,
    ...eventData(13, 2020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.LiquidationCall.processEvent({
    event: liquidationTwo,
    mockDb,
  });

  const collateralAltId = `${ADDRESSES.collateralAlt}-${ADDRESSES.pool}`;
  const collateralAlt = mockDb.entities.Reserve.get(collateralAltId);
  const collateralAfter = mockDb.entities.Reserve.get(collateralId);
  assert.equal(collateralAlt?.lifetimeLiquidated, 90n * UNIT);
  assert.equal(collateralAfter?.lifetimeLiquidated, 150n * UNIT);

  const liquidationTwoId = `${liquidationTwo.transaction.hash}-${liquidationTwo.logIndex}`;
  const recordTwo = mockDb.entities.LiquidationCall.get(liquidationTwoId);
  assert.ok(recordTwo);
  assert.equal(recordTwo?.collateralAssetPriceUSD, 4);
  assert.equal(recordTwo?.borrowAssetPriceUSD, 0.75);
});

test('supply, borrow, and repay record prices and referrers', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3000);
  mockDb = setAssetPrice(mockDb, ADDRESSES.collateral, 2.5, 3000);

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const userReserveId = `${ADDRESSES.user}-${reserveId}`;
  mockDb = mockDb.entities.UserReserve.set({
    id: userReserveId,
    pool_id: ADDRESSES.pool,
    user_id: ADDRESSES.user,
    reserve_id: reserveId,
    scaledATokenBalance: 0n,
    scaledTreasuryFees: 0n,
    currentATokenBalance: 0n,
    scaledDebt: 22n,
    currentDebt: 0n,
    liquidityRate: 0n,
    variableBorrowIndex: 0n,
    usageAsCollateralEnabledOnUser: false,
    lastUpdateTimestamp: 3000,
  });

  const supplyEvent = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.liquidator,
    onBehalfOf: ADDRESSES.user,
    amount: 100n * UNIT,
    referralCode: 123n,
    ...eventData(14, 3010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supplyEvent, mockDb });

  const supplyId = `${supplyEvent.transaction.hash}-${supplyEvent.logIndex}`;
  const supply = mockDb.entities.Supply.get(supplyId);
  assert.ok(supply);
  assert.equal(supply?.user_id, ADDRESSES.user);
  assert.equal(supply?.caller_id, ADDRESSES.liquidator);
  assert.equal(supply?.referrer_id, '123');
  assert.equal(supply?.assetPriceUSD, 2.5);

  const supplyFeedRow = mockDb.entities.ReserveTx.get(supplyId);
  assert.ok(supplyFeedRow);
  assert.equal(supplyFeedRow?.kind, 'Supply');
  assert.equal(supplyFeedRow?.reserve, reserveId);
  assert.equal(supplyFeedRow?.user, ADDRESSES.user);
  assert.equal(supplyFeedRow?.counterparty, ADDRESSES.liquidator);
  assert.equal(supplyFeedRow?.onBehalfOf, ADDRESSES.user);
  assert.equal(supplyFeedRow?.amount, 100n * UNIT);
  // v2's native mock passes the event's block through unshifted, so the feed row carries
  // exactly the block the event was built with.
  assert.equal(supplyFeedRow?.blockNumber, 14);
  assert.equal(supplyFeedRow?.logIndex, supplyEvent.logIndex);
  assert.equal(mockDb.entities.AutoDeposit.get(supplyId), undefined);

  const borrowEvent = TestHelpers.Pool.Borrow.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.liquidator,
    onBehalfOf: ADDRESSES.user,
    amount: 80n * UNIT,
    interestRateMode: 2n,
    borrowRate: 9n,
    referralCode: 123n,
    ...eventData(15, 3020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Borrow.processEvent({ event: borrowEvent, mockDb });

  const borrowId = `${borrowEvent.transaction.hash}-${borrowEvent.logIndex}`;
  const borrow = mockDb.entities.Borrow.get(borrowId);
  assert.ok(borrow);
  assert.equal(borrow?.scaledDebt, 22n);
  assert.equal(borrow?.borrowRate, 9n);
  assert.equal(borrow?.borrowRateMode, 2);
  assert.equal(borrow?.assetPriceUSD, 2.5);

  const borrowFeedRow = mockDb.entities.ReserveTx.get(borrowId);
  assert.ok(borrowFeedRow);
  assert.equal(borrowFeedRow?.kind, 'Borrow');
  assert.equal(borrowFeedRow?.counterparty, ADDRESSES.liquidator);
  assert.equal(borrowFeedRow?.amount, 80n * UNIT);

  const repayEvent = TestHelpers.Pool.Repay.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    repayer: ADDRESSES.liquidator,
    amount: 20n * UNIT,
    useATokens: true,
    ...eventData(16, 3030, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repayEvent, mockDb });

  const repayId = `${repayEvent.transaction.hash}-${repayEvent.logIndex}`;
  const repay = mockDb.entities.Repay.get(repayId);
  assert.ok(repay);
  assert.equal(repay?.repayer_id, ADDRESSES.liquidator);
  assert.equal(repay?.useATokens, true);
  assert.equal(repay?.assetPriceUSD, 2.5);

  const repayFeedRow = mockDb.entities.ReserveTx.get(repayId);
  assert.ok(repayFeedRow);
  assert.equal(repayFeedRow?.kind, 'Repay');
  assert.equal(repayFeedRow?.user, ADDRESSES.user);
  assert.equal(repayFeedRow?.counterparty, ADDRESSES.liquidator);
  assert.equal(repayFeedRow?.onBehalfOf, undefined);
  assert.equal(repayFeedRow?.amount, 20n * UNIT);

  assert.ok(mockDb.entities.Referrer.get('123'));
});

test('pool supply by a registered user vault records an auto-deposit', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3500, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3500);
  mockDb = setAssetPrice(mockDb, ADDRESSES.collateral, 2.5, 3500);

  const vaultCreated = TestHelpers.UserVaultFactory.UserVaultCreated.createMockEvent({
    user: ADDRESSES.user,
    vault: ADDRESSES.vault,
    ...eventData(17, 3510, ADDRESSES.vaultFactory),
  });
  mockDb = await TestHelpers.UserVaultFactory.UserVaultCreated.processEvent({
    event: vaultCreated,
    mockDb,
  });

  const supply = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.vault,
    onBehalfOf: ADDRESSES.user,
    amount: 25n * UNIT,
    referralCode: 0n,
    ...eventData(18, 3520, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supply, mockDb });

  const depositId = `${supply.transaction.hash}-${supply.logIndex}`;
  const autoDeposit = mockDb.entities.AutoDeposit.get(depositId);
  assert.ok(autoDeposit);
  assert.equal(autoDeposit.id, depositId);
  assert.equal(autoDeposit.vault, ADDRESSES.vault);
  assert.equal(autoDeposit.user, ADDRESSES.user);
  assert.equal(autoDeposit.poolAddressesProvider, ADDRESSES.pool);
  assert.equal(autoDeposit.asset, ADDRESSES.collateral);
  assert.equal(autoDeposit.reserve_id, `${ADDRESSES.collateral}-${ADDRESSES.pool}`);
  assert.equal(autoDeposit.amount, 25n * UNIT);
  assert.equal(autoDeposit.assetPriceUSD, 2.5);
  assert.equal(autoDeposit.timestamp, 3520);
  assert.equal(autoDeposit.txHash, supply.transaction.hash);
});

test('registered vault supply for a different user is not an auto-deposit', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3600, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3600);

  const vaultCreated = TestHelpers.UserVaultFactory.UserVaultCreated.createMockEvent({
    user: ADDRESSES.user,
    vault: ADDRESSES.vault,
    ...eventData(19, 3610, ADDRESSES.vaultFactory),
  });
  mockDb = await TestHelpers.UserVaultFactory.UserVaultCreated.processEvent({
    event: vaultCreated,
    mockDb,
  });

  const supply = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.vault,
    onBehalfOf: ADDRESSES.liquidator,
    amount: 25n * UNIT,
    referralCode: 0n,
    ...eventData(20, 3620, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supply, mockDb });

  const depositId = `${supply.transaction.hash}-${supply.logIndex}`;
  assert.equal(mockDb.entities.AutoDeposit.get(depositId), undefined);
});

test('direct user supply is not an auto-deposit', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3700, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3700);

  const supply = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    amount: 25n * UNIT,
    referralCode: 0n,
    ...eventData(21, 3710, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supply, mockDb });

  const depositId = `${supply.transaction.hash}-${supply.logIndex}`;
  assert.equal(mockDb.entities.AutoDeposit.get(depositId), undefined);
});

test('pool repayment by a registered user vault records self-repayment totals', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 4000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 4000);

  const vaultCreated = TestHelpers.UserVaultFactory.UserVaultCreated.createMockEvent({
    user: ADDRESSES.user,
    vault: ADDRESSES.vault,
    ...eventData(20, 4010, ADDRESSES.vaultFactory),
  });
  mockDb = await TestHelpers.UserVaultFactory.UserVaultCreated.processEvent({
    event: vaultCreated,
    mockDb,
  });

  const repay = TestHelpers.Pool.Repay.createMockEvent({
    reserve: ADDRESSES.debt,
    user: ADDRESSES.user,
    repayer: ADDRESSES.vault,
    amount: 30n * UNIT,
    useATokens: false,
    ...eventData(21, 4020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repay, mockDb });

  const repaymentId = `${repay.transaction.hash}-${repay.logIndex}`;
  const selfRepayment = mockDb.entities.LoanSelfRepayment.get(repaymentId);
  assert.ok(selfRepayment);
  assert.equal(selfRepayment.vault, ADDRESSES.vault);
  assert.equal(selfRepayment.user, ADDRESSES.user);
  assert.equal(selfRepayment.poolAddressesProvider, ADDRESSES.pool);
  assert.equal(selfRepayment.debtAsset, ADDRESSES.debt);
  assert.equal(selfRepayment.reserve_id, `${ADDRESSES.debt}-${ADDRESSES.pool}`);
  assert.equal(selfRepayment.amount, 30n * UNIT);
  assert.equal(selfRepayment.assetPriceUSD, 1);

  const vault = mockDb.entities.UserVault.get(ADDRESSES.vault);
  assert.equal(vault?.totalRepayVolume, 30n * UNIT);
  assert.equal(vault?.repayCount, 1n);
  assert.equal(vault?.lastRepayAt, 4020);

  const vaultEntity = mockDb.entities.UserVaultEntity.get(ADDRESSES.vault);
  assert.equal(vaultEntity?.totalSelfRepayVolume, 30n * UNIT);
  assert.equal(vaultEntity?.totalSelfRepayCount, 1n);
  assert.equal(vaultEntity?.lastUpdate, 4020);

  const user = mockDb.entities.User.get(ADDRESSES.user);
  assert.equal(user?.totalSelfRepaymentsReceived, 30n * UNIT);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.equal(stats?.totalSelfRepayVolume, 30n * UNIT);
  assert.equal(stats?.totalSelfRepayCount, 1n);
});

test('pool repayment by an ordinary address is not a self-repayment', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 5000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 5000);

  const repay = TestHelpers.Pool.Repay.createMockEvent({
    reserve: ADDRESSES.debt,
    user: ADDRESSES.user,
    repayer: ADDRESSES.liquidator,
    amount: 40n * UNIT,
    useATokens: false,
    ...eventData(22, 5010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repay, mockDb });

  const repaymentId = `${repay.transaction.hash}-${repay.logIndex}`;
  assert.equal(mockDb.entities.LoanSelfRepayment.get(repaymentId), undefined);
  assert.equal(mockDb.entities.UserVault.get(ADDRESSES.liquidator), undefined);

  const user = mockDb.entities.User.get(ADDRESSES.user);
  assert.equal(user?.totalSelfRepaymentsReceived, 0n);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.equal(stats?.totalSelfRepayVolume, 0n);
  assert.equal(stats?.totalSelfRepayCount, 0n);
});

test('direct user repayment is not a self-repayment', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 5500, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 5500);

  const repay = TestHelpers.Pool.Repay.createMockEvent({
    reserve: ADDRESSES.debt,
    user: ADDRESSES.user,
    repayer: ADDRESSES.user,
    amount: 40n * UNIT,
    useATokens: false,
    ...eventData(23, 5510, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repay, mockDb });

  const repaymentId = `${repay.transaction.hash}-${repay.logIndex}`;
  assert.equal(mockDb.entities.LoanSelfRepayment.get(repaymentId), undefined);
  assert.ok(mockDb.entities.Repay.get(repaymentId));
});

test('registered vault repayment for a different user is not a self-repayment', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 6000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.debt, ADDRESSES.pool, 6000);

  const vaultCreated = TestHelpers.UserVaultFactory.UserVaultCreated.createMockEvent({
    user: ADDRESSES.user,
    vault: ADDRESSES.vault,
    ...eventData(23, 6010, ADDRESSES.vaultFactory),
  });
  mockDb = await TestHelpers.UserVaultFactory.UserVaultCreated.processEvent({
    event: vaultCreated,
    mockDb,
  });

  const repay = TestHelpers.Pool.Repay.createMockEvent({
    reserve: ADDRESSES.debt,
    user: ADDRESSES.liquidator,
    repayer: ADDRESSES.vault,
    amount: 50n * UNIT,
    useATokens: false,
    ...eventData(24, 6020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Repay.processEvent({ event: repay, mockDb });

  const repaymentId = `${repay.transaction.hash}-${repay.logIndex}`;
  assert.equal(mockDb.entities.LoanSelfRepayment.get(repaymentId), undefined);

  const vault = mockDb.entities.UserVault.get(ADDRESSES.vault);
  assert.equal(vault?.totalRepayVolume, 0n);
  assert.equal(vault?.repayCount, 0n);

  const stats = mockDb.entities.ProtocolStats.get('1');
  assert.equal(stats?.totalSelfRepayVolume, 0n);
  assert.equal(stats?.totalSelfRepayCount, 0n);
});

test('reserve data updates upsert hourly rate snapshots', async () => {
  const TestHelpers = loadTestHelpers();
  const eventData = createEventDataFactory();
  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;

  let mockDb: MockDb = TestHelpers.MockDb.createMockDb();
  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 7200, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 7200, {
    totalATokenSupply: 100n,
    totalLiquidity: 100n,
    availableLiquidity: 100n,
  });

  const makeEvent = (
    blockNumber: number,
    timestamp: number,
    liquidityRate: bigint,
    variableBorrowRate: bigint
  ) =>
    TestHelpers.Pool.ReserveDataUpdated.createMockEvent({
      reserve: ADDRESSES.collateral,
      liquidityRate,
      stableBorrowRate: 1n,
      variableBorrowRate,
      liquidityIndex: RAY,
      variableBorrowIndex: RAY,
      ...eventData(blockNumber, timestamp, ADDRESSES.pool),
    });

  // Two updates inside the same hour bucket: the later one wins.
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(31, 7300, 5n, 7n),
    mockDb,
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(32, 7400, 6n, 8n),
    mockDb,
  });

  const bucket = mockDb.entities.ReserveRateSnapshot.get(`${reserveId}-7200`);
  assert.ok(bucket);
  assert.equal(bucket?.reserve, reserveId);
  assert.equal(bucket?.hourStart, 7200);
  assert.equal(bucket?.liquidityAPRRay, 6n);
  assert.equal(bucket?.borrowAPRRay, 8n);
  assert.equal(bucket?.lastUpdateTs, 7400);

  // An update in the next hour opens a new bucket and leaves the old one alone.
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(33, 10900, 9n, 10n),
    mockDb,
  });

  const nextBucket = mockDb.entities.ReserveRateSnapshot.get(`${reserveId}-10800`);
  assert.ok(nextBucket);
  assert.equal(nextBucket?.hourStart, 10800);
  assert.equal(nextBucket?.liquidityAPRRay, 9n);
  assert.equal(mockDb.entities.ReserveRateSnapshot.get(`${reserveId}-7200`)?.liquidityAPRRay, 6n);
});

test('supply without referral code leaves referrer empty', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3100, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3100);
  mockDb = setAssetPrice(mockDb, ADDRESSES.collateral, 1.1, 3100);

  const supplyEvent = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    amount: 10n * UNIT,
    referralCode: 0n,
    ...eventData(20, 3110, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supplyEvent, mockDb });

  const supplyId = `${supplyEvent.transaction.hash}-${supplyEvent.logIndex}`;
  const supply = mockDb.entities.Supply.get(supplyId);
  assert.ok(supply);
  assert.equal(supply?.referrer_id, undefined);
  assert.equal(supply?.pool_id, ADDRESSES.pool);
});

test('resolvePoolId uses mapping when present', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();
  const mappedPool = '0x0000000000000000000000000000000000003999';

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = mockDb.entities.ContractToPoolMapping.set({
    id: ADDRESSES.pool,
    pool_id: mappedPool,
  });
  mockDb = setAssetPrice(mockDb, ADDRESSES.collateral, 1.2, 3200);

  const supplyEvent = TestHelpers.Pool.Supply.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    onBehalfOf: ADDRESSES.user,
    amount: 5n * UNIT,
    referralCode: 0n,
    ...eventData(25, 3200, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.Supply.processEvent({ event: supplyEvent, mockDb });

  const supplyId = `${supplyEvent.transaction.hash}-${supplyEvent.logIndex}`;
  const supply = mockDb.entities.Supply.get(supplyId);
  assert.equal(supply?.pool_id, mappedPool);
});

test('reserve data updates skip epoch-end snapshots when gated', async () => {
  const TestHelpers = loadTestHelpers();
  const eventData = createEventDataFactory();
  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;

  const buildDb = (lastUpdateTimestamp: number) => {
    let db = TestHelpers.MockDb.createMockDb();
    db = db.entities.Protocol.set({ id: '1' });
    db = seedPool(db, ADDRESSES.pool, lastUpdateTimestamp, undefined);
    db = seedReserve(db, ADDRESSES.collateral, ADDRESSES.pool, lastUpdateTimestamp, {
      totalATokenSupply: 100n,
      totalLiquidity: 100n,
      availableLiquidity: 100n,
    });
    return db;
  };

  const makeEvent = (blockNumber: number, timestamp: number) =>
    TestHelpers.Pool.ReserveDataUpdated.createMockEvent({
      reserve: ADDRESSES.collateral,
      liquidityRate: 0n,
      stableBorrowRate: 0n,
      variableBorrowRate: 0n,
      liquidityIndex: RAY,
      variableBorrowIndex: RAY,
      ...eventData(blockNumber, timestamp, ADDRESSES.pool),
    });

  let mockDb = buildDb(900);
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 1n,
    isActive: false,
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(21, 1100),
    mockDb,
  });
  assert.equal(mockDb.entities.ReserveParamsHistoryItem.get(`epochEnd:1:${reserveId}`), undefined);

  mockDb = buildDb(900);
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 1n,
    isActive: false,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({
    id: '1',
    epochNumber: 1n,
    startBlock: 1n,
    startTime: 100,
    endBlock: 10n,
    endTime: 1200,
    isActive: false,
    duration: undefined,
    scheduledStartTime: 0,
    scheduledEndTime: 0,
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(22, 1200),
    mockDb,
  });
  assert.equal(mockDb.entities.ReserveParamsHistoryItem.get(`epochEnd:1:${reserveId}`), undefined);

  mockDb = buildDb(1300);
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 1n,
    isActive: false,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({
    id: '1',
    epochNumber: 1n,
    startBlock: 1n,
    startTime: 100,
    endBlock: 10n,
    endTime: 1200,
    isActive: false,
    duration: undefined,
    scheduledStartTime: 0,
    scheduledEndTime: 0,
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(23, 1301),
    mockDb,
  });
  assert.equal(mockDb.entities.ReserveParamsHistoryItem.get(`epochEnd:1:${reserveId}`), undefined);

  mockDb = buildDb(900);
  mockDb = mockDb.entities.LeaderboardState.set({
    id: 'current',
    currentEpochNumber: 1n,
    isActive: false,
  });
  mockDb = mockDb.entities.LeaderboardEpoch.set({
    id: '1',
    epochNumber: 1n,
    startBlock: 1n,
    startTime: 100,
    endBlock: 10n,
    endTime: 1200,
    isActive: false,
    duration: undefined,
    scheduledStartTime: 0,
    scheduledEndTime: 0,
  });
  const reserve = mockDb.entities.Reserve.get(reserveId);
  mockDb = mockDb.entities.ReserveParamsHistoryItem.set({
    id: `epochEnd:1:${reserveId}`,
    reserve_id: reserveId,
    variableBorrowRate: reserve?.variableBorrowRate || 0n,
    variableBorrowIndex: reserve?.variableBorrowIndex || 0n,
    utilizationRate: reserve?.utilizationRate || 0,
    liquidityIndex: reserve?.liquidityIndex || 0n,
    liquidityRate: reserve?.liquidityRate || 0n,
    totalLiquidity: reserve?.totalLiquidity || 0n,
    totalATokenSupply: reserve?.totalATokenSupply || 0n,
    totalLiquidityAsCollateral: reserve?.totalLiquidityAsCollateral || 0n,
    availableLiquidity: reserve?.availableLiquidity || 0n,
    priceInEth: reserve?.priceInUsdE8 || 0n,
    priceInUsd: reserve?.priceInUsd || 0,
    timestamp: 1200,
    accruedToTreasury: reserve?.accruedToTreasury || 0n,
    totalScaledDebt: reserve?.totalScaledDebt || 0n,
    totalCurrentDebt: reserve?.totalCurrentDebt || 0n,
    lifetimeScaledDebt: reserve?.lifetimeScaledDebt || 0n,
    lifetimeCurrentDebt: reserve?.lifetimeCurrentDebt || 0n,
    lifetimeLiquidity: reserve?.lifetimeLiquidity || 0n,
    lifetimeRepayments: reserve?.lifetimeRepayments || 0n,
    lifetimeWithdrawals: reserve?.lifetimeWithdrawals || 0n,
    lifetimeBorrows: reserve?.lifetimeBorrows || 0n,
    lifetimeLiquidated: reserve?.lifetimeLiquidated || 0n,
    lifetimeFlashLoans: reserve?.lifetimeFlashLoans || 0n,
    lifetimeFlashLoanPremium: reserve?.lifetimeFlashLoanPremium || 0n,
    lifetimeFlashLoanLPPremium: reserve?.lifetimeFlashLoanLPPremium || 0n,
    lifetimeFlashLoanProtocolPremium: reserve?.lifetimeFlashLoanProtocolPremium || 0n,
    lifetimeReserveFactorAccrued: reserve?.lifetimeReserveFactorAccrued || 0n,
    lifetimePortalLPFee: reserve?.lifetimePortalLPFee || 0n,
    lifetimePortalProtocolFee: reserve?.lifetimePortalProtocolFee || 0n,
    lifetimeSuppliersInterestEarned: reserve?.lifetimeSuppliersInterestEarned || 0n,
  });
  mockDb = await TestHelpers.Pool.ReserveDataUpdated.processEvent({
    event: makeEvent(24, 1300),
    mockDb,
  });

  const snapshot = mockDb.entities.ReserveParamsHistoryItem.get(`epochEnd:1:${reserveId}`);
  assert.equal(snapshot?.timestamp, 1200);
});

test('usage as collateral toggles and records history', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3000);

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const userReserveId = `${ADDRESSES.user}-${reserveId}`;
  mockDb = mockDb.entities.UserReserve.set({
    id: userReserveId,
    pool_id: ADDRESSES.pool,
    user_id: ADDRESSES.user,
    reserve_id: reserveId,
    scaledATokenBalance: 0n,
    scaledTreasuryFees: 0n,
    currentATokenBalance: 0n,
    scaledDebt: 0n,
    currentDebt: 0n,
    liquidityRate: 0n,
    variableBorrowIndex: 0n,
    usageAsCollateralEnabledOnUser: false,
    lastUpdateTimestamp: 3000,
  });

  const enable = TestHelpers.Pool.ReserveUsedAsCollateralEnabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    ...eventData(3, 3010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralEnabled.processEvent({
    event: enable,
    mockDb,
  });

  const updated = mockDb.entities.UserReserve.get(userReserveId);
  assert.equal(updated?.usageAsCollateralEnabledOnUser, true);

  const historyId = `${enable.transaction.hash}-${enable.logIndex}`;
  const enableRecord = mockDb.entities.UsageAsCollateral.get(historyId);
  assert.ok(enableRecord);
  assert.equal(enableRecord?.fromState, false);
  assert.equal(enableRecord?.toState, true);

  const disable = TestHelpers.Pool.ReserveUsedAsCollateralDisabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    ...eventData(4, 3020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralDisabled.processEvent({
    event: disable,
    mockDb,
  });

  const updatedDisabled = mockDb.entities.UserReserve.get(userReserveId);
  assert.equal(updatedDisabled?.usageAsCollateralEnabledOnUser, false);

  const disableId = `${disable.transaction.hash}-${disable.logIndex}`;
  const disableRecord = mockDb.entities.UsageAsCollateral.get(disableId);
  assert.ok(disableRecord);
  assert.equal(disableRecord?.fromState, true);
  assert.equal(disableRecord?.toState, false);
});

test('collateral disable saturates the reserve aggregate at zero', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3000);

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const reserve = mockDb.entities.Reserve.get(reserveId);
  mockDb = mockDb.entities.Reserve.set({
    ...reserve!,
    totalLiquidityAsCollateral: 15n,
  });
  const userReserveId = `${ADDRESSES.user}-${reserveId}`;
  mockDb = mockDb.entities.UserReserve.set({
    id: userReserveId,
    pool_id: ADDRESSES.pool,
    user_id: ADDRESSES.user,
    reserve_id: reserveId,
    scaledATokenBalance: 10n,
    scaledTreasuryFees: 0n,
    currentATokenBalance: 10n,
    scaledDebt: 0n,
    currentDebt: 0n,
    liquidityRate: 0n,
    variableBorrowIndex: 0n,
    usageAsCollateralEnabledOnUser: true,
    lastUpdateTimestamp: 3000,
  });

  const disable = TestHelpers.Pool.ReserveUsedAsCollateralDisabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    ...eventData(4, 3020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralDisabled.processEvent({
    event: disable,
    mockDb,
  });

  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, 5n);

  mockDb = mockDb.entities.Reserve.set({
    ...mockDb.entities.Reserve.get(reserveId)!,
    totalLiquidityAsCollateral: 5n,
  });
  mockDb = mockDb.entities.UserReserve.set({
    ...mockDb.entities.UserReserve.get(userReserveId)!,
    usageAsCollateralEnabledOnUser: true,
  });
  const staleDisable = TestHelpers.Pool.ReserveUsedAsCollateralDisabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    ...eventData(5, 3030, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralDisabled.processEvent({
    event: staleDisable,
    mockDb,
  });
  assert.equal(mockDb.entities.Reserve.get(reserveId)?.totalLiquidityAsCollateral, 0n);
});

test('collateral toggle before the user reserve exists creates it with the flag', async () => {
  // First-touch-via-transfer regression: the Pool emits
  // ReserveUsedAsCollateralEnabled BEFORE the aToken BalanceTransfer creates
  // the UserReserve row. Dropping the event loses the flag forever (live bug
  // found 2026-07-14: on-chain collateral=true, indexer said false).
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 3000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 3000);

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const userReserveId = `${ADDRESSES.user}-${reserveId}`;
  assert.equal(mockDb.entities.UserReserve.get(userReserveId), undefined);

  const enable = TestHelpers.Pool.ReserveUsedAsCollateralEnabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.user,
    ...eventData(6, 3010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralEnabled.processEvent({
    event: enable,
    mockDb,
  });

  const created = mockDb.entities.UserReserve.get(userReserveId);
  assert.ok(created);
  assert.equal(created?.usageAsCollateralEnabledOnUser, true);
  assert.equal(created?.currentATokenBalance, 0n);
  assert.equal(created?.pool_id, ADDRESSES.pool);

  const enableRecord = mockDb.entities.UsageAsCollateral.get(
    `${enable.transaction.hash}-${enable.logIndex}`
  );
  assert.ok(enableRecord);
  assert.equal(enableRecord?.fromState, false);
  assert.equal(enableRecord?.toState, true);

  const userList = mockDb.entities.UserReserveList.get(ADDRESSES.user);
  assert.ok(userList);
  assert.ok(userList?.reserveIds.includes(reserveId));

  // Disabled on a missing row must also create-and-record instead of dropping.
  const otherUserReserveId = `${ADDRESSES.liquidator}-${reserveId}`;
  const disable = TestHelpers.Pool.ReserveUsedAsCollateralDisabled.createMockEvent({
    reserve: ADDRESSES.collateral,
    user: ADDRESSES.liquidator,
    ...eventData(7, 3020, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.ReserveUsedAsCollateralDisabled.processEvent({
    event: disable,
    mockDb,
  });
  const createdDisabled = mockDb.entities.UserReserve.get(otherUserReserveId);
  assert.ok(createdDisabled);
  assert.equal(createdDisabled?.usageAsCollateralEnabledOnUser, false);
  assert.ok(
    mockDb.entities.UsageAsCollateral.get(`${disable.transaction.hash}-${disable.logIndex}`)
  );
});

test('minted to treasury records history and updates reserve', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 4000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 4000);
  mockDb = mockDb.entities.ReserveAggregate.set({
    id: `${ADDRESSES.collateral}-${ADDRESSES.pool}`,
    suppliesUsd: 0,
    borrowsUsd: 0,
    availableUsd: 0,
    suppliesE8: 0n,
    borrowsE8: 0n,
    availableE8: 0n,
    priceE8: 0n,
    lastSuppliersInterestEarnedToken: 0n,
    lastProtocolAccruedToken: 0n,
    updatedAt: 0,
  });

  const mintEvent = TestHelpers.Pool.MintedToTreasury.createMockEvent({
    reserve: ADDRESSES.collateral,
    amountMinted: 25n * UNIT,
    ...eventData(5, 4010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.MintedToTreasury.processEvent({
    event: mintEvent,
    mockDb,
  });

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const reserve = mockDb.entities.Reserve.get(reserveId);
  assert.equal(reserve?.lifetimeReserveFactorAccrued, 25n * UNIT);
  const aggregate = mockDb.entities.ReserveAggregate.get(reserveId);
  assert.equal(aggregate?.lastProtocolAccruedToken, 25n * UNIT);

  const historyId = `${mintEvent.transaction.hash}-${mintEvent.logIndex}`;
  assert.ok(mockDb.entities.MintedToTreasury.get(historyId));
});

test('minted to treasury creates reserve aggregate when missing', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 4500, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 4500);

  const mintEvent = TestHelpers.Pool.MintedToTreasury.createMockEvent({
    reserve: ADDRESSES.collateral,
    amountMinted: 10n * UNIT,
    ...eventData(6, 4060, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.MintedToTreasury.processEvent({
    event: mintEvent,
    mockDb,
  });

  const reserveId = `${ADDRESSES.collateral}-${ADDRESSES.pool}`;
  const aggregate = mockDb.entities.ReserveAggregate.get(reserveId);
  assert.ok(aggregate);
  assert.equal(aggregate?.lastProtocolAccruedToken, 10n * UNIT);
});

test('user eMode set updates user and creates history', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 6000, undefined);

  const event = TestHelpers.Pool.UserEModeSet.createMockEvent({
    user: ADDRESSES.user,
    categoryId: 2n,
    ...eventData(8, 6010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.UserEModeSet.processEvent({ event, mockDb });

  const user = mockDb.entities.User.get(ADDRESSES.user);
  assert.equal(user?.eModeCategoryId_id, '2');

  const historyId = `${event.transaction.hash}-${event.logIndex}`;
  const record = mockDb.entities.UserEModeSet.get(historyId);
  assert.ok(record);
  assert.equal(record?.categoryId, 2);
});

test('isolation mode total debt updates record', async () => {
  const TestHelpers = loadTestHelpers();
  let mockDb = TestHelpers.MockDb.createMockDb();
  const eventData = createEventDataFactory();

  mockDb = mockDb.entities.Protocol.set({ id: '1' });
  mockDb = seedPool(mockDb, ADDRESSES.pool, 7000, undefined);
  mockDb = seedReserve(mockDb, ADDRESSES.collateral, ADDRESSES.pool, 7000);

  const event = TestHelpers.Pool.IsolationModeTotalDebtUpdated.createMockEvent({
    asset: ADDRESSES.collateral,
    totalDebt: 500n,
    ...eventData(9, 7010, ADDRESSES.pool),
  });
  mockDb = await TestHelpers.Pool.IsolationModeTotalDebtUpdated.processEvent({
    event,
    mockDb,
  });

  const historyId = `${event.transaction.hash}-${event.logIndex}`;
  const record = mockDb.entities.IsolationModeTotalDebtUpdated.get(historyId);
  assert.ok(record);
  assert.equal(record?.isolatedDebt, 500n);
});
