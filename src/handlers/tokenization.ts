/**
 * Tokenization Event Handlers
 * AToken, VariableDebtToken
 */

import { indexer } from './registry';
import { applyTokenChange, tokenBalance, toDecimal } from '../helpers/math';
import {
  isGatewayAddress,
  KNOWN_GATEWAYS,
  ZERO_ADDRESS,
  getTokenMetadata,
  deriveReserveSymbolFromAToken,
  normalizeAddress,
  usesDirectionalRounding,
} from '../helpers/constants';
import {
  recordProtocolTransaction,
  addReserveToUserList,
  getOrCreateUser,
  getAssetPriceUSD,
  getOrCreateUserDailyActivity,
  settlePointsForUser,
  syncUserReservePointsBaseline,
  updatePriceOracleIndex,
  awardDailySupplyPoints,
  awardDailyBorrowPoints,
  pendingATokenDebitId,
} from './shared';
import { updateReserveUsdValues } from '../helpers/protocolAggregation';
import { createDefaultReserve, getHistoryEntityId } from '../helpers/entityHelpers';

import type { EvmEvent, UserReserve, EvmOnEventContext as handlerContext } from 'envio';
// Converting an event amount back to scaled units can round a closing
// withdrawal or repayment above the remaining indexed balance.
function subtractBalance(balance: bigint, amount: bigint): bigint {
  return balance > amount ? balance - amount : 0n;
}

async function getOrCreateUserReserveForAllowance(
  context: handlerContext,
  userAddress: string,
  reserveId: string,
  poolId: string,
  timestamp: number
): Promise<string> {
  const normalizedUser = normalizeAddress(userAddress);
  const normalizedReserveId = reserveId.toLowerCase();
  const normalizedPoolId = normalizeAddress(poolId);
  const userReserveId = `${normalizedUser}-${normalizedReserveId}`;
  let userReserve = await context.UserReserve.get(userReserveId);
  if (!userReserve) {
    userReserve = {
      id: userReserveId,
      pool_id: normalizedPoolId,
      user_id: normalizedUser,
      reserve_id: normalizedReserveId,
      scaledATokenBalance: 0n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 0n,
      scaledDebt: 0n,
      currentDebt: 0n,
      liquidityRate: 0n,
      variableBorrowIndex: 0n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: timestamp,
    };
    await addReserveToUserList(context, normalizedUser, normalizedReserveId, timestamp);
    context.UserReserve.set(userReserve);
  }
  return userReserveId;
}

// ============================================
// AToken Handlers
// ============================================

indexer.onEvent({ contract: 'AToken', event: 'Mint' }, async ({ event, context }) => {
  // A debit smaller than accrued interest emits Mint with a net increase.
  const userBalanceChange = event.params.value - event.params.balanceIncrease;
  if (userBalanceChange < 0n) {
    return handleATokenDebit(context, event, -userBalanceChange);
  }

  const timestamp = Number(event.block.timestamp);
  const blockNumber = BigInt(event.block.number);
  await recordProtocolTransaction(context, event.transaction.hash, timestamp, blockNumber);

  const tokenAddress = normalizeAddress(event.srcAddress);
  const subToken = await context.SubToken.get(tokenAddress);
  if (!subToken) return;

  const underlyingAsset = subToken.underlyingAssetAddress;
  const poolId = subToken.pool_id;
  const reserveId = `${underlyingAsset}-${poolId}`;
  const userAddress = normalizeAddress(event.params.onBehalfOf);
  const userReserveId = `${userAddress}-${reserveId}`;

  // A treasury mint is Mint(caller = the Pool contract, onBehalfOf = treasury),
  // emitted by AToken.mintToTreasury. Ordinary deposits carry the supplier as
  // caller. Interest-only Mint events on transfers have zero new principal.
  const aTokenTreasury = await context.ATokenTreasury.get(tokenAddress);
  const isTreasury =
    aTokenTreasury !== undefined &&
    normalizeAddress(event.params.caller) === aTokenTreasury.poolContract &&
    userAddress === aTokenTreasury.treasury;
  const isDeposit = !isTreasury && userBalanceChange > 0n;

  const reserve = await context.Reserve.get(reserveId);
  let userReserve = await context.UserReserve.get(userReserveId);
  // Neither fees nor interest-only mints enroll a position. A real transfer
  // registers its participants when BalanceTransfer arrives.
  if (isDeposit) {
    await getOrCreateUser(context, userAddress);
    await addReserveToUserList(context, userAddress, reserveId, timestamp);
  }

  // Settle an existing scored position before advancing its checkpoint.
  if (
    isDeposit ||
    (await context.UserReserveList.get(userAddress))?.reserveIds.includes(reserveId)
  ) {
    await settlePointsForUser(context, userAddress, reserveId, timestamp, blockNumber, {
      ignoreCooldown: true,
    });
  }

  if (!userReserve) {
    userReserve = {
      id: userReserveId,
      pool_id: poolId,
      user_id: userAddress,
      reserve_id: reserveId,
      scaledATokenBalance: 0n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 0n,
      scaledDebt: 0n,
      currentDebt: 0n,
      liquidityRate: 0n,
      variableBorrowIndex: 0n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: timestamp,
    };
  }

  // Treasury aTokens can be withdrawn just like deposits. The index already
  // accounts for interest on the old balance, so only scale the new principal.
  const rounding = usesDirectionalRounding(poolId, event.block.number) ? 'floor' : 'half-up';
  const newScaledBalance = applyTokenChange(
    userReserve.scaledATokenBalance,
    userBalanceChange,
    event.params.index,
    rounding
  );
  const scaledAmount = newScaledBalance - userReserve.scaledATokenBalance;
  const newCurrentBalance = tokenBalance(newScaledBalance, event.params.index, rounding);

  context.UserReserve.set({
    ...userReserve,
    scaledATokenBalance: newScaledBalance,
    scaledTreasuryFees: isTreasury
      ? userReserve.scaledTreasuryFees + scaledAmount
      : userReserve.scaledTreasuryFees,
    currentATokenBalance: newCurrentBalance,
    liquidityRate: reserve?.liquidityRate || 0n,
    variableBorrowIndex: reserve?.variableBorrowIndex || 0n,
    lastUpdateTimestamp: timestamp,
  });

  context.ATokenBalanceHistoryItem.set({
    id: `${userReserveId}:${event.transaction.hash}:${event.logIndex}`,
    userReserve_id: userReserveId,
    timestamp,
    scaledATokenBalance: newScaledBalance,
    currentATokenBalance: newCurrentBalance,
    index: event.params.index,
  });

  if (reserve) {
    const totalATokenSupply = reserve.totalATokenSupply + userBalanceChange;
    const totalLiquidityAsCollateral = userReserve.usageAsCollateralEnabledOnUser
      ? reserve.totalLiquidityAsCollateral + userBalanceChange
      : reserve.totalLiquidityAsCollateral;
    if (isTreasury) {
      // No underlying entered the pool. Pool.MintedToTreasury books the revenue.
      context.Reserve.set({ ...reserve, totalATokenSupply, totalLiquidityAsCollateral });
    } else {
      context.Reserve.set({
        ...reserve,
        totalATokenSupply,
        totalLiquidity: reserve.totalLiquidity + userBalanceChange,
        availableLiquidity: reserve.availableLiquidity + userBalanceChange,
        lifetimeLiquidity: reserve.lifetimeLiquidity + userBalanceChange,
        totalSupplies: reserve.totalSupplies + userBalanceChange,
        totalLiquidityAsCollateral,
      });
    }

    await updateReserveUsdValues(context, reserveId, underlyingAsset, timestamp);
    await recordReserveParamsHistory(
      context,
      reserveId,
      timestamp,
      event.transaction.hash,
      Number(event.logIndex)
    );
  }

  // Keep the USD balance current without awarding points for a fee mint.
  await syncUserReservePointsBaseline(context, userAddress, reserveId, timestamp, blockNumber);
  if (isDeposit) {
    await updateDailySupplyHighwater(context, userAddress, reserveId, userBalanceChange, timestamp);
    await awardDailySupplyPoints(context, userAddress, timestamp, blockNumber);
  }
});

indexer.onEvent({ contract: 'AToken', event: 'Burn' }, ({ event, context }) =>
  handleATokenDebit(context, event, event.params.value + event.params.balanceIncrease)
);

async function handleATokenDebit(
  context: handlerContext,
  event: EvmEvent<'AToken', 'Burn' | 'Mint'>,
  userBalanceChange: bigint
) {
  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  const aTokenAddress = normalizeAddress(event.srcAddress);
  const subToken = await context.SubToken.get(aTokenAddress);
  if (!subToken) return;

  const underlyingAsset = subToken.underlyingAssetAddress;
  const pool = await context.Pool.get(subToken.pool_id);
  if (!pool) return;

  const poolId = pool.id;
  const reserveId = `${underlyingAsset}-${poolId}`;

  // Check if this is a gateway withdrawal (use lowercase for consistent ID matching)
  const burnFrom = normalizeAddress(
    'from' in event.params ? event.params.from : event.params.onBehalfOf
  );
  const pendingId = `${event.transaction.hash}:${underlyingAsset}:${burnFrom}`;
  const pendingWithdrawal = await context.PendingGatewayWithdrawal.get(pendingId);

  // Use actual user from pending withdrawal, or fall back to event params
  const userAddress = normalizeAddress(pendingWithdrawal?.actualUser ?? burnFrom);

  await getOrCreateUser(context, userAddress);

  const userReserveId = `${userAddress}-${reserveId}`;

  const reserve = await context.Reserve.get(reserveId);
  const userReserve = await context.UserReserve.get(userReserveId);
  const rounding = usesDirectionalRounding(poolId, event.block.number) ? 'floor' : 'half-up';
  // Revenue collections consume fee aTokens before any ordinary deposit.
  const fees = userReserve?.scaledTreasuryFees ?? 0n;
  const oldScaledBalance = userReserve?.scaledATokenBalance ?? 0n;
  // The gateway's rounded burn is relative to its own balance. The preceding
  // transfer tells us exactly how many shares left the original holder.
  const newScaledBalance = pendingWithdrawal
    ? subtractBalance(oldScaledBalance, pendingWithdrawal.scaledAmount)
    : applyTokenChange(oldScaledBalance, -userBalanceChange, event.params.index, rounding);
  const scaledDebit = oldScaledBalance - newScaledBalance;
  const newCurrentBalance = tokenBalance(newScaledBalance, event.params.index, rounding);

  await settlePointsForUser(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number),
    { ignoreCooldown: true }
  );

  if (userReserve) {
    context.UserReserve.set({
      ...userReserve,
      scaledATokenBalance: newScaledBalance,
      scaledTreasuryFees: subtractBalance(fees, scaledDebit),
      currentATokenBalance: newCurrentBalance,
      liquidityRate: reserve?.liquidityRate || userReserve.liquidityRate,
      variableBorrowIndex: reserve?.variableBorrowIndex || userReserve.variableBorrowIndex,
      lastUpdateTimestamp: Number(event.block.timestamp),
    });
  }

  await syncUserReservePointsBaseline(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  const historyId = `${userReserveId}:${event.transaction.hash}:${event.logIndex}`;
  context.ATokenBalanceHistoryItem.set({
    id: historyId,
    userReserve_id: userReserveId,
    timestamp: Number(event.block.timestamp),
    scaledATokenBalance: newScaledBalance,
    currentATokenBalance: newCurrentBalance,
    index: event.params.index,
  });

  if (reserve) {
    const liquidityAsCollateral = userReserve?.usageAsCollateralEnabledOnUser
      ? reserve.totalLiquidityAsCollateral - userBalanceChange
      : reserve.totalLiquidityAsCollateral;

    context.Reserve.set({
      ...reserve,
      totalATokenSupply: reserve.totalATokenSupply - userBalanceChange,
      availableLiquidity: reserve.availableLiquidity - userBalanceChange,
      totalLiquidity: reserve.totalLiquidity - userBalanceChange,
      totalSupplies: reserve.totalSupplies - userBalanceChange,
      totalLiquidityAsCollateral: liquidityAsCollateral,
    });

    // Update USD aggregates
    await updateReserveUsdValues(
      context,
      reserveId,
      underlyingAsset,
      Number(event.block.timestamp)
    );

    await recordReserveParamsHistory(
      context,
      reserveId,
      Number(event.block.timestamp),
      event.transaction.hash,
      Number(event.logIndex)
    );
  }

  // The token log alone cannot distinguish a withdrawal from a repayment
  // with aTokens or a liquidation. The Pool emits the action after the debit.
  context.PendingATokenDebit.set({
    id: pendingATokenDebitId(event.transaction.hash, burnFrom, reserveId),
    actualUser: userAddress,
    logIndex: Number(event.logIndex),
    eligibleAmount:
      userReserve && fees > 0n
        ? tokenBalance(subtractBalance(scaledDebit, fees), event.params.index, rounding)
        : undefined,
  });
  if (pendingWithdrawal) {
    context.PendingGatewayWithdrawal.deleteUnsafe(pendingId);
  }
}

indexer.onEvent({ contract: 'AToken', event: 'BalanceTransfer' }, async ({ event, context }) => {
  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  const tokenAddress = normalizeAddress(event.srcAddress);
  const subToken = await context.SubToken.get(tokenAddress);
  if (!subToken) return;

  const reserveId = `${subToken.underlyingAssetAddress}-${subToken.pool_id}`;
  const fromAddress = normalizeAddress(event.params.from);
  const toAddress = normalizeAddress(event.params.to);
  // The token can emit BalanceTransfer without moving any scaled balance.
  if (fromAddress === toAddress || event.params.value === 0n) return;

  const timestamp = Number(event.block.timestamp);
  const blockNumber = BigInt(event.block.number);

  // Check if this is a gateway transfer
  const isGatewayTransfer = KNOWN_GATEWAYS.includes(toAddress);
  if (isGatewayTransfer) {
    context.PendingGatewayWithdrawal.set({
      id: `${event.transaction.hash}:${subToken.underlyingAssetAddress}:${toAddress}`,
      txHash: event.transaction.hash,
      reserve: subToken.underlyingAssetAddress,
      gateway: toAddress,
      actualUser: fromAddress,
      scaledAmount: event.params.value,
    });
    return;
  }

  const fromUserReserveId = `${fromAddress}-${reserveId}`;
  const toUserReserveId = `${toAddress}-${reserveId}`;

  const isFromGateway = isGatewayAddress(fromAddress);
  const isToGateway = isGatewayAddress(toAddress);

  let fromUserReserve = await context.UserReserve.get(fromUserReserveId);
  if (!fromUserReserve && fromAddress !== ZERO_ADDRESS && !isFromGateway) {
    fromUserReserve = {
      id: fromUserReserveId,
      pool_id: subToken.pool_id,
      user_id: fromAddress,
      reserve_id: reserveId,
      scaledATokenBalance: 0n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 0n,
      scaledDebt: 0n,
      currentDebt: 0n,
      liquidityRate: 0n,
      variableBorrowIndex: 0n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: timestamp,
    };
  }

  let toUserReserve = await context.UserReserve.get(toUserReserveId);
  // Skip creating user/reserve for gateway addresses - they are intermediaries
  if (!toUserReserve && toAddress !== ZERO_ADDRESS && !isToGateway) {
    toUserReserve = {
      id: toUserReserveId,
      pool_id: subToken.pool_id,
      user_id: toAddress,
      reserve_id: reserveId,
      scaledATokenBalance: 0n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 0n,
      scaledDebt: 0n,
      currentDebt: 0n,
      liquidityRate: 0n,
      variableBorrowIndex: 0n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: timestamp,
    };
  }

  // A fee mint can create the position before the user's first real transfer.
  if (fromAddress !== ZERO_ADDRESS && !isFromGateway) {
    await getOrCreateUser(context, fromAddress);
    await addReserveToUserList(context, fromAddress, reserveId, timestamp);
    await settlePointsForUser(context, fromAddress, reserveId, timestamp, blockNumber, {
      ignoreCooldown: true,
    });
  }
  if (toAddress !== ZERO_ADDRESS && !isToGateway) {
    await getOrCreateUser(context, toAddress);
    await addReserveToUserList(context, toAddress, reserveId, timestamp);
    await settlePointsForUser(context, toAddress, reserveId, timestamp, blockNumber, {
      ignoreCooldown: true,
    });
  }

  const scaledAmount = event.params.value;
  const index = event.params.index;
  const rounding = usesDirectionalRounding(subToken.pool_id, event.block.number)
    ? 'floor'
    : 'half-up';
  const currentAmount = tokenBalance(scaledAmount, index, rounding);

  // BalanceTransfer already reports shares. Round each holder's final balance
  // once so sending the last share also clears the current balance and history.
  function recordTransfer(
    position: UserReserve,
    scaledATokenBalance: bigint,
    scaledTreasuryFees: bigint
  ) {
    const currentATokenBalance = tokenBalance(scaledATokenBalance, index, rounding);
    context.UserReserve.set({
      ...position,
      scaledATokenBalance,
      scaledTreasuryFees,
      currentATokenBalance,
      lastUpdateTimestamp: timestamp,
    });
    context.ATokenBalanceHistoryItem.set({
      id: `${position.id}:${event.transaction.hash}:${event.logIndex}`,
      userReserve_id: position.id,
      timestamp,
      scaledATokenBalance,
      currentATokenBalance,
      index,
    });
  }

  if (toUserReserve) {
    recordTransfer(
      toUserReserve,
      toUserReserve.scaledATokenBalance + scaledAmount,
      toUserReserve.scaledTreasuryFees
    );
  }
  if (fromUserReserve) {
    recordTransfer(
      fromUserReserve,
      subtractBalance(fromUserReserve.scaledATokenBalance, scaledAmount),
      subtractBalance(fromUserReserve.scaledTreasuryFees, scaledAmount)
    );
  }

  if (fromAddress !== ZERO_ADDRESS) {
    await syncUserReservePointsBaseline(context, fromAddress, reserveId, timestamp, blockNumber);
  }

  if (toAddress !== ZERO_ADDRESS) {
    await syncUserReservePointsBaseline(context, toAddress, reserveId, timestamp, blockNumber);
    await updateDailySupplyHighwater(context, toAddress, reserveId, currentAmount, timestamp);
    await awardDailySupplyPoints(context, toAddress, timestamp, blockNumber);
  }

  const reserve = await context.Reserve.get(reserveId);
  if (reserve && fromUserReserve && toUserReserve) {
    // Use currentAmount for collateral totals to match actual liquidity
    if (
      fromUserReserve.usageAsCollateralEnabledOnUser &&
      !toUserReserve.usageAsCollateralEnabledOnUser
    ) {
      context.Reserve.set({
        ...reserve,
        totalLiquidityAsCollateral:
          reserve.totalLiquidityAsCollateral > currentAmount
            ? reserve.totalLiquidityAsCollateral - currentAmount
            : 0n,
      });
    } else if (
      !fromUserReserve.usageAsCollateralEnabledOnUser &&
      toUserReserve.usageAsCollateralEnabledOnUser
    ) {
      context.Reserve.set({
        ...reserve,
        totalLiquidityAsCollateral: reserve.totalLiquidityAsCollateral + currentAmount,
      });
    } else {
      return;
    }

    await updateReserveUsdValues(context, reserveId, subToken.underlyingAssetAddress, timestamp);

    await recordReserveParamsHistory(
      context,
      reserveId,
      timestamp,
      event.transaction.hash,
      Number(event.logIndex)
    );
  }
});

indexer.onEvent({ contract: 'AToken', event: 'Initialized' }, async ({ event, context }) => {
  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );
  const tokenId = normalizeAddress(event.srcAddress);

  // Written before the SubToken guard below: AToken.Initialized fires earlier
  // than ReserveInitialized in the same transaction, so the SubToken row may not
  // exist yet and this wiring must not be lost with it.
  context.ATokenTreasury.set({
    id: tokenId,
    treasury: normalizeAddress(event.params.treasury),
    poolContract: normalizeAddress(event.params.pool),
    updatedAt: Number(event.block.timestamp),
  });

  const subToken = await context.SubToken.get(tokenId);

  if (subToken) {
    context.SubToken.set({
      ...subToken,
      underlyingAssetAddress: normalizeAddress(event.params.underlyingAsset),
      underlyingAssetDecimals: Number(event.params.aTokenDecimals),
    });
  }

  // Update Reserve with symbol, name, and decimals
  // Use mapped pool ID to match how Reserve was created in ReserveInitialized
  const poolId = normalizeAddress(event.params.pool);
  const mapping = await context.ContractToPoolMapping.get(poolId);
  const actualPoolId = mapping?.pool_id || poolId;
  const underlyingAsset = normalizeAddress(event.params.underlyingAsset);
  const reserveId = `${underlyingAsset}-${actualPoolId}`;
  let reserve = await context.Reserve.get(reserveId);
  if (!reserve) {
    reserve = createDefaultReserve(reserveId, actualPoolId, underlyingAsset);
    context.Reserve.set(reserve);
  }

  if (mapping) {
    context.MapAssetPool.set({
      id: tokenId,
      pool: mapping.pool_id,
      underlyingAsset,
    });
  }

  if (reserve) {
    const tokenInfo = getTokenMetadata(underlyingAsset);

    // KNOWN_TOKENS is authoritative and is taken whole -- symbol, name AND decimals. A
    // curated entry is a deliberate statement about the asset (canonical display casing
    // the aToken metadata uppercases away: `loAZND`, `XAUt0`, `shMON`), so on-chain
    // discovery must not silently overwrite it. Correcting a listed reserve means editing
    // the table, not letting an event win.
    //
    // Only an asset MISSING from the table is derived from the event. That is the case
    // that matters: PoolConfigurator.ReserveInitialized carries no metadata at all, so
    // config.ts can only seed 'ERC20'/'Token ERC20'/18 placeholders for it, and leaving
    // an unlisted 6-decimal asset at 18 is how XAUt0 was mispriced in TVL and LP value.
    // `aTokenName` is just `${prefix} ${symbol}`, so name and symbol coincide there.
    const derived = deriveReserveSymbolFromAToken(
      event.params.aTokenName,
      event.params.aTokenSymbol
    );
    const { symbol, name, decimals } = tokenInfo ?? {
      symbol: derived,
      name: derived,
      decimals: Number(event.params.aTokenDecimals),
    };

    context.Reserve.set({
      ...reserve,
      symbol,
      name,
      decimals,
    });

    // Correct the TokenInfo row config.ts seeded from ReserveInitialized, which had no
    // decimals available. TokenInfo.decimals is read by LP valuation (lpEntityHelpers,
    // lp.ts), so a stale 18 here silently misprices the asset everywhere.
    context.TokenInfo.set({
      id: underlyingAsset,
      address: underlyingAsset,
      decimals,
      symbol,
      name,
      lastUpdate: Number(event.block.timestamp),
    });
  }
});

indexer.onEvent({ contract: 'AToken', event: 'PriceObserved' }, async ({ event, context }) => {
  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );
  await recordPriceObserved(
    context,
    event.params.asset,
    event.params.price,
    event.params.baseUnit,
    event.params.oracle,
    event.params.ok,
    Number(event.block.timestamp),
    Number(event.block.number),
    Number(event.logIndex)
  );
});

indexer.onEvent(
  { contract: 'VariableDebtToken', event: 'PriceObserved' },
  async ({ event, context }) => {
    await recordProtocolTransaction(
      context,
      event.transaction.hash,
      Number(event.block.timestamp),
      BigInt(event.block.number)
    );
    await recordPriceObserved(
      context,
      event.params.asset,
      event.params.price,
      event.params.baseUnit,
      event.params.oracle,
      event.params.ok,
      Number(event.block.timestamp),
      Number(event.block.number),
      Number(event.logIndex)
    );
  }
);

// ============================================
// VariableDebtToken Handlers
// ============================================

indexer.onEvent({ contract: 'VariableDebtToken', event: 'Mint' }, async ({ event, context }) => {
  // The debt token also emits Mint for a repayment smaller than accrued interest.
  const userBalanceChange = event.params.value - event.params.balanceIncrease;
  if (userBalanceChange < 0n) {
    return handleRepayment(context, event, -userBalanceChange);
  }

  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  const tokenAddress = normalizeAddress(event.srcAddress);
  const subToken = await context.SubToken.get(tokenAddress);
  if (!subToken) return;

  const underlyingAsset = subToken.underlyingAssetAddress;
  const poolId = subToken.pool_id;
  const reserveId = `${underlyingAsset}-${poolId}`;
  const userAddress = normalizeAddress(event.params.onBehalfOf);
  const userReserveId = `${userAddress}-${reserveId}`;

  await getOrCreateUser(context, userAddress);

  const reserve = await context.Reserve.get(reserveId);
  let userReserve = await context.UserReserve.get(userReserveId);
  if (!userReserve) {
    userReserve = {
      id: userReserveId,
      pool_id: poolId,
      user_id: userAddress,
      reserve_id: reserveId,
      scaledATokenBalance: 0n,
      scaledTreasuryFees: 0n,
      currentATokenBalance: 0n,
      scaledDebt: 0n,
      currentDebt: 0n,
      liquidityRate: 0n,
      variableBorrowIndex: 0n,
      usageAsCollateralEnabledOnUser: false,
      lastUpdateTimestamp: Number(event.block.timestamp),
    };
  }

  await addReserveToUserList(context, userAddress, reserveId, Number(event.block.timestamp));
  await settlePointsForUser(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number),
    { ignoreCooldown: true }
  );

  const rounding = usesDirectionalRounding(poolId, event.block.number) ? 'ceil' : 'half-up';
  const index = event.params.index;
  const newScaledDebt = applyTokenChange(
    userReserve.scaledDebt,
    userBalanceChange,
    index,
    rounding
  );
  const calculatedAmount = newScaledDebt - userReserve.scaledDebt;
  const newCurrentDebt = tokenBalance(newScaledDebt, index, rounding);

  context.UserReserve.set({
    ...userReserve,
    scaledDebt: newScaledDebt,
    currentDebt: newCurrentDebt,
    liquidityRate: reserve?.liquidityRate || 0n,
    variableBorrowIndex: reserve?.variableBorrowIndex || event.params.index,
    lastUpdateTimestamp: Number(event.block.timestamp),
  });

  if (reserve) {
    const newReserveScaledDebt = reserve.totalScaledDebt + calculatedAmount;
    const newReserveCurrentDebt = tokenBalance(newReserveScaledDebt, index, rounding);
    const newLifetimeScaledDebt = reserve.lifetimeScaledDebt + calculatedAmount;
    const newLifetimeCurrentDebt = tokenBalance(newLifetimeScaledDebt, index, rounding);

    context.Reserve.set({
      ...reserve,
      totalScaledDebt: newReserveScaledDebt,
      totalCurrentDebt: newReserveCurrentDebt,
      lifetimeScaledDebt: newLifetimeScaledDebt,
      lifetimeCurrentDebt: newLifetimeCurrentDebt,
      lifetimeBorrows: reserve.lifetimeBorrows + userBalanceChange,
      availableLiquidity: reserve.availableLiquidity - userBalanceChange,
    });

    // Update USD aggregates
    await updateReserveUsdValues(
      context,
      reserveId,
      underlyingAsset,
      Number(event.block.timestamp)
    );

    await recordReserveParamsHistory(
      context,
      reserveId,
      Number(event.block.timestamp),
      event.transaction.hash,
      Number(event.logIndex)
    );
  }

  const user = await context.User.get(userAddress);
  if (user && userReserve.scaledDebt === 0n && newScaledDebt > 0n) {
    context.User.set({
      ...user,
      borrowedReservesCount: user.borrowedReservesCount + 1,
    });
  }

  const historyId = `${userReserveId}:${event.transaction.hash}:${event.logIndex}`;
  context.VTokenBalanceHistoryItem.set({
    id: historyId,
    userReserve_id: userReserveId,
    scaledDebt: newScaledDebt,
    currentDebt: newCurrentDebt,
    timestamp: Number(event.block.timestamp),
    index: event.params.index,
  });

  await syncUserReservePointsBaseline(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );
  await updateDailyBorrowHighwater(
    context,
    userAddress,
    reserveId,
    userBalanceChange,
    Number(event.block.timestamp)
  );
  await awardDailyBorrowPoints(
    context,
    userAddress,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );
});

indexer.onEvent({ contract: 'VariableDebtToken', event: 'Burn' }, ({ event, context }) =>
  handleRepayment(context, event, event.params.value + event.params.balanceIncrease)
);

async function handleRepayment(
  context: handlerContext,
  event: EvmEvent<'VariableDebtToken', 'Burn' | 'Mint'>,
  userBalanceChange: bigint
) {
  await recordProtocolTransaction(
    context,
    event.transaction.hash,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  const tokenAddress = normalizeAddress(event.srcAddress);
  const subToken = await context.SubToken.get(tokenAddress);
  if (!subToken) return;

  const underlyingAsset = subToken.underlyingAssetAddress;
  const poolId = subToken.pool_id;
  const reserveId = `${underlyingAsset}-${poolId}`;
  const userAddress = normalizeAddress(
    'from' in event.params ? event.params.from : event.params.onBehalfOf
  );
  const userReserveId = `${userAddress}-${reserveId}`;

  const reserve = await context.Reserve.get(reserveId);
  const userReserve = await context.UserReserve.get(userReserveId);
  if (!userReserve) return;

  await settlePointsForUser(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number),
    { ignoreCooldown: true }
  );

  const rounding = usesDirectionalRounding(poolId, event.block.number) ? 'ceil' : 'half-up';
  const index = event.params.index;
  const newScaledDebt = applyTokenChange(
    userReserve.scaledDebt,
    -userBalanceChange,
    index,
    rounding
  );
  const newCurrentDebt = tokenBalance(newScaledDebt, index, rounding);

  context.UserReserve.set({
    ...userReserve,
    scaledDebt: newScaledDebt,
    currentDebt: newCurrentDebt,
    liquidityRate: reserve?.liquidityRate || userReserve.liquidityRate,
    variableBorrowIndex: reserve?.variableBorrowIndex || event.params.index,
    lastUpdateTimestamp: Number(event.block.timestamp),
  });

  if (reserve) {
    // Rounding on one borrower's final repayment must leave other debts intact.
    const scaledRepaid = userReserve.scaledDebt - newScaledDebt;
    const newReserveScaledDebt = subtractBalance(reserve.totalScaledDebt, scaledRepaid);
    const newReserveCurrentDebt = tokenBalance(newReserveScaledDebt, index, rounding);

    context.Reserve.set({
      ...reserve,
      totalScaledDebt: newReserveScaledDebt,
      totalCurrentDebt: newReserveCurrentDebt,
      lifetimeRepayments: reserve.lifetimeRepayments + userBalanceChange,
      availableLiquidity: reserve.availableLiquidity + userBalanceChange,
    });

    // Update USD aggregates
    await updateReserveUsdValues(
      context,
      reserveId,
      underlyingAsset,
      Number(event.block.timestamp)
    );

    await recordReserveParamsHistory(
      context,
      reserveId,
      Number(event.block.timestamp),
      event.transaction.hash,
      Number(event.logIndex)
    );
  }

  const historyId = `${userReserveId}:${event.transaction.hash}:${event.logIndex}`;
  context.VTokenBalanceHistoryItem.set({
    id: historyId,
    userReserve_id: userReserveId,
    scaledDebt: newScaledDebt,
    currentDebt: newCurrentDebt,
    timestamp: Number(event.block.timestamp),
    index: event.params.index,
  });

  await syncUserReservePointsBaseline(
    context,
    userAddress,
    reserveId,
    Number(event.block.timestamp),
    BigInt(event.block.number)
  );

  if (userReserve.scaledDebt > 0n && newScaledDebt === 0n) {
    const user = await context.User.get(userAddress);
    if (user && user.borrowedReservesCount > 0) {
      context.User.set({
        ...user,
        borrowedReservesCount: user.borrowedReservesCount - 1,
      });
    }
  }
}

indexer.onEvent(
  { contract: 'VariableDebtToken', event: 'BorrowAllowanceDelegated' },
  async ({ event, context }) => {
    const fromUser = normalizeAddress(event.params.fromUser);
    const toUser = normalizeAddress(event.params.toUser);
    const asset = normalizeAddress(event.params.asset);
    const id = `${fromUser}-${toUser}-${asset}`;

    await getOrCreateUser(context, fromUser);

    context.BorrowAllowance.set({
      id,
      fromUser,
      toUser,
      asset,
      amount: event.params.amount,
      lastUpdate: Number(event.block.timestamp),
    });

    const subToken = await context.SubToken.get(normalizeAddress(event.srcAddress));
    if (!subToken) return;
    const reserveId = `${subToken.underlyingAssetAddress}-${subToken.pool_id}`;
    const userReserveId = await getOrCreateUserReserveForAllowance(
      context,
      fromUser,
      reserveId,
      subToken.pool_id,
      Number(event.block.timestamp)
    );
    const delegatedId = `${fromUser}${toUser}${asset}`;
    context.DelegatedAllowance.set({
      id: delegatedId,
      fromUser_id: fromUser,
      toUser_id: toUser,
      amountAllowed: event.params.amount,
      userReserve_id: userReserveId,
    });
  }
);

indexer.onEvent(
  { contract: 'VariableDebtToken', event: 'Initialized' },
  async ({ event, context }) => {
    await recordProtocolTransaction(
      context,
      event.transaction.hash,
      Number(event.block.timestamp),
      BigInt(event.block.number)
    );
    const tokenId = normalizeAddress(event.srcAddress);
    const subToken = await context.SubToken.get(tokenId);
    if (subToken) {
      context.SubToken.set({
        ...subToken,
        underlyingAssetAddress: normalizeAddress(event.params.underlyingAsset),
        underlyingAssetDecimals: Number(event.params.debtTokenDecimals),
      });
    }

    const mapping = await context.ContractToPoolMapping.get(normalizeAddress(event.params.pool));
    if (mapping) {
      context.MapAssetPool.set({
        id: tokenId,
        pool: mapping.pool_id,
        underlyingAsset: normalizeAddress(event.params.underlyingAsset),
      });
    }
  }
);

async function recordReserveParamsHistory(
  context: handlerContext,
  reserveId: string,
  timestamp: number,
  txHash: string,
  logIndex: number
): Promise<void> {
  const reserve = await context.Reserve.get(reserveId);
  // Defensive only: all eight call sites are already inside an `if (reserve)` block, so this
  // never fires today. Kept so the helper stays safe if it is ever called from an unguarded
  // path, and excluded from coverage because no test can reach it without dead-code callers.
  /* c8 ignore next */
  if (!reserve) return;

  const id = getHistoryEntityId(txHash, logIndex);
  context.ReserveParamsHistoryItem.set({
    id,
    reserve_id: reserveId,
    variableBorrowRate: reserve.variableBorrowRate,
    variableBorrowIndex: reserve.variableBorrowIndex,
    utilizationRate: reserve.utilizationRate,
    liquidityIndex: reserve.liquidityIndex,
    liquidityRate: reserve.liquidityRate,
    totalLiquidity: reserve.totalLiquidity,
    totalATokenSupply: reserve.totalATokenSupply,
    totalLiquidityAsCollateral: reserve.totalLiquidityAsCollateral,
    availableLiquidity: reserve.availableLiquidity,
    priceInEth: reserve.priceInUsdE8,
    priceInUsd: reserve.priceInUsd,
    timestamp,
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

async function updateDailySupplyHighwater(
  context: handlerContext,
  userId: string,
  reserveId: string,
  amount: bigint,
  timestamp: number
): Promise<void> {
  const reserve = await context.Reserve.get(reserveId);
  if (!reserve) return;

  const amountTokens = toDecimal(amount, reserve.decimals);
  const priceUsd = await getAssetPriceUSD(context, reserve.underlyingAsset, timestamp);
  const amountUsd = amountTokens * priceUsd;
  const day = Math.floor(timestamp / 86400);
  const activity = await getOrCreateUserDailyActivity(context, userId, day, timestamp);

  context.UserDailyActivity.set({
    ...activity,
    dailySupplyUsdHighwater: activity.dailySupplyUsdHighwater + amountUsd,
    updatedAt: timestamp,
  });
}

async function updateDailyBorrowHighwater(
  context: handlerContext,
  userId: string,
  reserveId: string,
  amount: bigint,
  timestamp: number
): Promise<void> {
  const reserve = await context.Reserve.get(reserveId);
  if (!reserve) return;

  const amountTokens = toDecimal(amount, reserve.decimals);
  const priceUsd = await getAssetPriceUSD(context, reserve.underlyingAsset, timestamp);
  const amountUsd = amountTokens * priceUsd;
  const day = Math.floor(timestamp / 86400);
  const activity = await getOrCreateUserDailyActivity(context, userId, day, timestamp);

  context.UserDailyActivity.set({
    ...activity,
    dailyBorrowUsdHighwater: activity.dailyBorrowUsdHighwater + amountUsd,
    updatedAt: timestamp,
  });
}

async function recordPriceObserved(
  context: handlerContext,
  asset: string,
  price: bigint,
  baseUnit: bigint,
  oracle: string,
  ok: boolean,
  timestamp: number,
  blockNumber: number,
  logIndex: number
): Promise<void> {
  const assetAddress = normalizeAddress(asset);
  const oracleAddress = normalizeAddress(oracle);
  const scale = 100000000n;
  const normalized = baseUnit === scale ? price : (price * scale) / baseUnit;
  const priceUsd = Number(normalized) / 1e8;

  const existing = await context.PriceOracleAsset.get(assetAddress);
  const updatedOracle = existing
    ? (await updatePriceOracleIndex(context, existing, timestamp)).updated
    : null;
  const base = updatedOracle ?? existing;

  context.PriceOracleAsset.set({
    id: assetAddress,
    oracle_id: oracleAddress,
    priceSource: oracleAddress,
    dependentAssets: base?.dependentAssets || [],
    priceType: base?.priceType || '',
    platform: base?.platform || '',
    priceInEth: normalized,
    isFallbackRequired: !ok,
    lastUpdateTimestamp: timestamp,
    priceCacheExpiry: base?.priceCacheExpiry || 0,
    fromChainlinkSourcesRegistry: base?.fromChainlinkSourcesRegistry || false,
    lastPriceUsd: priceUsd,
    cumulativeUsdPriceHours: base?.cumulativeUsdPriceHours || 0,
    resetTimestamp: base?.resetTimestamp || 0,
    resetCumulativeUsdPriceHours: base?.resetCumulativeUsdPriceHours || 0,
  });

  const historyId = `${assetAddress}-${blockNumber}-${logIndex}`;
  context.PriceHistoryItem.set({
    id: historyId,
    asset: assetAddress,
    price: normalized,
    timestamp,
  });
}
