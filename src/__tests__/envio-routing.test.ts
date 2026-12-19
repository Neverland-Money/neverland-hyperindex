import './test-env-preload';
import './registered-handlers';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTestIndexer } from 'envio';
import { BALANCER_AUTORANGE_V3_POOL, POOL_CONFIGURATOR_ID, POOL_ID } from '../helpers/constants';

const provider = '0x2222222222222222222222222222222222222222';
const pool = '0x3333333333333333333333333333333333333333';

// The native simulator does not keep Node's event loop alive. A referenced deadline
// lets node:test await the result and fails a stalled simulation within 30 seconds.
function runSimulation<T>(simulation: Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const deadline = setTimeout(() => reject(new Error('Envio simulation timed out')), 30_000);
    simulation.then(resolve, reject).finally(() => clearTimeout(deadline));
  });
}

test('Envio routes earlier logs in the same block as a factory registration', async () => {
  const indexer = createTestIndexer();
  const block = { number: 32587108, timestamp: 1730000000 };
  const result = await runSimulation(
    indexer.process({
      chains: {
        143: {
          simulate: [
            {
              contract: 'PoolAddressesProviderRegistry',
              event: 'AddressesProviderRegistered',
              params: { addressesProvider: provider, id: 1n },
              block,
              logIndex: 1,
            },
            {
              contract: 'PoolAddressesProvider',
              event: 'ProxyCreated',
              srcAddress: provider,
              params: { id: POOL_ID, proxyAddress: pool },
              block,
              logIndex: 0,
            },
          ],
        },
      },
    })
  );
  assert.equal(result.changes[0]?.eventsProcessed, 2);
  assert.ok(indexer.chains[143].Pool.addresses.includes(pool));
  assert.equal((await indexer.ContractToPoolMapping.getOrThrow(pool)).pool_id, provider);
});

test('reserve discovery routes both earlier token initializations in the same transaction', async () => {
  const indexer = createTestIndexer();
  const configurator = '0x4444444444444444444444444444444444444444';
  const asset = '0x5555555555555555555555555555555555555555';
  const aToken = '0x6666666666666666666666666666666666666666';
  const variableDebtToken = '0x7777777777777777777777777777777777777777';
  const treasury = '0x8888888888888888888888888888888888888888';
  const block = { number: 32587108, timestamp: 1730000000 };
  const initialization = {
    block: { number: block.number + 1, timestamp: block.timestamp + 1 },
    transaction: { hash: `0x${'ab'.repeat(32)}` },
  } as const;
  const result = await runSimulation(
    indexer.process({
      chains: {
        143: {
          simulate: [
            {
              contract: 'PoolAddressesProviderRegistry',
              event: 'AddressesProviderRegistered',
              params: { addressesProvider: provider, id: 1n },
              block,
              logIndex: 0,
            },
            {
              contract: 'PoolAddressesProvider',
              event: 'ProxyCreated',
              srcAddress: provider,
              params: { id: POOL_ID, proxyAddress: pool },
              block,
              logIndex: 1,
            },
            {
              contract: 'PoolAddressesProvider',
              event: 'ProxyCreated',
              srcAddress: provider,
              params: { id: POOL_CONFIGURATOR_ID, proxyAddress: configurator },
              block,
              logIndex: 2,
            },
            {
              contract: 'AToken',
              event: 'Initialized',
              srcAddress: aToken,
              params: {
                underlyingAsset: asset,
                pool,
                treasury,
                aTokenDecimals: 6n,
                aTokenName: 'Neverland Interest Bearing TST',
                aTokenSymbol: 'nTST',
              },
              ...initialization,
              logIndex: 0,
            },
            {
              contract: 'VariableDebtToken',
              event: 'Initialized',
              srcAddress: variableDebtToken,
              params: { underlyingAsset: asset, pool, debtTokenDecimals: 6n },
              ...initialization,
              logIndex: 1,
            },
            {
              contract: 'PoolConfigurator',
              event: 'ReserveInitialized',
              srcAddress: configurator,
              params: { asset, aToken, variableDebtToken },
              ...initialization,
              logIndex: 2,
            },
          ],
        },
      },
    })
  );
  assert.equal(
    result.changes.reduce((total, batch) => total + batch.eventsProcessed, 0),
    6
  );
  assert.ok(indexer.chains[143].AToken.addresses.includes(aToken));
  assert.ok(indexer.chains[143].VariableDebtToken.addresses.includes(variableDebtToken));
  assert.equal((await indexer.Reserve.getOrThrow(`${asset}-${provider}`)).decimals, 6);
  assert.equal((await indexer.TokenInfo.getOrThrow(asset)).decimals, 6);
  assert.equal((await indexer.ATokenTreasury.getOrThrow(aToken)).treasury, treasury);
  assert.equal((await indexer.MapAssetPool.getOrThrow(variableDebtToken)).pool, provider);
});

test('Envio applies the Balancer pool filter before the handler runs', async () => {
  const simulate = (address: `0x${string}`) =>
    runSimulation(
      createTestIndexer().process({
        chains: {
          143: {
            simulate: [
              {
                contract: 'BalancerVault',
                event: 'LiquidityAdded',
                params: { pool: address },
                block: { number: 75698570, timestamp: 1750000000 },
              },
            ],
          },
        },
      })
    );
  await assert.rejects(simulate(provider), /never reached a handler/);
  const result = await simulate(BALANCER_AUTORANGE_V3_POOL);
  assert.equal(result.changes[0]?.eventsProcessed, 1);
});
