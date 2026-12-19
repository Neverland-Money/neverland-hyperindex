import './test-env-preload';
import { test } from 'node:test';
import assert from 'node:assert/strict';

test('production registration leaves both test lookup maps empty', async () => {
  const prior = process.env.NEVERLAND_TEST_ENV;
  try {
    delete process.env.NEVERLAND_TEST_ENV;
    const { indexer, lookupHandler, lookupContractRegister } = await import('../handlers/registry');
    indexer.onEvent({ contract: 'DustToken', event: 'Transfer' }, async () => {});
    indexer.contractRegister(
      { contract: 'PoolConfigurator', event: 'ReserveInitialized' },
      async () => {}
    );
    assert.equal(lookupHandler('DustToken', 'Transfer'), undefined);
    assert.equal(lookupContractRegister('PoolConfigurator', 'ReserveInitialized'), undefined);
  } finally {
    process.env.NEVERLAND_TEST_ENV = prior ?? '1';
  }
});
