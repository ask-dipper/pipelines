const { test } = require('node:test');
const assert = require('node:assert/strict');
const { mkdtempSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { servingWarehouse } = require('../warehouse.cjs');

/** A token path in a new directory, holding `contents` unless null. @param {string | null} [contents] */
function tokenFile(contents = 'md-secret\n') {
  const path = join(mkdtempSync(join(tmpdir(), 'metrics-token-')), 'motherduck_token');
  if (contents !== null) writeFileSync(path, contents);
  return path;
}

const SNOWFLAKE = {
  SNOWFLAKE_ACCOUNT: 'acct',
  SNOWFLAKE_USER: 'cube',
  SNOWFLAKE_PRIVATE_KEY_PATH: '/run/secrets/snowflake_key',
  SNOWFLAKE_ROLE: 'reporter',
  SNOWFLAKE_DATABASE: 'ANALYTICS',
  SNOWFLAKE_WAREHOUSE: 'REPORTING',
};

for (const environment of ['local', 'ci']) {
  for (const warehouse of /** @type {const} */ (['motherduck', 'snowflake'])) {
    test(`${environment} serves from in-memory DuckDB for a ${warehouse} client`, () => {
      assert.deepEqual(servingWarehouse({ ANALYTICS_ENVIRONMENT: environment }, warehouse), {
        driver: { type: 'duckdb', databasePath: ':memory:' }, processEnv: {},
      });
    });
  }
}

for (const environment of ['development', 'production']) {
  test(`${environment} serves a MotherDuck client from its database`, () => {
    const serving = servingWarehouse({
      ANALYTICS_ENVIRONMENT: environment, MOTHERDUCK_DATABASE: 'brand_prod', MOTHERDUCK_TOKEN_PATH: tokenFile(),
    }, 'motherduck');
    // The DuckDB MotherDuck extension reads the token from this variable, so
    // it stays out of the connection string.
    assert.deepEqual(serving, {
      driver: { type: 'duckdb', databasePath: 'md:brand_prod' }, processEnv: { motherduck_token: 'md-secret' },
    });
  });

  test(`${environment} serves a Snowflake client with key-pair authentication`, () => {
    assert.deepEqual(servingWarehouse({ ANALYTICS_ENVIRONMENT: environment, ...SNOWFLAKE }, 'snowflake'), {
      driver: {
        type: 'snowflake', account: 'acct', username: 'cube', authenticator: 'SNOWFLAKE_JWT',
        privateKeyPath: '/run/secrets/snowflake_key', role: 'reporter', database: 'ANALYTICS', warehouse: 'REPORTING',
      },
      processEnv: {},
    });
  });
}

for (const name of Object.keys(SNOWFLAKE)) {
  test(`Snowflake serving requires ${name}`, () => {
    const env = { ANALYTICS_ENVIRONMENT: 'production', ...SNOWFLAKE, [name]: ' ' };
    assert.throws(() => servingWarehouse(env, 'snowflake'), new RegExp(`${name} must be set`));
  });
}

test('MotherDuck serving requires MOTHERDUCK_DATABASE', () => {
  const env = { ANALYTICS_ENVIRONMENT: 'production', MOTHERDUCK_TOKEN_PATH: tokenFile() };
  assert.throws(() => servingWarehouse(env, 'motherduck'), /MOTHERDUCK_DATABASE must be set/);
});

/** @type {Array<[string, string | undefined, RegExp]>} */
const badTokens = [
  ['a relative path', 'relative/token', /MOTHERDUCK_TOKEN_PATH must be an absolute path/],
  ['no path', undefined, /MOTHERDUCK_TOKEN_PATH must be an absolute path/],
  ['a missing file', tokenFile(null), /must be readable/],
  ['an empty file', tokenFile(' \n'), /is empty/],
];

for (const [name, path, message] of badTokens) {
  test(`MotherDuck serving fails with ${name}, without showing a token`, () => {
    const env = { ANALYTICS_ENVIRONMENT: 'development', MOTHERDUCK_DATABASE: 'brand_dev', MOTHERDUCK_TOKEN_PATH: path };
    assert.throws(() => servingWarehouse(env, 'motherduck'), message);
  });
}

for (const environment of [undefined, '', 'staging', 'toString']) {
  test(`environment ${environment} is refused`, () => {
    assert.throws(
      () => servingWarehouse({ ANALYTICS_ENVIRONMENT: environment }, 'motherduck'),
      /ANALYTICS_ENVIRONMENT must be local, ci, development, or production/,
    );
  });
}
