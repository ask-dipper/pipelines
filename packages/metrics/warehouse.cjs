// The warehouse Cube queries (ADR 0031). Local and CI compile against
// in-memory DuckDB, the local development dialect, with no credentials.
// Development and production serve from the client's client.yaml warehouse,
// with the same settings dlt and dbt read from the environment file.
const { readFileSync } = require('node:fs');
const { isAbsolute } = require('node:path');

const ENVIRONMENTS = ['local', 'ci', 'development', 'production'];

/**
 * @typedef {'motherduck' | 'snowflake'} Warehouse
 * @typedef {object} DriverSettings Cube's driverFactory result: Cube builds
 *   the `type` driver with the other properties, and connects on first query.
 * @property {'duckdb' | 'snowflake'} type
 * @property {string} [databasePath] DuckDB database
 * @property {string} [account] Snowflake settings, through `warehouse`
 * @property {string} [username]
 * @property {string} [authenticator]
 * @property {string} [privateKeyPath]
 * @property {string} [role]
 * @property {string} [database]
 * @property {string} [warehouse]
 * @typedef {object} Serving
 * @property {DriverSettings} driver
 * @property {Record<string, string>} processEnv Variables the driver reads from the process.
 */

/** @param {Record<string, string | undefined>} env @param {string} name @returns {string} */
function required(env, name) {
  const value = env[name]?.trim();
  if (!value) throw new Error(`${name} must be set`);
  return value;
}

/** The token in the file MOTHERDUCK_TOKEN_PATH names; errors never show it. */
function motherDuckToken(/** @type {Record<string, string | undefined>} */ env) {
  const path = env.MOTHERDUCK_TOKEN_PATH?.trim();
  if (!path || !isAbsolute(path)) throw new Error('MOTHERDUCK_TOKEN_PATH must be an absolute path');
  let token;
  try {
    token = readFileSync(path, 'utf8').trim();
  } catch {
    throw new Error(`MOTHERDUCK_TOKEN_PATH: ${path} must be readable`);
  }
  if (!token) throw new Error(`MOTHERDUCK_TOKEN_PATH: ${path} is empty`);
  return token;
}

/**
 * Choose Cube's database from the environment and the client's warehouse.
 * Reads every setting now, so a missing one stops startup.
 * @param {Record<string, string | undefined>} env
 * @param {Warehouse} warehouse
 * @returns {Serving}
 */
function servingWarehouse(env, warehouse) {
  const environment = env.ANALYTICS_ENVIRONMENT;
  if (environment === undefined || !ENVIRONMENTS.includes(environment)) {
    throw new Error('ANALYTICS_ENVIRONMENT must be local, ci, development, or production');
  }
  if (environment === 'local' || environment === 'ci') {
    return { driver: { type: 'duckdb', databasePath: ':memory:' }, processEnv: {} };
  }
  if (warehouse === 'motherduck') {
    const databasePath = `md:${required(env, 'MOTHERDUCK_DATABASE')}`;
    // The DuckDB MotherDuck extension reads its token from this variable, so
    // the token stays out of the connection string.
    return { driver: { type: 'duckdb', databasePath }, processEnv: { motherduck_token: motherDuckToken(env) } };
  }
  return {
    driver: {
      type: 'snowflake',
      account: required(env, 'SNOWFLAKE_ACCOUNT'),
      username: required(env, 'SNOWFLAKE_USER'),
      authenticator: 'SNOWFLAKE_JWT',
      privateKeyPath: required(env, 'SNOWFLAKE_PRIVATE_KEY_PATH'),
      role: required(env, 'SNOWFLAKE_ROLE'),
      database: required(env, 'SNOWFLAKE_DATABASE'),
      warehouse: required(env, 'SNOWFLAKE_WAREHOUSE'),
    },
    processEnv: {},
  };
}

module.exports = { servingWarehouse };
