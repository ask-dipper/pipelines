// The client settings Cube reads from client.yaml, the file every service
// reads: the reporting time zone, which replaces any time zone a query sends,
// and the serving warehouse.
const { readFileSync } = require('node:fs');
const { isAbsolute } = require('node:path');
const { parse } = require('yaml');

const CONFIG_VARIABLE = 'ANALYTICS_CLIENT_CONFIG';
const DEFAULT_PATH = '/etc/analytics/client.yaml';

const WAREHOUSES = ['motherduck', 'snowflake'];

/**
 * @typedef {object} ClientConfig
 * @property {string} reportingTimeZone An IANA time zone.
 * @property {import('./warehouse.cjs').Warehouse} warehouse
 */

/**
 * Read what Cube needs from the client configuration file; the client-config
 * package validates the whole file.
 * @param {Record<string, string | undefined>} env
 * @returns {ClientConfig}
 */
function readClientConfig(env) {
  const path = env[CONFIG_VARIABLE]?.trim() || DEFAULT_PATH;
  if (!isAbsolute(path)) throw new Error(`${CONFIG_VARIABLE} must be an absolute path`);
  let text;
  try {
    text = readFileSync(path, 'utf8');
  } catch {
    throw new Error(`${path}: client configuration is unreadable; mount client.yaml there or set ${CONFIG_VARIABLE}`);
  }
  /** @type {unknown} */
  let document;
  try {
    document = parse(text);
  } catch {
    throw new Error(`${path}: file is not valid YAML`);
  }
  if (document === null || typeof document !== 'object' || Array.isArray(document)) {
    throw new Error(`${path}: file must be a mapping`);
  }
  const config = /** @type {Record<string, unknown>} */ (document);
  if (config.version !== 1) throw new Error(`${path}: version must be 1`);
  const zone = config.reporting_time_zone;
  if (typeof zone !== 'string' || !zone.trim()) throw new Error(`${path}: reporting_time_zone must be nonempty text`);
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: zone });
  } catch {
    throw new Error(`${path}: reporting_time_zone must be an IANA time zone`);
  }
  const warehouse = config.warehouse;
  if (warehouse !== 'motherduck' && warehouse !== 'snowflake') {
    throw new Error(`${path}: warehouse must be one of ${WAREHOUSES.join(', ')}`);
  }
  return { reportingTimeZone: zone, warehouse };
}

/** @param {string} timeZone @returns {import('@cubejs-backend/api-gateway').QueryRewriteFn} */
const queryRewrite = timeZone => async query => ({ ...query, timezone: timeZone });

module.exports = { readClientConfig, queryRewrite };
