const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { mkdtempSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { readClientConfig, queryRewrite } = require('../client-config.cjs');

// A Snowflake client.
const CLIENT_CONFIG = join(__dirname, 'client.yaml');
const SNOWFLAKE = {
  SNOWFLAKE_ACCOUNT: 'acct', SNOWFLAKE_USER: 'cube', SNOWFLAKE_PRIVATE_KEY_PATH: '/run/secrets/snowflake_key',
  SNOWFLAKE_ROLE: 'reporter', SNOWFLAKE_DATABASE: 'ANALYTICS', SNOWFLAKE_WAREHOUSE: 'REPORTING',
};

/** @type {Array<[string, Record<string, string>, RegExp | null]>} */
const cases = [
  ['local', { ANALYTICS_ENVIRONMENT: 'local' }, null],
  ['ci', { ANALYTICS_ENVIRONMENT: 'ci' }, null],
  ['development', { ANALYTICS_ENVIRONMENT: 'development', ...SNOWFLAKE }, null],
  ['production', { ANALYTICS_ENVIRONMENT: 'production', ...SNOWFLAKE }, null],
  ['production without credentials', { ANALYTICS_ENVIRONMENT: 'production' }, /SNOWFLAKE_ACCOUNT must be set/],
  ['an unknown environment', { ANALYTICS_ENVIRONMENT: 'unexpected' }, /ANALYTICS_ENVIRONMENT must be/],
  ['no environment', {}, /ANALYTICS_ENVIRONMENT must be/],
  ['a backend set beside client.yaml', { ANALYTICS_ENVIRONMENT: 'local', CUBEJS_DB_TYPE: 'duckdb' }, /CUBEJS_DB_TYPE is chosen from client.yaml/],
];

/** @param {Record<string, string>} env */
function startCube(env) {
  const inherited = { ...process.env };
  for (const name of ['ANALYTICS_ENVIRONMENT', 'CUBEJS_DB_TYPE', ...Object.keys(SNOWFLAKE)]) delete inherited[name];
  return spawnSync(process.execPath, ['-e', "require('./cube.js')"], {
    env: { ...inherited, ANALYTICS_CLIENT_CONFIG: CLIENT_CONFIG, ...env },
  });
}

for (const [name, env, error] of cases) {
  test(`startup with ${name}`, () => {
    const result = startCube(env);
    const stderr = result.stderr.toString();
    if (error === null) {
      assert.equal(result.status, 0, stderr);
    } else {
      assert.notEqual(result.status, 0);
      assert.match(stderr, error);
    }
  });
}

test('startup fails without a readable client configuration', () => {
  const missing = join(mkdtempSync(join(tmpdir(), 'metrics-')), 'client.yaml');
  const result = startCube({ ANALYTICS_ENVIRONMENT: 'local', ANALYTICS_CLIENT_CONFIG: missing });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr.toString(), new RegExp(`${missing}: client configuration is unreadable`));
});

test('the reporting time zone and warehouse come from client.yaml', () => {
  assert.deepEqual(readClientConfig({ ANALYTICS_CLIENT_CONFIG: CLIENT_CONFIG }), {
    reportingTimeZone: 'America/New_York', warehouse: 'snowflake',
  });
});

test('queries use the reporting time zone, replacing a client timezone', async () => {
  const rewrite = queryRewrite('America/New_York');
  const rewritten = await rewrite({ measures: ['placeholder.count'], timezone: 'UTC' }, { securityContext: {}, requestId: 'test' });
  assert.equal(rewritten.timezone, 'America/New_York');
});

test('client.yaml is read from /etc/analytics/client.yaml by default', () => {
  assert.throws(() => readClientConfig({}), /^Error: \/etc\/analytics\/client\.yaml: client configuration is unreadable/);
  assert.throws(() => readClientConfig({ ANALYTICS_CLIENT_CONFIG: ' ' }), /^Error: \/etc\/analytics\/client\.yaml:/);
});

test('ANALYTICS_CLIENT_CONFIG must be an absolute path', () => {
  assert.throws(() => readClientConfig({ ANALYTICS_CLIENT_CONFIG: 'client.yaml' }), /ANALYTICS_CLIENT_CONFIG must be an absolute path/);
});

/** @type {Array<[string, string, RegExp]>} */
const invalid = [
  ['unparseable YAML', 'version: 1\nreporting_time_zone: [America/New_York\n', /file is not valid YAML/],
  ['not a mapping', '- version: 1\n', /file must be a mapping/],
  ['missing version', 'reporting_time_zone: America/New_York\n', /version must be 1/],
  ['another version', 'version: 2\nreporting_time_zone: America/New_York\n', /version must be 1/],
  ['version as text', 'version: "1"\nreporting_time_zone: America/New_York\n', /version must be 1/],
  ['missing time zone', 'version: 1\n', /reporting_time_zone must be nonempty text/],
  ['blank time zone', 'version: 1\nreporting_time_zone: " "\n', /reporting_time_zone must be nonempty text/],
  ['time zone as a number', 'version: 1\nreporting_time_zone: 5\n', /reporting_time_zone must be nonempty text/],
  ['unknown time zone', 'version: 1\nreporting_time_zone: Mars/Olympus_Mons\n', /reporting_time_zone must be an IANA time zone/],
  ['missing warehouse', 'version: 1\nreporting_time_zone: UTC\n', /warehouse must be one of motherduck, snowflake/],
  ['unknown warehouse', 'version: 1\nreporting_time_zone: UTC\nwarehouse: duckdb\n', /warehouse must be one of motherduck, snowflake/],
];

for (const [name, content, message] of invalid) {
  test(`client.yaml with ${name} fails, naming the file`, () => {
    const path = join(mkdtempSync(join(tmpdir(), 'metrics-')), 'client.yaml');
    writeFileSync(path, content);
    assert.throws(() => readClientConfig({ ANALYTICS_CLIENT_CONFIG: path }), error => {
      assert.ok(error instanceof Error);
      assert.ok(error.message.startsWith(`${path}: `), error.message);
      assert.match(error.message, message);
      return true;
    });
  });
}
