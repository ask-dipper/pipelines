// client.yaml chooses the warehouse (ADR 0031); a backend set beside it would
// disagree with the file sooner or later.
if (process.env.CUBEJS_DB_TYPE !== undefined) {
  throw new Error('CUBEJS_DB_TYPE is chosen from client.yaml warehouse; unset it');
}

const { queryRewrite, readClientConfig } = require('./client-config.cjs');
const { servingWarehouse } = require('./warehouse.cjs');
const client = readClientConfig(process.env);
const { driver, processEnv } = servingWarehouse(process.env, client.warehouse);
Object.assign(process.env, processEnv);
const model = require('./model-repository.cjs').loadModel();

module.exports = /** @satisfies {import('@cubejs-backend/server-core').CreateOptions} */ ({
  // Cube takes the database type from the driver settings.
  driverFactory: () => driver,
  // The toolkit model and the client model, read and checked once at startup.
  repositoryFactory: () => model,
  queryRewrite: queryRewrite(client.reportingTimeZone),
});
