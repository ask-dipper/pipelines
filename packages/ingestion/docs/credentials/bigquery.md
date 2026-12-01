# BigQuery credentials

File: `bigquery_<connection>.json`, one per connection named under
`sources.bigquery` in `client.yaml`. Connection `vendor_export` reads
`bigquery_vendor_export.json`.

```json
{"service_account": {"type": "service_account", "...": "..."}}
```

`service_account` is a [service account key](google-service-account.md). The
project, dataset and tables are set in `client.yaml`, not in this file.

## Access

Who: an owner of the project that holds the data, often a vendor such as a
3PL, and an owner of the project that pays for queries.

1. Enable the BigQuery API in the billing project.
2. On the dataset to read, grant the service account BigQuery Data Viewer.
   A vendor can do this for a service account email you send them.
3. On `billing_project`, grant it BigQuery Job User so it can run queries.
