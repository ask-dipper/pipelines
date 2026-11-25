# Klaviyo credentials

File: `klaviyo.json`.

```json
{"api_key": "pk_..."}
```

`api_key` is a private API key. Three optional settings shape the load:
`conversion_metric_id` (without it, the account's one metric named Placed
Order is used), `excluded_metric_ids`, comma-separated metrics whose
events are not loaded, such as a bulk sync, and `excluded_list_ids`,
comma-separated lists whose members are not loaded.

## Getting the key

Who: a Klaviyo user with the Owner, Admin or Manager role.

1. In Klaviyo, open Settings > API keys and click Create Private API Key.
2. Name it, for example `analytics-pipelines`, and choose Read-only Key. That
   grants every scope the source reads: `accounts:read`, `metrics:read`,
   `campaigns:read`, `flows:read`, `lists:read`, `segments:read`,
   `profiles:read` and `events:read`.
3. Copy the key; Klaviyo shows it once.
