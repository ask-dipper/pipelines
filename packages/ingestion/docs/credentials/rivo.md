# Rivo credentials

File: `rivo.json`.

```json
{"api_key": "..."}
```

`api_key` is the shop's Rivo REST API key. The source sends it as the
`Authorization` header itself, without `Bearer`, which Rivo refuses, and
only reads.

## Getting the key

Who: an admin of the brand's Rivo account. The REST API needs Rivo's Plus
plan.

In Rivo's admin, open Integrations, then the Rivo REST API integration, and
copy the API key. Rivo states no rate limit; one key serves every caller.
