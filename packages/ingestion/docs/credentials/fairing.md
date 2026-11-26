# Fairing credentials

File: `fairing.json`.

```json
{"api_key": "..."}
```

`api_key` is a Fairing API key. The source sends it as the `Authorization`
header, as Fairing asks, and only reads.

## Getting the key

Who: an admin of the brand's Fairing account.

Copy an API key from Fairing's dashboard, under Settings > API. Fairing's
keys are per store and allow 100 requests a minute, shared by every caller of
that store's key.
