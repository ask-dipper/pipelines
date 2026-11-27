# Northbeam credentials

File: `northbeam.json`.

```json
{"api_key": "...", "client_id": "..."}
```

- `api_key` is a Northbeam API key. The source sends it as the
  `Authorization` header, without a scheme, as Northbeam asks.
- `client_id` is the account's client id, sent as `Data-Client-ID`.

The key only reads: the source creates exports and downloads their files,
which Northbeam serves from signed Google Cloud Storage links that need no
key.

## Getting the key

Who: an admin of the brand's Northbeam account.

In Northbeam, open Settings > API Keys and create a key. The page shows the
key once and the account's client id beside it. Northbeam allows 60 export
requests a minute.
