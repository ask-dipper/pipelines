# Postscript credentials

File: `postscript.json`.

```json
{"api_key": "sk_..."}
```

`api_key` is the shop's Postscript private API key. The source sends it as
`Authorization: Bearer <key>` and only reads.

## Getting the key

Who: an admin of the brand's Postscript shop.

In Postscript, open Settings > API and copy the shop's private API key, which
starts with `sk_`. Not the public key. Postscript allows 15 requests a
second per key, shared by every caller of that key.
