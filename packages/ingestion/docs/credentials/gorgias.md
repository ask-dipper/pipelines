# Gorgias credentials

File: `gorgias.json`.

```json
{"domain": "example.gorgias.com", "email": "...", "api_key": "..."}
```

- `domain` is the helpdesk's `<account>.gorgias.com` address.
- `email` is the email address of the Gorgias user the key belongs to.
- `api_key` is that user's REST API key.

Gorgias signs each request in with HTTP basic auth: the email as the user
name and the key as the password.

## Getting the key

Who: an admin of the brand's Gorgias helpdesk.

In Gorgias, open Settings > REST API. The page shows the base URL (its host
is `domain`), the username (`email`) and a password (`api_key`); create the
key there if none exists. The key has the user's own access, so an admin
key reads every ticket.
