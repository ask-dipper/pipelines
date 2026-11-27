# Okendo credentials

File: `okendo.json`.

```json
{"user_id": "123e4567-e89b-12d3-a456-426614174000", "api_key": "..."}
```

- `user_id` is the store's Okendo user ID, a UUID.
- `api_key` is the store's Merchant REST API key, 32 characters.

The source signs in with HTTP Basic, the user ID as the user name and the
key as the password.

## Getting them

Who: an Okendo user who can manage the store's integrations.

1. In the Okendo app, open Settings > Integrations > API.
2. Copy the Okendo User ID, and create or reveal the API key.
