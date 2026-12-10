# Extensiv credentials

File: `extensiv_<connection>.json`, one for each customer and facility listed
under `sources.extensiv` in `client.yaml`, such as `extensiv_east.json` for
the connection `east`.

```json
{
  "client_id": "1a2b3c4d-0000-1111-2222-333344445555",
  "client_secret": "...",
  "user_login_id": "abc123"
}
```

- `client_id`: the REST API client ID, a GUID.
- `client_secret`: the secret that goes with the client ID.
- `user_login_id`: the login ID of the warehouse user the API acts as,
  letters and digits.

## Getting the keys

Who: the 3PL that runs the warehouse, which administers Extensiv 3PL
Warehouse Manager.

Ask the 3PL for REST API access for the brand's account. Extensiv issues
the client ID and secret to the 3PL, which adds the account's user; the
user's login ID is shown with it. Ask for a user that sees only the brand's
own customer, read only: the loader reads stock only when the user sees one
customer.

Also ask for the brand's customer ID and the facility ID, which go in
`client.yaml`, and the facility's time zone.

The loader signs in with `POST AuthServer/api/Token` at the start of every
load and uses the token it gets for that load only.
