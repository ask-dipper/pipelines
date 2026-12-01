# VeraCore credentials

File: `veracore_<connection>.json`, one for each VeraCore system listed under
`sources.veracore` in `client.yaml`, such as `veracore_east.json` for the
connection `east`. Systems on the same host still each have their own file.

```json
{
  "host": "rhu123.veracore.com",
  "username": "...",
  "password": "...",
  "system_id": "ABCOMS"
}
```

- `host`: the VeraCore system's host name, without `https://`. The loader
  calls `https://<host>/VeraCore/Public.Api/`.
- `username` and `password`: a VeraCore web service user.
- `system_id`: the six-character ID of the OMS (order management system)
  the user signs in to.

## Getting the user

Who: a VeraCore administrator, usually at the 3PL that runs the system.

In VeraCore's PMA (administration) system, open Web Service User Setup and
create a web service user linked to the OMS. Grant it these permissions,
read only:

| Permission | Tables |
| --- | --- |
| Orders | `warehouse_orders`, `canceled_orders` |
| Shipping | `packages` |
| Inventory | `offers`, `inventory` |

The loader signs in with `POST api/Login` at the start of every load and
uses the token it gets for that load only. If sign-in answers "Inactive or
Suspect", the system has Disable Services checked in PMA's Create/Edit
Databases menu.
