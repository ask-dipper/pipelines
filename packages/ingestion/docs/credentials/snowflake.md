# Snowflake credentials

File: `snowflake_<connection>.json`, one per connection named under
`sources.snowflake` in `client.yaml`. Connection `heap` reads
`snowflake_heap.json`.

```json
{
  "account": "myorg-myaccount",
  "user": "PIPELINES_READER",
  "role": "PIPELINES_READER",
  "private_key": "-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----\n"
}
```

Add `private_key_passphrase` only when the key is encrypted. The database,
schema, warehouse and tables are set in `client.yaml`, not in this file.
Snowflake signs service users in with key pairs, not passwords.

`account` is the account identifier that holds the database or share, in
`orgname-accountname` form (Snowflake shows it under your name > Account >
View account details). It is not a URL; the loader reaches
`<account>.snowflakecomputing.com`.

## Access

Who: a Snowflake account administrator in the account that reads. For a
vendor share, the vendor first shares to that account, which may be a reader
account the vendor provides.

1. Make a key pair and keep the private key in your password manager:

   ```sh
   openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
   openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
   ```

2. Create a role, a small warehouse and a service user with the public key:

   ```sql
   create role pipelines_reader;
   create warehouse pipelines_reading
     warehouse_size = xsmall auto_suspend = 60 auto_resume = true
     initially_suspended = true;
   grant usage on warehouse pipelines_reading to role pipelines_reader;
   create user pipelines_reader type = service
     default_role = pipelines_reader rsa_public_key = '<rsa_key.pub without the header lines>';
   grant role pipelines_reader to user pipelines_reader;
   ```

3. Let the role read the data. For a share, mount it as a database and grant
   imported privileges:

   ```sql
   create database heap_share from share <provider_account>.<share_name>;
   grant imported privileges on database heap_share to role pipelines_reader;
   ```

   For an ordinary database, grant `usage` on the database and schema and
   `select` on its tables and views.

The role needs nothing else: the source only selects.
