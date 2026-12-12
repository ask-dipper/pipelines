# Encrypt source settings for ingestion

Use one key pair per workspace and environment. Only ingestion needs the
private key. Install this reader before enabling a writer. Keep the current
directory in place until the replacement has been verified offline.

For a prepared directory, mount only the new source files and their
`source-settings.pub` public key at `ANALYTICS_SOURCE_SECRETS_ROOT`.
Set `ANALYTICS_SOURCE_KEY_PATH` to a separate read-only file accessible
only to ingestion (mode `0600` or `0400`). Put only the path in the
environment. Never put a private key in the source directory, a build
context or the repository.

## File format and limits

The file keeps its original name, including any named connection. It is
a JSON object with exactly one `$jwe` field containing a compact JWE.
Use a 3072- or 4096-bit RSA key with a public SPKI PEM. Use the protected
header published in the contract and the UTF-8 JSON payload
`{"file":"klaviyo.json","settings":{...}}` (48 KiB maximum). The
authenticated name prevents a token for one connection from being accepted
under another name. Encryption cannot prevent an authorized writer from
overwriting a file or replaying an earlier value for the same name.

If the public key or private key is configured, ingestion rejects ordinary
JSON settings. Encrypted files always require the private key. A standalone
operator may supply the form's original JSON directly from a secret manager
in a separate mount with neither key. Keep those files out of the encrypted
directory. See [ADR 0091](adrs/0091-encrypt-source-settings-for-ingestion.md).
