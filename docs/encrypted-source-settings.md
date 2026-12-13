# Encrypt source settings for ingestion

Use one key pair per workspace and environment. The writer receives the
public key. Only ingestion needs the private key. The procedure below works
for a new directory, an upgrade from JSON, and a change of private key.
It leaves the old directory untouched. Deploy the compatible reader before
allowing the writer to save encrypted files.

## Prepare offline

1. Pin an ingestion image that publishes `compact-jwe-v1` and
   `pipe_hosts: required-for-client-pipes` under `secrets_folder.encryption`
   in its release's `contract.json`. Pin a compatible writer to that same
   contract. Disable changes to source keys, pause schedules and drain
   runs. Stop the services before switching any mounts.
2. Use a trusted host and encrypted storage. Keep keys, sources and backups
   outside checkouts and build contexts. Keep private keys out of shared
   directories, including the sources mount. The writer must run as a
   different user without Docker access or access to ingestion's files.
   Protect the host and Docker administrators, including the Dagster control
   plane, as privileged operators.
3. Set `image` to that pinned ingestion image and `old` to an **absolute**
   directory containing the current settings. For a new workspace use an
   empty directory. The ingestion container must be able to read it. On
   Linux with standard Docker the ingestion user and group are 10001.
   Use a fresh, operator-only parent folder. Never reuse a workspace's key
   for another environment.
4. For existing custom pipes with secrets, [confirm their hosts](#confirm-custom-pipe-hosts)
   before running the second container. Standard library sources need no
   host file. Run the following from the private parent directory with the
   variables above set. Make the image available on the host. Adjust ownership
   for any container user mapping on this machine.

```sh
set -eu
umask 077
mkdir private next
sudo chown 10001:10001 private next
new="$PWD/next"
key="$PWD/private/key.pem"
tool=analytics_ingestion.kit.prepare_settings

docker run --rm --network none --read-only --cap-drop ALL --entrypoint python \
  --mount "type=bind,src=$PWD/private,dst=/private" \
  "$image" -m "$tool" create-key /private/key.pem

docker run --rm --network none --read-only --cap-drop ALL --entrypoint python \
  --mount "type=bind,src=$old,dst=/input,readonly" \
  --mount "type=bind,src=$new,dst=/output" \
  --mount "type=bind,src=$key,dst=/key.pem,readonly" \
  "$image" -m "$tool" prepare /input /output /key.pem
```

For **rotation**, also mount the current private key in the second container
with `--mount "type=bind,src=$previous_key,dst=/previous.pem,readonly"`
and append `/previous.pem` after the final `/key.pem` argument. Only that
offline ingestion process needs both keys.

The tool refuses to replace an existing private key or a different output.
It reads the top-level settings JSON files, encrypts each in memory, then
decrypts the saved copy and compares the entire object and filename. It
publishes `source-settings.pub` last. Never switch to a partial directory.
If interrupted, rerun the **prepare** command with the same inputs before
changing ownership. It verifies any completed files. If a file differs, use
a fresh output directory and investigate. Do the same if a hard stop left
an unexpected temporary file behind. No credential belongs in command
arguments, shell output or logs.

## Confirm custom pipe hosts

A draft, a queued check and a published load can all use the same filename.
Ingestion opens encrypted credentials only for the exact hosts approved for
that pipe. For the first migration from plain JSON or an earlier encrypted
format without host approvals, have the credential owner verify each pipe's
destinations. Compare them with the running version. Resolve disagreements
before switching. Leave the pipe paused if its owner cannot confirm the list.

Create an operator-only `pipe-hosts.toml` outside both settings directories,
with one entry for **each custom pipe with credentials**. Use the pipe name
without `.json` and all its approved lowercase DNS names. Here is an example.

```toml
helpdesk = ["api.example.com", "files.example.com"]
```

Mount this file in the **prepare** container with
`--mount "type=bind,src=$PWD/pipe-hosts.toml,dst=/hosts.toml,readonly"`.
Make it readable by the ingestion user. Append `--pipe-hosts /hosts.toml`
after the key arguments. For an already encrypted directory use the
rotation procedure with the previous key. A later rotation preserves
existing approvals without this file and refuses to change them.
Do not use this file to grant new destinations to an existing key.
Changing hosts requires saving a fresh key for the new list.

The tool cannot infer which filenames belong to custom pipes. A missing
approval stops that pipe at check or load time, even if the code location
starts. Before resuming schedules verify a check of each approved pipe's
published version. To correct an omission before switching, prepare a fresh
directory using the same original files and the complete approved list.

## Switch and verify

- Back up the private key separately with restricted access and test its
  recovery. Keep it readable only by ingestion (mode `0600` or `0400`).
  The writer must have no access to it.
- Give the new settings directory to the writer and ingestion's dedicated
  read-only group. On Linux use mode `2750` for that directory and `0640`
  for its regular JSON files and public key. For an ingestion-only deployment
  keep the original private modes `0700` and `0600`. Do not grant general
  group access to the private key. If the writer keeps private metadata
  such as `.dipper`, transfer it separately as its owner, preserving private
  permissions. The ingestion tool never copies those notes.
- Set `SOURCE_SETTINGS_HOST_DIR` to the new directory and
  `SOURCE_SETTINGS_KEY_HOST_PATH` to the absolute path of the matching
  private file. Only the file path goes in the deployment environment.
  Compose mounts both read-only for ingestion and its runs. Keep the
  private key outside every other host mount. On other platforms give
  ingestion the paths as `ANALYTICS_SOURCE_SECRETS_ROOT` and
  `ANALYTICS_SOURCE_KEY_PATH` respectively.
  Point the writer at the same settings directory. Recreate the services
  and verify that the ingestion code location loads every enabled source.
  Confirm the writer reports the existing keys as set. Keep writes paused
  until this passes. Resume schedules and the compatible writer together.
- Before any new writes, rollback means stopping both services, restoring
  **both** previous mounts, versions and contract together, and verifying
  source activation. After a new save, preserve the new directory and key
  and roll forward. Never let an older writer change encrypted files.
- Once verified, retire previous plaintext and old keys under the retention
  policy. Account for backups, filesystem snapshots and editor copies.
  Rotate provider credentials if they could have been exposed. Changing
  the encryption key alone cannot revoke a credential.

## File format and limits

The file keeps its original name, including any named connection. It is
a JSON object with exactly one `$jwe` field containing a compact JWE.
Use a 3072- or 4096-bit RSA key with a public SPKI PEM. Use the protected
header published in the contract and the UTF-8 JSON payload
`{"file":"klaviyo.json","settings":{...}}` (48 KiB maximum). The
authenticated name prevents a token for one connection from being accepted
under another name. For a custom pipe include `"pipe_hosts":["api.example.com"]`
beside `file` and `settings` inside the encrypted payload. The order does
not matter. A library source refuses a pipe's key and a pipe refuses a
library key. Encryption cannot prevent an authorized writer from
overwriting a file or replaying an earlier value for the same name.

If the public key or private key is configured, ingestion rejects ordinary
JSON settings. Encrypted files always require the private key. A standalone
operator may supply the form's original JSON directly from a secret manager
in a separate mount with neither key. Keep those files out of the encrypted
directory. See [ADR 0091](adrs/0091-encrypt-source-settings-for-ingestion.md).
