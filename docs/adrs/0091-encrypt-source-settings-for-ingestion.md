# 0091: Encrypt source settings for ingestion

Date: 2026-12-12

## Status

Accepted. Extends [0032](0032-read-secrets-from-environment-files.md) and
[0047](0047-describe-each-settings-file-a-person-fills-in.md).

## Context

A form can provision credentials for a connector, named connection or client
pipe. The form needs to replace them. Only ingestion needs to read them again.
File permissions alone leave values readable in a copy of the settings folder.
A shared encryption key would give the writer access to all earlier values.

## Decision

Use a separate RSA key pair per workspace and environment. Give the writer
the public key. Mount the private key read-only in the ingestion location and
its runs. The operator controls the key as a separate file outside the
settings directory, repository, images and environment values.

Publish the encrypted format in `contract.json`. Each settings file contains a
compact [JSON Web Encryption](https://www.rfc-editor.org/rfc/rfc7516) message
using RSA-OAEP-256 and A256GCM. Authenticate the filename together with the
settings. Keep the form fields, naming rules and loader interfaces unchanged.
Reject a missing or mismatched key, a different format and plaintext in an
encrypted directory. A standalone operator can also supply the JSON
objects directly from a secret manager in a separate, unencrypted mount.

Prepare and verify a replacement directory offline with the ingestion image
before switching readers or writers. Use the same process for a new key.
See [the operating procedure](../encrypted-source-settings.md).

## Consequences

A copy of the encrypted directory alone cannot reveal the saved values.
The writer still sees newly supplied credentials and can replace files. Trust
the writer, the operator who distributes the public key, ingestion code and
the host and Docker administrators. Encryption does not stop deletion,
replacement by a holder of the public key or replay of an earlier file under
the same name. A lost private key requires restoring it from protected storage
or reissuing the credentials. A key rotation does not revoke upstream access.
