# 0047: Describe each settings file a person fills in

Date: 2026-11-21

## Status

Accepted on 2026-11-21, as part of the design for adding a source from Dipper
that the owner approved.
Amended by [0048](0048-publish-the-shape-of-each-source-block.md), which also describes the source block in `client.yaml`.

## Context

Each source reads its credentials from one JSON file in the settings folder
([0032](0032-read-secrets-from-environment-files.md)). Until now only the
loader's code said which values a file holds, so an operator learned them from
the source and wrote the file by hand.

Dipper will let a person set a source up from a form: they enter its key, and
the value goes straight to the settings folder, never through a conversation
or Dipper's storage. To draw that form, a tool needs each file's fields, which
of them are secret, how a value must look, and where the loader sends them, so
the person can see the hosts the key goes to before they enter it. Copying
that into the tool would go stale as soon as a loader changes.

## Decision

- Each settings file a person may fill in is declared once, in
  `analytics_ingestion.settings_forms`: its fields (name, label, description,
  whether secret, text or a JSON object, required or not, and a pattern with
  its rule in words) and the hosts the loader sends them to. A host may name
  a field, as Shopify's `{shop_domain}` does.
- The loader reads the file through that declaration, so the form and the
  code cannot disagree. Errors name the file and the field, never a value.
- `contract.json` publishes the declarations under `secrets_folder.forms`, by
  file name.
- BigQuery's and Google Sheets' files also hold which tables and tabs to read.
  They have no form and stay written by hand. (Amended by
  [0048](0048-publish-the-shape-of-each-source-block.md): the tabs move to
  `client.yaml`, and both files get a form.)

## Consequences

- A tool can draw the form and check a value's shape before it writes the
  file, and a new source with a form reaches it with no change to the tool.
- The hosts are what the toolkit's loader calls today. Binding a key to the
  hosts a client's own pipe declares is left to the custom pipes that need it.
- Removing or renaming a field changes the contract and breaks its users.
