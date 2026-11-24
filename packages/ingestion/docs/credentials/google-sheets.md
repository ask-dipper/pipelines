# Google Sheets credentials

File: `google_sheets.json`.

```json
{"service_account": {"type": "service_account", "...": "..."}}
```

`service_account` is a [service account key](google-service-account.md). The
spreadsheets and tabs to read are listed in `client.yaml`, not in this file.

## Access

Who: an editor or owner of each spreadsheet.

1. Enable the Google Sheets API in the service account's project.
2. Share each spreadsheet with the service account's email as a Viewer.

The source asks only for the `spreadsheets.readonly` scope.
