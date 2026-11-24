# Google Search Console credentials

File: `google_search_console.json`.

```json
{"service_account": {"type": "service_account", "...": "..."}}
```

`service_account` is a Google Cloud service account's JSON key, pasted as an
object exactly as Google issues it. The property to read and the first day
are in `client.yaml`, not in this file. A key that already reads Google
Sheets, GA4 or BigQuery can be reused: copy the same object into this file.

## Access

Who: someone who can manage service accounts in the company's Google Cloud
project, and an owner of the Search Console property.

1. Without a key yet: in the [Google Cloud console](https://console.cloud.google.com/),
   open IAM & Admin > Service accounts, create one (it needs no project
   roles), then Keys > Add key > JSON. The download is the `service_account`
   value.
2. Enable the Google Search Console API in the service account's project
   (APIs & Services > Library).
3. In [Search Console](https://search.google.com/search-console), pick the
   property, open Settings > Users and permissions, and add the service
   account's email (`...@<project>.iam.gserviceaccount.com`) with Restricted
   permission. Restricted is enough to read performance data and sitemaps.
4. Name the property in `client.yaml` exactly as Search Console does:
   `sc-domain:example.com` for a domain property, or the full URL prefix with
   its trailing `/`.

The source asks only for the `webmasters.readonly` scope.
