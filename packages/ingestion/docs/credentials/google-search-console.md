# Google Search Console credentials

File: `google_search_console.json`.

```json
{"site_url": "sc-domain:example.com", "service_account": {"type": "service_account", "...": "..."}}
```

- `site_url` is the property exactly as Search Console names it:
  `sc-domain:example.com` for a domain property, or the full URL prefix with
  its trailing `/`, such as `https://www.example.com/`.
- `service_account` is a [service account key](google-service-account.md).

## Access

Who: an owner of the Search Console property.

1. Enable the Google Search Console API in the service account's project.
2. In [Search Console](https://search.google.com/search-console), pick the
   property, open Settings > Users and permissions, and add the service
   account's email with Restricted permission. Restricted is enough to read
   performance data and sitemaps.

The source asks only for the `webmasters.readonly` scope.
