# GA4 credentials

File: `ga4.json`.

```json
{"property_id": "123456789", "service_account": {"type": "service_account", "...": "..."}}
```

- `property_id` is the numeric property ID from Admin > Property details, not
  a `G-` measurement ID.
- `service_account` is a [service account key](google-service-account.md).

## Access

Who: a GA4 user with the Administrator role on the property.

1. Enable the Google Analytics Data API in the service account's project.
2. In GA4, open Admin > Property access management, add the service account's
   email and give it the Viewer role.

The source asks only for the `analytics.readonly` scope.
