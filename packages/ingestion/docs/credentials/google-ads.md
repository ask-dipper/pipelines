# Google Ads credentials

File: `google_ads.json`.

```json
{
  "customer_id": "1234567890",
  "login_customer_id": "9876543210",
  "service_account": {"type": "service_account", "...": "..."}
}
```

- `customer_id` is the Ads account to load, 10 digits without dashes.
- `login_customer_id` is optional: the manager account's ID, when the service
  account reaches the Ads account through a manager account.
- `service_account` is a [service account key](google-service-account.md).

There is no developer token. Google retired them on 9 September 2026; API
access now comes from the Google Cloud project that owns the service account
([Google's developer token page](https://developers.google.com/google-ads/api/docs/api-policy/developer-token)).

## API access

Who: someone with the Owner, Editor, Quota Administrator or Service Usage
Admin role on the service account's Cloud project.

1. Enable the Google Ads API in that project. This gives Test access, which
   reads only test accounts.
2. On the Google Ads API page in the Cloud console, apply for Explorer access
   (enough for this source's daily reads); Google usually approves it
   automatically. Basic access also needs brand verification.

## Account access

Who: an admin of the Ads account (or its manager account).

1. In Google Ads, open Admin > Access and security, add the service account's
   email and give it Read only access.
