# Google Ads credentials

File: `google_ads.json`.

```json
{
  "developer_token": "...",
  "customer_id": "1234567890",
  "login_customer_id": "9876543210",
  "service_account": {"type": "service_account", "...": "..."}
}
```

- `customer_id` is the Ads account to load, 10 digits without dashes.
- `login_customer_id` is optional: the manager account's ID, when the service
  account reaches the Ads account through a manager account.
- `service_account` is a [service account key](google-service-account.md).

## Developer token

Who: an admin of a Google Ads manager account (MCC). Create one free if the
company has none.

1. In the manager account, open Admin > API Center and apply for API access.
2. A new token has Test access, which only reads test accounts. Apply for
   Explorer or Basic access; Google reviews it by hand, which can take days.

## Account access

Who: an admin of the Ads account (or its manager account).

1. Enable the Google Ads API in the service account's project.
2. In Google Ads, open Admin > Access and security, add the service account's
   email and give it Read only access.
