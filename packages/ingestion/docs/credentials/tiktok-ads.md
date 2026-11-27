# TikTok Ads credentials

File: `tiktok_ads.json`.

```json
{"access_token": "...", "advertiser_id": "7000000000000000000"}
```

- `advertiser_id` is the ad account's numeric ID, shown in TikTok Ads Manager
  next to the account name. Keep it a string.
- `access_token` is a long-term TikTok API for Business token authorized for
  that advertiser.

## Getting the token

Who: someone with a TikTok for Business account and admin or operator access
to the ad account.

1. In the [TikTok API for Business portal](https://business-api.tiktok.com/portal),
   register as a developer and create an app. Approval can take a few days.
2. Request these scopes: Ads Management, Reporting, Creative Management (for
   library videos and images) and TikTok Accounts (for identities and Spark
   Ads posts).
3. Open the app's advertiser authorization URL, sign in as a user with access
   to the ad account, and approve it. TikTok redirects with an `auth_code`.
4. Exchange the code for a token with the portal's `oauth2/access_token/`
   call, using the app ID and secret. The token does not expire unless the
   authorization is revoked.

If scopes are added to the app later, authorize it again to get a new token.
