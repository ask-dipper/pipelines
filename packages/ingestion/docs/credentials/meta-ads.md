# Meta Ads credentials

File: `meta_ads.json` (shared by `meta_ads_objects`, `meta_ads_insights`,
`meta_ads_breakdowns`, and `meta_ads_hourly`).

```json
{"access_token": "EAA...", "ad_account_id": "act_1234567890"}
```

- `ad_account_id` is the ad account ID with the `act_` prefix. It is in Ads
  Manager's account menu or Business Settings > Accounts > Ad accounts.
- `access_token` is a system user's token with `ads_read` on that ad account.
  It covers insights, breakdowns and the creative library.

## Getting the token

Who: an admin of the Meta Business portfolio that owns the ad account.

1. In [Meta for Developers](https://developers.facebook.com/apps), create an
   app of type Business and connect it to the business portfolio, or reuse
   one the business already has.
2. In Business Settings > Users > System users, add a system user
   (the Employee role is enough).
3. Assign it the ad account under Assign assets, with the permission to view
   performance. Also add it to the app under Apps.
4. Click Generate new token, pick the app, choose no expiry, and tick
   `ads_read`. Copy the token; Meta shows it once.
