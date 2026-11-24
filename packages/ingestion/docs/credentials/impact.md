# Impact credentials

File: `impact_radius.json`.

```json
{"account_sid": "IR...", "auth_token": "...", "campaign_id": "12345"}
```

- `account_sid` and `auth_token` are the advertiser account's API
  credentials.
- `campaign_id` is the numeric ID of the program (campaign) to load, as a
  string. It is in the Impact dashboard's program selector and URLs.

## Getting them

Who: an Impact user with admin rights on the advertiser account.

1. In Impact, open Settings > API (under the account settings menu).
2. Copy the Account SID, and create or reveal an Auth Token. Use a read-only
   token if the screen offers one.
