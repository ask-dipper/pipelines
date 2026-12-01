# Google service accounts

GA4, Google Ads, Google Search Console, Google Sheets and BigQuery each sign in with a Google Cloud
service account. Their settings files hold its JSON key as an object under
`service_account`, pasted exactly as Google issues it:

```json
{"service_account": {"type": "service_account", "project_id": "...", "private_key": "...", "client_email": "...", "...": "..."}}
```

One service account can serve all five, or each can have its own.

## Making one

Who: someone who can create service accounts and keys in a Google Cloud
project the company owns.

1. In the [Google Cloud console](https://console.cloud.google.com/), pick or
   create a project, then open IAM & Admin > Service accounts and create one,
   for example `analytics-pipelines`. It needs no project roles for GA4, Ads
   or Sheets.
2. Open the account, go to Keys, and add a JSON key. The download is the
   `service_account` value. If your organization blocks key creation (the
   `iam.disableServiceAccountKeyCreation` policy), an organization admin must
   allow it for this project.
3. Enable the API each source calls, under APIs & Services > Library: Google
   Analytics Data API, Google Ads API, Search Console API, Google Sheets API, or BigQuery API.
4. Grant the service account's email access in the product itself, as each
   source's guide says.
