# Shopify credentials

File: `shopify.json`, read by every Shopify source.

```json
{"shop_domain": "example.myshopify.com", "access_token": "shpat_..."}
```

- `shop_domain` is the store's `myshopify.com` domain, not its custom domain.
  It is in Settings > Domains.
- `access_token` is an Admin API access token of an app installed on the
  store.

## Getting the token

Who: a store owner, or staff with permission to develop and install apps.

- **Store already has a custom app made in the admin** (Settings > Apps and
  sales channels > Develop apps): open it, add any missing scopes below,
  reinstall, and copy its Admin API access token (`shpat_...`). Shopify shows
  it once; rotate it if nobody saved it.
- **No such app yet**: since 1 January 2026 Shopify no longer lets a store
  create new custom apps in the admin. Create the app in Shopify's Dev
  Dashboard instead and install it on the store. Its token comes from the
  client credentials grant and expires after about 24 hours, while this
  toolkit reads a fixed token, so the file would need a fresh token each
  day. Supporting the client ID and secret directly is not built yet.

## Scopes

Grant only what the sources you run need. All are read scopes.

| Sources | Scopes |
| --- | --- |
| Orders | `read_orders`, `read_all_orders` (Shopify must approve it for orders older than 60 days), `read_locations` (the retail location of POS orders), `read_merchant_managed_fulfillment_orders`, `read_third_party_fulfillment_orders` |
| Customers | `read_customers`, plus protected customer data access (name, email, phone, address) under the app's API access settings |
| Products | `read_products`, `read_publications` |
| Inventory and inventory history | `read_inventory`, `read_inventory_shipments`, `read_inventory_transfers`, `read_locations`, `read_products` |
| Discounts | `read_discounts` |
| Sessions, landing pages, sale costs, gift cards, store credit, subscriptions | `read_reports`, plus protected customer data access |

A run checks its scopes first and names any that are missing.
