# VeraCore credentials

File: `veracore_<connection>.json`, one for each VeraCore system listed under
`sources.veracore` in `client.yaml`, such as `veracore_east.json` for the
connection `east`. Systems on the same host still each have their own file.

```json
{
  "host": "rhu123.veracore.com",
  "username": "...",
  "password": "...",
  "system_id": "ABCOMS"
}
```

- `host`: the VeraCore system's host name, without `https://`. The loader
  calls `https://<host>/VeraCore/Public.Api/`.
- `username` and `password`: a VeraCore web service user.
- `system_id`: the six-character ID of the OMS (order management system)
  the user signs in to.
- `inventory_report`, `backorders_report`: optional. The Dynamic Reporting
  reports read for `inventory_balances` and `backorders_detail`, when the
  system's are not named `Inventory (By Warehouse)` and `Backorders Detail`.
- `receipts_report`: optional. The Dynamic Reporting report read for
  `receipts`, such as `"Receipts"`. VeraCore ships none, so receipts load only
  when it is set.

## Getting the user

Who: a VeraCore administrator, usually at the 3PL that runs the system.

In VeraCore's PMA (administration) system, open Web Service User Setup and
create a web service user linked to the OMS. Grant it these permissions,
read only:

| Permission | Tables |
| --- | --- |
| GetOrders | `orders` |
| Orders | `warehouse_orders`, `canceled_orders` |
| Shipping | `packages` |
| Inventory | `offers`, `inventory` |
| DynamicReporting | `inventory_balances`, `backorders_detail`, `receipts` |

The user's access level must also let it run each report it reads. A report
it cannot run fails the read with VeraCore's HTTP 500.

## Reports

`inventory_balances`, `backorders_detail` and `receipts` each read one
Dynamic Reporting report, defined in the VeraCore system. A report must show
these columns, under the column's name or the alias listed; it may show any
of the others on the [source page](../sources/veracore.md), and anything
else is dropped.

| Table | Required columns | Filter the report must have |
| --- | --- | --- |
| `inventory_balances` | `Product ID`, `Product Warehouse ID`, `Product Version On Hand Quantity` | None |
| `backorders_detail` | `Product ID`, `Order ID`, `Product Line Quantity Backordered` (or `Backordered Qty`) | `Order Date`, viewable at runtime |
| `receipts` | `Product ID`, `Transaction Date & Time`, `Transaction Quantity` | `Transaction Date & Time`, viewable at runtime |

The backorders report should keep its own filter to backordered orders, and
the receipts report its filter to receipt transactions: the loader sends
only the dates.

The loader signs in with `POST api/Login` at the start of every load and
uses the token it gets for that load only. If sign-in answers "Inactive or
Suspect", the system has Disable Services checked in PMA's Create/Edit
Databases menu.
