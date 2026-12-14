# Choose a SQL merge key before turning on a windowed table

Ask the owner what one **row** represents. A key must be stable, non-null
and identify one business row for the entire history, not just within the
window you checked. For a shipment of one line, use
`primary_key: [order_id, line_id, shipment_id]` if those fields together
have that property. A line can ship in two boxes.

1. Compare a representative input with groups by the candidate key **before**
   loading. Count input rows, distinct groups, excess rows (rows minus groups)
   and groups with more than one row. Check for nulls in each component.
   Check adjacent and overlapping windows together, including corrections.
2. Examine the groups with more than one row. Compare all business fields,
   including exact amounts and event time. Distinguish repeated delivery of the
   same fact from independent facts and later versions. Check older history
   and the source contract. A sample cannot establish uniqueness.
3. Compare input to raw in both directions by business key, multiplicity,
   quantities and exact totals. Replay a window, apply a correction and check
   deletion separately. A distinct listing of keys proves **presence**, not
   uniqueness. A unique staging table after a merge proves nothing about loss.
4. If identity is uncertain, do not enable a key-based merge. A complete
   snapshot preserves repeated rows. A generated row number can change on
   replay; choosing the newest row can discard a legitimate shipment.

## Reproduction

In the ingestion check image run
`pytest -n 0 tests/test_sql_grain.py`. Both SQL adapters use a local SQLite
source, the real dlt merge and DuckDB. Both input orders and a repeat of the
first window exercise order 200, line 7, shipments A (12.25) and B (8.75).

| Input | Key | Rows / groups / excess / colliding groups | Raw rows | Raw amount |
| --- | --- | --- | ---: | ---: |
| A, B | Order and line | 2 / 1 / 1 / 1 | 1 | 12.25 or 8.75 |
| A, B | With shipment | 2 / 2 / 0 / 0 | 2 | 21.00 |
| A, B, exact copy of A | Order and line | 3 / 1 / 2 / 1 | 1 | One shipment |
| A, B, exact copy of A | With shipment | 3 / 2 / 1 / 1 | 2 | 21.00 |
| A, B, exact copy of A | Full snapshot, no merge | 3 / — / — / — | 3 | 33.25 |
| B corrected to 9.25 next window | Order and line | 1 / 1 / 0 / 0 | 1 | 9.25 |
| B corrected to 9.25 next window | With shipment | 1 / 1 / 0 / 0 | 2 | 21.50 |
| Only B listed after deletion | With shipment, prune | 1 / 1 / 0 / 0 | 1 | 9.25 |
| Only B remains upstream | With shipment, no prune | No listing | 2 | 21.50 |

**Decision:** the narrow key loses a real row. Never depend on which row
survives. Keep the existing exact-copy behavior. Prefer an explicit preflight
diagnostic over a default scan or automatic key inference. A grouped check
of a selected input would cost another read and aggregation, but could stop
the developer before a destructive merge and show counts without row values.
It could not prove identity across windows or decide which version is valid.
That diagnostic is not shipped. These results do not qualify either live service.
