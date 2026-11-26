"""Raw GoodDay inventory shaped like the loader's output: every read kept, two
of them on 2026-10-26 (UTC) and one the day before."""

from decimal import Decimal
from pathlib import Path

import duckdb

QUANTITIES = (
    "on_hand_total",
    "on_hand_sellable",
    "on_hand_unsellable",
    "on_hand_reserved",
    "on_hand_committed",
    "on_hand_available",
    "available",
    "ats",
    "inbound_total",
    "inbound_available",
    "fulfilled_total",
    "transfer_in_transit",
    "return_total",
)


def write_inventory(path: Path) -> None:
    with duckdb.connect(str(path)) as db:
        db.execute("create schema goodday_raw")
        columns = ", ".join(f"{name} decimal(38,9)" for name in QUANTITIES)
        db.execute(f"""create table goodday_raw.inventory_by_item (
            _dlt_id varchar, _dlt_load_id varchar, _snapshot_at timestamptz,
            merchant_id bigint, item_id bigint, channel_id bigint, location_id bigint,
            parent_item_id bigint, merchant_name varchar, item_name varchar,
            item_status varchar, sku varchar, channel_name varchar,
            location_name varchar,
            updated_at timestamptz, {columns})""")
        db.execute("""insert into goodday_raw.inventory_by_item
            (_dlt_id, _dlt_load_id, _snapshot_at, merchant_id, item_id, channel_id,
             location_id, sku, updated_at, on_hand_total, ats, available)
            values ('old','day1','2026-10-25 10:00:00+00',58,1,1,1,'ONE',
                    '2026-10-25 00:00:00+00',90,90,90),
                   ('early','day2a','2026-10-26 08:00:00+00',58,1,1,1,'ONE',
                    '2026-10-25 00:00:00+00',95,95,95),
                   ('a','day2b','2026-10-26 10:00:00+00',58,1,1,1,'ONE',
                    '2026-10-25 00:00:00+00',100,100,100),
                   ('b','day2b','2026-10-26 10:00:00+00',58,2,null,null,' AbC ',
                    '2026-10-25 00:00:00+00',-1.123456789,0,null),
                   ('c','day2b','2026-10-26 10:00:00+00',58,3,1,1,'THREE',
                    '2026-10-25 00:00:00+00',999,999,999)
        """)
        for index, name in enumerate(QUANTITIES):
            if name not in {"on_hand_total", "ats", "available"}:
                db.execute(
                    f"update goodday_raw.inventory_by_item set {name}=? "
                    "where _dlt_id='b'",
                    [Decimal(index) + Decimal("0.000000001")],
                )
