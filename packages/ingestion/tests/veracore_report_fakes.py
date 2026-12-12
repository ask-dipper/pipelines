"""VeraCore's Dynamic Reporting, offline, for ``tests.veracore_fakes``.

``POST api/reports`` starts a task and answers its ID bare, as VeraCore
does. The task's status answers each of ``waits`` once and then ``Done``,
and its result holds the report's rows under ``Data``. A report's rows are
keyed by its headings, every value text.
"""

import json
from typing import cast

Record = dict[str, object]

STOCK: Record = {
    "Product ID": "BLANKET-1",
    "Product Description": "Blanket",
    "Product Owner ID": "OWNER1",
    "Product Warehouse ID": "WHEAST",
    "Warehouse Description": "Pennsylvania",
    "Product Version ID": "LOT-7",
    "Product Version Status": "Active",
    "Product Reserved Quantity": "4",
    "Product Version On Hand Quantity": "30",
    "Product Version Marked Quantity": "6",
    "Product Version Unavailable Quantity": "3",
    "Product Version Available Quantity": "21",
}
# This report shows its quantities under aliases.
BACKORDER: Record = {
    "Product ID": "THROW-2",
    "Product Description": "Throw",
    "Order ID": "9",
    "Reference Number": "#1009",
    "Current Warehouse ID": "WHEAST",
    "Order Date": "01/01/2026",
    "Stream": "Default",
    "Ordered Qty": "2",
    "Reserved Qty": "0",
    "Shipped Qty": "0",
    "Canceled Qty": "0",
    "Backordered Qty": "2",
    "Ordered By-Full Name": "Ada Fixture",
    "Ordered By-Email": "ada@example.com",
    "Ship To-Address 1": "1 Fixture Way",
    "Ship To-City": "Austin",
    "Ship To-Country": "US",
}


def receipt(product: str, at: str, quantity: int) -> Record:
    return {
        "Product ID": product,
        "Product Description": f"Product {product}",
        "Transaction Date & Time": at,
        "Transaction Type Description": "Receipt",
        "Transaction Details / Comments": "PO 77",
        "Transaction Quantity": str(quantity),
    }


class ReportDesk:
    """The reports a system has, with every task request kept."""

    def __init__(self) -> None:
        self.held: dict[str, list[Record]] = {
            "Inventory (By Warehouse)": [STOCK],
            "Backorders Detail": [BACKORDER],
            "LOL Receipts": [
                receipt("BLANKET-1", "01/02/2026 09:15:00 AM", 40),
                receipt("THROW-2", "01/02/2026 09:15:00 AM", 10),
                receipt("BLANKET-1", "01/05/2026 02:00:00 PM", 5),
            ],
        }
        # The statuses a task answers before Done.
        self.waits: list[str] = ["Created", "Processing"]
        self.asked: list[Record] = []
        self.polls = 0
        self.tasks: dict[str, tuple[str, list[str]]] = {}

    def answer(self, path: str, body: object) -> tuple[int, str]:
        if path == "api/reports":
            asked = cast(
                Record,
                json.loads(body.decode() if isinstance(body, bytes) else str(body)),
            )
            self.asked.append(asked)
            name = str(asked["reportName"])
            if name not in self.held:
                message = f"Report {name} is not accessible by system FIXOMS!"
                return 500, json.dumps({"message": message})
            task = str(5000 + len(self.tasks))
            self.tasks[task] = (name, list(self.waits))
            return 200, json.dumps(task)
        task, _, status = path.removeprefix("api/reports/").partition("/")
        name, waits = self.tasks[task]
        if status:
            self.polls += 1
            return 200, json.dumps(waits.pop(0) if waits else "Done")
        assert not waits, "VeraCore has no result before the task is done"
        rows = self.held[name]
        return 200, json.dumps(
            {"ReportName": name, "Data": rows, "RowCount": len(rows)}
        )
