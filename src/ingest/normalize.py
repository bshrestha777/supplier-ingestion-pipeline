"""Turn one supplier file into rows with a shared layout, or rejected rows with a reason.

Each supplier has a contract in `contracts/` that describes its file format. Adding a
supplier that sends CSV or JSON lines means adding a contract, not code.
"""

import csv
import io
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

CONTRACTS = Path(__file__).parent / "contracts"
DATES = ("order_date", "promised_date", "shipped_date")
QUANTITIES = ("line_number", "quantity_ordered", "quantity_shipped")
OPTIONAL = {"shipped_date"}


class FileError(ValueError):
    """The whole file is unusable, for example because its columns changed."""


class RowError(ValueError):
    """One row is unusable. The message is the rejection reason."""


def load_contract(supplier_id: str) -> dict:
    known = {path.stem: path for path in CONTRACTS.glob("*.json")}
    if supplier_id not in known:
        raise FileError(f"no contract for supplier {supplier_id!r}")
    return json.loads(known[supplier_id].read_text(encoding="utf-8"))


def _read(text: str, contract: dict) -> list[dict]:
    expected = set(contract["columns"].values())
    if contract["format"] == "jsonl":
        try:
            rows = [json.loads(line) for line in text.splitlines() if line.strip()]
        except json.JSONDecodeError as error:
            raise FileError(f"invalid JSON: {error}") from error
        if not all(isinstance(row, dict) for row in rows):
            raise FileError("every JSON line must be an object")
        found = set().union(*(row.keys() for row in rows)) if rows else set()
    else:
        reader = csv.DictReader(io.StringIO(text), delimiter=contract["delimiter"])
        rows, found = list(reader), set(reader.fieldnames or [])
    if not rows:
        raise FileError("the file has no rows")
    if missing := expected - found:
        raise FileError(f"missing columns: {sorted(missing)}")
    return rows


def _clean(raw: dict, contract: dict) -> dict:
    row = {}
    for field, column in contract["columns"].items():
        value = raw.get(column)
        row[field] = "" if value is None else str(value).strip()
        if not row[field] and field not in OPTIONAL:
            raise RowError(f"missing_{field}")

    try:
        for field in DATES:
            if row[field]:
                row[field] = datetime.strptime(row[field], contract["date_format"]).date()
            else:
                row[field] = None
    except ValueError as error:
        raise RowError("invalid_date") from error

    try:
        for field in QUANTITIES:
            row[field] = int(row[field])
        price = Decimal(row["unit_price"]) / contract["price_scale"]
    except (ValueError, InvalidOperation) as error:
        raise RowError("invalid_number") from error
    if not price.is_finite():
        raise RowError("invalid_number")

    if row["quantity_ordered"] <= 0 or row["quantity_shipped"] < 0:
        raise RowError("invalid_quantity")
    if row["quantity_shipped"] > row["quantity_ordered"]:
        raise RowError("shipped_more_than_ordered")
    if price < 0:
        raise RowError("negative_price")
    if row["shipped_date"] and row["shipped_date"] < row["order_date"]:
        raise RowError("shipped_before_ordered")
    if bool(row["shipped_date"]) != bool(row["quantity_shipped"]):
        raise RowError("incomplete_shipment")

    row["unit_price"] = f"{price:.2f}"
    for field in DATES:
        row[field] = row[field].isoformat() if row[field] else None
    return row


def normalize(text: str, supplier_id: str, file_date: str, source_file: str):
    """Return (accepted, rejected). Together they always hold every row in the file."""
    contract = load_contract(supplier_id)
    accepted, rejected, seen = [], [], set()
    for number, raw in enumerate(_read(text, contract), start=1):
        try:
            row = _clean(raw, contract)
            line_id = f"{supplier_id}|{row['po_number']}|{row['line_number']}"
            if line_id in seen:
                raise RowError("duplicate_in_file")
            seen.add(line_id)
            accepted.append(
                {
                    "order_line_id": line_id,
                    "supplier_id": supplier_id,
                    **row,
                    "file_date": file_date,
                    "source_file": source_file,
                }
            )
        except RowError as error:
            rejected.append(
                {
                    "source_file": source_file,
                    "row_number": number,
                    "reason": str(error),
                    "raw": json.dumps(raw, default=str),
                }
            )
    return accepted, rejected
