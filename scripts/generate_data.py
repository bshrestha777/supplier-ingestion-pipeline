"""Create six months of weekly supplier files with synthetic purchase orders.

Every supplier uses its own file format. An order line first appears when it is placed and
again when it ships, so later files update earlier rows. About 2% of rows contain an error.
"""

import argparse
import csv
import io
import json
import random
from datetime import date, timedelta
from pathlib import Path

FIRST_WEEK, WEEKS = date(2026, 1, 4), 26
PRICES = {
    "MS-1001": 9.5,
    "MS-1002": 7.25,
    "MS-1003": 32.0,
    "MS-2001": 4.8,
    "MS-2002": 6.4,
    "MS-2003": 18.9,
    "MS-3001": 5.6,
    "MS-3002": 27.5,
    "MS-4001": 64.0,
    "MS-4002": 38.0,
}
# Chance that a line ships late, and that it ships short.
SUPPLIERS = {"northmed": (0.10, 0.04), "carewell": (0.22, 0.10), "pulse": (0.35, 0.06)}


def _row(supplier: str, line: dict) -> dict:
    contract = json.loads(
        (Path(__file__).parents[1] / f"src/ingest/contracts/{supplier}.json").read_text()
    )
    row = {}
    for field, column in contract["columns"].items():
        value = line[field]
        if isinstance(value, date):
            value = value.strftime(contract["date_format"])
        elif field == "unit_price":
            value = f"{value * 100:.0f}" if contract["price_scale"] == 100 else f"{value:.2f}"
        row[column] = "" if value is None else value
    return row


def _break(rng: random.Random, line: dict) -> dict:
    bad = dict(line)
    defect = rng.choice(["sku", "quantity", "price", "overship"])
    if defect == "sku":
        bad["sku"] = None
    elif defect == "quantity":
        bad["quantity_ordered"] = "n/a"
    elif defect == "price":
        bad["unit_price"] = -line["unit_price"]
    else:
        bad["quantity_shipped"] = line["quantity_ordered"] + 5
        bad["shipped_date"] = line["order_date"]
    return bad


def _write(path: Path, supplier: str, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if supplier == "carewell":
        path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
        return
    buffer = io.StringIO()
    writer = csv.DictWriter(
        buffer, list(rows[0]), delimiter="|" if supplier == "pulse" else ",", lineterminator="\n"
    )
    writer.writeheader()
    writer.writerows(rows)
    path.write_text(buffer.getvalue(), encoding="utf-8")


def generate(output: Path, orders_per_week: int = 15, seed: int = 11) -> None:
    rng = random.Random(seed)
    for supplier, (late, short) in SUPPLIERS.items():
        waiting: list[dict] = []
        number = 1
        for week in range(WEEKS):
            file_date = FIRST_WEEK + timedelta(weeks=week)
            shipped = [line for line in waiting if line["shipped_date"] <= file_date]
            waiting = [line for line in waiting if line["shipped_date"] > file_date]
            lines = list(shipped)
            for _ in range(orders_per_week):
                order_date = file_date - timedelta(days=rng.randrange(7))
                for line_number in range(1, rng.randint(1, 4) + 1):
                    ordered = rng.randrange(5, 200, 5)
                    sku = rng.choice(list(PRICES))
                    promised = order_date + timedelta(days=rng.randint(5, 12))
                    delay = rng.randint(1, 10) if rng.random() < late else -rng.randint(0, 3)
                    part = rng.uniform(0.5, 0.95) if rng.random() < short else 1
                    done = {
                        "po_number": f"{supplier[:2].upper()}{number:05d}",
                        "line_number": line_number,
                        "sku": sku,
                        "quantity_ordered": ordered,
                        "quantity_shipped": max(1, int(ordered * part)),
                        "unit_price": round(PRICES[sku] * rng.uniform(0.95, 1.08), 2),
                        "order_date": order_date,
                        "promised_date": promised,
                        "shipped_date": promised + timedelta(days=delay),
                    }
                    waiting.append(done)
                    placed = dict(done, quantity_shipped=0, shipped_date=None)
                    lines.append(_break(rng, placed) if rng.random() < 0.02 else placed)
                    if rng.random() < 0.005:
                        lines.append(lines[-1])  # the same row twice in one file
                number += 1
            suffix = "jsonl" if supplier == "carewell" else "csv"
            path = output / f"incoming/supplier={supplier}/{file_date.isoformat()}.{suffix}"
            _write(path, supplier, [_row(supplier, line) for line in lines])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data"))
    generate(parser.parse_args().output)
