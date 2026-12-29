import json
from datetime import date
from decimal import Decimal

import pytest

from build_lakehouse import (
    AUDIT,
    ORDER_LINES,
    category_spend,
    check_nothing_lost,
    latest_version,
    read_since,
    supplier_scorecard,
)


def line(line_id, supplier="northmed", **changes):
    row = {
        "order_line_id": line_id,
        "supplier_id": supplier,
        "po_number": "PO1",
        "line_number": 1,
        "sku": "MS-1001",
        "quantity_ordered": 10,
        "quantity_shipped": 10,
        "unit_price": Decimal("2.00"),
        "order_date": date(2026, 1, 5),
        "promised_date": date(2026, 1, 12),
        "shipped_date": date(2026, 1, 12),
        "file_date": date(2026, 1, 18),
        "source_file": "a",
    }
    return tuple((row | changes).values())


def test_latest_version_wins(spark):
    rows = [
        line("1", file_date=date(2026, 1, 18), quantity_shipped=10),
        line("1", file_date=date(2026, 1, 11), quantity_shipped=0),
    ]
    result = latest_version(spark.createDataFrame(rows, ORDER_LINES)).collect()
    assert [row.quantity_shipped for row in result] == [10]


def test_scorecard_measures_delivery(spark):
    february = {"order_date": date(2026, 2, 2), "promised_date": date(2026, 2, 9)}
    rows = [
        line("1"),
        line("2", shipped_date=date(2026, 1, 13), quantity_shipped=5),  # late and short
        line("3", shipped_date=None, quantity_shipped=0),  # still open
        line("4", shipped_date=date(2026, 2, 9), **february),
        line("5", supplier="pulse"),
    ]
    result = {
        (row.supplier_id, row.order_month.month): row
        for row in supplier_scorecard(spark.createDataFrame(rows, ORDER_LINES)).collect()
    }
    january = result["northmed", 1]
    assert (january.order_lines, january.open_lines) == (3, 1)
    assert (january.on_time_pct, january.fill_rate_pct) == (50.0, 75.0)
    assert january.shipped_value == Decimal("30.00")
    assert january.on_time_change is None
    assert result["northmed", 2].on_time_change == 50.0
    assert (result["pulse", 1].on_time_rank, january.on_time_rank) == (1, 2)


def test_unknown_products_keep_their_spend(spark):
    lines = spark.createDataFrame([line("1"), line("2", sku="NEW")], ORDER_LINES)
    products = spark.createDataFrame(
        [("MS-1001", "Gloves", "PPE")], "sku string, n string, category string"
    )
    result = {row.category: row.shipped_value for row in category_spend(lines, products).collect()}
    assert result == {"PPE": Decimal("20.00"), "Unknown": Decimal("20.00")}


def test_lost_rows_and_missing_audits_stop_the_job(spark):
    lines = spark.createDataFrame([line("1"), line("2")], ORDER_LINES)

    def audit(*rows):
        return spark.createDataFrame([(f, date(2026, 1, 18), n) for f, n in rows], AUDIT)

    check_nothing_lost(lines, audit(("a", 2), ("all_rejected", 0)))
    for wrong in (audit(("a", 3)), audit(("a", 2), ("b", 1)), audit(("b", 0))):
        with pytest.raises(ValueError, match="do not match"):
            check_nothing_lost(lines, wrong)


def test_since_skips_older_files(spark, tmp_path):
    for day in ("2026-01-04", "2026-01-11"):
        folder = tmp_path / f"file_date={day}"
        folder.mkdir()
        record = {"source_file": day, "file_date": day, "rows_accepted": 1}
        (folder / "northmed.json").write_text(json.dumps(record))
    result = read_since(spark, str(tmp_path), AUDIT, "2026-01-11").collect()
    assert [row.source_file for row in result] == ["2026-01-11"]
    assert len(read_since(spark, str(tmp_path), AUDIT, None).collect()) == 2
