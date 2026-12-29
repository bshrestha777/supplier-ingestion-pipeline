import json

import pytest

from ingest.normalize import FileError, normalize

HEADER = "po_number,line,sku,qty_ordered,qty_shipped,unit_price,order_date,promised_date,ship_date"
GOOD = "NO1,1,MS-1001,10,10,9.50,2026-01-02,2026-01-09,2026-01-08"


def northmed(*rows):
    return normalize("\n".join([HEADER, *rows]), "northmed", "2026-01-11", "file.csv")


def test_three_formats_give_the_same_row():
    carewell = json.dumps(
        {
            "purchaseOrder": "NO1",
            "lineNumber": 1,
            "itemCode": "MS-1001",
            "orderedQty": 10,
            "shippedQty": 10,
            "unitPrice": "9.50",
            "orderedOn": "01/02/2026",
            "promisedOn": "01/09/2026",
            "shippedOn": "01/08/2026",
        }
    )
    pulse = (
        "PO|LINE|ITEM|ORD_QTY|SHP_QTY|PRICE_CENTS|ORD_DT|PROM_DT|SHP_DT\n"
        "NO1|1|MS-1001|10|10|950|02-Jan-2026|09-Jan-2026|08-Jan-2026"
    )
    results = [
        northmed(GOOD)[0],
        normalize(carewell, "carewell", "2026-01-11", "file.csv")[0],
        normalize(pulse, "pulse", "2026-01-11", "file.csv")[0],
    ]
    for rows in results:
        rows[0].pop("supplier_id")
        rows[0].pop("order_line_id")
    assert results[0] == results[1] == results[2]
    assert results[0][0]["unit_price"] == "9.50"
    assert results[0][0]["shipped_date"] == "2026-01-08"


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        ("NO1,1,,10,10,9.5,2026-01-02,2026-01-09,2026-01-08", "missing_sku"),
        ("NO1,1,MS-1001,10,10,9.5,02/01/2026,2026-01-09,2026-01-08", "invalid_date"),
        ("NO1,1,MS-1001,ten,10,9.5,2026-01-02,2026-01-09,2026-01-08", "invalid_number"),
        ("NO1,1,MS-1001,10,10,NaN,2026-01-02,2026-01-09,2026-01-08", "invalid_number"),
        ("NO1,1,MS-1001,0,0,9.5,2026-01-02,2026-01-09,", "invalid_quantity"),
        ("NO1,1,MS-1001,10,11,9.5,2026-01-02,2026-01-09,2026-01-08", "shipped_more_than_ordered"),
        ("NO1,1,MS-1001,10,10,-9.5,2026-01-02,2026-01-09,2026-01-08", "negative_price"),
        ("NO1,1,MS-1001,10,10,9.5,2026-01-02,2026-01-09,2026-01-01", "shipped_before_ordered"),
        ("NO1,1,MS-1001,10,10,9.5,2026-01-02,2026-01-09,", "incomplete_shipment"),
    ],
)
def test_bad_rows_are_rejected_with_a_reason(row, reason):
    accepted, rejected = northmed(row)
    assert accepted == []
    assert [item["reason"] for item in rejected] == [reason]


def test_one_bad_row_does_not_stop_the_others():
    accepted, rejected = northmed(GOOD, GOOD, GOOD.replace("NO1", "NO2"))
    assert [row["po_number"] for row in accepted] == ["NO1", "NO2"]
    assert rejected[0]["reason"] == "duplicate_in_file"
    assert rejected[0]["row_number"] == 2


@pytest.mark.parametrize(
    ("text", "supplier", "message"),
    [
        (HEADER.replace("sku", "item") + "\n" + GOOD, "northmed", "missing columns"),
        (HEADER, "northmed", "no rows"),
        ("{broken", "carewell", "invalid JSON"),
        (GOOD, "unknown", "no contract"),
    ],
)
def test_unusable_files_raise(text, supplier, message):
    with pytest.raises(FileError, match=message):
        normalize(text, supplier, "2026-01-11", "file")
