from decimal import Decimal

from medallion.silver import clean_transactions

SCHEMA = (
    "transaction_id string, customer_id string, merchant_id string, amount string, "
    "channel string, status string, event_ts string"
)
TS = "2026-03-05T10:00:00.000Z"


def _bronze(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def test_clean_transactions_rejects_invalid_and_duplicates(spark):
    rows = [
        ("TX1", "1", "10", "12.50", "carte", "completed", TS),
        ("TX1", "1", "10", "12.50", "carte", "completed", TS),  # doublon
        ("TX2", "2", "11", None, "carte", "completed", TS),  # montant absent
        ("TX3", "3", "12", "-5.00", "virement", "completed", TS),  # montant négatif
        ("TX4", "4", "13", "abc", "carte", "completed", TS),  # montant non numérique
        ("TX5", "5", "14", "40.00", " CARTE ", "completed", TS),  # libellé à normaliser
        ("TX6", "6", "15", "8.00", "cheque", "completed", TS),  # canal inconnu
    ]
    result = clean_transactions(_bronze(spark, rows))
    assert sorted(r.transaction_id for r in result.collect()) == ["TX1", "TX5"]


def test_clean_transactions_types_and_partition_columns(spark):
    rows = [("TX5", "5", "14", "40.00", " CARTE ", "Completed", TS)]
    row = clean_transactions(_bronze(spark, rows)).collect()[0]
    assert row.channel == "carte"
    assert row.status == "completed"
    assert row.amount == Decimal("40.00")
    assert str(row.tx_date) == "2026-03-05"
    assert row.tx_month == "2026-03"
