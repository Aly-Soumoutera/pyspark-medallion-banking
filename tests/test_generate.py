from medallion.generate import generate_customers, generate_transactions


def test_generate_transactions_contains_injected_defects(spark):
    df = generate_transactions(spark, n_rows=2_000, n_customers=100, n_merchants=10)
    assert df.count() > 2_000  # doublons injectés
    assert df.select("transaction_id").distinct().count() == 2_000
    assert df.filter("amount IS NULL OR amount <= 0").count() > 0


def test_generate_customers_has_expected_ids(spark):
    df = generate_customers(spark, 50)
    assert df.count() == 50
    assert df.agg({"customer_id": "max"}).collect()[0][0] == 50
