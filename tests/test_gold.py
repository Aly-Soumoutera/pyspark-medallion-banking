from datetime import date
from decimal import Decimal

from medallion.gold import category_monthly, customer_360, daily_kpis

SCHEMA = (
    "customer_id long, segment string, category string, amount decimal(14,2), "
    "status string, tx_date date, tx_month string"
)
DAY = date(2026, 3, 1)


def _enriched(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def _row(customer_id, amount, status="completed", category="sante"):
    return (customer_id, "particulier", category, Decimal(amount), status, DAY, "2026-03")


def test_daily_kpis_ignores_rejected_transactions(spark):
    rows = [_row(1, "10.00"), _row(2, "30.00"), _row(3, "99.00", status="rejected")]
    result = daily_kpis(_enriched(spark, rows)).collect()[0]
    assert result.nb_transactions == 2
    assert result.total_amount == Decimal("40.00")
    assert result.nb_customers == 2


def test_category_monthly_shares_sum_to_100(spark):
    rows = [_row(1, "75.00", category="sante"), _row(2, "25.00", category="voyage")]
    shares = {r.category: r.share_pct for r in category_monthly(_enriched(spark, rows)).collect()}
    assert float(shares["sante"]) == 75.0
    assert float(shares["voyage"]) == 25.0


def test_customer_360_ranks_and_flags_top_customer(spark):
    rows = [_row(1, "100.00"), _row(2, "50.00"), _row(3, "10.00")]
    result = {r.customer_id: r for r in customer_360(_enriched(spark, rows)).collect()}
    assert result[1].rank_in_segment == 1
    assert result[3].rank_in_segment == 3
    assert result[1].is_high_value is True
    assert result[3].is_high_value is False
