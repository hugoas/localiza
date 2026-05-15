from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("test-bronze")
    .getOrCreate()
)


def test_bronze_exists():

    df = spark.read.parquet(
        "data/bronze/transactions"
    )

    assert df.count() > 0


def test_bronze_columns():

    df = spark.read.parquet(
        "data/bronze/transactions"
    )

    expected_columns = [
        "timestamp",
        "sending_address",
        "receiving_address",
        "amount",
        "transaction_type",
        "location_region",
        "risk_score"
    ]

    for col in expected_columns:
        assert col in df.columns