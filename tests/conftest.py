import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[1]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false").getOrCreate())