import os
import sys

import pytest

os.environ["PYSPARK_PYTHON"] = sys.executable          # même Python côté driver et workers
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "collector"))


@pytest.fixture(scope="session")
def spark():
    """Spark local SANS Delta ni Kafka : suffisant pour tester les transformations pures."""
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[2]")
        .appName("bikeflow-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
