import os

import pytest

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")


@pytest.fixture(scope="session")
def spark(request, tmp_path_factory):
    """Use Iceberg when its tests are selected, and plain Spark otherwise."""
    from pyspark.sql import SparkSession

    from run_local import local_spark

    if any(item.get_closest_marker("iceberg") for item in request.session.items):
        session = local_spark(tmp_path_factory.mktemp("warehouse"))
    else:
        session = (
            SparkSession.builder.master("local[2]")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    yield session
    session.stop()
