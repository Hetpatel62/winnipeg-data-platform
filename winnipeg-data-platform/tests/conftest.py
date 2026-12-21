import os
import shutil
import tempfile

import pytest

_tmp = tempfile.mkdtemp(prefix="wdp-test-")           # isolate test data BEFORE src.common.config is imported
os.environ["WDP_DATA"] = os.path.join(_tmp, "data")
os.environ["WDP_WAREHOUSE"] = os.path.join(_tmp, "warehouse")
os.environ["WDP_REPORTS"] = os.path.join(_tmp, "reports")
os.environ["PIPELINE_ENV"] = "test"

HAS_JAVA = shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark():
    if not HAS_JAVA:
        pytest.skip("Java not installed; integration tests need Java 11/17/21")
    from src.common.spark_session import get_spark
    s = get_spark("wdp-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
    shutil.rmtree(_tmp, ignore_errors=True)
