"""simulate on Spark runs one entity per task and must match the Pandas result."""

import pandas as pd
import pytest

pytest.importorskip("pyspark")

try:
    from pyspark.sql import SparkSession  # noqa: E402
except ImportError:  # pragma: no cover - CI runners ship pyspark with unimportable symbols
    SparkSession = None  # type: ignore[assignment]

from odibi.context import EngineContext, PandasContext  # noqa: E402
from odibi.enums import EngineType  # noqa: E402
from odibi.transformers.simulation import simulate  # noqa: E402
from tests.engine.engine_session_guard import usable_spark_session  # noqa: E402
from tests.unit.transformers.test_simulate import (  # noqa: E402
    STATEFUL,
    _between,
    _params,
    _run,
    _series,
)

pytestmark = pytest.mark.extras

SIMULATED = [c["name"] for c in STATEFUL]


@pytest.fixture(scope="module")
def spark():
    if SparkSession is None:
        pytest.skip("pyspark.sql symbols are not importable in this environment")
    usable_spark_session(SparkSession)
    try:
        session = (
            SparkSession.builder.master("local[2]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
    except Exception as e:  # pragma: no cover - no JVM
        pytest.skip(f"Spark could not start in this environment: {e}")
    yield session
    session.stop()


def _spark_run(spark, pdf, state=None, **params):
    ctx = EngineContext(
        context=PandasContext(), df=spark.createDataFrame(pdf), engine_type=EngineType.SPARK
    )
    ctx.state = state
    out = simulate(ctx, _params(**params)).df
    result = out.toPandas().sort_values(["asset", "idx"]).reset_index(drop=True)
    return result, ctx._state_out.get("value")


def _comparable(df):
    return df[["asset", "inflow", *SIMULATED]].reset_index(drop=True)


def test_spark_matches_pandas_including_nulls(spark):
    full = _series()
    expected = _run(full, seed=9, columns=STATEFUL)
    actual, _ = _spark_run(spark, full, seed=9, columns=STATEFUL)

    assert actual["noise"].isna().sum() == expected["noise"].isna().sum() > 0
    pd.testing.assert_frame_equal(_comparable(actual), _comparable(expected), check_dtype=False)


def test_spark_batches_match_one_pandas_run(spark):
    full = _series()
    expected = _run(full, seed=9, columns=STATEFUL)

    state, parts = None, []
    for start, end in [(0, 5), (5, 12)]:
        out, state = _spark_run(
            spark, _between(full, start, end), state, seed=9, incremental=True, columns=STATEFUL
        )
        parts.append(out)
    batched = pd.concat(parts).sort_values(["asset", "idx"])

    assert sorted(state["entities"]) == ["A", "B"]
    assert state["entities"]["B"]["rows_done"] == 12
    pd.testing.assert_frame_equal(_comparable(batched), _comparable(expected), check_dtype=False)
