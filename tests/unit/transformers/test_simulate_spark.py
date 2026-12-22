"""Compare real Spark entity groups with Pandas in a clean Python process."""

import subprocess
import sys

import pandas as pd
import pytest

from odibi.context import EngineContext, PandasContext
from odibi.enums import EngineType
from odibi.transformers.simulation import simulate
from tests.unit.transformers.test_simulate import (
    STATEFUL,
    _between,
    _params,
    _run,
    _series,
)

pytestmark = pytest.mark.extras

SIMULATED = [c["name"] for c in STATEFUL]


def test_spark_simulation_parity():
    # Catalog tests replace pyspark.sql in sys.modules during collection. Only a
    # fresh interpreter guarantees that both the driver and workers use real Spark.
    pytest.importorskip("pyspark")
    subprocess.run(
        [sys.executable, "-m", "tests.unit.transformers.test_simulate_spark"],
        check=True,
        timeout=180,
    )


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


def _check_spark_matches_pandas_including_nulls(spark):
    full = _series()
    expected = _run(full, seed=9, columns=STATEFUL)
    actual, _ = _spark_run(spark, full, seed=9, columns=STATEFUL)

    assert actual["noise"].isna().sum() == expected["noise"].isna().sum() > 0
    pd.testing.assert_frame_equal(_comparable(actual), _comparable(expected), check_dtype=False)


def _check_spark_batches_match_one_pandas_run(spark):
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


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        _check_spark_matches_pandas_including_nulls(session)
        _check_spark_batches_match_one_pandas_run(session)
    finally:
        session.stop()
