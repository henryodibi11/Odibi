"""Tests for the simulate transformer (simulation over existing rows)."""

import pandas as pd
import pytest
import yaml

from odibi.context import EngineContext, PandasContext
from odibi.enums import EngineType
from odibi.pipeline import PipelineManager
from odibi.transformers.simulation import SimulateParams, simulate


def _ctx(df, state=None):
    ctx = EngineContext(context=PandasContext(), df=df, engine_type=EngineType.PANDAS)
    ctx.state = state
    return ctx


def _params(**params):
    params.setdefault("entity_column", "asset")
    params.setdefault("timestamp_column", "ts")
    params.setdefault("timestep", "5m")
    return SimulateParams(**params)


def _run(df, **params):
    return simulate(_ctx(df), _params(**params)).df


def _run_incremental(df, state, **params):
    ctx = _ctx(df, state)
    out = simulate(ctx, _params(incremental=True, **params)).df
    return out, ctx._state_out["value"]


def _derived(name, expression, data_type="float"):
    return {
        "name": name,
        "data_type": data_type,
        "generator": {"type": "derived", "expression": expression},
    }


WALK = {
    "name": "temp",
    "data_type": "float",
    "generator": {"type": "random_walk", "start": 50, "min": 0, "max": 100, "volatility": 2},
}


def _inputs():
    # Unsorted on purpose: B first, then A's rows in reverse time order.
    return pd.DataFrame(
        {
            "asset": ["B", "A", "A"],
            "ts": ["2026-01-01T00:00:00Z", "2026-01-01T00:05:00Z", "2026-01-01T00:00:00Z"],
            "inflow": [0.0, 1.0, 5.0],
            "outflow": [10.0, 4.0, 3.0],
            "note": [None, "x", "y"],
        }
    )


def test_expressions_use_input_columns_with_per_entity_state():
    out = _run(
        _inputs(),
        columns=[
            _derived("level", "prev('level', 100) + inflow - outflow"),
            _derived("out_prev", "prev('outflow', -1)"),
        ],
    )

    assert out["asset"].tolist() == ["A", "A", "B"]
    assert out["level"].tolist() == [102.0, 99.0, 90.0]
    assert out["out_prev"].tolist() == [-1.0, 3.0, -1.0]
    assert out["note"].tolist() == ["y", "x", None]
    assert list(out.columns) == ["asset", "ts", "inflow", "outflow", "note", "level", "out_prev"]


def test_entity_output_does_not_depend_on_other_entities():
    both = _run(_inputs(), seed=3, columns=[WALK])
    again = _run(_inputs(), seed=3, columns=[WALK])
    only_a = _run(_inputs().query("asset == 'A'"), seed=3, columns=[WALK])

    pd.testing.assert_frame_equal(both, again)
    assert both["temp"].iloc[:2].tolist() == only_a["temp"].tolist()
    assert both["temp"].iloc[0] != both["temp"].iloc[2]


def test_int_columns_are_nullable_integers():
    out = _run(_inputs(), columns=[_derived("rpm", "inflow * 1.6", "int")])
    assert str(out["rpm"].dtype) == "Int64"
    assert out["rpm"].tolist() == [8, 2, 0]


@pytest.mark.parametrize(
    "df, columns, match",
    [
        (
            _inputs().assign(
                ts=["2026-01-01T00:00:00Z", "2026-01-01T00:15:00Z", "2026-01-01T00:05:00Z"]
            ),
            [_derived("y", "inflow")],
            "not spaced at 5m",
        ),
        (
            _inputs().assign(ts=["2026-01-01T00:00:00Z"] * 3),
            [_derived("y", "inflow")],
            "duplicate",
        ),
        (_inputs(), [_derived("outflow", "inflow")], "already exist"),
        (
            _inputs().assign(ts=[None, "2026-01-01T00:05:00Z", "2026-01-01T00:00:00Z"]),
            [_derived("y", "inflow")],
            "null",
        ),
    ],
)
def test_rejects_invalid_input(df, columns, match):
    with pytest.raises(ValueError, match=match):
        _run(df, columns=columns)


def test_unsupported_options_are_rejected_not_ignored():
    with pytest.raises(ValueError, match="chaos"):
        _run(_inputs(), columns=[_derived("y", "inflow")], chaos={"outlier_rate": 0.1})


STATEFUL = [
    WALK,
    {
        "name": "noise",
        "data_type": "float",
        "null_rate": 0.3,
        "generator": {"type": "range", "min": 0, "max": 1},
    },
    {"name": "n", "data_type": "int", "generator": {"type": "sequential", "start": 1}},
    _derived("level", "prev('level', 100) + inflow - temp / 10"),
    _derived("smooth", "ema('inflow', 0.3)"),
    _derived("lagged", "delay('inflow', 2, -1)"),
    _derived("idx", "_row_index", "int"),
]


def _series(entities=("A", "B"), periods=12):
    ts = pd.date_range("2026-01-01", periods=periods, freq="5min", tz="UTC")
    return pd.DataFrame(
        [
            {"asset": e, "ts": t, "inflow": float(i % 5 + len(e))}
            for e in entities
            for i, t in enumerate(ts)
        ]
    )


def _between(df, start, end):
    return df[
        (df["ts"] >= df["ts"].min() + pd.Timedelta(5 * start, unit="min"))
        & (df["ts"] < df["ts"].min() + pd.Timedelta(5 * end, unit="min"))
    ]


def test_recurring_events_cover_the_whole_batch_and_resume():
    full = _series(("A",), 7)
    params = dict(
        columns=[_derived("power", "100.0")],
        scheduled_events=[
            dict(
                type="forced_value",
                entity="A",
                column="power",
                value=0,
                start_time="2026-01-01T00:05:00Z",
                recurrence="15m",
                duration="1m",
            )
        ],
    )
    expected = [100, 0, 100, 100, 0, 100, 100]
    assert _run(full, **params).power.tolist() == expected
    first, state = _run_incremental(full.iloc[:3], None, **params)
    second, _ = _run_incremental(full, state, **params)
    assert pd.concat([first, second]).power.tolist() == expected


def test_batches_give_the_same_rows_as_one_run():
    full = _series()
    expected = _run(full, seed=9, columns=STATEFUL)

    state, parts = None, []
    for start, end in [(0, 5), (5, 6), (6, 12)]:
        out, state = _run_incremental(_between(full, start, end), state, seed=9, columns=STATEFUL)
        parts.append(out)
    batched = pd.concat(parts).sort_values(["asset", "ts"], kind="stable").reset_index(drop=True)

    pd.testing.assert_frame_equal(batched, expected)
    assert state["entities"]["A"]["rows_done"] == 12


def test_rows_already_simulated_are_skipped():
    full = _series()
    first, state = _run_incremental(_between(full, 0, 6), None, seed=9, columns=STATEFUL)
    # The second run reads the whole history again, as a pipeline reading a full table would.
    second, _ = _run_incremental(full, state, seed=9, columns=STATEFUL)

    assert len(second) == 12
    assert second["ts"].min() == full["ts"].min() + pd.Timedelta(30, unit="min")
    expected = _run(full, seed=9, columns=STATEFUL)
    combined = pd.concat([first, second]).sort_values(["asset", "ts"], kind="stable")
    pd.testing.assert_frame_equal(combined.reset_index(drop=True), expected)


def test_gap_after_saved_state_fails():
    full = _series()
    _, state = _run_incremental(_between(full, 0, 4), None, columns=STATEFUL)
    with pytest.raises(ValueError, match="last row simulated in an earlier run"):
        _run_incremental(_between(full, 5, 8), state, columns=STATEFUL)


def test_changed_timestep_fails_instead_of_mixing_state():
    full = _series()
    _, state = _run_incremental(_between(full, 0, 4), None, columns=STATEFUL)
    with pytest.raises(ValueError, match="does not match"):
        _run_incremental(_between(full, 4, 8), state, timestep="10m", columns=STATEFUL)


def test_new_entity_starts_fresh_and_others_keep_their_state():
    _, state = _run_incremental(_series(("A",), 6), None, seed=4, columns=STATEFUL)
    later = _series(("A", "C"), 12)
    second, state = _run_incremental(later, state, seed=4, columns=STATEFUL)

    c_alone = _run(_series(("C",), 12), seed=4, columns=STATEFUL)
    pd.testing.assert_frame_equal(second[second["asset"] == "C"].reset_index(drop=True), c_alone)
    assert sorted(state["entities"]) == ["A", "C"]


def test_polars_matches_pandas():
    pl = pytest.importorskip("polars")
    full = _series()
    expected = _run(full, seed=9, columns=STATEFUL)
    ctx = EngineContext(
        context=PandasContext(), df=pl.from_pandas(full), engine_type=EngineType.SPARK
    )
    out = simulate(ctx, _params(seed=9, columns=STATEFUL)).df
    assert isinstance(out, pl.DataFrame)
    pd.testing.assert_frame_equal(out.to_pandas(), expected, check_dtype=False)


def _tank_pump_project(base, pump_path):
    tank_read = {
        "connection": None,
        "format": "simulation",
        "options": {
            "simulation": {
                "scope": {
                    "start_time": "2026-01-01T00:00:00Z",
                    "timestep": "3m",
                    "row_count": 4,
                    "seed": 1,
                },
                "entities": {"names": ["T1", "T2"]},
                "columns": [
                    {
                        "name": "tank_id",
                        "data_type": "string",
                        "generator": {"type": "constant", "value": "{entity_id}"},
                    },
                    {
                        "name": "timestamp",
                        "data_type": "timestamp",
                        "generator": {"type": "timestamp"},
                    },
                    {
                        "name": "outflow_gpm",
                        "data_type": "float",
                        "generator": {"type": "range", "min": 100, "max": 200},
                    },
                ],
            }
        },
        "incremental": {"mode": "stateful", "column": "timestamp"},
    }
    pump_step = {
        "function": "simulate",
        "params": {
            "entity_column": "tank_id",
            "timestamp_column": "timestamp",
            "timestep": "3m",
            "incremental": True,
            "columns": [
                _derived("pump_flow_gpm", "outflow_gpm * 1.02"),
                _derived("total_gal", "prev('total_gal', 0) + pump_flow_gpm * 3"),
            ],
        },
    }
    lake = {"connection": "lake", "format": "csv", "mode": "append"}
    return {
        "project": "p",
        "engine": "pandas",
        "connections": {"lake": {"type": "local", "base_path": str(base)}},
        "story": {"connection": "lake", "path": "stories/"},
        "system": {"connection": "lake", "async_derived_updates": False},
        "retry": {"enabled": True, "max_attempts": 2, "backoff": "constant"},
        "pipelines": [
            {
                "pipeline": "tank",
                "nodes": [
                    {"name": "tank", "read": tank_read, "write": {**lake, "path": "tank.csv"}}
                ],
            },
            {
                "pipeline": "pump",
                "nodes": [
                    {
                        "name": "pump",
                        "read": {"connection": "lake", "format": "csv", "path": "tank.csv"},
                        "transform": {"steps": [pump_step]},
                        "write": {**lake, "path": pump_path},
                    }
                ],
            },
        ],
    }


def test_incremental_pump_continues_from_tank_and_survives_failed_write(tmp_path, monkeypatch):
    """The pump re-reads the whole tank table each run, appends only new rows, and a
    failed write leaves its state where it was."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "blocker").write_text("not a directory")
    for pipeline, pump_path, should_fail in [
        ("tank", "ok/pump.csv", False),
        ("pump", "ok/pump.csv", False),
        ("tank", "ok/pump.csv", False),
        ("pump", "blocker/pump.csv", True),
        ("pump", "ok/pump.csv", False),
    ]:
        (tmp_path / "p.yaml").write_text(yaml.safe_dump(_tank_pump_project(tmp_path, pump_path)))
        result = PipelineManager.from_yaml(str(tmp_path / "p.yaml")).run(pipeline)
        assert bool(result.failed) is should_fail, pipeline

    tank_df = pd.read_csv(tmp_path / "tank.csv")
    pump_df = pd.read_csv(tmp_path / "ok" / "pump.csv")
    assert len(tank_df) == len(pump_df) == 16
    assert not pump_df.duplicated(["tank_id", "timestamp"]).any()
    for _, group in pump_df.sort_values("timestamp").groupby("tank_id"):
        flows = group["outflow_gpm"] * 1.02
        assert group["pump_flow_gpm"].tolist() == pytest.approx(flows.tolist())
        assert group["total_gal"].tolist() == pytest.approx((flows * 3).cumsum().tolist())
