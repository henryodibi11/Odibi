"""Tests for the simulate transformer (simulation over existing rows)."""

import pandas as pd
import pytest
import yaml

from odibi.context import EngineContext, PandasContext
from odibi.enums import EngineType
from odibi.pipeline import PipelineManager
from odibi.transformers.simulation import SimulateParams, simulate


def _run(df, engine_type=EngineType.PANDAS, **params):
    params.setdefault("entity_column", "asset")
    params.setdefault("timestamp_column", "ts")
    params.setdefault("timestep", "5m")
    ctx = EngineContext(context=PandasContext(), df=df, engine_type=engine_type)
    return simulate(ctx, SimulateParams(**params)).df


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


def test_non_pandas_engine_fails_clearly():
    with pytest.raises(NotImplementedError, match="Pandas engine only"):
        _run(_inputs(), engine_type=EngineType.SPARK, columns=[_derived("y", "inflow")])


def _node(name, read, write, transform=None):
    node = {"name": name, "read": read, "write": write}
    if transform:
        node["transform"] = {"steps": transform}
    return node


def test_tank_output_drives_pump_simulation_in_second_pipeline(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    tank = {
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
    }
    pump_step = {
        "function": "simulate",
        "params": {
            "entity_column": "tank_id",
            "timestamp_column": "timestamp",
            "timestep": "3m",
            "columns": [
                _derived("pump_flow_gpm", "outflow_gpm * 1.02"),
                _derived("total_gal", "prev('total_gal', 0) + pump_flow_gpm * 3"),
            ],
        },
    }
    project = {
        "project": "p",
        "engine": "pandas",
        "connections": {"lake": {"type": "local", "base_path": str(tmp_path)}},
        "story": {"connection": "lake", "path": "stories/"},
        "system": {"connection": "lake", "async_derived_updates": False},
        "pipelines": [
            {
                "pipeline": "tank",
                "nodes": [
                    _node(
                        "tank",
                        tank,
                        {
                            "connection": "lake",
                            "format": "parquet",
                            "path": "tank.parquet",
                            "mode": "overwrite",
                        },
                    )
                ],
            },
            {
                "pipeline": "pump",
                "nodes": [
                    _node(
                        "pump",
                        {"connection": "lake", "format": "parquet", "path": "tank.parquet"},
                        {
                            "connection": "lake",
                            "format": "parquet",
                            "path": "pump.parquet",
                            "mode": "overwrite",
                        },
                        [pump_step],
                    )
                ],
            },
        ],
    }
    (tmp_path / "p.yaml").write_text(yaml.safe_dump(project))
    for pipeline in ("tank", "pump"):
        assert not PipelineManager.from_yaml(str(tmp_path / "p.yaml")).run(pipeline).failed

    tank_df = pd.read_parquet(tmp_path / "tank.parquet")
    pump_df = pd.read_parquet(tmp_path / "pump.parquet")
    assert len(pump_df) == len(tank_df) == 8
    for tank_id, group in pump_df.groupby("tank_id"):
        flows = group["outflow_gpm"] * 1.02
        assert group["pump_flow_gpm"].tolist() == pytest.approx(flows.tolist())
        assert group["total_gal"].tolist() == pytest.approx((flows * 3).cumsum().tolist())
