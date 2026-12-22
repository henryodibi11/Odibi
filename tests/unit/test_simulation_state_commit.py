"""Incremental simulation state commits only with a successful write."""

import pandas as pd
import yaml

from odibi.pipeline import PipelineManager


def _project(base, out_path):
    return {
        "project": "p",
        "engine": "pandas",
        "connections": {"out": {"type": "local", "base_path": str(base)}},
        "story": {"connection": "out", "path": "stories/"},
        "system": {"connection": "out", "async_derived_updates": False},
        "retry": {"enabled": True, "max_attempts": 3, "backoff": "constant"},
        "pipelines": [
            {
                "pipeline": "sim",
                "nodes": [
                    {
                        "name": "counter",
                        "read": {
                            "connection": None,
                            "format": "simulation",
                            "options": {
                                "simulation": {
                                    "scope": {
                                        "start_time": "2026-01-01T00:00:00Z",
                                        "timestep": "1m",
                                        "row_count": 3,
                                        "seed": 1,
                                    },
                                    "entities": {"names": ["E1"]},
                                    "columns": [
                                        {
                                            "name": "ts",
                                            "data_type": "timestamp",
                                            "generator": {"type": "timestamp"},
                                        },
                                        {
                                            "name": "n",
                                            "data_type": "float",
                                            "generator": {
                                                "type": "derived",
                                                "expression": "prev('n', 0) + 1",
                                            },
                                        },
                                    ],
                                }
                            },
                            "incremental": {"mode": "stateful", "column": "ts"},
                        },
                        "write": {
                            "connection": "out",
                            "format": "csv",
                            "path": out_path,
                            "mode": "append",
                        },
                    }
                ],
            }
        ],
    }


def test_failed_write_does_not_advance_simulation_state(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "blocker").write_text("not a directory")
    for out_path, should_fail in [
        ("ok/out.csv", False),
        ("blocker/out.csv", True),
        ("ok/out.csv", False),
    ]:
        (tmp_path / "p.yaml").write_text(yaml.safe_dump(_project(tmp_path, out_path)))
        result = PipelineManager.from_yaml(str(tmp_path / "p.yaml")).run("sim")
        assert bool(result.failed) is should_fail

    df = pd.read_csv(tmp_path / "ok" / "out.csv")
    assert df["n"].tolist() == [1, 2, 3, 4, 5, 6]
    assert df["ts"].tolist()[3] == "2026-01-01T00:03:00Z"
