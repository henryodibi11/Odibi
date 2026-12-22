"""Project recipe contracts, including the files readers copy from Pages."""

import argparse
import json
import re
from pathlib import Path

import pandas as pd
import pytest

from odibi.cli.list_cmd import add_explain_parser, add_list_parser, explain_command, list_command
from odibi.recipes import resolve_recipes


def expand(spec, values, **overrides):
    base = {"parameters": spec, "template": {"params": {k: "${recipe." + k + "}" for k in spec}}}
    node = {"name": "n", "recipe": "child", "recipe_vars": values, **overrides}
    config = {
        "recipes": {"base": base, "child": {"extends": "base", "template": {}}},
        "pipelines": [{"nodes": [node]}],
    }
    return resolve_recipes(config)["pipelines"][0]["nodes"][0]["params"]


@pytest.mark.parametrize("value", [0, -1, 1.001, True, "0.5", None, float("nan"), float("inf")])
def test_invalid_override_never_falls_back_to_default(value):
    with pytest.raises(ValueError, match="efficiency"):
        expand(
            {"efficiency": {"type": "float", "gt": 0, "le": 1, "default": 0.8}},
            {"efficiency": value},
        )


def test_required_choices_and_typos():
    spec = {
        "mode": {"type": "string", "allowed": ["auto", "manual"]},
        "speed": {"type": "int", "ge": 0, "lt": 3, "default": 0},
    }
    assert expand(spec, {"mode": "auto"}) == {"mode": "auto", "speed": 0}
    for values, error in [
        ({}, "required"),
        ({"mode": "other"}, "allowed"),
        ({"mode": "auto", "speeed": 1}, "speeed"),
        ({"mode": "auto", "speed": 3}, "speed"),
    ]:
        with pytest.raises(ValueError, match=error):
            expand(spec, values)


@pytest.mark.parametrize(
    "spec",
    [
        {"type": "bool", "default": 1},
        {"type": "float", "gt": 0, "default": 0},
        {"type": "int", "allowed": [True]},
        {"type": "float", "gte": 0},
        {"type": "string", "gt": 0},
    ],
)
def test_invalid_declarations_fail_even_if_unused(spec):
    with pytest.raises(ValueError, match="base"):
        expand({"variable": spec}, {})


def test_node_list_edits_after_substitution():
    items = [{"name": "a", "n": 1}, {"name": "b", "n": 2}]
    spec = {"items": {"type": "list", "default": items}}
    edit = {"$patch": {"b": {"n": 3}}, "$append": [{"name": "c"}]}
    assert expand(spec, {}, params={"items": edit})["items"] == [
        items[0],
        {"name": "b", "n": 3},
        {"name": "c"},
    ]
    assert expand(spec, {}, params={"items": []})["items"] == []
    assert items[1]["n"] == 2
    for bad in [
        {"$patch": {"missing": {}}},
        {"$patch": {"a": {"name": "b"}}},
        {"$append": "bad"},
        {"$by": "name"},
    ]:
        with pytest.raises(ValueError):
            expand(spec, {}, params={"items": bad})
    with pytest.raises(ValueError, match="exactly one"):
        expand(spec, {"items": items * 2}, params={"items": edit})


def test_project_discovery_does_not_print_substituted_values(tmp_path, capsys, monkeypatch):
    monkeypatch.setenv("DEMO_VALUE", "private-example")
    (tmp_path / "defs.yaml").write_text("""recipes:
  parent:
    parameters:
      speed: {type: int, gt: 0}
      label: {type: string, default: "${DEMO_VALUE}"}
    template: {params: {label: "${DEMO_VALUE}"}}
  variant: {extends: parent, template: {}}
""")
    project = tmp_path / "project.yaml"
    project.write_text("imports: [defs.yaml]")
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers()
    add_list_parser(subs)
    add_explain_parser(subs)
    assert (
        list_command(
            parser.parse_args(["list", "recipes", "--format", "json", "--config", str(project)])
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "private-example" not in out
    params = next(row for row in json.loads(out) if row["name"] == "variant")["parameters"]
    assert params["speed"] == {"type": "int", "gt": 0, "required": True}
    assert not params["label"]["required"]
    assert (
        explain_command(
            parser.parse_args(["explain", "recipe", "variant", "--config", str(project)])
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "speed" in out and "private-example" not in out


def test_pages_pump_tutorial(tmp_path, monkeypatch):
    from odibi.pipeline import PipelineManager

    doc = Path(__file__).resolve().parents[2] / "docs/simulation/equipment_recipes.md"
    monkeypatch.chdir(tmp_path)
    files = dict(
        re.findall(
            r'```(?:yaml|csv) title="([\w.]+)"\n(.*?)```', doc.read_text(encoding="utf-8"), re.S
        )
    )
    assert set(files) == {"pumps.yaml", "project.yaml", "flow.csv"}
    for name, body in files.items():
        (tmp_path / name).write_text(body, encoding="utf-8")
    result = PipelineManager.from_yaml(str(tmp_path / "project.yaml")).run("water")
    assert not result.failed
    standard = pd.read_csv("standard.csv")
    boosted = pd.read_csv("boosted.csv")
    assert "differential_kpa" not in standard
    assert standard.shaft_kw.tolist() == pytest.approx([10.21875, 5.109375, 10.21875])
    assert boosted.shaft_kw.tolist() == pytest.approx([26.16, 13.08, 6.54])
    assert boosted.differential_kpa.tolist() == pytest.approx([588.6] * 3)
