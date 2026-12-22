"""
Simulation Transformer

Runs the simulation engine over an existing DataFrame instead of generated
timestamps, so one simulated (or real) dataset can drive another. For example, a
tank's outflow written by one pipeline can feed a pump model in another.
"""

import re
from typing import Any, Dict, List

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from odibi.config import ColumnGeneratorConfig, ScheduledEvent
from odibi.context import EngineContext
from odibi.enums import EngineType
from odibi.utils.logging_context import get_logging_context


class SimulateParams(BaseModel):
    """
    Simulate new columns over existing rows, per entity, in time order.

    Every input row and column is kept. The simulated columns use the same
    generators as `format: simulation` (range, random_walk, derived with
    prev/ema/delay/pid, scheduled_events, ...), and derived expressions can
    reference input columns by name.

    Input timestamps must be evenly spaced at `timestep` within each entity.
    Regularize irregular data upstream (for example with a generated time grid
    and a join) before this step.

    Scenario: Model a pump from a tank's simulated outflow
    ```yaml
    transform:
      steps:
        - function: simulate
          params:
            entity_column: tank_id
            timestamp_column: timestamp
            timestep: 5m
            seed: 7
            columns:
              - name: pump_flow_gpm
                data_type: float
                generator:
                  type: derived
                  expression: "outflow_gpm * 1.02"
              - name: pump_discharge_psi
                data_type: float
                generator:
                  type: derived
                  expression: "40 + 0.0008 * pump_flow_gpm ** 2"
              - name: motor_temp_c
                data_type: float
                generator:
                  type: random_walk
                  start: 55
                  min: 40
                  max: 90
                  volatility: 0.3
    ```

    Limits (v1): Pandas engine only; no chaos and no cross-entity references;
    stateful functions start fresh on every run (state is not carried across
    incremental runs).
    """

    model_config = ConfigDict(extra="forbid")

    entity_column: str = Field(..., description="Column identifying each entity (asset)")
    timestamp_column: str = Field(..., description="Timestamp column of the input rows")
    timestep: str = Field(
        ...,
        description="Expected spacing between rows of an entity, e.g. '3s', '5m', '1h', '1d'",
    )
    seed: int = Field(default=42, description="Random seed for deterministic output")
    columns: List[ColumnGeneratorConfig] = Field(..., description="Columns to simulate")
    scheduled_events: List[ScheduledEvent] = Field(
        default_factory=list, description="Scheduled events applied to simulated columns"
    )


def _validate_input(df: pd.DataFrame, params: SimulateParams, timestamps: pd.Series) -> None:
    for col in (params.entity_column, params.timestamp_column):
        if col not in df.columns:
            raise ValueError(f"simulate: input has no column '{col}'")

    clashes = [c.name for c in params.columns if c.name in df.columns]
    if clashes:
        raise ValueError(
            f"simulate: simulated columns {clashes} already exist in the input. "
            "Rename or drop them first."
        )

    if df[params.entity_column].isna().any():
        raise ValueError(f"simulate: '{params.entity_column}' has null values")
    if timestamps.isna().any():
        raise ValueError(f"simulate: '{params.timestamp_column}' has null values")

    keys = pd.DataFrame({"e": df[params.entity_column].astype(str), "t": timestamps})
    if keys.duplicated().any():
        raise ValueError(
            f"simulate: duplicate ({params.entity_column}, {params.timestamp_column}) rows. "
            "Deduplicate before simulating."
        )


def _parse_timestep(timestep: str) -> pd.Timedelta:
    match = re.match(r"^(\d+)(s|m|h|d)$", timestep)
    if not match or int(match.group(1)) <= 0:
        raise ValueError(
            f"simulate: invalid timestep '{timestep}'. Use <positive number><s|m|h|d>, e.g. '5m'."
        )
    seconds = int(match.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[match.group(2)]
    return pd.Timedelta(seconds, unit="s")


def simulate(context: EngineContext, params: SimulateParams) -> EngineContext:
    """Simulate columns over the input rows (Pandas only)."""
    from odibi.config import SimulationConfig
    from odibi.simulation import SimulationEngine

    if context.engine_type != EngineType.PANDAS:
        raise NotImplementedError(
            f"simulate supports the Pandas engine only (got {context.engine_type}). "
            "Run this node with engine: pandas."
        )

    ctx = get_logging_context()
    df: pd.DataFrame = context.df
    step = _parse_timestep(params.timestep)

    if params.timestamp_column not in df.columns:
        raise ValueError(f"simulate: input has no column '{params.timestamp_column}'")
    timestamps = pd.to_datetime(df[params.timestamp_column], utc=True)
    _validate_input(df, params, timestamps)

    if df.empty:
        out = df.copy()
        for col in params.columns:
            out[col.name] = pd.Series(dtype="object")
        return context.with_df(out)

    entities = df[params.entity_column].astype(str)
    order = pd.DataFrame({"e": entities, "t": timestamps}).sort_values(["e", "t"], kind="stable")
    df = df.loc[order.index].reset_index(drop=True)
    entities = order["e"].reset_index(drop=True)
    timestamps = order["t"].reset_index(drop=True)

    gaps = timestamps.groupby(entities).diff().dropna()
    bad = gaps[gaps != step]
    if not bad.empty:
        first = bad.index[0]
        raise ValueError(
            f"simulate: rows of entity '{entities[first]}' are not spaced at {params.timestep} "
            f"(found a gap of {bad.iloc[0]} before {timestamps[first]}). "
            "Make timestamps consistent upstream, e.g. with a time grid and a join."
        )

    entity_names = sorted(entities.unique())
    override_names = {e for c in params.columns for e in c.entity_overrides}
    config = SimulationConfig(
        scope={
            "start_time": timestamps.min().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "timestep": params.timestep,
            "row_count": 1,
            "seed": params.seed,
        },
        entities={"names": sorted(set(entity_names) | override_names)},
        columns=params.columns,
        scheduled_events=params.scheduled_events,
    )
    engine = SimulationEngine(config)
    if engine.cross_entity_enabled:
        raise ValueError("simulate: cross-entity references are not supported")

    records = df.astype(object).where(df.notna(), None).to_dict("records")
    input_by_entity: Dict[str, List[Any]] = {name: [] for name in entity_names}
    for record, entity, ts in zip(records, entities, timestamps):
        input_by_entity[entity].append((ts.to_pydatetime(), record))

    ctx.debug("simulate starting", entities=len(entity_names), rows=len(df))
    results = engine.simulate_input(input_by_entity)

    out = df.copy()
    simulated = [row for name in entity_names for row in results[name]]
    for col in params.columns:
        values = pd.Series([row[col.name] for row in simulated], index=out.index)
        if col.data_type == "int":
            values = values.astype("Float64").round().astype("Int64")
        out[col.name] = values

    return context.with_df(out)
