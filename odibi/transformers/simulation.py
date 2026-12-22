"""
Simulation Transformer

Runs the simulation engine over an existing DataFrame instead of generated
timestamps, so one simulated (or real) dataset can drive another. For example, a
tank's outflow written by one pipeline can feed a pump model in another.
"""

import json
import re
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from odibi.config import ColumnGeneratorConfig, ScheduledEvent
from odibi.context import EngineContext
from odibi.utils.logging_context import get_logging_context

_STATE_VERSION = 1
_SPARK_STATE_COLUMN = "__odibi_simulate_state"


class SimulateParams(BaseModel):
    """
    Simulate new columns over existing rows, per entity, in time order.

    Each output row keeps its input columns. The simulated columns use the same
    generators as `format: simulation` (range, random_walk, derived with
    prev/ema/delay/pid, scheduled_events, ...), and derived expressions can
    reference input columns by name.

    Input timestamps must be evenly spaced at `timestep` within each entity.
    Regularize irregular data upstream (for example with a generated time grid
    and a join) before this step.

    With `incremental: true`, each entity continues from the state saved by the
    last successful run (in the system catalog's meta_state), rows already
    simulated are skipped, and simulating in batches gives the same rows as one
    big run. Runs on Pandas, Polars and Spark (grouped by entity).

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
            incremental: true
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

    Limits: no chaos and no cross-entity references.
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
    incremental: bool = Field(
        default=False,
        description=(
            "Continue each entity from the state saved by the last successful run "
            "and skip rows at or before its last simulated timestamp"
        ),
    )
    state_key: Optional[str] = Field(
        default=None,
        description=(
            "Key for the saved state in meta_state (default '<node>_simulate_state'). "
            "Set it when one node has several incremental simulate steps."
        ),
    )


def _validate_input(df: pd.DataFrame, params: SimulateParams, timestamps: pd.Series) -> None:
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


def _json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))


def _empty_output(df: pd.DataFrame, params: SimulateParams) -> pd.DataFrame:
    out = df.copy()
    dtypes = {"int": "Int64", "float": "float64"}
    for col in params.columns:
        out[col.name] = pd.Series(dtype=dtypes.get(col.data_type.value, "object"))
    return out


def _simulate_frame(
    df: pd.DataFrame, params: SimulateParams, prior: Dict[str, Dict[str, Any]]
) -> Tuple[pd.DataFrame, Dict[str, Dict[str, Any]], int]:
    """Simulate a Pandas frame.

    Args:
        df: Input rows for one or more entities.
        params: Step parameters.
        prior: Per entity state saved by an earlier run (empty when not incremental).

    Returns:
        The output rows, the new state of each entity that had rows, and the number of
        input rows skipped because an earlier run already simulated them.
    """
    from odibi.config import SimulationConfig
    from odibi.simulation import SimulationEngine

    step = _parse_timestep(params.timestep)
    for col in (params.entity_column, params.timestamp_column):
        if col not in df.columns:
            raise ValueError(f"simulate: input has no column '{col}'")
    df = df.reset_index(drop=True)
    timestamps = pd.to_datetime(df[params.timestamp_column], utc=True)
    _validate_input(df, params, timestamps)

    entities = df[params.entity_column].astype(str)
    order = pd.DataFrame({"e": entities, "t": timestamps}).sort_values(["e", "t"], kind="stable")
    df = df.loc[order.index].reset_index(drop=True)
    entities = order["e"].reset_index(drop=True)
    timestamps = order["t"].reset_index(drop=True)

    # Skip rows an earlier run already simulated.
    last_saved = pd.to_datetime(entities.map(lambda e: prior.get(e, {}).get("last_ts")), utc=True)
    keep = ~(timestamps <= last_saved)
    skipped = int((~keep).sum())
    df = df[keep].reset_index(drop=True)
    entities = entities[keep].reset_index(drop=True)
    timestamps = timestamps[keep].reset_index(drop=True)
    last_saved = last_saved[keep].reset_index(drop=True)

    if df.empty:
        return _empty_output(df, params), {}, skipped

    # Every row must be one timestep after the previous row of its entity, and the
    # first row one timestep after the last row simulated by an earlier run.
    previous = timestamps.groupby(entities).shift().fillna(last_saved)
    gaps = timestamps - previous
    bad = gaps.notna() & (gaps != step)
    if bad.any():
        i = bad.idxmax()
        source = (
            "the last row simulated in an earlier run"
            if pd.isna(timestamps.groupby(entities).shift()[i])
            else "the previous row"
        )
        raise ValueError(
            f"simulate: rows of entity '{entities[i]}' are not spaced at {params.timestep} "
            f"(found a gap of {gaps[i]} between {source} and {timestamps[i]}). "
            "Make timestamps consistent upstream, e.g. with a time grid and a join."
        )

    entity_names = sorted(entities.unique())
    override_names = {e for c in params.columns for e in c.entity_overrides}
    config = SimulationConfig(
        scope={
            "start_time": timestamps.min().isoformat(),
            "timestep": params.timestep,
            "end_time": timestamps.max().isoformat(),
            "seed": params.seed,
        },
        entities={"names": sorted(set(entity_names) | override_names)},
        columns=params.columns,
        scheduled_events=params.scheduled_events,
    )
    saved = {e: prior[e] for e in entity_names if e in prior}
    engine = SimulationEngine(
        config,
        random_walk_state={e: s.get("rw", {}) for e, s in saved.items()},
        scheduled_event_state={e: s.get("se", {}) for e, s in saved.items()},
        entity_state={e: dict(s["entity_state"]) for e, s in saved.items()},
    )
    if engine.cross_entity_enabled:
        raise ValueError("simulate: cross-entity references are not supported")

    records = df.astype(object).where(df.notna(), None).to_dict("records")
    input_by_entity: Dict[str, List[Any]] = {name: [] for name in entity_names}
    for record, entity, ts in zip(records, entities, timestamps):
        input_by_entity[entity].append((ts.to_pydatetime(), record))

    results, progress = engine.simulate_input(input_by_entity, saved)

    out = df.copy()
    simulated = [row for name in entity_names for row in results[name]]
    for col in params.columns:
        values = pd.Series([row[col.name] for row in simulated], index=out.index)
        if col.data_type == "int":
            values = values.astype("Float64").round().astype("Int64")
        out[col.name] = values

    if not params.incremental:
        return out, {}, skipped

    last_ts = timestamps.groupby(entities).max()
    entity_state = engine.get_entity_state_final()
    event_state = engine.get_scheduled_event_final_state()
    new_state = {
        e: _json_safe(
            {
                "last_ts": last_ts[e].isoformat(),
                "rows_done": progress[e]["rows_done"],
                "rng": progress[e]["rng"],
                "rw": engine.random_walk_state.get(e, {}),
                "se": event_state.get(e, {}),
                "entity_state": entity_state.get(e, {}),
            }
        )
        for e in entity_names
    }
    return out, new_state, skipped


def _simulate_spark(
    context: EngineContext, params: SimulateParams, prior: Dict[str, Dict[str, Any]]
) -> Tuple[Any, Dict[str, Dict[str, Any]]]:
    """Simulate Spark groups with the Pandas logic."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    df = context.df
    if _SPARK_STATE_COLUMN in df.columns or any(
        c.name == _SPARK_STATE_COLUMN for c in params.columns
    ):
        raise ValueError(f"simulate: reserved column name {_SPARK_STATE_COLUMN}")
    spark_types = {"int": T.LongType(), "float": T.DoubleType(), "boolean": T.BooleanType()}
    schema = T.StructType(
        list(df.schema.fields)
        + [
            T.StructField(c.name, spark_types.get(c.data_type.value, T.StringType()), True)
            for c in params.columns
        ]
        + [T.StructField(_SPARK_STATE_COLUMN, T.StringType(), True)]
    )
    float_columns = [c.name for c in params.columns if c.data_type == "float"]
    entity_column = params.entity_column

    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        entity = str(pdf[entity_column].iloc[0])
        out, new, _ = _simulate_frame(
            pdf, params, {entity: prior[entity]} if entity in prior else {}
        )
        for name in float_columns:
            out[name] = out[name].astype("Float64")  # NaN would not become a Spark null
        out[_SPARK_STATE_COLUMN] = None
        if new:
            out.loc[len(out) - 1, _SPARK_STATE_COLUMN] = json.dumps(new[entity])
        return out

    result = df.groupBy(entity_column).applyInPandas(run, schema)
    new_state: Dict[str, Dict[str, Any]] = {}
    if params.incremental:
        # Only cache when the executor owns cleanup after the write or a failure.
        if context._persisted_dfs is not None:
            context._persisted_dfs.append(result.cache())
        rows = (
            result.where(F.col(_SPARK_STATE_COLUMN).isNotNull())
            .select(entity_column, _SPARK_STATE_COLUMN)
            .collect()
        )
        new_state = {str(row[0]): json.loads(row[1]) for row in rows}
    return result.drop(_SPARK_STATE_COLUMN), new_state


def _load_prior(saved: Any, params: SimulateParams) -> Dict[str, Dict[str, Any]]:
    if not params.incremental or not saved:
        return {}
    if saved.get("version") != _STATE_VERSION or saved.get("timestep") != params.timestep:
        raise ValueError(
            f"simulate: the saved state (timestep {saved.get('timestep')}) does not match this "
            f"step (timestep {params.timestep}). Use a new state_key to start over."
        )
    return saved.get("entities", {})


def simulate(context: EngineContext, params: SimulateParams) -> EngineContext:
    """Simulate columns over the input rows (Pandas, Polars or Spark)."""
    ctx = get_logging_context()
    df = context.df
    prior = _load_prior(context.state, params)
    library = type(df).__module__.split(".")[0]
    skipped = None

    if library == "pyspark":
        out, new_state = _simulate_spark(context, params, prior)
    elif library == "polars":
        import polars as pl

        pdf = (df.collect() if isinstance(df, pl.LazyFrame) else df).to_pandas()
        result, new_state, skipped = _simulate_frame(pdf, params, prior)
        out = pl.from_pandas(result)
    elif isinstance(df, pd.DataFrame):
        out, new_state, skipped = _simulate_frame(df, params, prior)
    else:
        raise NotImplementedError(f"simulate: unsupported DataFrame type {type(df).__name__}")

    if skipped:
        ctx.info("simulate skipped rows simulated in earlier runs", rows=skipped)
    if params.incremental:
        context.save_state(
            {
                "version": _STATE_VERSION,
                "timestep": params.timestep,
                "entities": {**prior, **new_state},
            }
        )
    return context.with_df(out)
