# Simulate as a Transformation

**Run the simulation engine over data you already have.** `format: simulation` generates rows from nothing. The `simulate` transformer takes existing rows, real or simulated, and adds simulated columns to them. This lets one asset's output drive the next asset's model: simulate a tank, write it, then model the pump fed by that tank in a separate pipeline.

```yaml
pipelines:
  - pipeline: tank
    nodes:
      - name: tank
        read:
          connection: null
          format: simulation
          options:
            simulation:
              scope: { start_time: "2026-01-01T00:00:00Z", timestep: "5m", row_count: 288, seed: 1 }
              entities: { names: [T1, T2] }
              columns:
                - name: tank_id
                  data_type: string
                  generator: { type: constant, value: "{entity_id}" }
                - name: timestamp
                  data_type: timestamp
                  generator: { type: timestamp }
                - name: outflow_gpm
                  data_type: float
                  generator: { type: random_walk, start: 150, min: 100, max: 200, volatility: 2 }
        write: { connection: lake, format: parquet, path: tank.parquet, mode: overwrite }

  - pipeline: pump
    nodes:
      - name: pump
        read: { connection: lake, format: parquet, path: tank.parquet }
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
                    generator: { type: derived, expression: "outflow_gpm * 1.02" }
                  - name: total_gal
                    data_type: float
                    generator: { type: derived, expression: "prev('total_gal', 0) + pump_flow_gpm * 5" }
                  - name: motor_temp_c
                    data_type: float
                    generator: { type: random_walk, start: 55, min: 40, max: 90, volatility: 0.3 }
        write: { connection: lake, format: parquet, path: pump.parquet, mode: overwrite }
```

## How it works

- **Input rows stay.** Every input row and column is kept, and the simulated columns are added. On Pandas and Polars, output is sorted by entity, then timestamp.
- **Input columns are inputs.** Derived expressions can use any input column by name, and `prev()`, `ema()`, `delay()` and `pid()` work on input columns as well as simulated ones.
- **State is per entity.** Each value of `entity_column` is its own asset with its own history, random walk and seed. An entity's output does not change when other entities are added or removed.
- **Same generators.** `columns` and `scheduled_events` take the same configuration as `format: simulation`, including `entity_overrides` and `null_rate`. `sequential` columns count per entity here, so use `generate_surrogate_key` when you need IDs that are unique across entities.
- **Deterministic.** The same input and `seed` always give the same output, on every engine.

## Run it incrementally

Set `incremental: true` on the pump step and **change the pump write from overwrite to append**. Overwrite would replace history with just the latest batch. Supply new tank rows each run. For large histories, filter upstream before grouping.

```yaml
- function: simulate
  params:
    entity_column: tank_id
    timestamp_column: timestamp
    timestep: 5m
    incremental: true
    columns:
      - name: total_gal
        data_type: float
        generator: { type: derived, expression: "prev('total_gal', 0) + outflow_gpm * 5" }
```

- **State lives in the system catalog.** After a successful write, each entity's last timestamp, `prev`/`ema`/`delay`/`pid` values, random walk position, scheduled event state and random number position are saved in `meta_state` under `<node>_simulate_state`. A failed or retried run saves nothing.
- **Only new rows are simulated.** Each entity skips timestamps at or before its checkpoint, including late corrections. Keep one writer per key. Output and catalog writes are separate: if the output succeeds but the checkpoint fails, reconcile the output before retrying an append.
- **Keep the model stable.** The saved random number position lets the next batch continue the same stream. Use a new key and rebuild the output if you change the seed, columns or equations. State can include the last non-null input values for each asset, so exclude sensitive or unnecessary inputs before this step.
- **Gaps fail.** The first new row of an entity must be exactly one `timestep` after its last simulated row. New entities start fresh.
- **Changing `timestep` fails** instead of mixing old state into new data. To start over, set a new `state_key` (the default is `<node>_simulate_state`). Also set `state_key` when a node has more than one incremental `simulate` step. Keys are node names, so node names must be unique within a system catalog.

## Engines

- **Pandas** runs the simulation directly.
- **Polars** converts to Pandas, simulates, and converts back.
- **Spark** uses `applyInPandas` grouped by entity. Each group must fit in worker memory, and the driver holds the checkpoints for all entities. Install `odibi[spark]` on the driver and workers with matching versions. PySpark 4.2 requires PyArrow 18 and Pandas 2.2 or later within Odibi's bounds.

## Prepare the input first

`simulate` checks its input and fails with a clear message instead of guessing:

| Check | Why |
|---|---|
| Timestamps are evenly spaced at `timestep` within each entity | `prev()`, `ema()`, `pid()` and random walks assume one step per row |
| No null entity or timestamp values | Every row needs an asset and a time |
| No duplicate (entity, timestamp) rows | One row per asset per step |
| Simulated column names are new | Simulation never overwrites input data |

Fix irregular or gappy data in earlier transform steps or nodes, for example by joining onto a generated time grid, filling gaps, and deduplicating. Then simulate on the clean grid.

## Current limits

- No `chaos` and no cross-entity references. Each entity is simulated on its own. Add chaos at the source asset, and join another asset's columns onto the rows in an earlier step if one asset needs another's values.
- Rows are simulated one at a time in Python. Use incremental batches to bound memory, or Spark to simulate entities in parallel.
