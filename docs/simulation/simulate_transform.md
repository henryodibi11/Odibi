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

- **Input rows stay.** Every input row and column is kept, and the simulated columns are added. Output is sorted by entity, then timestamp.
- **Input columns are inputs.** Derived expressions can use any input column by name, and `prev()`, `ema()`, `delay()` and `pid()` work on input columns as well as simulated ones.
- **State is per entity.** Each value of `entity_column` is its own asset with its own history, random walk and seed. An entity's output does not change when other entities are added or removed.
- **Same generators.** `columns` and `scheduled_events` take the same configuration as `format: simulation`, including `entity_overrides` and `null_rate`.
- **Deterministic.** The same input and `seed` always give the same output.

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

- Pandas engine only. Spark and Polars nodes fail with a clear message.
- No `chaos` and no cross-entity references. Each entity is simulated on its own.
- No state carried between runs. Stateful functions and random walks start fresh on every run, so feed the full history you want simulated as one input. Incremental state for `simulate` is planned.
- Rows are simulated one at a time in Python, about 10,000 rows per second on a laptop, so a million rows takes under two minutes.
