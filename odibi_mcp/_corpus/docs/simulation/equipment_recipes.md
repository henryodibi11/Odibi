# Build a reusable pump recipe

Define the power equation once, then use it for a standard pump and a booster. The first consumes generated flow. The second reads a CSV, changes the head and adds a measurement without copying the original columns. Both recipes live in your project. Odibi does not install a pump library.

You need Odibi 3.21 or later and a writable directory. Install `odibi[pandas]`. The example uses only local files. Keep all three files in the same directory and run the commands there.

## 1. Put the equipment model in `pumps.yaml`

The recipe supplies only the transformation. Each node supplies its own input and destination. Both inputs must have `pump_id`, `timestamp` and `flow_m3h` at one-minute intervals per pump. The simulation adds columns without changing the input measurements.

```yaml title="pumps.yaml"
recipes:
  water_pump:
    description: Water pump at a prescribed flow
    parameters:
      efficiency: {type: float, gt: 0, le: 1, default: 0.80}
      events: {type: list, default: []}
    template:
      transform:
        steps:
          - function: simulate
            params:
              entity_column: pump_id
              timestamp_column: timestamp
              timestep: 1m
              scheduled_events: "${recipe.events}"
              columns:
                - name: head_m
                  data_type: float
                  generator: {type: constant, value: 30}
                - name: shaft_kw
                  data_type: float
                  generator:
                    type: derived
                    expression: "9.81 * flow_m3h * head_m / (3600 * ${recipe.efficiency})"

  booster:
    extends: water_pump
    template:
      transform:
        steps:
          $by: function
          $patch:
            simulate:
              params:
                columns:
                  $patch:
                    head_m:
                      generator: {value: 60}
                  $append:
                    - name: differential_kpa
                      data_type: float
                      generator: {type: derived, expression: "9.81 * head_m"}
```

Read the child from the outside in. Select the only `simulate` step by `function`, select `head_m` by its `name`, then change just the constant. The inherited `shaft_kw` still follows `head_m`. The new pressure column comes last. **A plain list would replace all inherited entries.**

## 2. Supply a second input in `flow.csv`

```csv title="flow.csv"
pump_id,timestamp,flow_m3h
P2,2026-01-01T00:00:00Z,120
P2,2026-01-01T00:01:00Z,60
P2,2026-01-01T00:02:00Z,30
```

For a tank feeding a pump, map the tank outlet to `flow_m3h` and assign the receiving pump ID upstream. If the input is irregular, [prepare a regular time grid](simulate_transform.md#prepare-the-input-first) before calling `simulate`.

## 3. Connect the models in `project.yaml`

The first node generates a constant flow. A scheduled disturbance halves its head for one sample. The second node uses the CSV and overrides just its own efficiency. Import paths are relative to the file declaring `imports`.

```yaml title="project.yaml"
project: pump_demo
engine: pandas
imports: [pumps.yaml]
connections:
  lake: {type: local, base_path: .}
system: {connection: lake, async_derived_updates: false}
story: {connection: lake, path: stories/}
pipelines:
  - pipeline: water
    nodes:
      - name: standard
        recipe: water_pump
        recipe_vars:
          events:
            - type: forced_value
              entity: P1
              column: head_m
              value: 15
              start_time: "2026-01-01T00:01:00Z"
              end_time: "2026-01-01T00:01:30Z"
        read:
          connection: null
          format: simulation
          options:
            simulation:
              scope: {start_time: "2026-01-01T00:00:00Z", timestep: 1m, row_count: 3, seed: 42}
              entities: {names: [P1]}
              columns:
                - name: pump_id
                  data_type: string
                  generator: {type: constant, value: "{entity_id}"}
                - name: timestamp
                  data_type: timestamp
                  generator: {type: timestamp}
                - name: flow_m3h
                  data_type: float
                  generator: {type: constant, value: 100}
        write: {connection: lake, format: csv, path: standard.csv, mode: overwrite}
      - name: boosted
        recipe: booster
        recipe_vars: {efficiency: 0.75}
        read: {connection: lake, format: csv, path: flow.csv}
        write: {connection: lake, format: csv, path: boosted.csv, mode: overwrite}
```

## 4. Inspect, run and verify

```bash
odibi list recipes --config project.yaml
odibi explain recipe booster --config project.yaml
odibi run project.yaml
```

Inspect `standard.csv` and `boosted.csv`. Each has three rows. Only the booster has `differential_kpa`.

| UTC minute | P1 head (m) | P1 shaft (kW) | P2 flow (m³/h) | P2 shaft (kW) | P2 differential (kPa) |
|---|---:|---:|---:|---:|---:|
| 00:00 | 30 | 10.21875 | 120 | 26.16 | 588.6 |
| 00:01 | 15 | 5.109375 | 60 | 13.08 | 588.6 |
| 00:02 | 30 | 10.21875 | 30 | 6.54 | 588.6 |

For water at 1,000 kg/m³, shaft power in kW is `9.81 × flow_m3h × head_m / (3600 × efficiency)`. P1's power halves when its head halves. This is a prescribed-flow example with idealized constant efficiency. It does not solve the system curve, account for motor losses or diagnose cavitation.

## 5. Change one thing at a time

- To test validation, change `efficiency` to `efficency` or set it to `0`. Loading the project should fail before either node writes. Restore the valid value.
- To add a third pump, reuse `water_pump` with a different node name, input and output path. Use `recipe_vars` for instance settings and `extends` for a reusable variant. Give each input a real pump ID: a node name does not change the entity column.
- To simulate a fault, schedule a flag before the dependent columns, then derive the affected measurements from the flag. A label alone does not alter physics. Keep operating state and fault labels separate.
- To resume across runs, follow [incremental simulation](simulate_transform.md#run-it-incrementally). This example deliberately overwrites its short demo files. Use append for history, distinct checkpoint keys and one writer per key. Changing equations or the input grain calls for a fresh state and output.

See [recipe parameters and list edits](../features/recipes.md#typed-parameters) for the complete syntax and failure cases.
