# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.22.0] — 2026-12-31

SQL Server writes from Pandas and Polars are safer and faster (#402).

### Added

- `write.options.insert_strategy: fast_executemany` sends rows as ODBC parameter arrays, in batches of `chunksize` rows (default 10,000). On a 4.1M-row load it took 97 s against 631 s for the default `multi_values`, which stays the default.
- `column_types` on SQL Server merge and overwrite options declares exact types, such as `VARCHAR(20)`, `DECIMAL(18,4)` or `DATETIME2(3)`, for tables Odibi creates. Types are validated before any write, and existing tables are never altered.
- `transactional` on SQL Server overwrite options (default `true`): `truncate_insert` and `delete_insert` clear and reload the table in one transaction, so a failed reload leaves the previous rows in place. `drop_create` and first-time creation are not atomic.

### Changed

- Staging tables and tables created by overwrite use `NVARCHAR(MAX)` for text and `DATETIME2(7)` for timestamps instead of pandas' inferred types, so Unicode and microseconds survive. Key columns are sized from the data within SQL Server's index-key limit, and Odibi raises a clear error when a key is too wide.
- `chunksize` and `insert_strategy` now apply to every SQL Server write path: standard writes, merge first loads, merge staging and enhanced overwrite.

### Fixed

- Multi-row inserts stay under SQL Server's 2,100-parameter limit: a 12-column frame now inserts at most 166 rows per statement. Wide merge first loads previously failed with ODBC error `07002`.
- Merge results report the real inserted and updated counts. They were always 0 on a real SQL Server.

## [3.21.0] — 2026-12-22

### Added

- Project recipes can declare typed `parameters` with defaults, bounds and choices. Typed recipes reject unknown `recipe_vars`. Legacy-only recipes remain permissive.
- Use `$patch` and `$append` to edit inherited lists without copying them. Plain lists still replace the original list.
- Inspect project recipes with `odibi list recipes --config project.yaml` and `odibi explain recipe NAME --config project.yaml`. The [pump tutorial](https://henryodibi11.github.io/Odibi/simulation/equipment_recipes/) demonstrates both generated and file inputs.

## [3.20.0] — 2026-12-22

### Added

- **Incremental `simulate`** (`incremental: true`): each entity continues from the
  state saved in `meta_state` by the last successful run, rows already simulated are
  skipped, and batches give exactly the same rows as one run, random columns
  included. State is saved only after the write succeeds; gaps and a changed
  `timestep` fail with a clear message. Optional `state_key`.
- **`simulate` on Polars and Spark.** Polars converts through Pandas; Spark simulates
  groups rows by entity for parallel simulation with `applyInPandas`.

### Changed

- Odibi accepts PyArrow 14 through 18. The Spark, all and dev extras install
  PySpark's SQL dependencies so PySpark 4.2 gets PyArrow 18 and Pandas 2.2 or later.
- **`sequential` columns in `simulate` count per entity**, so an entity's values no
  longer depend on which other entities are in the batch.

## [3.19.0] — 2026-12-22

### Added

- **Quiet pipeline runs** with `odibi run --quiet`: Python and JVM output goes to a
  private per-run log while warnings and failures still surface. The selected
  interpreter and exit code are preserved. CLI only. (#396)
- **`simulate` transformer** runs the simulation engine over existing rows, per
  entity and in time order, so one asset's output can drive the next asset's model
  (for example, a pump simulated from a tank's written outflow). Input columns are
  usable in derived expressions and stateful functions. Input timestamps must be
  evenly spaced at `timestep`. Pandas engine only; state is not carried across runs.

### Fixed

- **Fact pattern date foreign keys**: dimension lookups now match date and
  datetime keys stored with different types (ISO strings, `date`, `datetime64`),
  keep distinct times on the same date apart, and leave non-date keys such as
  integers on the normal merge. Unmatched rows now log a warning with the orphan
  count and share. (#379, #397)
- **MCP documentation search** with several terms now matches pages containing
  all the terms instead of requiring the exact phrase; exact phrases rank first. (#395)
- **Incremental simulation state** (random walk, scheduled event and
  prev/ema/delay/pid state) is now saved only after the node's write succeeds.
  A failed or retried attempt no longer advances the state.

## [3.18.0] — 2026-11-14

### Added

- **Explicit named CLI OAuth profiles** for Databricks Connect local development,
  alongside existing service-principal M2M credentials. Profile identity and compute
  selection are isolated from ambient credentials/targets, with optional explicit
  compute override and no fallback to another identity. Requires SDK 0.166.0+ and
  Databricks CLI 0.207.1+ for this mode; existing M2M requirements are unchanged.

### Fixed

- **Catalog table reads** now qualify bare table names through the configured
  Delta catalog/Unity Catalog connection in batch and streaming reads. Already
  qualified names, session tables, file paths and JDBC reads retain their behavior.
- **Doctor runtime provenance** now reports the actual interpreter, Odibi import
  and installed distribution versions, Connect dependencies/conflicts and known
  Python compatibility diagnostics without loading project contents or initializing
  connections/sessions. A separate worker's version is not execution provenance.

## [3.17.2] — 2026-11-14

### Fixed

- **Local metadata with remote Databricks compute** — An explicitly local system
  connection now uses the client-side Delta backend even when pipeline nodes run
  on Databricks Connect. Catalog initialization, run history, derived summaries
  and node/pipeline state remain local, including watermark rereads after restart.
  Local stories remain independent of remote compute. Existing local Spark,
  URI-backed and Unity Catalog metadata selection is unchanged; failed remote
  session setup still fails rather than silently falling back.

## [3.17.1] — 2026-11-13

### Fixed

- **Environment-specific installation guidance** — Separate local processing,
  standalone Spark, Databricks Connect and managed Databricks setup. Generated
  starter Docker/CI installs use base Odibi instead of `[all]`; agent onboarding
  and packaged documentation point to the appropriate environment requirements.

## [3.17.0] — 2026-11-13

### Added

- **Client-local Delta snapshots from Spark** — Explicit `write.download.max_rows`
  collects a bounded Spark result through Arrow and reuses the local Polars Delta
  writer. Supports overwrite, append, partitioning and schema evolution while
  retaining local commit/row metadata. Oversized results fail before modifying the
  destination; ordinary Spark writes are unchanged. Requires Polars and a Spark
  client exposing `toArrow()`. This is an in-memory snapshot transfer, not a batched
  full-table replication service. See [the guide](docs/guides/local_spark_download.md).

### Fixed

- **Polars Delta rereads** — Use the lazy Arrow dataset scanner for compatibility
  with Odibi's supported delta-rs versions, preserving local snapshot rereads,
  partitioned tables and version selection.
- **Explicit Databricks credentials take precedence** — An unrelated ambient
  `DATABRICKS_CONFIG_PROFILE` no longer blocks YAML-configured OAuth M2M session
  setup when that profile is missing. Shell/profile settings remain unchanged.
- **Databricks discovery for humans and AI** — Expanded compute/UC/storage setup
  guidance, bundled the Databricks setup page and snapshot guide into the MCP corpus,
  exposed Databricks connection fields through MCP schemas/explanations, and linked
  both capabilities from human navigation and priority documentation.

## [3.16.0] — 2026-11-13

### Added

- **Local development with remote Databricks Spark** — A typed `databricks`
  compute connection creates/reuses a Databricks Connect session with OAuth M2M
  service-principal authentication and a cluster or serverless target. SparkEngine
  uses it without changing existing local/notebook behavior; explicit sessions
  retain precedence. Setup failures do not silently fall back to local compute or
  catalog state. Install a runtime-matched Connect version in a dedicated environment,
  not alongside the `spark`, `all` or `dev` extras. See
  [setup instructions](docs/setup_databricks_connect.md). Remote execution remains
  unverified without workspace credentials; this adds session setup, not blanket
  Spark Connect compatibility for all operations.

## [3.15.2] — 2026-11-10

### Security

- **Safe diagnostic outputs** — Shared credential projection for run artifacts,
  stories/documentation, catalog/state diagnostics, nested structured logs and optional
  alert/lineage/semantic outputs. Execution inputs and change-detection hashes remain
  unchanged. Generated SQL files are diagnostic, not replayable deployment scripts.
  Signed output locators must be re-registered from current configuration after a
  process restart; named connections with credential-free paths remain portable.
  Historical artifacts are not rewritten. See the Story diagnostic output contract.

### Added

- **Orphan handling tutorial** (#222) — Added `docs/tutorials/orphan_handling.md` with sample CSV data and a runnable pipeline YAML for the Fact Pattern's `orphan_handling: quarantine` strategy. Includes `odibi validate` and `odibi run` verification (7 source rows -> 5 valid + 2 quarantined orphans).

### Fixed

- **SCD2 and dimension targets honor the declared write format** (#356) — The SCD2 pattern and
  transformer now persist to the node's declared format (delta via deltalake when `format: delta`)
  instead of always writing parquet, so a Delta target is no longer collided with by the node write.
  An existing target that cannot be read raises `ValueError` naming the target instead of silently
  restarting as a first run, and an unknown connection-like prefix (e.g. `nope.dim_customer`) raises
  `ValueError` naming the prefix instead of writing a literal file in the working directory. The
  Delta persist-back now includes audit columns so the schema is stable across runs.
- **Quarantine output resolves the connection `base_path`** (#371) — Extensionless quarantine
  paths now land under the quarantine connection's `base_path` instead of the working directory.
  Pandas and Polars connection-prefixed pattern targets and merge/SCD targets resolve on the same
  change instead of falling back to the working directory or raising connection-not-found.

## [3.15.1] — 2026-10-19

### Fixed

- **Agent-facing error and help messages** (#351, #352) — These changes affect only what
  Odibi tells callers. Limits, allowed inputs, and error codes are unchanged.
  - Remote MCP privacy-limit denials keep `PRIVACY_LIMIT_REQUIRED` and add server-authored
    guidance such as `max_rows must be an integer from 1 to 100`. `odibi_help` now states the
    `profile_source` maximum.
  - `odibi explain <transformer>` lists the fields of the transformer's Pydantic parameter
    model and shows a valid `transform.steps` example. `odibi templates transformer`
    examples use `function:`.
  - Transformer parameter validation names missing, invalid, and unrecognized fields
    without echoing their values. Both `odibi validate` and `odibi run` show messages
    such as `condition: field required; where: unexpected field`.

## [3.15.0] — 2026-08-11

### Added

- **Immutable pipeline planning** (#340) — Added deterministic, bounded logical planning
  through `plan_pipeline_yaml()`, `plan_pipeline_bytes()`, and
  `odibi plan --stdin --format json`. Planning returns schema `1.0` without constructing
  runtime resources and is shared by the CLI and authorized MCP workflows.
- **Safe remote MCP projections** (#337, #338) — Added typed, bounded projections for
  logical lineage and the fixed local-file fact pattern template while continuing to deny
  caller-controlled rendering and effectful inputs.
- **File-aware configuration validation** (#345) — Added
  `validate_config_file(path, env=None)` and `odibi validate --env`, both backed by the
  same normalized project-loading authority used before runtime construction.

### Security

- **Application identity for MCP effects** (#331) — Restricted MCP actions now require a
  valid Bearer token over HTTP or an explicit trusted in-process identity. Anonymous and
  stdio callers retain only the reviewed public-read action set.
- **Contained package-content reads** (#333) — Canonically confined `get_doc`,
  `get_example`, and `get_skill` to their action-specific corpus roots, rejecting path
  traversal, absolute paths, unsupported targets, directories, and symlink escapes.
- **Hardened managed-project runtime data** (#336) — Enforced exact project and config
  authority, immutable validated snapshots, configured resource membership, bounded
  responses, controlled export names, and serialized context restoration for remote MCP
  runtime-data actions.
- **Exact MCP CORS policy** (#339) — Replaced wildcard credentialed CORS with a bounded
  exact-origin allowlist from `ODIBI_MCP_CORS_ORIGINS`. Malformed or unlisted origins fail
  closed, independently of Bearer authentication.
- **HTTP API-key safety** (#344) — Added strict API-key configuration, safe template and
  header validation, secret-safe model errors, and persistent logging redaction.
- **Agent safety contract** (#342) — Synchronized operational safety, privacy, and security
  guidance across source documentation and the packaged MCP corpus, with installed-package
  contract tests.

### Changed

- **Bounded MCP pipeline testing** (#329, #340) — MCP dry-run and runnable-validation
  routes now return the immutable planner response instead of process output, raw errors,
  scratch-file execution, or subprocess effects. Compatibility parameters `max_rows` and
  `sample_size` remain accepted, bounded, deprecated, and ignored for one compatibility
  cycle.
- **Unified configuration loading** (#345) — Runtime and validation now share path-aware
  loading, recursive imports, environment overlays, and recipe expansion. Validation no
  longer executes project transforms, initializes connections, or mutates `os.environ`;
  project transforms are reported as unverified.
- **Lazy package imports** (#340) — Reduced import-time side effects for `__version__`,
  `Context`, and `transform`, allowing logical planning to be selected before runtime
  modules are imported.
- **Legacy dry-run clarified** (#340) — `PipelineManager.run(dry_run=True)` and
  `odibi run PATH --dry-run` remain late runtime simulations and may initialize runtime
  facilities. Use the immutable planner when a side-effect-free logical boundary is
  required.
- **HWM buffering retired** (#334) — `Pipeline.buffer_hwm_update()` now fails loudly rather
  than acknowledging an uncommitted checkpoint. Commit through `StateManager.set_hwm()` or
  the explicit batch APIs.

### Fixed

- **HWM durability and acknowledgement ordering** (#334) — Node success and cache state are
  published only after checkpoint commit. Post-write HWM failures now preserve truthful
  failure metadata without replaying the executor, and operational Delta/SQL errors no
  longer masquerade as first runs or trigger destructive fallback writes.
- **Spark missing-state classification** (#335) — Only accessor-derived `PATH_NOT_FOUND` is
  treated as absent HWM state; table, view, query, and probe failures now propagate. MERGE
  errors also remain authoritative over cleanup failures.
- **Installed MCP package startup** (#332) — Made the root `odibi[mcp]` wheel canonical,
  corrected package-qualified imports outside the checkout, and preserved startup failures
  instead of replacing them with traceback-bearing fallback responses.
- **MCP import provenance** (#343) — Flat-layout fallback now occurs only when the
  `odibi_mcp` package root is genuinely absent; transitive import failures retain their
  original cause.
- **Planner test identifiers** (#341) — Bounded generated pytest IDs to avoid excessive CI
  output and runtime.

### Infrastructure

- **Release-grade CI** (#330–#332) — Added pinned Ruff quality checks, changed-MCP format
  enforcement, installed-wheel MCP security tests, isolated import checks, and a required
  final build-status gate across Python 3.9–3.12.
- **Reliable Amp orb setup** (#346–#349) — Added fresh-orb setup and resume contracts,
  Context Workbench integration, private dependency authentication, and runtime isolation
  outside the Odibi checkout.

## [3.14.0] — 2026-07-04

### Fixed

- **Unity Catalog schema parameter ignored** (#327) — When a write node used `table: my_table` (bare name, no dots) with a UC connection, `SparkEngine.write()` passed the bare name directly to `saveAsTable()`. Spark resolved it against the session default (`workspace.default`), silently ignoring the `schema:` parameter from the YAML connection config. Now all bare table names are qualified via `connection.get_path()` → `catalog.schema.table` before any write operation, including upsert/merge paths.

### Changed

- **UC write qualification consolidated** — The path-to-table promotion and bare-table qualification logic is now a single block executed before the upsert handler, ensuring all write modes (overwrite, append, upsert, append_once) honour the connection's configured schema.

### Added

- **Regression test for #327** — `test_uc_bare_table_qualified` in `tests/unit/engine/test_uc_write_routing.py` verifies bare table names are qualified to `catalog.schema.table` when using a UC connection.

## [3.13.8] — 2026-07-03

### Fixed

- **Unity Catalog write routing** — `SparkEngine.write()` now detects when `path` is used with a Unity Catalog connection and automatically promotes the resolved dotted table name (e.g. `workspace.sim_demo.my_table`) to a `saveAsTable()` call instead of `.save()`. Previously this caused `IllegalArgumentException: Path must be absolute` on Databricks Serverless because Delta interpreted the dotted name as a relative filesystem path. Volume paths (starting with `/`) are correctly left as file-based writes.
- **Catalog schema migration** — Uses UC-aware read/write helpers for schema migration operations.
- **Serverless caching log noise** — The serverless-safe caching fallback now logs only the first line of the exception message instead of the full Py4J/Spark Connect JVM stacktrace.

### Added

- **`get_schema()` expanded to all config models** — MCP `get_schema()` now covers 22 single-model sections + 2 group sections (connections × 7, api × 5) = 34 total JSON Schemas. Agents can call `get_schema(section='connections')` for all connection types or `get_schema(section='api')` for HTTP API sub-models. Discovery index (`section=None`) organizes sections by category: core, connections, quality, project_sub, advanced, api.
- **Pydantic-driven connection docs** — `list_connections()`, `explain()` (MCP), and CLI `odibi list connections` / `odibi explain <connection>` now pull descriptions and field metadata directly from Pydantic model docstrings and `model_fields` instead of hardcoded dicts. Adding a new connection type only requires the Pydantic model — all help surfaces update automatically.
- **Schema tip nudges** — Builder and validator responses include `schema_tip` hints pointing agents to `get_schema()` for exact field references.
- **UC write routing tests** — 8 new tests in `tests/unit/engine/test_uc_write_routing.py` covering bare name promotion, FQN passthrough, Volume path preservation, non-UC connection fallback, and explicit table kwarg behavior.

## [3.13.6] - 2026-07-03

### Fixed

- **Pipeline execution failed on Databricks serverless with `[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE is not supported`.** The Spark engine, catalog, validation, quarantine, and SQL-Server writer used `DataFrame.persist()`/`.cache()` to avoid recomputation — but serverless blocks caching. Since caching is a performance optimization that never changes results, these calls now route through new `odibi.utils.spark_cache` helpers (`safe_cache` / `safe_persist` / `safe_unpersist`) that attempt the operation and, on the first failure, sticky-disable caching for the process and continue uncached. On clusters that support caching, behavior is unchanged; on serverless, pipelines run without caching (serverless disk-caches Delta/Parquet reads automatically, so the cost is small). Completes end-to-end serverless support for `PipelineManager.from_yaml()`.

## [3.13.5] - 2026-07-02

### Fixed

- **`CatalogManager` treated `type: delta` system connections as file-path mode → invalid meta-table paths on serverless.** `_detect_uc_mode()` only recognized `UnityCatalogConnection`, but the YAML `type: delta` path builds `DeltaCatalogConnection`. So `_is_uc` was `False` and bootstrap used file-path mode — writing Delta at `catalog.schema.name/meta_tables` (e.g. `workspace.sim_demo.odibi_test_system/meta_tables`), an invalid path with no writable local filesystem on serverless. `_detect_uc_mode()` now recognizes both catalog-based connection classes, so `type: delta` creates **managed** meta-tables via `saveAsTable` (`workspace.sim_demo.meta_*`) — independent of `system.path`. Completes serverless `PipelineManager.from_yaml()` support alongside 3.13.2/3.13.4. (Story files still require `story.path` to be a Volume/`abfss://` path — HTML/JSON stories are files, not managed tables.)

### Added

- **`type: unity_catalog` is now usable from YAML.** The type was registered as a connection factory and a member of the `ConnectionType` enum, but had no model in the `ConnectionConfig` discriminated union — so validation routed it to a non-existent tag and rejected it. Added `UnityCatalogConnectionConfig` (`catalog`, `schema`, `create_schema`) and wired it into the union, so `type: unity_catalog` now validates and builds a `UnityCatalogConnection` (managed-table mode) directly. Also fixed the same `schema`/`schema_name` alias drop in `create_unity_catalog_connection` that affected `delta` in 3.13.4.

### Changed

- **Connection-type lists are now derived from the `ConnectionConfig` union (single source of truth).** The union membership had been duplicated in three files that must stay in lockstep — the union itself, `introspect.TYPE_ALIASES` (an exact-set-match mirror), and `templates._get_connection_models()` — which is why adding `unity_catalog` silently broke doc generation. New `config.connection_config_members()` / `connection_config_type_map()` are derived by reflection; the doc/template generators consume them. Adding a connection type now requires editing only the union. Guard tests assert every `ConnectionType` resolves to a dedicated model and that the introspect alias list matches the union.

## [3.13.4] - 2026-07-02

### Fixed

- **Catalog-based `delta` connections silently lost their configured schema.** `DeltaConnectionConfig` stores the schema as the field `schema_name` (Pydantic alias `schema`), and `PipelineManager` builds connections via `model_dump()` (field names, not aliases) — so the factory's `config.get("schema")` was always `None` and every catalog-based `type: delta` connection silently fell back to schema `"default"`, ignoring the configured schema. The factory now reads `schema` **or** `schema_name`.
- **`type: delta` (catalog mode) corrupted absolute/Volume paths and double-qualified names.** `DeltaCatalogConnection.get_path()` unconditionally prefixed `catalog.schema` onto every input — so `get_path("/Volumes/...")` returned `workspace.default./Volumes/...` (breaking serverless story/metadata writes) and `get_path("a.b.c")` returned `workspace.default.a.b.c`. It now returns absolute paths (starting with `/`) and already-qualified/`abfss://` names unchanged, matching `UnityCatalogConnection` (3.13.3). This is the class the YAML `type: delta` path actually instantiates — the 3.13.3 fix only covered `UnityCatalogConnection`, which the YAML config layer does not currently use.

### Known Issues

- **`type: unity_catalog` is not yet usable from YAML.** The type is registered as a connection factory and is a member of the `ConnectionType` enum, but it has no model in the `ConnectionConfig` discriminated union — so the discriminator routes it to a non-existent tag and validation fails. Managed-table system/story storage on serverless therefore requires `type: delta` with Volume paths for now (external Delta tables in the Volume). Wiring `unity_catalog` into the union is tracked as a follow-up.

## [3.13.3] - 2026-07-02

### Fixed

- **`PipelineManager` story/metadata writes failed on serverless with Unity Catalog Volume paths.** `UnityCatalogConnection.get_path()` prefixed *every* input with `catalog.schema`, including absolute Volume paths — so `get_path("/Volumes/workspace/default/stories")` returned `workspace.default./Volumes/workspace/default/stories`. The story generator then tried to `mkdir`/`open` that corrupted (relative) path and failed on serverless, where there is no writable local filesystem. `get_path()` now returns absolute paths (those starting with `/`, e.g. Unity Catalog Volumes) unchanged; bare names and already-qualified/`abfss://` names are handled as before. This complements the 3.13.2 session-reuse fix — together they let `PipelineManager.from_yaml()` bootstrap catalog tables *and* write stories on serverless.

## [3.13.2] - 2026-07-02

### Fixed

- **`SparkEngine` failed on Databricks serverless with `INVALID_CONNECT_URL`.** When no session was passed, the engine went straight to building a new one (via `configure_spark_with_delta_pip`, which assumes local Spark) instead of adopting the SparkSession already running in the notebook — on serverless that spins up a Spark Connect client with no `sc://` URL and crashes. It now calls `SparkSession.getActiveSession()` first and reuses the live session when one exists (Databricks serverless/classic, Jupyter+Spark, existing Connect client), only building a fresh session when there genuinely is none. Zero config; the explicit `spark_session=` argument still takes precedence.

## [3.13.1] - 2026-07-02

### Fixed

- **`odibi_help("Session Builder")` showed the old, pre-session API.** The in-code help table still listed `create_pipeline(name, engine='pandas')`, `add_node(node_name, transformer, params)`, and read/write signatures with no `session_id` — the last place still describing the pre-3.13.0 single-step builder after the docs were corrected. Updated every session-builder signature to match the actual dispatcher wrappers (`session_id`-threaded). This was the tool that misled agents into calling the old API.

### Changed

- **`list_patterns()` and `onboard()` now disambiguate `simulation`.** `simulation` is a read *format*, not a warehouse pattern, but agents repeatedly searched `list_patterns()` for it and, not finding it, fell back to reading a JSON file instead of generating data. `list_patterns()` returns a `notes.simulation_is_not_a_pattern` field and `onboard()` returns a `key_facts` entry, both pointing to `get_doc('simulation/patterns/foundations.md')` (Pattern 1: Build Before Sources Exist) and explaining that synthetic data comes from `format: simulation` with an `options.simulation` block.

## [3.13.0] - 2026-07-02

### Fixed

- **MCP session builder was broken at runtime.** The dispatcher wrappers for the 9 session-builder tools (`create_pipeline`, `add_node`, `configure_read`, `configure_write`, `configure_transform`, `get_pipeline_state`, `render_pipeline_yaml`, `list_sessions`, `discard_pipeline`) called `tools/builder.py` with mismatched arguments after the builder moved to a session-based model. Rewired every wrapper to match the builder signatures exactly, threading `session_id`. The full `create_pipeline → add_node → configure_* → render_pipeline_yaml` flow now works end to end. (#319)

### Changed

- **`suggest_pipeline` now takes `(source_path, connection, intent)`** and profiles the source internally, with the stated intent biasing the recommended pattern. Previously the underlying function took a pre-computed `profile` and the dispatcher passed the wrong arguments (crashed). The existing heuristic is preserved as `_suggest_from_profile`. (#319)
- Removed the superseded `docs/mcp/` facade bundle (SPEC v4.1 + implementation plan + AI prompt + checklist + examples) — a self-contained design for a read-only facade that was never built. (#319)

### Docs

- Corrected all agent-facing MCP builder / `suggest_pipeline` signatures across the guides and regenerated the served agent corpus. (#319)
- Updated the Spark validation report (22/23) and refreshed `AGENTS.md`. (#318)

## [3.9.0] - 2026-04-20

### Added

- **2,000+ new unit tests** across 60+ test files — coverage from 66% to 80% (34,363 stmts, 6,854 missed)
- **Full CLI test coverage** — all commands (main, catalog, system, list, story, schema, lineage, secrets, init, test, graph, export, deploy, run, validate, ui, templates) tested via mock-based assertions
- **Full validation engine coverage** — all 11 test types (NOT_NULL, UNIQUE, ACCEPTED_VALUES, ROW_COUNT, RANGE, REGEX_MATCH, CUSTOM_SQL, SCHEMA, FRESHNESS, etc.) tested for both Pandas and Polars engines
- **Quarantine and gate coverage** — mask evaluation, split_valid_invalid, sampling, metadata, pass rates, thresholds, on_fail actions
- **Pattern coverage** — Aggregation (63%), Fact (74%), Dimension (70%), Date Dimension (57%) with full Pandas/DuckDB paths
- **Transformer coverage** — SCD2, merge, delete detection, relational (join/union/pivot), sql_core (16 transformers), manufacturing, thermodynamics, units, advanced (sessionize, split_events)
- **Connection coverage** — Local (98%), Azure ADLS (89%), Azure SQL (93%), PostgreSQL (96%), API Fetcher (94%), Factory (81%)
- **Story module coverage** — generator (83%), doc_generator (90%), lineage (98%), lineage_utils (100%)
- **State module coverage** (80%) — LocalJSON, CatalogState, SqlServerSystem backends, StateManager, sync operations
- **Writer coverage** — sql_server_writer (67%/208 tests) with all non-Spark paths
- **Utility coverage** — progress (100%), setup_helpers (94%), introspect (88%)
- **Pipeline coverage** — PipelineResults, utility methods, PipelineManager._build_connections/register_outputs (69 tests)
- **Node coverage** — utilities + execution paths including error handling, incremental SQL, simulation state (89 tests)
- **Coverage batch script** (`scripts/run_coverage.ps1`) for safe test execution without hangs
- **Comprehensive AGENTS.md** — test execution batching, known hangs, mock patterns, gotchas, coverage roadmap

### Fixed

- **PySpark isinstance check crashing without JVM** — `isinstance(df, pyspark.sql.DataFrame)` in validation engine, quarantine, and gate now uses try/except to handle missing JVM gracefully
- **SCD2 Pandas KeyError on missing flag_col** — `_scd2_pandas` now checks if `flag_col` exists in target before accessing it; creates it as `True` if missing
- **SCD2 TimestampNTZType import failure** — `_get_timestamp_type` now uses try/except ImportError for `TimestampNTZType` to support older PySpark versions
- **_MockColumn missing `cast()` method** — added `cast()` to `_MockColumn` in test_catalog_mock_engine_reads.py, fixing SCD2 merge optimization tests on Python 3.11/3.12
- **OpenLineage 1.46.0 API compatibility** — updated `SourceCodeJobFacet` to use `sourceCode` (camelCase) and removed deprecated `api_key` from `OpenLineageClient`
- **SparkEngine.__init__ mock failure** — wrapped `SparkSession.builder` logic to skip when a session is already provided
- **Doc generator PermissionError** — replaced hardcoded `/fake` paths with `tempfile.mkdtemp()` in tests
- **Catalog sync mock configuration** — fixed `target.uri` → `target.get_path` in delta sync tests
- **Polars engine deltalake schema incompatibility** — added error handling for `ValueError`/`TypeError` in schema iteration
- **Unsafe `builtins.__import__` mocking** — replaced with `sys.modules` manipulation in test_polars_engine.py and test_utils_encoding.py
- **Deprecated `datetime.utcnow()`** — replaced with `datetime.now(timezone.utc)` to suppress Python 3.12 warnings
- **`pd.concat` FutureWarning** — fixed future-incompatible concat calls

### Changed

- **Simplified conftest.py** — spark/delta filter now checks filename only, not full path; removed 3 redundant pytest hooks
- **Ruff lint clean** — fixed all E712, E741, F841, F811, E402 errors across test suite

## [3.8.2] - 2026-04-05

### Fixed

- **Simulation int columns corrupted by chaos outliers** — `_apply_outliers` multiplied int column values by a float factor (e.g., `2.5`), producing non-integer floats (e.g., `17.5`) after the data_type cast had already run. This caused `TypeError: cannot safely cast non-equivalent object to int64` when pandas built the DataFrame. Outlier-mutated int values are now re-cast to `int` immediately. Affected all simulation YAMLs with `chaos.outlier_rate > 0` and `data_type: int` columns (e.g., Pattern 3 `occupancy`).
- **Defensive Int64 casting in pandas engine** — simulation int columns now cast through `Float64 → round → Int64` instead of direct `object → Int64`, preventing any stray float values from causing cast failures.

## [3.8.0] - 2026-04-01

### Added

- **Recurring scheduled events** — use `recurrence` and `duration` to repeat events at regular intervals instead of manually specifying each start/end time. Add `jitter` for realistic scheduling variation and `max_occurrences` to cap repeats. Pattern 5 (heat exchanger CIP cleaning) now uses recurring events.
- **Condition-based scheduled events** — trigger events based on current data values with `condition` expressions (e.g., `"actual_efficiency_pct < 70"`). Supports `cooldown` (minimum gap between triggers), `sustain` (condition must be true for N consecutive timesteps), and `duration` (hold override for fixed window after triggering).
- **Ramp transitions** — set `transition: ramp` for gradual linear interpolation from current value to target over the duration window, instead of instant jumps. Works with `parameter_override` and `setpoint_change` event types.
- **Scheduled event state persistence** — condition-based event state (sustain counters, cooldown timestamps, active durations, ramp progress) is now persisted across incremental runs, following the same pattern as random walk state. Supports all three engines (Pandas, Spark, Polars).

### Changed

- **Pattern 5 updated** — removed `mean_reversion` and `mean_reversion_to` from `actual_efficiency_pct` (fouling is one-way degradation, mean_reversion made efficiency unrealistically bounce back). Fixed max to 95.0 (was 96.0). Cleaning events now use `recurrence: "15d"` with `duration: "4h"`.

## [3.7.4] - 2026-04-01

### Fixed

- **`parameter_override` and `setpoint_change` scheduled events now work** — both event types were defined in config but silently ignored by the simulation engine. `parameter_override` now overrides the value AND resets the random walk internal state (critical for CIP cleaning cycles in Pattern 5). `setpoint_change` now applies the value permanently from `start_time`.

## [3.7.3] - 2026-04-01

### Changed

- **Sequential IDs unique across entities by default** — sequential generator now offsets each entity's ID range so IDs are globally unique (entity 0 → 1–10, entity 1 → 11–20, etc.). Set `unique_across_entities: false` for per-entity sequences (old behavior).

## [3.6.3] - 2026-03-31

### Fixed

- **Chaos outliers corrupt derived columns** — derived columns (e.g., CO2 from occupancy) are now excluded from outlier injection since their values should follow their source formula
- **Simulation int columns with nulls become float64** — columns declared as `data_type: int` now use Pandas nullable `Int64` dtype, preserving integer type even when nulls exist

## [3.6.2] - 2026-03-31

### Fixed

- **Simulation `data_type: int` not casting** — range generator returned floats even when `data_type: int` was declared; values are now properly rounded and cast to int in both generation paths

## [3.6.1] - 2026-03-31

### Fixed

- **Lineage save path doubling** — `write_file_local` was prepending `base_path` to an already-resolved path, creating `data/data/stories/lineage/` instead of `data/stories/lineage/`
- **Ruff F401 lint errors** — replaced unused `import sqlalchemy` and `import delta.tables` with `importlib.util.find_spec()` in delete detection tests


## [3.6.0] - 2026-03-30

### Added

- **Recipe System** — Reusable node-level templates with variable substitution:
  - Define common pipeline patterns once, reuse across nodes with `recipe:` and `recipe_vars:`
  - `${recipe.var_name}` syntax with full type preservation (lists, ints, etc.)
  - Deep merge: recipe is the base, node-level config overrides (dicts merge recursively, lists replace, scalars node wins)
  - 12 built-in recipes for medallion architecture:
    - **Bronze**: `api_bronze_load`, `csv_bronze_load`, `database_bronze_load`, `reference_snapshot`
    - **Silver**: `silver_clean`, `silver_dedup`, `silver_merge`, `silver_scd2`, `silver_validate_and_write`, `silver_full_conform`
    - **Gold**: `gold_aggregate`, `gold_pivot_report`
  - Inline recipes via `recipes:` key in project YAML (override built-ins with same name)
  - Recipe inheritance with `extends:` — child recipes inherit parent template, required_vars, and optional_vars
  - Multi-level inheritance support with circular reference detection
  - `required_vars` and `optional_vars` with defaults for clear error messages
  - Integration with `odibi validate` — catches unknown recipes and missing required variables
  - CLI integration:
    - `odibi list recipes` — list all available recipes
    - `odibi explain <recipe>` — full recipe details with example YAML
    - `odibi templates show <recipe>` — copy-pasteable YAML template
  - Comprehensive documentation in Concepts → Recipes
  - 69 tests covering config validation, variable substitution, deep merge, inheritance, and built-in integrity

### Fixed

- **Pipeline overhead audit**: Fixed division by zero when `total_overhead=0`
- **CLI tests**: Replaced bare `python` with `sys.executable` for venv compatibility
- **Optional dependency tests**: Added `skipif` decorators for sqlalchemy/pyspark/delta when not installed
- **Markdown renderer tests**: Added `pytest.importorskip("markdown")` guard

## [3.5.0] - 2026-03-29

### Added

- **`delay()` stateful function** for transport delay simulation:
  - Ring buffer implementation with per-entity, per-column state tracking
  - Configurable delay steps and default value during buffer fill period
  - Full documentation in Stateful Functions reference
  - 3 new tests: basic delay, multi-entity isolation, single-step equivalence with `prev()`

- **Manufacturing Equipment Reference** (`docs/simulation/equipment_reference.md`):
  - Comprehensive lookup table: 25+ equipment types mapped to simulation patterns
  - Covers valves, pumps, vessels, heat transfer, conveyors, motors, and instruments
  - Each entry includes pattern, equation, gain, alpha, and practical notes
  - Plain-language definitions of gain, alpha, and dt
  - Complete worked example (globe valve → cooling water flow)

- **Simulation Playbook enhancements** (`docs/simulation/simulation_playbook.md`):
  - 4 runnable validation configs with engine-verified expected output (first-order, integrator, second-order, dead-time)
  - Concrete filled-in examples for all 5 reusable pattern templates
  - Mermaid dependency diagram for System 3 (temperature control loop)

### Fixed

- **Second-order trace table** in simulation playbook: replaced hand-calculated values with engine-verified output (rows 12, 15, 20 were incorrect)
- **mkdocs navigation**: removed 15 duplicate page entries that caused sidebar hierarchy jumps when clicking between sections
- **Simulation Playbook placement**: moved from bottom of Simulation nav to near top (after Getting Started)

## [3.4.0] - 2026-03-12

### Added

- **Complete ChemE x Data Engineering Course** (35 working examples, 16 lessons):
  - **Educational framework**: Teaches chemical engineers both process control (Seborg textbook) and data engineering through hands-on Odibi simulations
  - **16 comprehensive lessons** (L00-L15): Setup → Basics → First/Second-Order Systems → PID Control → Advanced Topics → Digital Twin
  - **35 tested YAML examples** (100% success rate): All examples verified with `odibi run`
  - **Progressive difficulty**: Beginner-friendly (L00-L05) → Intermediate (L06-L09) → Advanced (L10-L14) → Expert (L15)
  - **Full documentation**: Theory, exercises, solutions, and real-world applications
  - **Test automation**: `scripts/test_all_cheme_examples.py` validates all 35 examples
  - **mkdocs integration**: Course accessible via "Learn → ChemE x Data Engineering Course"

- **Process Control Topics Covered**:
  - L00: Odibi basics, data formats, reproducibility
  - L01: Control variables (CV/MV/DV), time-series data
  - L02: Degrees of freedom, mass/energy balances
  - L03: First-order dynamics, EMA filtering
  - L04: FOPTD models (first-order plus dead time)
  - L05: Second-order systems, damping ratios, overshoot
  - L06: PID controller basics with anti-windup
  - L07: PID tuning (Ziegler-Nichols, Cohen-Coon)
  - L08: Disturbance rejection strategies
  - L09: System identification (step test, pulse test)
  - L10: Interacting control loops (MIMO systems)
  - L11: Cascade control (primary/secondary loops)
  - L12: Feedforward control and ratio control
  - L13: Nonlinear processes (valve characteristics, pH control)
  - L14: Model predictive control (MPC) introduction
  - L15: Complete CSTR digital twin with optimization

- **Validated Simulation Patterns**:
  - **Row number counter**: `prev('row_num', -1) + 1` for step changes and time-dependent logic
  - **PID controller**: `pid(pv, sp, Kp, Ki, Kd, dt, min, max, anti_windup)` function
  - **EMA smoothing**: `ema('column', alpha, default)` for noise filtering
  - **Stateful computation**: `prev('column', default)` for integration and state tracking
  - **Mass balance**: Tank level accumulation from flow differences
  - **Energy balance**: Temperature dynamics from heat input/output

- **Course Documentation**:
  - `docs/learning/cheme_data_course/START_HERE.md` - Complete course entry point
  - `docs/learning/cheme_data_course/lessons/` - All 16 lesson files with theory + exercises
  - `examples/cheme_course/` - All 35 YAML examples organized by lesson
  - `examples/cheme_course/TEST_RESULTS.md` - Comprehensive test validation report
  - `docs/guides/seborg_textbook_mapping.md` - Maps Seborg chapters to Odibi examples

### Fixed

- **YAML timestep formats**: Standardized to `1s`, `5s`, `1m` (was: `1sec`, `1min`, `100ms`)
- **Simulation expressions**: Cannot use pandas methods like `timestamp.shift()` in derived expressions (must use `row_num` counter)
- **Sequential columns**: Converted to `derived` type for proper evaluation order

### Documentation

- **Self-service learning**: Course designed so business analysts can build pipelines without help
- **Portfolio ready**: 35+ working examples suitable for LinkedIn/interviews
- **Production tested**: All examples run on Pandas engine, compatible with Spark/Polars

## [2.23.0] - 2026-03-11

### Added

- **Major Performance Optimizations** (~58% faster for multi-pipeline runs):
  - **Smart Caching**: Auto-cache nodes with 3+ dependencies (configurable via `auto_cache_threshold`)
  - **Fixed Spark DataFrame caching**: Now actually calls `df.cache()` when `cache: true` (was only storing lazy plan)
  - **Cross-pipeline cache optimization**: `inputs` now check temp views before Delta fallback (uses Silver's cache in Gold)
  - **Async derived updates**: Summary table updates run in background (saves ~70s)
  - **Incremental lineage**: Built per-pipeline in parallel, merged at end (saves ~41s)
  - **Databricks optimization**: Auto-detects Databricks and skips sync wait (saves ~90s)
  - **Comprehensive overhead audit**: Detailed timing report showing inter-pipeline overhead breakdown

- **Catalog Sync Optimizations**:
  - **State tracking**: Properly implemented via meta_state table (only syncs new records, saves ~225s)
  - **Reduced timeout**: 300s → 30s configurable via `sync_timeout_seconds`
  - **Skip wait in Databricks**: `skip_sync_wait_in_databricks: true` (default)

### Fixed

- **Cache invalidation bug**: Removed unnecessary `invalidate_cache()` between pipelines (was clearing metadata caches that never changed)
- **Catalog sync AttributeError**: Fixed `get_state()`/`set_state()` calls that didn't exist on CatalogManager
- **Test failures**: Updated tests to reflect new async defaults and auto-cache behavior

### Changed

- **Default behavior changes** (all configurable):
  - `auto_cache_threshold: 3` - Auto-cache high-fanout nodes by default
  - `async_derived_updates: true` - Run summary tables async by default
  - `async_lineage: true` - Build lineage incrementally by default
  - `skip_sync_wait_in_databricks: true` - Don't wait for sync in Databricks
  - `sync_timeout_seconds: 30.0` - Reduced from 300s

### Performance Impact

**Typical bronze→silver→gold run:**
- Before: ~24 minutes (1445s)
- After: ~10 minutes (608s)
- **Savings: 14 minutes (58% faster!)**

### Documentation

- Updated `docs/guides/performance_tuning.md` with smart caching section
- Updated `docs/guides/best_practices.md` with auto-cache examples
- Added `CACHE_INVALIDATION_AUDIT.md` with detailed analysis
- Added `PERFORMANCE_FIXES_SUMMARY.md` with all optimizations documented

## [2.22.0] - 2026-03-09

### Added

- **Random walk shock events**: New `shock_rate`, `shock_magnitude`, and `shock_bias` parameters for the `random_walk` simulation generator
  - Simulates sudden process upsets (valve sticks, feed disruptions, exothermic runaways)
  - Shocks perturb the walk's internal state, so `mean_reversion` naturally recovers over subsequent steps — producing realistic spike-and-recover patterns
  - `shock_bias` controls directional tendency: +1.0 = always up, -1.0 = always down, 0.0 = either direction
  - Warning issued when `shock_rate > 0` without `mean_reversion` (shocks without recovery aren't realistic)
  - 11 new tests (5 config validation + 6 generation behavior)

## [2.21.0] - 2026-03-09

### Added

- **Random walk generator**: New `random_walk` simulation generator type using Ornstein-Uhlenbeck process for realistic time-series data (temperatures, pressures, flow rates)

## [2.20.0] - 2026-03-09

### Added

- **`optimize_catalog` config flag**: New `system.optimize_catalog` setting (default `true`) runs OPTIMIZE + VACUUM on all system catalog Delta tables after each pipeline run, preventing small file accumulation from frequent MERGE operations
- **Post-pipeline timing instrumentation**: All post-pipeline operations now log duration (batch writes, observability logging, derived updates, catalog optimization) with total overhead summary when >5s

### Fixed

- **Spark pickle serialization bug**: Fixed `ReadFormat`/`WriteFormat` enums leaking as raw enum objects into dicts passed to `spark.createDataFrame()` during catalog batch operations (`register_outputs_batch`, `register_assets_batch`, `log_runs_batch`). All enum values are now converted to strings
- **Story generation enum crash**: Added `_sanitize_enums()` helper to recursively convert enum values in config dumps before story generation
- **ZORDER column mismatch**: Fixed `meta_patterns` and `meta_metrics` ZORDER columns pointing to non-existent `timestamp` column (now `table_name` and `metric_name` respectively)
- **ZORDER fallback**: `_optimize_spark` now falls back to plain OPTIMIZE if ZORDER fails instead of skipping the entire table optimization
- **Story generation error logging**: Now includes full traceback on failure for easier debugging

## [2.19.0] - 2026-03-08

### Added

- **Simulation Read Source (V3.2)**: Complete synthetic data generation system with 11 generator types
  - **Core generators**: range (uniform/normal), categorical, boolean, timestamp, sequential, constant
  - **Advanced generators**: derived (calculated fields with dependency resolution), uuid (V4/V5), email, ipv4 (with subnet), geo coordinates
  - **Entity-based**: Domain-agnostic entity abstraction for pumps, sensors, users, devices, etc.
  - **Incremental mode**: HWM-based continuous generation with StateManager integration
  - **Chaos engineering**: Outliers, duplicates, downtime events for realistic data
  - **Multi-engine**: Pandas (native), Spark (delegation), Polars (delegation)
  - **Null-safe expressions**: `coalesce()`, `safe_div()`, `safe_mul()` for derived columns
  - **Write mode validation**: Validates upsert/append_once have required key columns
  - **Progress logging**: Shows progress for large simulations (every 10 entities)
  - **46 tests**: Comprehensive coverage including edge cases, determinism, null safety
  - **800+ line user guide**: Complete documentation with examples for all use cases

### Changed

- **Timestamp format**: Simulation now uses Zulu format (`Z` suffix) instead of `+00:00` for consistency
- **Entity RNG**: Now uses stable `hashlib.md5()` instead of process-randomized `hash()` for deterministic generation
- **Incremental RNG**: Advances seed based on rows already generated to produce unique values across runs

### Fixed

- **Simulation determinism**: Fixed non-deterministic entity-level random number generation (critical bug)
- **Timestep validation**: Now rejects zero or negative timesteps with clear error
- **End time edge case**: Empty datasets when `end_time < effective_start_time` (was producing 1 phantom row)

## [2.18.0] - 2026-03-04

### Added

- **Per-environment pipeline overrides**: Define different pipeline configurations per environment (`env.dev.yaml`, `env.prod.yaml`) with `--env` flag support
- **Catalog `optimize()` for all system tables**: `catalog.optimize()` now covers all system tables (nodes, pipelines, lineage, etc.) + new `odibi system optimize` CLI command
- **`vacuum_hours` parameter for SCD2 transformer**: Run Delta Lake VACUUM after SCD2 operations to clean up old files (#294)
- **`register_table` parameter for SCD2 transformer**: Register SCD2 output as Unity Catalog table
- **SCD2 `valid_from` preservation**: SCD2 now copies `effective_time_col` to `valid_from` instead of renaming, preserving the original column
- **Polars `upsert`/`append_once` write modes**: Full engine parity — Polars now supports upsert and append_once (#255)
- **fastexcel/calamine for Excel reading**: 5-10x faster Excel reads when available, added as core dependency
- **5,500+ tests**: Massive test coverage expansion — from ~2,700 to 5,500+ tests across all modules
- **Power user cheatsheet**: 1,600+ line printable reference with decision trees, worksheets, and YAML templates for every configuration option
- **Developer cheatsheet**: Quick-reference guide for contributors
- **Bronze `append_once` strategy guide**: Documented maturity progression, key selection, and Bronze-to-Silver change log pattern
- **Comprehensive docstrings**: Google-style docstrings added across all engines, patterns, CLI, catalog, and transformers
- **Type hints**: Added to pipeline.py, CLI modules, and transformers
- **Learning program**: 10-phase Python + Odibi curriculum with 426 exercises and sample datasets

### Changed

- **Batched MERGE in catalog sync**: ~100x fewer SQL round-trips for catalog synchronization
- **Thread-safe context and pipeline buffers**: PandasContext and pipeline buffers are now thread-safe (#246)
- **Thread-safe catalog cache**: Cache methods protected with lock (#275)
- **Streaming parquet append**: Avoids OOM for large streaming writes (#280)
- **Replaced `datetime.utcnow()`**: All usages migrated to `datetime.now(timezone.utc)`
- **`register_standard_library` is now idempotent**: Safe to call multiple times without duplicate registrations

### Fixed

- **40+ bug fixes** across all engines, catalog, validation, and transformers including:
  - SCD2 Delta MERGE now inserts new version rows for changed keys
  - SCD2 timezone-aware timestamps and float/NaN handling (#188, #248)
  - Delta version lookup and schema evolution (#214, #247)
  - Spark empty DataFrame crash, cross-pipeline cycle detection (#257, #272)
  - Polars premature collect and timezone-naive timestamps (#274)
  - Engine-aware column quoting in `replace_values` and `rename_columns`
  - Excel reader: restore real nulls after `dtype=str`, handle YAML dtype
  - Databricks/notebook: handle missing stderr fd
  - Catalog sync: deadlock retry, incremental filter, tz-naive comparisons
  - Catalog views: respect `freshness_sla`, fix join issues
  - Async catalog sync: prevent daemon thread exit from killing sync
  - Pattern bugs: ambiguous SK column in fact join, aggregation format parity
  - DataFrame index reset before `write_deltalake` to prevent schema mismatch
  - Union `by_name` fallback for Spark < 3.5
  - `pivot` function: `avg` → `mean` mapping for Pandas compatibility
  - `join` function: `full` → `outer` mapping for Pandas compatibility
  - Disabled nodes (`enabled: false`) now correctly skipped during execution
  - Quarantine: parent directory creation for pandas writes

### Documentation

- Power user cheatsheet with printable worksheets and 8 decision trees
- Developer cheatsheet for contributors
- Bronze `append_once` strategy guide (maturity progression, key selection, change log pattern)
- Incremental merge strategy documentation for aggregation pattern
- SCD2: audit columns, orphan handling, grain validation, incremental patterns
- Timezone troubleshooting section
- Custom functions reference guide
- Quarantine configuration docs for all patterns
- 5 previously undocumented transformers now documented

## [2.15.4] - 2026-01-27

### Added

- **`vacuum_hours` parameter for merge transformer**: Run Delta Lake VACUUM after merge operations to clean up old files.
  - `vacuum_hours: 168` retains 7 days of history
  - Spark only - silently skipped on Pandas

``` yaml
- function: merge
  params:
    target: silver.orders
    keys: [order_id]
    optimize_write: true    # Run OPTIMIZE
    vacuum_hours: 168       # Run VACUUM retaining 7 days
    zorder_by: [customer_id]
```

### Fixed

- **Docs formatting**: Simplified `ConnectionConfig` type display in yaml_schema.md by adding `CustomConnectionConfig` to type aliases, preventing long Union types from breaking table rendering.

### Documentation

- Added "Post-Merge Optimization" pattern to merge_upsert.md
- Updated ODIBI_DEEP_CONTEXT.md with new MergeParams fields
- Regenerated yaml_schema.md with `vacuum_hours` parameter

## [2.15.3] - 2026-01-26

### Fixed

- **sql_file + incremental now works correctly**: When using `sql_file` with `incremental` config, the query is now wrapped as a subquery with the incremental filter applied to the outer query. This fixes the "Incorrect syntax near 'AND'" error that occurred when the sql_file query already contained a WHERE clause.

``` sql
-- Before (broken): tried to append AND to existing WHERE
-- After (fixed): wraps as subquery
SELECT * FROM (
  SELECT ... FROM table WHERE existing_condition
) AS _sql_file_subquery
WHERE ReportDate >= '2025-10-26'
```

## [2.15.2] - 2026-01-26

### Fixed

- Fixed ReadConfig validator to recognize `sql_file` as valid data source

## [2.15.1] - 2026-01-26

### Added - `sql_file` Support for Read Configuration

Enables external SQL files for read queries, keeping large source queries in separate `.sql` files for better maintainability.

- **New Field**: `read.sql_file` - Path to external `.sql` file (relative to YAML)
  - Mutually exclusive with `read.query`
  - Uses same resolution logic as `transform.steps[].sql_file`
  - Better git diffs, IDE syntax highlighting, cleaner YAML

**Example:**
``` yaml
read:
  connection: enterprise_dw
  format: sql_server
  sql_file: sql/source/profit_center.sql  # NEW
```

### Changed

- Added validation: `query` and `sql_file` cannot be used together in `ReadConfig`
- Added 4 new tests for read `sql_file` functionality

## [2.14.0] - 2026-01-23

### Added - AI-Proof YAML Builder Tools

Solves the recurring problem of AI tools generating incorrect Odibi YAML by providing
programmatic generation that uses the actual Pydantic models.

- **New MCP Tool**: `generate_sql_pipeline` - Generate correct YAML for SQL database ingestion
  - Uses correct schema: `read:` with `format: sql` and `query:`
  - Sanitizes node names to alphanumeric + underscore
  - Creates proper top-level `pipelines:` key for imported files
  - Takes discovered tables from `discover_database` or `list_tables`
  - Returns YAML + suggested imports for project.yaml

- **New MCP Tool**: `validate_odibi_config` - Enhanced YAML validation using Pydantic models
  - Catches `inputs:` vs `read:` confusion
  - Catches `sql:` vs `query:` mistakes
  - Validates node name format
  - Checks for missing `pipelines:` key in imported files
  - Provides actionable error messages with fix suggestions

- **New MCP Tool**: `generate_project_yaml` - Generate project.yaml with correct structure
  - Connections, story, system, imports all correctly formatted

### Fixed - Wrong YAML Guidance in MCP

- **BREAKING FIX**: Corrected `CRITICAL_CONTEXT` in knowledge.py
  - Was: "ALWAYS_USE inputs: / outputs:" - **WRONG**
  - Now: "ALWAYS_USE read: / write: / query:" - **CORRECT**

- Updated `get_yaml_structure` to show correct examples:
  - `read:` / `write:` instead of `inputs:` / `outputs:`
  - `query:` inside `read:` block instead of `sql:`
  - `pipeline:` for pipeline name instead of `name:`
  - SQL source read examples with correct syntax

### Changed

- Total MCP tools: 46 → 49
- YAML validation now catches 8+ common AI mistakes
- Context injection includes `generate_sql_pipeline` and `validate_odibi_config`

## [2.13.1] - 2026-01-23

### Changed - Safer Discovery Defaults

- **discover_database**: Now shallow by default
  - `max_tables`: 50 → 20
  - `sample_rows`: 5 → 0 (structure only, use preview_source for samples)

- **discover_storage**: Now shallow by default
  - `max_files`: 20 → 10
  - `sample_rows`: 5 → 0 (structure only, use preview_source for samples)
  - `recursive`: True → False (explicit opt-in for deep scanning)

- **Two-step discovery pattern** documented:
  1. `discover_*` returns structure only (lightweight)
  2. `preview_source` for detailed samples on specific items

This reduces token cost, prevents context explosion, and makes deep scanning intentional.

## [2.13.0] - 2026-01-23

### Added - Schema Comparison & New Recipes

- **New MCP Tool**: `compare_schemas` - Compare schemas between two data sources
  - Returns differences in columns, types, and nullability
  - Identifies breaking vs non-breaking changes
  - Supports Excel sheets via `source_sheet`/`target_sheet` params
  - Provides compatibility summary for quick assessment

- **New AI Workflow Recipes** (4 new recipes, 14 total):
  - Recipe 11: "Analyze Unknown Connection" - Full discovery workflow for storage/database
  - Recipe 12: "Compare Source vs Target Schema" - Schema compatibility check
  - Recipe 13: "Catalog a Database" - AI-powered data cataloging
  - Recipe 14: "Suggest Pipeline from Discovered Data" - End-to-end pipeline generation

### Changed

- Total MCP tools: 45 → 46
- Documentation updates across mcp_guide.md, mcp_recipes.md, mcp_system_prompt.md, rules.md

## [2.12.0] - 2026-01-23

### Added - Exploration Mode & Discovery Tools

- **Exploration Mode**: Minimal config format for data exploration without full pipeline setup
  - Only requires `connections:` block - no pipelines, story, or system needed
  - Enables AI to explore data sources before building pipelines

- **New Discovery Tools**:
  - `discover_database` - Crawl SQL database with schemas and samples in one call
  - `discover_storage` - Crawl file storage recursively with schemas and samples
  - Both tools support recursive scanning for nested folders (Excel files in subdirs)

- **Enhanced `list_sheets`**: List all sheet names in Excel files for discovery

### Fixed

- `FileInfo` contract: Fixed field names (`logical_name`/`physical_path` not `name`/`path`)

## [2.11.0] - 2026-01-23

### Added - MCP Facade for AI Assistants

- **MCP Facade**: Complete Model Context Protocol implementation for AI assistant integration
  - Read-only interface ensuring AI cannot mutate data or trigger runs
  - Single-project scoping with deny-by-default access controls
  - Typed Pydantic responses (no Dict[str, Any])

- **Core Contracts** (`odibi_mcp/contracts/`):
  - `TruncatedReason` enum for typed truncation responses
  - `MCPEnvelope`, `PolicyApplied` for standardized responses
  - `RunSelector` for flexible run targeting (latest, by ID, time-based)
  - `ResourceRef` with gated physical path exposure
  - `AccessContext`, `ConnectionPolicy` for unified access control
  - `TimeWindow`, `SchemaResponse`, `GraphData`, `DiffSummary`, etc.

- **Access Enforcement** (`odibi_mcp/access/`):
  - Project scoping in `CatalogManager._apply_project_scope()`
  - Path validation with allow/deny prefix lists
  - Physical ref gating (3 conditions must pass)
  - Audit logging with sensitive key redaction

- **MCP Tools**:
  - **Story**: `story_read`, `story_diff`, `node_describe`
  - **Sample**: `node_sample`, `node_sample_in`, `node_failed_rows`
  - **Catalog**: `node_stats`, `pipeline_stats`, `failure_summary`, `schema_history`
  - **Lineage**: `lineage_upstream`, `lineage_downstream`, `lineage_graph`
  - **Schema**: `output_schema`, `list_outputs`
  - **Discovery**: `list_files`, `list_tables`, `infer_schema`, `describe_table`, `preview_source`

- **Error Handling**: Standardized `MCPError` with typed error codes

- **Documentation**:
  - `odibi_mcp/README.md` with full tool reference
  - `mcp_config.example.yaml` configuration template
  - `docs/mcp/examples/basic_usage.py` usage examples

### Changed

- `CatalogManager`: Added `set_access_context()` and `_apply_project_scope()` for MCP integration

## [2.10.0] - 2026-01-22

### Added - Documentation Generation from Story Artifacts

- **DocGenerator Phase 1**: New documentation generation system that creates LLM-ready markdown from Story artifacts
  - `README.md`: Project overview with all pipelines, node counts, run status, duration
  - `TECHNICAL_DETAILS.md`: Engineer-facing exhaustive details, output schemas, SQL queries
  - `NODE_CARDS/*.md`: Per-node transformation documentation with schemas, SQL, config
  - `RUN_HISTORY.md`: Consolidated run memos with newest first

- **DocGenerator Phase 2 - Full Metadata Surfacing**: All tracked Story metadata now surfaced for AI consumption
  - **README.md enhancements**: Run Health Summary, Data Freshness indicator, Key Metrics (rows in/out/dropped), Git info, Pipeline DAG (Mermaid)
  - **Node Cards enhancements**: Sample Data, Null Profile, Column Statistics, Failed Rows Samples, Source Files, Delta Write Info, Duration History, Cross-run Comparison, Execution Steps, Retry History, Environment
  - **New helper methods**: `_render_mermaid_dag()`, `_render_sample_data_table()`, `_render_null_profile()`, `_render_column_statistics()`, `_render_failed_rows_samples()`

- **Centralized Error Suggestions Engine**: Rich contextual error suggestions with story integration

- **Remote Storage Support**: DocGenerator now writes to ADLS when connection is configured

- **Semantic Layer Docs**: Semantic layer now included in project-level documentation

### Changed

- **TECHNICAL_DETAILS.md**: Now shows all output schemas instead of just final node
- **RUN_HISTORY.md**: Multiple runs consolidated into single file (newest first)
- **Project-level Aggregation**: Docs now aggregate across all pipelines in a project

## [2.9.0] - 2026-01-20

### Added - Engine Parity & Spark Improvements

- **Polars Azure SQL Read Support**: Polars engine now supports reading from Azure SQL/SQL Server databases, completing engine parity across all three engines (Pandas, Spark, Polars)
  - Supports `azure_sql`, `sql_server`, and `sql` format types
  - Automatic schema.table parsing with `dbo` default schema
  - Returns Polars LazyFrame for lazy evaluation

### Fixed

- **Spark cloudFiles.schemaLocation**: Schema location path now correctly resolves through write connection for Auto Loader streaming
- **Spark Delta Streaming Properties**: Delta table properties (optimizeWrite, autoCompact) now correctly applied for streaming writes
- **Spark Column Name Escaping**: Column names with special characters now escaped with backticks in Spark engine
- **regex_replace Transformer**: Fixed duplicate column bug when replacing values

### Changed

- **Python 3.9 Compatibility**: Multiple fixes for CI compatibility including black version pinning and conditional imports

## [2.8.0] - 2026-01-18

### Added - AI Assistant MCP Server Enhancements

- **odibi-knowledge MCP Server** (`odibi_mcp`): Now includes 21 tools for AI assistants
  - Integrated into main package via `pip install odibi[mcp]` or `pip install odibi[mcp-rag]`

- **New Decision Support Tools**:
  - `suggest_pattern` - Recommends the right pattern (scd2, merge, dimension, fact, aggregation, date_dimension) based on use case description with keyword matching and confidence scoring
  - `get_engine_differences` - Documents critical differences between Spark, Pandas/DuckDB, and Polars SQL dialects (type names, array indexing, date functions, etc.)
  - `get_validation_rules` - Complete reference for all 10 validation rule types with YAML examples

- **Code Generation Tools** (from previous session):
  - `generate_transformer` - Generates complete Python code for custom transformers with correct signature
  - `generate_pipeline_yaml` - Generates complete valid YAML pipeline configs
  - `validate_yaml` - Validates YAML configs and returns specific errors before runtime
  - `diagnose_error` - Diagnoses common odibi errors and suggests fixes
  - `get_example` - Dynamically loads examples from 150+ documentation files

- **AI Assistant Configuration**:
  - Updated `.clinerules` with all 21 MCP tools organized by category
  - Updated `.continue/rules.md` for Continue IDE integration
  - Updated `docs/guides/ai-assistant-setup.md` with complete tool reference

### Testing

- **MCP Knowledge Tests**: Added 29 unit tests for all MCP knowledge tools (`tests/unit/test_mcp_knowledge.py`)

### Documentation

- Complete MCP tool reference in `docs/guides/ai-assistant-setup.md`

## [2.7.0] - 2026-01-14

### Added - Excel Reading Enhancements

- **Excel Glob Patterns**: Read multiple Excel files with glob patterns like `"Sales/*.xlsx"` or `"data/**/*.xlsx"`
- **Sheet Pattern Matching**: New `sheet_pattern` option filters sheets by pattern (e.g., `["*powerbi*", "*power bi*"]`)
- **Source File Tracking**: New `add_source_file` option adds `_source_file` and `_source_sheet` columns for data lineage
- **Cloud Excel Support**: Excel reading now works with Azure Blob Storage and S3 via fsspec integration

### Fixed

- **SQL Server Overwrite**: Fixed `auto_create_schema` and `overwrite_options` passthrough in SQL Server overwrite mode

## [2.6.6] - 2026-01-14

### Fixed

- **Derived metrics now appear at end of views**: Simple metrics are emitted first in YAML order, then derived metrics at the end. This ensures predictable column ordering matching source tables.

## [2.6.5] - 2026-01-14

### Fixed

- **View columns now preserve YAML order**: Metrics appear in the order listed in `views.metrics`, not alphabetically sorted

## [2.6.4] - 2026-01-14

### Added

- **Semantic Layer: Display Labels** for metrics and dimensions:
  - New `label` field on `MetricDefinition` and `DimensionDefinition`
  - Controls column alias in generated views (e.g., `AS [Total Calendar Hours]`)
  - Defaults to `name` if not specified
  - Column aliases now wrapped in `[]` brackets for SQL Server compatibility with spaces

### Fixed

- **Version now read dynamically** from package metadata via `importlib.metadata`:
  - `odibi.__version__` now matches `pyproject.toml` automatically
  - Removed hardcoded `__version__` from submodules (`validation`, `testing`, `story`, `semantics`)
  - Stories and all version references now show the correct installed version

## [2.6.1] - 2026-01-11

### Added - Executive Dashboard Views & SLA Tracking

- **Executive Dashboard Views** (SQL Server sync):
  - `vw_pipeline_health_status` - RAG status per pipeline with health reasons
  - `vw_exec_overview` - Project-level summary with 7d/30d/90d success rates and trends
  - `vw_table_freshness` - Data staleness monitoring with freshness RAG
  - `vw_pipeline_sla_status` - SLA compliance dashboard with breach detection
  - `vw_exec_current_issues` - Currently failing pipelines with error details
  - `vw_pipeline_risk` - Risk scoring based on failure rate and criticality
  - `vw_cost_summary` - Cost tracking with 7d/30d trends

- **Business Context Table** (`dim_pipeline_context`):
  - Manually populated dimension for business metadata
  - Fields: `business_owner`, `business_process`, `business_criticality`
  - Enhances executive views with priority-based alerting

- **Cost Tracking Columns**:
  - Added `estimated_cost_usd`, `actual_cost_usd`, `cost_source` to `meta_pipeline_runs`
  - Added `estimated_cost_usd` to `meta_node_runs`
  - Cost aggregation in `meta_daily_stats`

- **SLA Tracking Enhancement**:
  - Added `environment` column to `meta_sla_status` for multi-environment support
  - SLA sync now properly replicates to SQL Server

### Fixed

- Schema mismatch in test fixtures for `meta_pipeline_runs` (21 vs 24 fields)
- SQL Server DDL for `meta_sla_status` missing `environment` column
- `cost_trend` in `vw_cost_summary` now correctly typed as FLOAT

### Documentation

- Added Executive Dashboard Views section to `docs/features/observability.md`
- Documented `dim_pipeline_context` schema and usage
- Added SQL examples for populating business context

## [2.6.0] - 2026-01-10

### Added - Developer Experience: Golden Path & Debugging

- **Golden Path Templates** (`odibi init`):
  - Templates now aligned with `docs/golden_path.md` canonical examples
  - Three templates: `hello`, `scd2`, `star-schema`
  - Each template includes sample data from canonical examples
  - Improved interactive prompt with descriptions

- **Frictionless Debugging** (`PipelineResults.debug_summary()`):
  - New method generates actionable next steps when pipelines fail
  - Shows failed nodes with truncated error messages
  - Points to story path and specific debugging commands
  - Automatically printed by CLI on failure

- **Story Commands** (`odibi story last`, `odibi story show`):
  - `odibi story last` - Opens most recent story (HTML in browser, JSON summary)
  - `odibi story last --node <name>` - Filter to specific node details
  - `odibi story show <path>` - View any story file

- **Improved CLI Output**:
  - Success: Shows story path and view command
  - Failure: Shows debug summary with next steps
  - CLI epilog updated with Golden Path quick start

### Changed

- `odibi init` now copies sample data from canonical examples
- README template updated with Golden Path workflow and debugging guide
- CLI help reorganized into "Golden Path", "Core Commands", and "Debugging" sections

### Fixed

- **Validation bug**: Patterns (`dimension`, `fact`, `scd2`, etc.) were incorrectly failing validation with "not registered" error
- **Story search**: `odibi story last` now recursively searches nested story directories

## [2.5.0] - 2026-01-09

### Added - System Environments & SQL Server Backend

- **Environment Tagging** (`system.environment`):
  - Tag all `meta_runs` and `meta_state` records with environment (dev, qat, prod)
  - Enables cross-environment querying from a single catalog location
  - Environment column added to both Delta and SQL Server schemas

- **SQL Server System Backend** (`SqlServerSystemBackend`):
  - Store system catalog tables in SQL Server instead of Delta
  - Auto-creates schema and tables (`[odibi_system].[meta_runs]`, `[odibi_system].[meta_state]`)
  - Configure via `system.connection` pointing to sql_server type connection
  - `system.schema_name` controls target schema (default: `odibi_system`)

- **System Sync** (`odibi system sync`):
  - New CLI command to sync system data between backends
  - Push local development runs/state to centralized SQL Server
  - `sync_from` config specifies source backend
  - Options: `--env`, `--tables runs|state`, `--dry-run`

- **SyncFromConfig** model:
  - `connection`: Source connection name
  - `path`: Source path (for file-based backends)
  - `schema_name`: Source schema (for SQL Server)

### Documentation
- Updated `docs/features/catalog.md` with SQL Server backend, environment tagging, and sync sections
- Updated `docs/guides/environments.md` with system environment use cases
- Regenerated `docs/reference/yaml_schema.md` with new config models

## [2.4.2] - 2026-01-09

### Testing
- **FK Validation Coverage**: Added 51 new tests for `fk.py` (32% → 88% coverage)
  - Full RelationshipConfig and RelationshipRegistry tests
  - FKValidator Pandas engine tests with orphan detection
  - validate_fk_on_load convenience function tests (error, warn, filter modes)
  - parse_relationships_config tests
- **Explanation Linter Coverage**: Added 42 new tests for `explanation_linter.py` (40% → 100% coverage)
  - All lint rules tested (E001-E004, W001)
  - All lazy phrases and required sections validated
  - format_issues and has_errors methods tested

## [2.4.1] - 2026-01-09

### Fixed
- **Freshness Validation Bug**: Fixed `TypeError` in freshness check when datetime conversion fails (returns `None` instead of `pd.NaT`)

### Testing
- **Validation Module Coverage**: Added 54 new tests for validation module (109 → 163 total)
  - Full Polars engine coverage for all test types (NOT_NULL, UNIQUE, RANGE, ACCEPTED_VALUES, REGEX_MATCH, FRESHNESS, SCHEMA)
  - Polars LazyFrame support tested
  - `write_quarantine()` function fully tested
  - Exception handling paths covered
  - Missing column edge cases for all engines

## [2.4.0] - 2026-01-09

### Open Source Release

- **License**: Changed from MIT to Apache 2.0
- **PyPI**: Published to PyPI (`pip install odibi`)
- **Documentation**: Deployed docs site to GitHub Pages
- **Community**: Added GitHub issue templates and enabled Discussions
- **Cleanup**: Removed internal/experimental modules (agents, internal docs)
- **Public Docs**: Added `docs/philosophy.md` with project principles

## [2.2.0] - 2026-01-01

### Added - SQL Server Merge Enhancements

- **Incremental Merge Optimization** (`merge_options.incremental`):
  - `incremental: true` - Reads target hashes, compares in Spark/Pandas/Polars, only writes changed rows to staging
  - `hash_column: _hash_diff` - Use existing hash column for change detection
  - `change_detection_columns: [col1, col2]` - Compute hash from specified columns
  - Auto-detects `_hash_diff` if present, otherwise computes from all non-key columns

- **Audit Columns** (`merge_options.audit_cols`):
  - `created_col` - Set to GETUTCDATE() on INSERT only
  - `updated_col` - Set to GETUTCDATE() on INSERT and UPDATE
  - Auto-added to table on `auto_create_table`

- **Spark Engine Parity**:
  - `merge_pandas` now supports `auto_create_schema`, `auto_create_table`, `primary_key_on_merge_keys`
  - All engines (Spark, Pandas, Polars) now have feature parity for SQL Server merge

## [2.1.1] - 2025-12-10

### Performance - Delta Write Optimization
- **Skip Redundant Table Registration**: Tables using `register_table` now check `catalog.tableExists()` before running `CREATE TABLE IF NOT EXISTS`, saving 10-20s per incremental write.
- **Batch Table Properties**: `ALTER TABLE SET TBLPROPERTIES` now batches all properties into a single SQL statement instead of one-per-property, saving 3-6s per node.
- **Cache Table Existence Checks**: `NodeExecutor` now caches table existence checks per execution, avoiding repeated Delta table open + limit(1).collect() operations (3-5s each).

These optimizations target the ~96% write phase overhead identified in Bronze pipeline profiling, with expected cumulative savings of 15-30s per node for incremental Delta writes.

## [2.1.0] - 2025-11-21

### Added - Developer Experience (DX)
- **Unified Key Vault Support**: Fetch credentials for ANY connection (ADLS, Azure SQL) from Key Vault using `key_vault_name` and `secret_name`, regardless of authentication mode (SAS, Account Key, SQL Auth).
- **Master Template (`odibi create`)**: Comprehensive, verifiable "Kitchen Sink" template documenting every feature with inline comments.
- **Auto-Detect Auth**: Azure ADLS connections now auto-detect auth mode (`sas_token`, `key_vault`, `service_principal`, or `managed_identity`) based on provided config.
- **Spark Engine Hardening**:
  - Fixed SQL transformation support (`execute_sql`) on Spark context.
  - Added native PySpark implementations for data validation (`ranges`, `allowed_values`).
  - Enabled proper JDBC connection string generation for Azure SQL on Spark.
- **Delta Connection Support**: Native support for `type: delta` in configuration, creating `LocalConnection` (path-based) or `DeltaCatalogConnection` (catalog-based) automatically.
- **Documentation**: Explanatory comments in templates for Retry Strategies, Validation Modes, and Security best practices.

### Fixed
- **Spark SQL Crash**: Fixed `SparkEngine.execute_sql` trying to call `.items()` on SparkContext.
- **Validation Logic**: Decoupled validation logic from Node execution, allowing engine-specific implementations (preventing Pandas logic from running on Spark DataFrames).
- **Configuration Gaps**: Resolved discrepancies between `odibi create` template and actual codebase capabilities.

## [2.0.0] - 2025-11-20

### Added - Production Hardening (Phase 4)
- **Retry Logic**: Configurable exponential backoff for node failures (`retry` config section).
- **Checkpointing**: Resume failed pipelines from last successful node with `--resume-from-failure`.
- **Parallel Execution**: Execute independent nodes concurrently using execution layers.
- **Alerting System**: Webhook integration for Slack/Teams notifications on start/success/failure.
- **PII Redaction**: `sensitive: true` flag on nodes to mask data in generated stories.
- **Structured Logging**: JSON logging support for integration with log aggregators (Splunk, Datadog).
- **Error Strategies**: Configurable failure handling (`fail_fast`, `fail_later`, `ignore`).
- **State Management**: `StateManager` to track execution status for checkpointing.

### Changed
- **Performance**: optimized execution graph resolution.
- **Doctor**: Enhanced system diagnostics to check for new production features.

## [1.3.0] - 2025-11-15

### Added - CLI & Connectivity (Phase 3)
- **Full CLI Suite**:
  - `odibi doctor`: System diagnostics.
  - `odibi graph`: Visualization of pipeline dependencies.
  - `odibi validate`: Schema and logic validation.
- **Azure SQL Connector**: Production-ready SQLAlchemy/ODBC connection with Managed Identity support.
- **Story Themes**: Custom styling for HTML reports (Corporate, Dark, Minimal).
- **Story Renderers**: Pluggable renderers for HTML, Markdown, and JSON outputs.
- **Documentation**: Comprehensive CLI reference.

## [1.2.0-alpha.4-phase2.5] - 2025-11-10

### Added
- **CLI Module (`odibi/cli/`)**: Dedicated command-line interface
  - `odibi run config.yaml` - Execute pipelines
  - `odibi validate config.yaml` - Validate configuration
  - Entry point via `python -m odibi` or `odibi` command
- **Phase 3 Scaffolding**: Empty modules with comprehensive documentation
  - `odibi/operations/` - Built-in operations (pivot, join, etc.)
  - `odibi/transformations/` - Transformation registry
  - `odibi/validation/` - Quality enforcement
  - `odibi/testing/` - Testing utilities
- **Dependencies for Phase 3**:
  - `markdown2>=2.4.0` - Story markdown rendering
  - `Jinja2>=3.1.0` - HTML templating
  - `pyodbc>=5.0.0` (optional) - Azure SQL support
  - `sqlalchemy>=2.0.0` (optional) - SQL toolkit
- **87 new tests** - Comprehensive coverage increase
  - 11 CLI unit tests
  - 21 module structure tests
  - 14 CLI integration tests
  - 41 pandas_engine tests (21% → 94% coverage!)
- **CI/CD Enhancement**: New test-sql job for SQL dependencies

### Changed
- **Test coverage**: 68% → 79% (+16% improvement!)
- **Test count**: 137 → 224 tests (+87 tests, +63%)
- **Project structure**: Reorganized for Phase 3 readiness
- **README.md**: Updated with CLI usage examples
- **PROJECT_STRUCTURE.md**: Complete restructure documentation
- **Version**: 1.2.0-alpha.3 → 1.2.0-alpha.4-phase2.5

### Technical
- Zero breaking changes to public API
- Fully backward compatible with Phase 2C
- All Python versions (3.9-3.12) validated
- CLI fully functional and tested
- Phase 3 modules importable but empty (v0.0.0)

### Documentation
- Created PHASE3_ROADMAP.md
- Updated PROJECT_STRUCTURE.md
- Enhanced module docstrings
- Clear separation between implemented and planned features

---

## [1.2.0-alpha.3-phase2c] - 2025-11-10

### Added - Performance & Setup Utilities (Phase 2C)
- **Parallel Key Vault fetching** - 3x+ faster startup with `configure_connections_parallel()`
- **Timeout protection** - 30s default timeout for Key Vault operations prevents hanging
- **Setup utilities module** - `odibi.utils.setup_helpers` with programmatic configuration
- **Databricks validation** - `validate_databricks_environment()` checks runtime/Spark/dbutils
- **Interactive setup notebook** - `setup/databricks_setup.ipynb` with step-by-step guide
- **Performance walkthrough** - `walkthroughs/phase2c_performance_keyvault.ipynb`
- **Multi-account test notebook** - `walkthroughs/databricks_multiaccount_test.ipynb`
- **Complete Databricks test** - `walkthroughs/databricks_complete_test.ipynb`
- **15 new tests** for setup utilities (`tests/test_setup_helpers.py`)
- `KeyVaultFetchResult` dataclass for detailed error reporting
- `pyarrow>=10.0.0` added to dependencies for Delta Lake support

### Fixed
- **CRITICAL:** `SparkEngine.execute_sql()` now registers context DataFrames as temp views
  - Was causing "table not found" errors in SQL transformations
  - All SQL queries with context now work correctly
- **CRITICAL:** `SparkEngine` now properly exported from `odibi.engine` module
  - Can now import with `from odibi.engine import SparkEngine`
- Added timeout protection to `AzureADLS.get_storage_key()` to prevent indefinite hanging

### Changed
- CI workflow now installs `.[all,dev]` for complete test coverage
- Version bumped to `1.2.0-alpha.3`
- Dev dependencies now include PySpark, Delta Spark, and Azure packages
- Updated PHASES.md and STATUS.md to reflect Phase 2C completion

### Databricks Validation
- Multi-account ADLS (2 storage accounts configured and verified)
- Cross-account data transfer (medallion architecture: Bronze → Silver)
- Delta Lake time travel (versionAsOf tested)
- Schema introspection (get_schema, get_shape, count_rows)
- SQL transformations with temp view registration
- Complete pipeline execution
- All Phase 2 features validated in production Databricks environment

### Performance
- 3x faster startup with 3 Key Vault connections
- 4.4x faster startup with 5 Key Vault connections
- Timeout protection prevents indefinite waits
- Detailed per-connection timing metrics

### Tests
- 137 total tests passing (was 122)
- 15 new setup utility tests
- All Phase 2A and 2B tests still pass
- Zero breaking changes

## [1.2.0-alpha.2-phase2b] - 2025-11-09

### Added - Delta Lake Support (Phase 2B)
- **Delta Lake read/write** support in PandasEngine using `deltalake` package
- **Delta Lake read/write** support in SparkEngine using `delta-spark` package
- **Time travel** with `versionAsOf` option for reading specific Delta versions
- **VACUUM operation** (`vacuum_delta()`) to clean old files and save storage
- **History tracking** (`get_delta_history()`) to list all Delta table versions
- **Restore operation** (`restore_delta()`) to rollback to previous versions
- **Partitioning support** with performance anti-pattern warnings
- **12 comprehensive Delta tests** in `tests/test_delta_pandas.py`
- `delta-spark>=2.3.0` dependency added to `spark` extras

### Changed
- SparkEngine now auto-configures Delta Lake support when `delta-spark` is available
- Both engines now emit warnings when using partitioning to prevent performance issues
- Updated STATUS.md to reflect Phase 2B completion
- Updated PHASES.md with Phase 2B deliverables marked complete

### Notes
- Delta Lake is now fully integrated with both Pandas and Spark engines
- All Delta operations work seamlessly with ADLS connections
- Tests pass with 122 total tests (84 core + 26 ADLS + 12 Delta)
- Phase 2B complete - moving to Phase 2C (Performance & Polish)

## [1.2.0-alpha.1-phase2a] - 2025-11-09

### Added
- **Avro format support** in PandasEngine for read/write operations
- **PipelineManager** class for multi-pipeline orchestration from YAML
- **Pipeline.from_yaml()** now returns PipelineManager (backward-compatible)
- Comprehensive `examples/template_full.yaml` documenting all YAML options
- `fastavro>=1.8.0` dependency for Avro support
- `pandasql>=0.7.3` dependency for SQL fallback
- **Story configuration** now requires explicit connection reference
- Validation that story connection exists in connections section
- Complete documentation: `docs/CONFIGURATION_EXPLAINED.md` (500+ lines)

### Changed
- **BREAKING**: `ProjectConfig` now requires `story`, `connections`, and `pipelines` fields (no defaults)
- **BREAKING**: Stories now use connection pattern - `story.connection` is mandatory
- **BREAKING**: Removed `DefaultsConfig` and `PipelineDiscoveryConfig` classes
- **BREAKING**: Settings flattened to top-level (retry, logging, story instead of nested defaults)
- **API Improvement**: `Pipeline.from_yaml()` returns manager with `run()`, `run('name')`, `run(['names'])` methods
- Run all pipelines by default, specify by name (not index) for clarity
- Single source of truth: `ProjectConfig` represents entire YAML (no raw dict parsing)
- Updated PHASES.md to include Avro in SparkEngine Phase 3 roadmap

### Migration Guide (v1.0 → v1.1)

**Before (v1.0):**
``` yaml
connections:
  local:
    type: local
    base_path: ./data

# Story path was implicit/floating
```

**After (v1.1):**
``` yaml
connections:
  data:
    type: local
    base_path: ./data
  outputs:
    type: local
    base_path: ./outputs

story:
  connection: outputs  # Required: explicit connection
  path: stories/       # Resolved to ./outputs/stories/
  enabled: true

retry:
  max_attempts: 3
  backoff_seconds: 2.0

logging:
  level: INFO

pipelines:
  - name: my_pipeline
    # ... rest of config
```

**Key Changes:**
1. Add `story.connection` field pointing to an existing connection
2. Move retry/logging settings to top-level (remove `defaults` wrapper)
3. All three sections (`story`, `connections`, `pipelines`) are now mandatory

**Why:** Stories now follow the same explicit connection pattern as data, providing clear traceability and single source of truth.

### Fixed
- Dependency scanning across entire odibi module (all external deps captured)
- Config validation now prevents missing story connections
- Eliminated dual parsing (ProjectConfig is single source of truth)

## [1.1.0-alpha.1-ci-setup] - 2025-11-06

### Added
- Continuous Integration workflow (`.github/workflows/ci.yml`) for multi-Python (3.9–3.12) testing
- Pre-commit configuration (`.pre-commit-config.yaml`) for Black, Ruff, and file hygiene checks
- Pip caching and Codecov coverage integration for faster, visible builds

### Improved
- All 89 tests passing (78 Pandas core, 8 Azure connection, 3 Spark imports)
- Codebase reformatted and linted automatically
- Code quality gates now active on every commit (local) and push (remote)

### Notes
- Phase 1D complete: CI/CD infrastructure now active on every commit and push
- CI runs on Ubuntu with Python 3.9, 3.10, 3.11, 3.12
- Pre-commit hooks enforce Black formatting, Ruff linting, YAML/TOML validation

## [1.1.0-alpha.1] - TBD

### Added
- Scaffolded Spark engine with import guards (Phase 1 - stubs only)
- Scaffolded Azure connections: ADLS Gen2, Azure SQL, local DBFS mock
- Open-source governance files: CONTRIBUTING.md, CODE_OF_CONDUCT.md, SECURITY.md, CODEOWNERS
- CHANGELOG.md following Keep a Changelog format
- Import guard tests for optional dependencies
- Connection path resolution tests (no network I/O)
- Type distribution support (`py.typed` marker file)

### Changed
- Flattened optional dependencies in `pyproject.toml` (removed self-referencing `[all]` extra)
- Commented out CLI entry point (not implemented yet)

### Fixed
- Package configuration for better dependency resolution

## [1.0.0] - 2025-11-05

### Added
- Initial release: Pandas MVP with 78 passing tests
- Core framework components:
  - Context manager for pipeline execution
  - Registry for managing nodes and connections
  - DAG-based dependency graph
  - Pipeline orchestration
- Local filesystem connection
- Pydantic-based configuration system
- YAML pipeline definitions
- Comprehensive examples and documentation
- Getting started walkthrough notebook
- Development setup with Black, Ruff, mypy
- Test suite with pytest

### Documentation
- README with quickstart guide
- Example pipelines and configurations
- API reference for core components

[Unreleased]: https://github.com/henryodibi11/Odibi/compare/v1.1.0-alpha.1...HEAD
[1.1.0-alpha.1]: https://github.com/henryodibi11/Odibi/compare/v1.0.0...v1.1.0-alpha.1
[1.0.0]: https://github.com/henryodibi11/Odibi/releases/tag/v1.0.0
