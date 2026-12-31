"""Configuration models for ODIBI framework."""

import re
import warnings
from collections.abc import Mapping
from enum import Enum
from typing import Any, Dict, List, Literal, Optional, Tuple, Union, get_args, get_origin

try:
    from typing import Annotated
except ImportError:
    from typing_extensions import Annotated

import difflib

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    SecretStr,
    Tag,
    field_validator,
    model_validator,
)

# Regex for valid pipeline/node names: alphanumeric + underscore, no leading digits
_VALID_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_VALID_NAME_PATTERN = "^[a-zA-Z_][a-zA-Z0-9_]*$"


class StrictModel(BaseModel):
    """Base model that rejects unknown keys with a "did you mean?" hint.

    Most config typos used to be silently dropped (Pydantic's default
    ``extra="ignore"``), so an AI agent could misspell a key and get a green
    validation with no effect at runtime. Strict models make that a hard error
    and suggest the closest valid field — so wrong YAML fails loudly and early.

    Genuinely open-ended payloads (engine ``options``, transformer ``params``,
    custom connections) are typed as ``Dict[str, Any]`` / ``extra="allow"`` and
    are intentionally NOT strict.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    @model_validator(mode="before")
    @classmethod
    def _reject_unknown_keys(cls, data):
        if not isinstance(data, dict):
            return data
        allowed = set()
        for name, field in cls.model_fields.items():
            allowed.add(name)
            if field.alias:
                allowed.add(field.alias)
            if field.validation_alias and isinstance(field.validation_alias, str):
                allowed.add(field.validation_alias)
        unknown = [k for k in data if k not in allowed]
        if unknown:
            parts = []
            for key in unknown:
                near = difflib.get_close_matches(str(key), allowed, n=1, cutoff=0.6)
                parts.append(f"'{key}' (did you mean '{near[0]}'?)" if near else f"'{key}'")
            raise ValueError(
                f"Unknown key(s) for {cls.__name__}: {', '.join(parts)}. "
                f"Allowed keys: {', '.join(sorted(allowed))}."
            )
        return data


class EngineType(str, Enum):
    """Supported execution engines."""

    SPARK = "spark"
    PANDAS = "pandas"
    POLARS = "polars"


class ConnectionType(str, Enum):
    """Supported connection types."""

    LOCAL = "local"
    AZURE_BLOB = "azure_blob"
    DELTA = "delta"
    SQL_SERVER = "sql_server"
    HTTP = "http"
    UNITY_CATALOG = "unity_catalog"
    DATABRICKS = "databricks"


class WriteMode(str, Enum):
    """Write modes for output operations.

    Values:
    * `overwrite` - Replace all existing data. Use for full refresh, dimensions.
    * `append` - Add rows without checking for duplicates. Use for true append-only logs.
    * `upsert` - Update existing rows by key, insert new. Use for Silver/Gold with updates.
    * `append_once` - Insert only rows where keys don't exist (idempotent). **Recommended for Bronze ingestion.** Requires `keys` in write options. Safe to retry/rerun without creating duplicates.
    * `merge` - SQL Server MERGE via staging table + T-SQL MERGE statement.

    **Choosing the right mode:**

    | Mode | Existing Keys | New Keys | Use Case |
    |------|--------------|----------|----------|
    | overwrite | Deleted | Inserted | Full refresh, dimensions |
    | append | Duplicated | Inserted | True append-only logs |
    | upsert | Updated | Inserted | Silver/Gold with updates |
    | append_once | Skipped | Inserted | Idempotent Bronze ingestion |
    | merge | Updated | Inserted | SQL Server targets |
    """

    OVERWRITE = "overwrite"
    APPEND = "append"
    UPSERT = "upsert"
    APPEND_ONCE = "append_once"
    MERGE = "merge"


class DeleteDetectionMode(str, Enum):
    """
    Delete detection strategies for Silver layer processing.

    Values:
    * `none` - No delete detection (default). Use for append-only facts.
    * `snapshot_diff` - Compare Delta version N vs N-1 keys. Use for full snapshot sources only.
    * `sql_compare` - LEFT ANTI JOIN Silver keys against live source. Recommended for HWM ingestion.
    """

    NONE = "none"
    SNAPSHOT_DIFF = "snapshot_diff"
    SQL_COMPARE = "sql_compare"


class LogLevel(str, Enum):
    """Logging levels."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


class AlertType(str, Enum):
    """Types of alerting channels."""

    WEBHOOK = "webhook"
    SLACK = "slack"
    TEAMS = "teams"  # Uses Power Automate workflow format (classic webhooks retired Dec 2025)
    TEAMS_WORKFLOW = "teams_workflow"  # Alias for teams (explicit Power Automate)


class AlertEvent(str, Enum):
    """Events that trigger alerts."""

    ON_START = "on_start"
    ON_SUCCESS = "on_success"
    ON_FAILURE = "on_failure"
    ON_QUARANTINE = "on_quarantine"
    ON_GATE_BLOCK = "on_gate_block"
    ON_THRESHOLD_BREACH = "on_threshold_breach"


class AlertConfig(BaseModel):
    """
    Configuration for alerts with throttling support.

    Supports Slack, Teams, and generic webhooks with event-specific payloads.

    **Available Events:**
    - `on_start` - Pipeline started
    - `on_success` - Pipeline completed successfully
    - `on_failure` - Pipeline failed
    - `on_quarantine` - Rows were quarantined
    - `on_gate_block` - Quality gate blocked the pipeline
    - `on_threshold_breach` - A threshold was exceeded

    Example:
    ```yaml
    alerts:
      - type: slack
        url: "${SLACK_WEBHOOK_URL}"
        on_events:
          - on_failure
          - on_quarantine
          - on_gate_block
        metadata:
          throttle_minutes: 15
          max_per_hour: 10
          channel: "#data-alerts"
    ```
    """

    type: AlertType
    url: str = Field(description="Webhook URL")
    on_events: List[AlertEvent] = Field(
        default=[AlertEvent.ON_FAILURE],
        description="Events to trigger alert: on_start, on_success, on_failure, on_quarantine, on_gate_block, on_threshold_breach",
    )
    metadata: Dict[str, Any] = Field(
        default_factory=dict,
        description="Extra metadata: throttle_minutes, max_per_hour, channel, etc.",
    )


class ErrorStrategy(str, Enum):
    """Strategy for handling node failures."""

    FAIL_FAST = "fail_fast"  # Stop pipeline immediately
    FAIL_LATER = "fail_later"  # Continue pipeline (dependents skipped) - DEFAULT
    IGNORE = "ignore"  # Treat as success (warning) - Dependents run


class ValidationMode(str, Enum):
    """Validation execution mode."""

    LAZY = "lazy"
    EAGER = "eager"


class ThresholdBreachAction(str, Enum):
    """Action to take when delete threshold is exceeded."""

    WARN = "warn"
    ERROR = "error"
    SKIP = "skip"


class FirstRunBehavior(str, Enum):
    """Behavior when no previous version exists for snapshot_diff."""

    SKIP = "skip"
    ERROR = "error"


# ============================================
# Delete Detection Configuration
# ============================================


class DeleteDetectionConfig(BaseModel):
    """
    Configuration for delete detection in Silver layer.

    ### 🔍 "CDC Without CDC" Guide

    **Business Problem:**
    "Records are deleted in our Azure SQL source, but our Silver tables still show them."

    **The Solution:**
    Use delete detection to identify and flag records that no longer exist in the source.

    **Recipe 1: SQL Compare (Recommended for HWM)**
    ```yaml
    transform:
      steps:
        - operation: detect_deletes
          params:
            mode: sql_compare
            keys: [customer_id]
            source_connection: azure_sql
            source_table: dbo.Customers
    ```

    **Recipe 2: Snapshot Diff (For Full Snapshot Sources)**
    Use ONLY with full snapshot ingestion, NOT with HWM incremental.
    Requires `connection` and `path` to specify the target Delta table for comparison.
    ```yaml
    transform:
      steps:
        - operation: detect_deletes
          params:
            mode: snapshot_diff
            keys: [customer_id]
            connection: silver_conn    # Required: connection to target Delta table
            path: "silver/customers"   # Required: path to target Delta table
    ```

    **Recipe 3: Conservative Threshold**
    ```yaml
    transform:
      steps:
        - operation: detect_deletes
          params:
            mode: sql_compare
            keys: [customer_id]
            source_connection: erp
            source_table: dbo.Customers
            max_delete_percent: 20.0
            on_threshold_breach: error
    ```

    **Recipe 4: Hard Delete (Remove Rows)**
    ```yaml
    transform:
      steps:
        - operation: detect_deletes
          params:
            mode: sql_compare
            keys: [customer_id]
            source_connection: azure_sql
            source_table: dbo.Customers
            soft_delete_col: null  # removes rows instead of flagging
    ```
    """

    mode: DeleteDetectionMode = Field(
        default=DeleteDetectionMode.NONE,
        description="Delete detection strategy: none, snapshot_diff, sql_compare",
    )

    keys: List[str] = Field(
        default_factory=list,
        description="Business key columns for comparison",
    )

    connection: Optional[str] = Field(
        default=None,
        description="For snapshot_diff: connection name to target Delta table (required for snapshot_diff)",
    )
    path: Optional[str] = Field(
        default=None,
        description="For snapshot_diff: path to target Delta table (required for snapshot_diff)",
    )

    soft_delete_col: Optional[str] = Field(
        default="_is_deleted",
        description="Column to flag deletes (True = deleted). Set to null for hard-delete (removes rows).",
    )

    source_connection: Optional[str] = Field(
        default=None,
        description="For sql_compare: connection name to query live source",
    )
    source_table: Optional[str] = Field(
        default=None,
        description="For sql_compare: table to query for current keys",
    )
    source_query: Optional[str] = Field(
        default=None,
        description="For sql_compare: custom SQL query for keys (overrides source_table)",
    )

    snapshot_column: Optional[str] = Field(
        default=None,
        description="For snapshot_diff on non-Delta: column to identify snapshots. "
        "If None, uses Delta time travel (default).",
    )

    on_first_run: FirstRunBehavior = Field(
        default=FirstRunBehavior.SKIP,
        description="Behavior when no previous version exists for snapshot_diff",
    )

    max_delete_percent: Optional[float] = Field(
        default=50.0,
        ge=0.0,
        le=100.0,
        description="Safety threshold: warn/error if more than X% of rows would be deleted",
    )

    on_threshold_breach: ThresholdBreachAction = Field(
        default=ThresholdBreachAction.WARN,
        description="Behavior when delete percentage exceeds max_delete_percent",
    )

    @model_validator(mode="after")
    def validate_mode_requirements(self):
        """Validate that required fields are present for each mode."""
        if self.mode == DeleteDetectionMode.NONE:
            return self

        if not self.keys:
            raise ValueError(
                f"DeleteDetectionConfig validation failed: 'keys' is required when mode='{self.mode.value}'. "
                f"Specify the business key column(s) to identify deleted records. "
                f"Example: keys: ['customer_id'] or keys: ['order_id', 'line_num']"
            )

        # Note: snapshot_diff can use connection+path OR fallback to context inference
        # Validation at runtime in detect_deletes transformer will warn if neither available

        if self.mode == DeleteDetectionMode.SQL_COMPARE:
            if not self.source_connection:
                raise ValueError(
                    "DeleteDetectionConfig validation failed: 'source_connection' is required for mode='sql_compare'. "
                    "Specify the connection name that points to the live source database. "
                    "Example: source_connection: 'azure_sql'"
                )
            if not self.source_table and not self.source_query:
                raise ValueError(
                    "DeleteDetectionConfig validation failed: Either 'source_table' or 'source_query' is required for mode='sql_compare'. "
                    "Specify the table/query to compare against for detecting deleted records. "
                    "Example: source_table: 'dbo.Customers' or source_query: 'SELECT customer_id FROM dbo.Customers WHERE active = 1'"
                )

        return self


# ============================================
# Write Metadata Configuration
# ============================================


class WriteMetadataConfig(BaseModel):
    """
    Configuration for metadata columns added during Bronze writes.

    ### 📋 Bronze Metadata Guide

    **Business Problem:**
    "We need lineage tracking and debugging info for our Bronze layer data."

    **The Solution:**
    Add metadata columns during ingestion for traceability.

    **Recipe 1: Add All Metadata (Recommended)**
    ```yaml
    write:
      connection: bronze
      table: customers
      mode: append
      add_metadata: true  # adds all applicable columns
    ```

    **Recipe 2: Selective Metadata**
    ```yaml
    write:
      connection: bronze
      table: customers
      mode: append
      add_metadata:
        extracted_at: true
        source_file: true
        source_connection: false
        source_table: false
    ```

    **Available Columns:**
    - `_extracted_at`: Pipeline execution timestamp (all sources)
    - `_source_file`: Source filename/path (file sources only)
    - `_source_connection`: Connection name used (all sources)
    - `_source_table`: Table or query name (SQL sources only)
    """

    extracted_at: bool = Field(
        default=True,
        description="Add _extracted_at column with pipeline execution timestamp",
    )
    source_file: bool = Field(
        default=True,
        description="Add _source_file column with source filename (file sources only)",
    )
    source_connection: bool = Field(
        default=False,
        description="Add _source_connection column with connection name",
    )
    source_table: bool = Field(
        default=False,
        description="Add _source_table column with table/query name (SQL sources only)",
    )


# ============================================
# Connection Configurations
# ============================================


class BaseConnectionConfig(StrictModel):
    """Base configuration for all connections.

    Strict: unknown keys in a connection block (e.g. ``base_pth`` for
    ``base_path``) are a hard error with a did-you-mean hint instead of being
    silently dropped. The open-ended plugin escape hatch is
    :class:`CustomConnectionConfig` (``extra="allow"``)."""

    type: ConnectionType
    validation_mode: ValidationMode = ValidationMode.LAZY


class LocalConnectionConfig(BaseConnectionConfig):
    """
    Local filesystem connection.

    **When to Use:** Development, testing, small datasets, local processing.

    **See Also:** [AzureBlobConnectionConfig](#azureblobconnectionconfig) for cloud alternatives.

    Example:
    ```yaml
    local_data:
      type: "local"
      base_path: "./data"
    ```
    """

    type: Literal[ConnectionType.LOCAL] = ConnectionType.LOCAL
    base_path: str = Field(default="./data", description="Base directory path")


# --- Azure Blob Auth ---


class AzureBlobAuthMode(str, Enum):
    """Authentication modes for Azure Blob Storage / ADLS Gen2.

    Values:
    * `account_key` - Authenticate using storage account key directly
    * `sas` - Authenticate using Shared Access Signature token
    * `connection_string` - Authenticate using connection string
    * `key_vault` - Retrieve account key from Azure Key Vault
    * `aad_msi` - Authenticate using Azure Active Directory Managed Service Identity
    """

    ACCOUNT_KEY = "account_key"
    SAS = "sas"
    CONNECTION_STRING = "connection_string"
    KEY_VAULT = "key_vault"
    AAD_MSI = "aad_msi"


class AzureBlobKeyVaultAuth(StrictModel):
    """Authentication using Azure Key Vault to retrieve storage account key.

    **When to Use:** Production environments where secrets are managed in Key Vault.

    Attributes:
        mode: Set to "key_vault"
        key_vault: Name of the Azure Key Vault
        secret: Name of the secret containing the storage account key
    """

    mode: Literal[AzureBlobAuthMode.KEY_VAULT] = AzureBlobAuthMode.KEY_VAULT
    key_vault: str
    secret: str


class AzureBlobAccountKeyAuth(StrictModel):
    """Authentication using storage account key directly.

    **When to Use:** Development/testing or when Key Vault is not available.

    Attributes:
        mode: Set to "account_key"
        account_key: Storage account access key (typically from environment variable)
    """

    mode: Literal[AzureBlobAuthMode.ACCOUNT_KEY] = AzureBlobAuthMode.ACCOUNT_KEY
    account_key: str


class AzureBlobSasAuth(StrictModel):
    """Authentication using Shared Access Signature (SAS) token.

    **When to Use:** Temporary, limited-scope access or sharing data with external parties.

    Attributes:
        mode: Set to "sas"
        sas_token: Shared Access Signature token string
    """

    mode: Literal[AzureBlobAuthMode.SAS] = AzureBlobAuthMode.SAS
    sas_token: str


class AzureBlobConnectionStringAuth(StrictModel):
    """Authentication using Azure Storage connection string.

    **When to Use:** Simple local development or when a connection string is provided.

    Attributes:
        mode: Set to "connection_string"
        connection_string: Full Azure Storage connection string
    """

    mode: Literal[AzureBlobAuthMode.CONNECTION_STRING] = AzureBlobAuthMode.CONNECTION_STRING
    connection_string: str


class AzureBlobMsiAuth(StrictModel):
    """Authentication using Azure Active Directory Managed Service Identity.

    **When to Use:** Running in Azure (VM, App Service, Databricks) with managed identity enabled.

    Attributes:
        mode: Set to "aad_msi"
        client_id: Optional client ID for user-assigned managed identity
    """

    mode: Literal[AzureBlobAuthMode.AAD_MSI] = AzureBlobAuthMode.AAD_MSI
    client_id: Optional[str] = None


AzureBlobAuthConfig = Annotated[
    Union[
        AzureBlobKeyVaultAuth,
        AzureBlobAccountKeyAuth,
        AzureBlobSasAuth,
        AzureBlobConnectionStringAuth,
        AzureBlobMsiAuth,
    ],
    Field(discriminator="mode"),
]


class AzureBlobConnectionConfig(BaseConnectionConfig):
    """
    Azure Blob Storage / ADLS Gen2 connection.

    **When to Use:** Azure-based data lakes, landing zones, raw data storage.

    **See Also:** [DeltaConnectionConfig](#deltaconnectionconfig) for Delta-specific options

    Scenario 1: Prod with Key Vault-managed key
    ```yaml
    adls_bronze:
      type: "azure_blob"
      account_name: "myaccount"
      container: "bronze"
      auth:
        mode: "key_vault"
        key_vault: "kv-data"
        secret: "adls-account-key"
    ```

    Scenario 2: Local dev with inline account key
    ```yaml
    adls_dev:
      type: "azure_blob"
      account_name: "devaccount"
      container: "sandbox"
      auth:
        mode: "account_key"
        account_key: "${ADLS_ACCOUNT_KEY}"
    ```

    Scenario 3: MSI (no secrets)
    ```yaml
    adls_msi:
      type: "azure_blob"
      account_name: "myaccount"
      container: "bronze"
      auth:
        mode: "aad_msi"
        # optional: client_id for user-assigned identity
        client_id: "00000000-0000-0000-0000-000000000000"
    ```
    """

    type: Literal[ConnectionType.AZURE_BLOB] = ConnectionType.AZURE_BLOB
    account_name: str
    container: str
    auth: AzureBlobAuthConfig = Field(
        default_factory=lambda: AzureBlobMsiAuth(mode=AzureBlobAuthMode.AAD_MSI),
        description=(
            "Authentication configuration. Choose one mode: "
            "'account_key' (storage key), 'sas' (SAS token), 'connection_string', "
            "'key_vault' (Azure Key Vault), or 'aad_msi' (Managed Identity, default). "
            "For production, prefer key_vault or aad_msi to avoid storing secrets in config."
        ),
    )


class DeltaConnectionConfig(BaseConnectionConfig):
    """
    Delta Lake connection for ACID-compliant data lakes.

    **When to Use:**
    - Production data lakes on Azure/AWS/GCP
    - Need time travel, ACID transactions, schema evolution
    - Upsert/merge operations

    **See Also:** [WriteConfig](#writeconfig) for Delta write options

    Scenario 1: Delta via metastore
    ```yaml
    delta_silver:
      type: "delta"
      catalog: "spark_catalog"
      schema: "silver_db"
    ```

    Scenario 2: Direct path + Node usage
    ```yaml
    delta_local:
      type: "local"
      base_path: "dbfs:/mnt/delta"

    # In pipeline:
    # read:
    #   connection: "delta_local"
    #   format: "delta"
    #   path: "bronze/orders"
    ```
    """

    type: Literal[ConnectionType.DELTA] = ConnectionType.DELTA
    catalog: str = Field(description="Spark catalog name (e.g. 'spark_catalog')")
    schema_name: str = Field(alias="schema", description="Database/schema name")
    table: Optional[str] = Field(
        default=None,
        description="Optional default table name for this connection (used by story/pipeline helpers)",
    )


class DatabricksConnectionConfig(BaseConnectionConfig):
    """Remote Spark session using explicit OAuth M2M or a named CLI OAuth profile.

    Use environment references for credentials, e.g. ``${DATABRICKS_CLIENT_SECRET}``.
    M2M requires host/client credentials and exactly one compute target.
    Alternatively set ``profile`` to use a saved databricks-cli OAuth login;
    host and compute come from that exact profile unless compute is overridden.
    Install a runtime-matched databricks-connect separately, not odibi[spark].
    """

    type: Literal[ConnectionType.DATABRICKS] = ConnectionType.DATABRICKS
    host: Optional[str] = Field(default=None, min_length=1, description="M2M workspace HTTPS URL")
    client_id: Optional[str] = Field(default=None, min_length=1)
    client_secret: Optional[SecretStr] = Field(default=None, description="M2M OAuth secret")
    profile: Optional[str] = Field(
        default=None, min_length=1, description="Exact CLI OAuth profile"
    )
    cluster_id: Optional[str] = Field(default=None, min_length=1)
    serverless: bool = False

    @field_validator("host")
    @classmethod
    def validate_workspace_host(cls, host):
        from urllib.parse import urlsplit

        if host is None:
            return host
        try:
            url = urlsplit(host)
            valid = (
                url.scheme == "https"
                and url.hostname
                and not url.username
                and not url.password
                and url.path in ("", "/")
                and not url.query
                and not url.fragment
                and not any(c.isspace() for c in host)
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("Databricks host must be a workspace HTTPS URL without credentials")
        return host

    @model_validator(mode="after")
    def validate_remote_settings(self):
        if self.cluster_id and self.serverless:
            raise ValueError("Set only one of cluster_id or serverless: true")
        if self.profile is not None:
            if not self.profile.strip():
                raise ValueError("Databricks profile must not be blank")
            if any(value is not None for value in (self.host, self.client_id, self.client_secret)):
                raise ValueError("profile cannot be combined with host or M2M credentials")
            return self
        if not self.host or not self.client_id or self.client_secret is None:
            raise ValueError("Set profile, or provide host, client_id and client_secret for M2M")
        if bool(self.cluster_id) == self.serverless:
            raise ValueError("Set exactly one of cluster_id or serverless: true")
        if not self.client_secret.get_secret_value().strip():
            raise ValueError("Databricks client_secret must not be empty")
        return self


class UnityCatalogConnectionConfig(BaseConnectionConfig):
    """
    Unity Catalog connection for Databricks managed tables.

    Tables are addressed as ``catalog.schema.table``; the UC metastore manages
    backend storage (S3/ADLS/GCS), so Spark needs no direct filesystem access.
    Use this on Databricks (serverless or clusters) when system/story metadata and
    outputs should be **managed** Unity Catalog tables.

    Example:
    ```yaml
    uc_metadata:
      type: "unity_catalog"
      catalog: "workspace"
      schema: "sim_demo"
    ```
    """

    type: Literal[ConnectionType.UNITY_CATALOG] = ConnectionType.UNITY_CATALOG
    catalog: str = Field(description="Unity Catalog catalog name (e.g. 'workspace', 'main')")
    schema_name: str = Field(alias="schema", default="default", description="Schema/database name")
    create_schema: bool = Field(
        default=True,
        description="Issue CREATE SCHEMA IF NOT EXISTS on first validate()",
    )


# --- SQL Server Auth ---


class SQLServerAuthMode(str, Enum):
    """Authentication modes for SQL Server / Azure SQL Database.

    Values:
    * `aad_msi` - Azure Active Directory Managed Service Identity
    * `aad_password` - Azure Active Directory service principal with password
    * `sql_login` - Traditional SQL Server username/password authentication
    * `connection_string` - Full connection string with embedded authentication
    """

    AAD_MSI = "aad_msi"
    AAD_PASSWORD = "aad_password"
    SQL_LOGIN = "sql_login"
    CONNECTION_STRING = "connection_string"


class SQLLoginAuth(StrictModel):
    """SQL Server authentication using username and password.

    **When to Use:** Traditional SQL Server authentication with database-level credentials.

    Attributes:
        mode: Set to "sql_login"
        username: SQL Server login username
        password: SQL Server login password (typically from environment variable)
    """

    mode: Literal[SQLServerAuthMode.SQL_LOGIN] = SQLServerAuthMode.SQL_LOGIN
    username: str
    password: str


class SQLAadPasswordAuth(StrictModel):
    """Azure Active Directory service principal authentication.

    **When to Use:** Azure SQL Database with service principal credentials.

    Attributes:
        mode: Set to "aad_password"
        tenant_id: Azure AD tenant ID
        client_id: Service principal (application) ID
        client_secret: Service principal password
    """

    mode: Literal[SQLServerAuthMode.AAD_PASSWORD] = SQLServerAuthMode.AAD_PASSWORD
    tenant_id: str
    client_id: str
    client_secret: str


class SQLMsiAuth(StrictModel):
    """Azure SQL authentication using Managed Service Identity.

    **When to Use:** Running in Azure with managed identity enabled (recommended for production).

    Attributes:
        mode: Set to "aad_msi"
        client_id: Optional client ID for user-assigned managed identity
    """

    mode: Literal[SQLServerAuthMode.AAD_MSI] = SQLServerAuthMode.AAD_MSI
    client_id: Optional[str] = None


class SQLConnectionStringAuth(StrictModel):
    """SQL Server authentication using a full connection string.

    **When to Use:** When you have a pre-constructed connection string with embedded credentials.

    Attributes:
        mode: Set to "connection_string"
        connection_string: Full ADO.NET or ODBC connection string
    """

    mode: Literal[SQLServerAuthMode.CONNECTION_STRING] = SQLServerAuthMode.CONNECTION_STRING
    connection_string: str


SQLServerAuthConfig = Annotated[
    Union[SQLLoginAuth, SQLAadPasswordAuth, SQLMsiAuth, SQLConnectionStringAuth],
    Field(discriminator="mode"),
]


class SQLServerConnectionConfig(BaseConnectionConfig):
    """
    SQL Server / Azure SQL Database connection.

    **When to Use:** Reading from SQL Server sources, Azure SQL DB, Azure Synapse.

    **See Also:** [ReadConfig](#readconfig) for query options

    Scenario 1: Managed identity (AAD MSI)
    ```yaml
    sql_dw_msi:
      type: "sql_server"
      host: "server.database.windows.net"
      database: "dw"
      auth:
        mode: "aad_msi"
    ```

    Scenario 2: SQL login
    ```yaml
    sql_dw_login:
      type: "sql_server"
      host: "server.database.windows.net"
      database: "dw"
      port: 1433
      driver: "ODBC Driver 17 for SQL Server"
      auth:
        mode: "sql_login"
        username: "dw_writer"
        password: "${DW_PASSWORD}"
    ```
    """

    type: Literal[ConnectionType.SQL_SERVER] = ConnectionType.SQL_SERVER
    host: str
    database: str
    port: int = 1433
    driver: str = "ODBC Driver 18 for SQL Server"
    auth: SQLServerAuthConfig = Field(
        default_factory=lambda: SQLMsiAuth(mode=SQLServerAuthMode.AAD_MSI),
        description=(
            "Authentication configuration. Choose one mode: "
            "'sql_login' (username/password), 'aad_password' (Azure AD service principal), "
            "'aad_msi' (Managed Identity, default), or 'connection_string' (full JDBC string). "
            "For Databricks/Azure, prefer aad_msi for passwordless auth."
        ),
    )


# --- HTTP Auth ---


class HttpAuthMode(str, Enum):
    """Authentication modes for HTTP connections.

    Values:
    * `none` - No authentication required
    * `basic` - HTTP Basic authentication (username:password in Base64)
    * `bearer` - Bearer token authentication (OAuth 2.0 style)
    * `api_key` - Custom API key in header
    """

    NONE = "none"
    BASIC = "basic"
    BEARER = "bearer"
    API_KEY = "api_key"


class HttpBasicAuth(StrictModel):
    """HTTP Basic authentication with username and password.

    **When to Use:** APIs requiring HTTP Basic Auth (RFC 7617).

    Attributes:
        mode: Set to "basic"
        username: Username for Basic authentication
        password: Password for Basic authentication
    """

    mode: Literal[HttpAuthMode.BASIC] = HttpAuthMode.BASIC
    username: str
    password: str = Field(repr=False)


class HttpBearerAuth(StrictModel):
    """Bearer token authentication (OAuth 2.0 style).

    **When to Use:** APIs using OAuth 2.0 or similar bearer token schemes.

    Attributes:
        mode: Set to "bearer"
        token: Bearer token string (typically from environment variable)
    """

    mode: Literal[HttpAuthMode.BEARER] = HttpAuthMode.BEARER
    token: str = Field(repr=False)


class HttpApiKeyAuth(StrictModel):
    """Custom header authentication using one safely rendered API key.

    **When to Use:** APIs requiring custom header-based authentication (e.g., X-API-Key).

    Attributes:
        mode: Set to "api_key"
        api_key: Required non-empty API key
        header_name: Name of the header (default: "Authorization")
        value_template: Template for header value with {token} placeholder (default: "Bearer {token}")
    """

    mode: Literal[HttpAuthMode.API_KEY] = HttpAuthMode.API_KEY
    api_key: str = Field(min_length=1, repr=False)
    header_name: str = "Authorization"
    value_template: str = "Bearer {token}"


class HttpNoAuth(StrictModel):
    """No authentication required for HTTP connection.

    **When to Use:** Public APIs or endpoints that don't require authentication.

    Attributes:
        mode: Set to "none"
    """

    mode: Literal[HttpAuthMode.NONE] = HttpAuthMode.NONE


HttpAuthConfig = Annotated[
    Union[HttpNoAuth, HttpBasicAuth, HttpBearerAuth, HttpApiKeyAuth],
    Field(discriminator="mode"),
]


class HttpConnectionConfig(BaseConnectionConfig):
    """
    HTTP connection.

    Scenario: Bearer token via env var
    ```yaml
    api_source:
      type: "http"
      base_url: "https://api.example.com"
      headers:
        User-Agent: "odibi-pipeline"
      auth:
        mode: "bearer"
        token: "${API_TOKEN}"
    ```
    """

    type: Literal[ConnectionType.HTTP] = ConnectionType.HTTP
    base_url: str = Field(
        description="Base URL for all API requests (e.g., 'https://api.example.com/v1')"
    )
    headers: Dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Default HTTP headers included in all requests. "
            "Example: {'User-Agent': 'odibi-pipeline', 'Accept': 'application/json'}. "
            "Auth headers are typically set via the 'auth' block instead."
        ),
    )
    auth: HttpAuthConfig = Field(
        default_factory=lambda: HttpNoAuth(mode=HttpAuthMode.NONE),
        description=(
            "Authentication configuration. Choose one mode: "
            "'none' (no auth), 'basic' (username/password), 'bearer' (token), "
            "or 'api_key' (custom header). Tokens can use env vars: '${API_TOKEN}'."
        ),
    )


class CustomConnectionConfig(BaseModel):
    """
    Configuration for custom/plugin connections.
    Allows any fields.
    """

    type: str
    validation_mode: ValidationMode = ValidationMode.LAZY
    # Allow extra fields
    model_config = {"extra": "allow"}


# Connection config discriminated union.
#
# A plain Union would defeat the per-type strictness above: a typo'd known-type
# block (e.g. type: azure_blob with a misspelled key) fails its strict model and
# then silently falls through to the permissive CustomConnectionConfig
# (extra="allow"), so the typo is swallowed again. A callable discriminator
# routes each block by its `type`: known types go straight to their strict model
# (so the did-you-mean error surfaces), and only genuinely-unknown plugin types
# reach CustomConnectionConfig.
_CUSTOM_CONNECTION_TAG = "__custom__"
_KNOWN_CONNECTION_TYPES = {e.value for e in ConnectionType}


def _connection_discriminator(value: Any) -> str:
    """Pick the connection model tag from a block's ``type`` field.

    Known ConnectionType values route to their strict model; anything else
    (custom/plugin connections) routes to CustomConnectionConfig.
    """
    if isinstance(value, dict):
        raw = value.get("type")
    else:
        raw = getattr(value, "type", None)
    raw = raw.value if isinstance(raw, ConnectionType) else raw
    if raw in _KNOWN_CONNECTION_TYPES:
        return raw
    return _CUSTOM_CONNECTION_TAG


ConnectionConfig = Annotated[
    Union[
        Annotated[LocalConnectionConfig, Tag(ConnectionType.LOCAL.value)],
        Annotated[AzureBlobConnectionConfig, Tag(ConnectionType.AZURE_BLOB.value)],
        Annotated[DeltaConnectionConfig, Tag(ConnectionType.DELTA.value)],
        Annotated[UnityCatalogConnectionConfig, Tag(ConnectionType.UNITY_CATALOG.value)],
        Annotated[DatabricksConnectionConfig, Tag(ConnectionType.DATABRICKS.value)],
        Annotated[SQLServerConnectionConfig, Tag(ConnectionType.SQL_SERVER.value)],
        Annotated[HttpConnectionConfig, Tag(ConnectionType.HTTP.value)],
        Annotated[CustomConnectionConfig, Tag(_CUSTOM_CONNECTION_TAG)],
    ],
    Discriminator(_connection_discriminator),
]


def connection_config_members() -> List[type]:
    """Model classes in the ``ConnectionConfig`` union, in declaration order.

    Single source of truth for the set of connection config types. Derive lists
    from this (see ``odibi.introspect`` and ``odibi.tools.templates``) instead of
    hardcoding the class names, so adding a connection type only requires editing
    the union above — not three files that must be kept in lockstep.
    """
    union = get_args(ConnectionConfig)[0]  # unwrap Annotated[Union[...], Discriminator]
    members: List[type] = []
    for arg in get_args(union):
        inner = get_args(arg)[0] if get_origin(arg) is Annotated else arg
        members.append(inner)
    return members


def connection_config_type_map() -> Dict[str, type]:
    """Map each concrete connection ``type`` value to its config model.

    Derived from the ``ConnectionConfig`` union. Excludes ``CustomConnectionConfig``
    (the open-ended plugin fallback, whose ``type`` is a free ``str`` with no fixed
    value). Factory-level aliases that reuse a model (e.g. ``azure_adls``) are added
    by the consumer, not here — they are a registration concern, not union members.
    """
    result: Dict[str, type] = {}
    for model in connection_config_members():
        field = model.model_fields.get("type")
        default = getattr(field, "default", None) if field is not None else None
        if isinstance(default, ConnectionType):
            result[default.value] = model
    return result


# ============================================
# Node Configurations
# ============================================


class ReadFormat(str, Enum):
    """Supported data source formats for read operations.

    Values:
    * `csv` - Comma-separated values text files
    * `parquet` - Apache Parquet columnar format
    * `delta` - Delta Lake format (ACID transactions, time travel)
    * `json` - JSON format (newline-delimited or array)
    * `sql` - SQL query against database connection
    * `api` - REST API endpoint
    * `excel` - Excel workbook files (.xlsx, .xls)
    * `avro` - Apache Avro serialization format
    * `cloudFiles` - Databricks Auto Loader (Spark only)
    * `sql_server` - Microsoft SQL Server via JDBC/pyodbc
    * `azure_sql` - Azure SQL Database (alias for sql_server)
    * `simulation` - Simulated data generation for testing and development
    """

    CSV = "csv"
    PARQUET = "parquet"
    DELTA = "delta"
    JSON = "json"
    SQL = "sql"
    API = "api"
    EXCEL = "excel"
    AVRO = "avro"
    CLOUD_FILES = "cloudFiles"
    SQL_SERVER = "sql_server"
    AZURE_SQL = "azure_sql"
    SIMULATION = "simulation"


# =============================================================================
# API Format Configuration (format: api)
# =============================================================================


class ApiPaginationType(str, Enum):
    """Pagination strategies for API fetching.

    Values:
    * `offset_limit` - Uses offset/skip and limit params (most common)
    * `page_number` - Uses page number and page size params
    * `cursor` - Uses cursor token from response for next page
    * `link_header` - Follows RFC 5988 Link headers (GitHub, etc.)
    """

    OFFSET_LIMIT = "offset_limit"
    PAGE_NUMBER = "page_number"
    CURSOR = "cursor"
    LINK_HEADER = "link_header"


class ApiPaginationConfig(BaseModel):
    """Pagination configuration for API data sources.

    **When to Use:** Configure how to paginate through API results.

    Example (offset/limit pagination):
    ```yaml
    read:
      format: api
      options:
        pagination:
          type: offset_limit
          offset_param: skip
          limit_param: limit
          limit: 1000
          max_pages: 100
    ```

    Example (cursor-based pagination):
    ```yaml
    read:
      format: api
      options:
        pagination:
          type: cursor
          cursor_path: meta.next_cursor
          cursor_param: cursor
    ```

    Example (link header pagination - GitHub style):
    ```yaml
    read:
      format: api
      options:
        pagination:
          type: link_header
          limit: 100
    ```
    """

    type: ApiPaginationType = Field(
        default=ApiPaginationType.OFFSET_LIMIT,
        description="Pagination strategy to use",
    )
    offset_param: str = Field(
        default="offset", description="Query param name for offset (offset_limit type)"
    )
    limit_param: str = Field(default="limit", description="Query param name for limit")
    limit: int = Field(default=100, description="Number of records per page")
    max_pages: Optional[int] = Field(
        default=None, description="Maximum pages to fetch (None = unlimited)"
    )
    cursor_path: Optional[str] = Field(
        default=None, description="Dotted path to cursor in response (cursor type)"
    )
    cursor_param: Optional[str] = Field(
        default=None, description="Query param name for cursor (cursor type)"
    )
    page_param: str = Field(
        default="page", description="Query param name for page number (page_number type)"
    )
    start_page: int = Field(default=1, description="Starting page number (page_number type)")


class ApiResponseConfig(BaseModel):
    """Response parsing configuration for API data sources.

    **When to Use:** Configure how to extract data from API responses.

    **Date Variables:** Use in `add_fields` OR `params` for dynamic dates:

    | Variable | Format | Example Value |
    |----------|--------|---------------|
    | `$now` | ISO timestamp | `2024-01-15T10:30:00+00:00` |
    | `$today` | YYYY-MM-DD | `2024-01-15` |
    | `$yesterday` | YYYY-MM-DD | `2024-01-14` |
    | `$date` | YYYY-MM-DD | `2024-01-15` |
    | `$7_days_ago` | YYYY-MM-DD | `2024-01-08` |
    | `$30_days_ago` | YYYY-MM-DD | `2023-12-16` |
    | `$90_days_ago` | YYYY-MM-DD | `2023-10-17` |
    | `$start_of_week` | YYYY-MM-DD | `2024-01-15` |
    | `$start_of_month` | YYYY-MM-DD | `2024-01-01` |
    | `$start_of_year` | YYYY-MM-DD | `2024-01-01` |
    | `$today_compact` | YYYYMMDD | `20240115` |
    | `$yesterday_compact` | YYYYMMDD | `20240114` |
    | `$7_days_ago_compact` | YYYYMMDD | `20240108` |
    | `$30_days_ago_compact` | YYYYMMDD | `20231216` |
    | `$90_days_ago_compact` | YYYYMMDD | `20231017` |

    Example (add_fields):
    ```yaml
    read:
      format: api
      options:
        response:
          items_path: results
          add_fields:
            _fetched_at: "$now"
            _load_date: "$today"
    ```

    Example (params with compact dates for openFDA):
    ```yaml
    read:
      format: api
      options:
        params:
          search: "report_date:[$30_days_ago_compact+TO+$today_compact]"
    ```
    """

    items_path: str = Field(
        default="",
        description="Dotted path to items array in response (e.g., 'results', 'data.items'). Empty = response is the array.",
    )
    dict_to_list: bool = Field(
        default=False,
        description="If True and items_path resolves to a dict, extract dict values as rows with keys preserved in '_key' field. Useful for APIs like ddragon that return {'Aatrox': {...}, 'Ahri': {...}}.",
    )
    add_fields: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Fields to add to each record. Supports date variables: $now, $today, $yesterday, $7_days_ago, etc.",
    )


class ApiRetryConfig(BaseModel):
    """Retry configuration for API requests.

    Example:
    ```yaml
    read:
      format: api
      options:
        retry:
          max_retries: 3
          backoff_factor: 2.0
          retry_codes: [429, 500, 502, 503]
    ```
    """

    max_retries: int = Field(default=3, description="Maximum retry attempts")
    backoff_factor: float = Field(default=2.0, description="Exponential backoff multiplier")
    retry_codes: List[int] = Field(
        default=[429, 500, 502, 503, 504],
        description="HTTP status codes to retry on",
    )


class ApiRateLimitConfig(BaseModel):
    """Rate limiting configuration for API requests.

    Example:
    ```yaml
    read:
      format: api
      options:
        rate_limit:
          requests_per_second: 10
    ```
    """

    requests_per_second: Optional[float] = Field(
        default=None, description="Max requests per second (None = no limit)"
    )


class ApiOptionsConfig(BaseModel):
    """Complete options configuration for API data sources (format: api).

    **When to Use:** Pull data from REST APIs with pagination, retry, and rate limiting.

    **See Also:** [API Data Sources Guide](../guides/api_data_sources.md)

    Example:
    ```yaml
    nodes:
      - name: api_data
        read:
          connection: my_api
          format: api
          path: /v1/records
          options:
            pagination:
              type: offset_limit
              limit: 1000
              max_pages: 100
            response:
              items_path: data.records
              add_fields:
                _source: "my_api"
                _fetched_at: "$now"
            retry:
              max_retries: 3
            rate_limit:
              requests_per_second: 5
    ```
    """

    pagination: Optional[ApiPaginationConfig] = Field(
        default=None, description="Pagination configuration"
    )
    response: Optional[ApiResponseConfig] = Field(
        default=None, description="Response parsing configuration"
    )
    retry: Optional[ApiRetryConfig] = Field(default=None, description="Retry configuration")
    rate_limit: Optional[ApiRateLimitConfig] = Field(
        default=None, description="Rate limiting configuration"
    )
    method: str = Field(default="GET", description="HTTP method (GET, POST)")
    headers: Optional[Dict[str, str]] = Field(default=None, description="Additional HTTP headers")
    params: Optional[Dict[str, str]] = Field(
        default=None, description="Additional query parameters"
    )
    json_body: Optional[Dict[str, Any]] = Field(
        default=None, description="JSON body for POST requests"
    )


class TimeTravelConfig(BaseModel):
    """
    Configuration for time travel reading (Delta/Iceberg).

    Example:
    ```yaml
    time_travel:
      as_of_version: 10
      # OR
      as_of_timestamp: "2023-10-01T12:00:00Z"
    ```
    """

    as_of_version: Optional[int] = Field(
        default=None, description="Version number to time travel to"
    )
    as_of_timestamp: Optional[str] = Field(
        default=None, description="Timestamp string to time travel to"
    )

    @model_validator(mode="after")
    def check_one_method(self):
        if self.as_of_version is not None and self.as_of_timestamp is not None:
            raise ValueError(
                f"TimeTravelConfig validation failed: Cannot specify both 'as_of_version' and 'as_of_timestamp'. "
                f"Got as_of_version={self.as_of_version} and as_of_timestamp='{self.as_of_timestamp}'. "
                f"Use only one: as_of_version for a specific Delta version number, or as_of_timestamp for a point in time."
            )
        return self


# =============================================================================
# Simulation Configuration (format: simulation)
# =============================================================================


class SimulationDataType(str, Enum):
    """Data types for simulated columns."""

    INT = "int"
    FLOAT = "float"
    STRING = "string"
    BOOLEAN = "boolean"
    TIMESTAMP = "timestamp"
    CATEGORICAL = "categorical"


class GeneratorType(str, Enum):
    """Types of data generators for simulation."""

    RANGE = "range"
    CATEGORICAL = "categorical"
    BOOLEAN = "boolean"
    TIMESTAMP = "timestamp"
    SEQUENTIAL = "sequential"
    CONSTANT = "constant"
    DAILY_PROFILE = "daily_profile"


class DistributionType(str, Enum):
    """Statistical distributions for range generators."""

    UNIFORM = "uniform"
    NORMAL = "normal"


class _SimGeneratorBase(StrictModel):
    """Base for all simulation generator configs.

    Inherits StrictModel: unknown fields (e.g. ``noise`` instead of
    ``volatility``) raise a validation error with a did-you-mean hint and the
    list of allowed keys, instead of being silently dropped and falling back to
    defaults.
    """


class RangeGeneratorConfig(_SimGeneratorBase):
    """Range generator for numeric values.

    Example:
    ```yaml
    type: range
    min: 50.0
    max: 100.0
    distribution: normal
    ```
    """

    type: Literal["range"]
    min: float = Field(description="Minimum value")
    max: float = Field(description="Maximum value")
    distribution: DistributionType = Field(
        default=DistributionType.UNIFORM, description="Distribution type: uniform or normal"
    )
    mean: Optional[float] = Field(
        default=None, description="Mean for normal distribution (defaults to midpoint)"
    )
    std_dev: Optional[float] = Field(
        default=None, description="Standard deviation for normal (defaults to range/6)"
    )

    @model_validator(mode="after")
    def validate_range(self):
        if self.min >= self.max:
            raise ValueError(f"Range min ({self.min}) must be less than max ({self.max})")
        return self


class CategoricalGeneratorConfig(_SimGeneratorBase):
    """Categorical generator for discrete values.

    Example:
    ```yaml
    type: categorical
    values: [Running, Idle, Error]
    weights: [0.8, 0.15, 0.05]
    ```
    """

    type: Literal["categorical"]
    values: List[Any] = Field(description="List of possible values")
    weights: Optional[List[float]] = Field(
        default=None, description="Probability weights (must sum to 1.0)"
    )

    @model_validator(mode="after")
    def validate_weights(self):
        if not self.values:
            raise ValueError("Categorical generator must have at least one value")
        if self.weights:
            if len(self.weights) != len(self.values):
                raise ValueError(
                    f"Weights length ({len(self.weights)}) must match values length ({len(self.values)})"
                )
            total = sum(self.weights)
            if not (0.99 <= total <= 1.01):
                raise ValueError(f"Weights must sum to 1.0, got {total}")
        return self


class BooleanGeneratorConfig(_SimGeneratorBase):
    """Boolean generator.

    Example:
    ```yaml
    type: boolean
    true_probability: 0.95
    ```
    """

    type: Literal["boolean"]
    true_probability: float = Field(default=0.5, ge=0.0, le=1.0, description="Probability of True")


class TimestampGeneratorConfig(_SimGeneratorBase):
    """Timestamp generator (uses simulation scope).

    Example:
    ```yaml
    type: timestamp
    ```
    """

    type: Literal["timestamp"]


class SequentialGeneratorConfig(_SimGeneratorBase):
    """Sequential number generator.

    By default, generates globally unique IDs across all entities by offsetting
    each entity's sequence range. Entity 0 gets IDs [start, start + rows),
    entity 1 gets [start + rows, start + 2*rows), etc.

    Set ``unique_across_entities: false`` for per-entity sequences (all entities
    share the same ID range).

    Example:
    ```yaml
    type: sequential
    start: 1
    step: 1
    unique_across_entities: true  # default
    ```
    """

    type: Literal["sequential"]
    start: int = Field(default=1, description="Starting value")
    step: int = Field(default=1, description="Increment step")
    unique_across_entities: bool = Field(
        default=True,
        description="When true, each entity gets a non-overlapping ID range",
    )


class ConstantGeneratorConfig(_SimGeneratorBase):
    """Constant value generator.

    Example:
    ```yaml
    type: constant
    value: "production"
    ```
    """

    type: Literal["constant"]
    value: Any = Field(description="Constant value for all rows")


class UUIDGeneratorConfig(_SimGeneratorBase):
    """UUID/GUID generator.

    Example:
    ```yaml
    type: uuid
    version: 4  # UUID4 (random) or UUID5 (deterministic from namespace)
    ```
    """

    type: Literal["uuid"]
    version: Literal[4, 5] = Field(
        default=4,
        description="UUID version. Options: 4 (random, default) or 5 (deterministic/namespace-based). Only these values are supported.",
    )
    namespace: Optional[str] = Field(
        default=None,
        description="Namespace seed for UUID5 generation. Arbitrary string; default 'DNS' uses the standard DNS namespace UUID.",
    )


class EmailGeneratorConfig(_SimGeneratorBase):
    """Email address generator.

    Example:
    ```yaml
    type: email
    domain: example.com
    ```
    """

    type: Literal["email"]
    domain: str = Field(default="example.com", description="Email domain")
    pattern: str = Field(
        default="{entity}_{index}",
        description="Username template. Available placeholders: {entity}, {index}, {row}. Default produces usernames like 'entity_01'.",
    )


class IPGeneratorConfig(_SimGeneratorBase):
    """IPv4 address generator.

    Example:
    ```yaml
    type: ipv4
    subnet: "192.168.0.0/16"
    ```
    """

    type: Literal["ipv4"]
    subnet: Optional[str] = Field(
        default=None, description="CIDR subnet (e.g., '192.168.0.0/16'). If None, uses full range."
    )


class GeoGeneratorConfig(_SimGeneratorBase):
    """Geographic coordinate generator.

    Example:
    ```yaml
    type: geo
    bbox: [-90, -180, 90, 180]  # [min_lat, min_lon, max_lat, max_lon]
    ```
    """

    type: Literal["geo"]
    bbox: List[float] = Field(description="Bounding box [min_lat, min_lon, max_lat, max_lon]")
    format: Literal["tuple", "lat_lon_separate"] = Field(
        default="tuple",
        description="Output format: 'tuple' for (lat,lon) or 'lat_lon_separate' for separate columns",
    )

    @model_validator(mode="after")
    def validate_bbox(self):
        if len(self.bbox) != 4:
            raise ValueError(f"bbox must have exactly 4 values, got {len(self.bbox)}")
        min_lat, min_lon, max_lat, max_lon = self.bbox
        if not (-90 <= min_lat <= 90 and -90 <= max_lat <= 90):
            raise ValueError(f"Latitude must be in [-90, 90], got [{min_lat}, {max_lat}]")
        if not (-180 <= min_lon <= 180 and -180 <= max_lon <= 180):
            raise ValueError(f"Longitude must be in [-180, 180], got [{min_lon}, {max_lon}]")
        if min_lat >= max_lat:
            raise ValueError(f"min_lat ({min_lat}) must be < max_lat ({max_lat})")
        if min_lon >= max_lon:
            raise ValueError(f"min_lon ({min_lon}) must be < max_lon ({max_lon})")
        return self


class InterpolationType(str, Enum):
    """Interpolation methods for profile generators."""

    LINEAR = "linear"
    STEP = "step"


class DerivedGeneratorConfig(_SimGeneratorBase):
    """Derived column generator (calculated from other columns).

    Example:
    ```yaml
    type: derived
    expression: "temperature * 1.8 + 32"  # Celsius to Fahrenheit
    ```

    Supported operators:
    - Arithmetic: +, -, *, /, //, %, **
    - Comparison: ==, !=, <, <=, >, >=
    - Logical: and, or, not
    - Functions: abs(), round(), min(), max()

    Example (conditional):
    ```yaml
    type: derived
    expression: "100 if temperature > 80 else 0"
    ```
    """

    type: Literal["derived"]
    expression: str = Field(
        description="Sandboxed Python expression referencing column names. Supports context variables (_row_index, entity_id, _timestamp), safe math functions (abs, round, min, max, coalesce, safe_div), and stateful functions (prev, ema, pid, delay)."
    )


class DailyProfileGeneratorConfig(_SimGeneratorBase):
    """Daily profile generator for time-of-day patterns.

    Produces values that follow a repeating daily curve defined by anchor points.
    The engine interpolates between anchor points, adds noise, and clamps to
    [min, max]. Ideal for simulating occupancy, energy demand, traffic, call
    volume, or any metric with a predictable intraday shape.

    Example (building occupancy):
    ```yaml
    type: daily_profile
    min: 0
    max: 25
    precision: 0
    noise: 1.5
    interpolation: linear
    profile:
      "00:00": 1
      "06:00": 3
      "08:00": 19
      "12:00": 15
      "13:00": 22
      "17:00": 14
      "22:00": 2
    ```

    Example (network traffic with weekend scaling):
    ```yaml
    type: daily_profile
    min: 0.0
    max: 1000.0
    noise: 50.0
    interpolation: linear
    weekend_scale: 0.3
    profile:
      "00:00": 50.0
      "06:00": 100.0
      "09:00": 800.0
      "12:00": 650.0
      "13:00": 750.0
      "17:00": 900.0
      "20:00": 400.0
      "23:00": 100.0
    ```
    """

    type: Literal["daily_profile"]
    profile: Dict[str, float] = Field(
        description=(
            "Anchor points mapping time-of-day (HH:MM) to target values. "
            "The engine interpolates between these points to produce a smooth daily curve."
        )
    )
    min: float = Field(description="Hard lower bound (physical limit)")
    max: float = Field(description="Hard upper bound (physical limit)")
    noise: float = Field(
        default=0.0,
        ge=0.0,
        description="Random noise amplitude (±noise added to interpolated value).",
    )
    interpolation: InterpolationType = Field(
        default=InterpolationType.LINEAR,
        description="Interpolation method between anchor points: linear or step.",
    )
    precision: Optional[int] = Field(
        default=None,
        ge=0,
        le=10,
        description="Round values to N decimal places. None = no rounding. 0 = integers.",
    )
    volatility: float = Field(
        default=0.0,
        ge=0.0,
        description=(
            "Day-to-day variation in anchor point targets. Each day, every anchor "
            "point is independently shifted by a random amount drawn from a normal "
            "distribution (mean = profile value, std_dev = volatility). This makes "
            "each day's curve slightly different while preserving the overall shape. "
            "0.0 = identical curve every day. Higher values = more day-to-day variation."
        ),
    )
    weekend_scale: Optional[float] = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description=(
            "Scale factor for weekends (Saturday/Sunday). "
            "0.0 = zero on weekends, 1.0 = same as weekday. "
            "None = no weekend adjustment."
        ),
    )

    @model_validator(mode="after")
    def validate_daily_profile(self):
        if self.min >= self.max:
            raise ValueError(f"Daily profile min ({self.min}) must be less than max ({self.max})")
        if not self.profile:
            raise ValueError("Daily profile must have at least one anchor point")
        for time_key, value in self.profile.items():
            # Validate HH:MM format
            try:
                parts = time_key.split(":")
                if len(parts) != 2:
                    raise ValueError()
                h, m = int(parts[0]), int(parts[1])
                if not (0 <= h <= 23 and 0 <= m <= 59):
                    raise ValueError()
            except (ValueError, IndexError):
                raise ValueError(f"Profile key '{time_key}' must be in HH:MM format (00:00–23:59)")
        return self


class RandomWalkGeneratorConfig(_SimGeneratorBase):
    """Random walk generator for realistic time-series data.

    Produces values where each row depends on the previous row's value,
    creating smooth, realistic process data instead of independent random values.

    Uses an Ornstein-Uhlenbeck process with optional trend for realistic
    simulation of controlled process variables (temperatures, pressures, flow rates).

    Example (static setpoint):
    ```yaml
    type: random_walk
    start: 350.0
    min: 300.0
    max: 400.0
    volatility: 0.5
    mean_reversion: 0.1
    trend: 0.001
    precision: 1
    shock_rate: 0.02
    shock_magnitude: 30.0
    shock_bias: 1.0
    ```

    Example (dynamic setpoint - temperature tracking ambient):
    ```yaml
    - name: ambient_temp_c
      generator:
        type: random_walk
        start: 25.0
        min: 15.0
        max: 35.0
        volatility: 0.3
        mean_reversion: 0.05

    - name: battery_temp_c
      generator:
        type: random_walk
        start: 28.0
        min: 20.0
        max: 40.0
        volatility: 0.4
        mean_reversion: 0.1
        mean_reversion_to: ambient_temp_c  # Drifts toward ambient
    ```
    """

    type: Literal["random_walk"]
    start: float = Field(description="Initial value / setpoint")
    min: float = Field(description="Hard lower bound (physical limit)")
    max: float = Field(description="Hard upper bound (physical limit)")
    volatility: float = Field(
        default=1.0,
        gt=0.0,
        description="Standard deviation of step-to-step changes. Controls noise magnitude.",
    )
    mean_reversion: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description=(
            "Strength of pull back toward start value or mean_reversion_to column "
            "(0 = pure random walk, 1 = snap back immediately). Simulates PID-like control."
        ),
    )
    mean_reversion_to: Optional[str] = Field(
        default=None,
        description=(
            "Column name to use as dynamic setpoint for mean reversion instead of static 'start' value. "
            "Enables realistic process simulation where the walk tracks a time-varying reference. "
            "Example: PV that drifts toward a changing SP column, or temperature following ambient. "
            "If specified, must reference a column defined earlier in dependency order."
        ),
    )
    trend: float = Field(
        default=0.0,
        description=(
            "Drift per timestep. Positive = gradual increase, negative = gradual decrease. "
            "Simulates fouling, degradation, or slow process drift."
        ),
    )
    precision: Optional[int] = Field(
        default=None,
        ge=0,
        le=10,
        description="Round values to N decimal places. None = no rounding.",
    )
    shock_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description=(
            "Probability of a sudden shock at each timestep (0.0 = never, 1.0 = every step). "
            "Simulates process upsets like valve sticks, feed disruptions, or sensor glitches. "
            "The shock perturbs the walk's internal state, so mean_reversion naturally recovers "
            "over subsequent steps — just like a real PID-controlled process."
        ),
    )
    shock_magnitude: float = Field(
        default=10.0,
        gt=0.0,
        description=(
            "Maximum absolute size of a shock event. The actual shock is drawn uniformly "
            "from [0, shock_magnitude]. Use values relative to your min/max range — e.g., "
            "if range is 300-400, a magnitude of 30 means shocks up to 30% of range."
        ),
    )
    shock_bias: float = Field(
        default=0.0,
        ge=-1.0,
        le=1.0,
        description=(
            "Directional tendency for shocks. "
            "+1.0 = shocks always go UP (e.g., exothermic runaway, pressure buildup). "
            "-1.0 = shocks always go DOWN (e.g., pump cavitation, flow drop). "
            "0.0 = shocks go either direction with equal probability. "
            "Values between give partial bias (e.g., 0.7 = mostly upward)."
        ),
    )

    @model_validator(mode="after")
    def validate_random_walk(self):
        if self.min >= self.max:
            raise ValueError(f"Random walk min ({self.min}) must be less than max ({self.max})")
        if not (self.min <= self.start <= self.max):
            raise ValueError(
                f"Random walk start ({self.start}) must be between min ({self.min}) and max ({self.max})"
            )
        if self.shock_rate > 0 and self.mean_reversion == 0:
            warnings.warn(
                "shock_rate > 0 without mean_reversion means shocks will never recover. "
                "Consider setting mean_reversion > 0.",
                stacklevel=2,
            )
        return self


GeneratorConfig = Annotated[
    Union[
        RangeGeneratorConfig,
        CategoricalGeneratorConfig,
        BooleanGeneratorConfig,
        TimestampGeneratorConfig,
        SequentialGeneratorConfig,
        ConstantGeneratorConfig,
        UUIDGeneratorConfig,
        EmailGeneratorConfig,
        IPGeneratorConfig,
        GeoGeneratorConfig,
        RandomWalkGeneratorConfig,
        DailyProfileGeneratorConfig,
        DerivedGeneratorConfig,
    ],
    Field(discriminator="type"),
]


class DowntimeEvent(BaseModel):
    """Downtime period where no data is generated.

    Example:
    ```yaml
    entity: pump_05
    start_time: "2026-01-01T12:00:00Z"
    end_time: "2026-01-01T14:00:00Z"
    ```
    """

    entity: Optional[str] = Field(default=None, description="Entity affected (None = all)")
    start_time: str = Field(description="Downtime start timestamp (ISO8601)")
    end_time: str = Field(description="Downtime end timestamp (ISO8601)")


class ScheduledEventType(str, Enum):
    """Types of scheduled events that can modify simulation behavior."""

    FORCED_VALUE = "forced_value"
    SETPOINT_CHANGE = "setpoint_change"
    PARAMETER_OVERRIDE = "parameter_override"


class ScheduledEvent(BaseModel):
    """Scheduled event that modifies simulation behavior at specific times or conditions.

    Enables realistic process simulation with:
    - Maintenance windows (forced power=0)
    - Grid curtailment (forced output reduction)
    - Setpoint changes (scheduled process changes)
    - Cleaning cycles (efficiency restoration)
    - Recurring events (e.g., weekly maintenance)
    - Condition-based triggers (e.g., degrade when efficiency drops)

    Example (maintenance window):
    ```yaml
    scheduled_events:
      - type: forced_value
        entity: Turbine_01
        column: power_kw
        value: 0.0
        start_time: "2026-03-11T14:00:00Z"
        end_time: "2026-03-11T18:00:00Z"
    ```

    Example (grid curtailment - all entities):
    ```yaml
    scheduled_events:
      - type: forced_value
        entity: null  # Applies to all entities
        column: max_output_pct
        value: 80.0
        start_time: "2026-03-11T16:00:00Z"
        end_time: "2026-03-11T19:00:00Z"
    ```

    Example (permanent setpoint change):
    ```yaml
    scheduled_events:
      - type: setpoint_change
        entity: Reactor_01
        column: temp_setpoint_c
        value: 370.0
        start_time: "2026-03-11T12:00:00Z"
        # No end_time = permanent change
    ```

    Example (recurring maintenance every 30 days):
    ```yaml
    scheduled_events:
      - type: forced_value
        entity: Turbine_01
        column: power_kw
        value: 0.0
        start_time: "2026-01-15T06:00:00Z"
        recurrence: "30d"
        duration: "4h"
        jitter: "2d"
        max_occurrences: 12
    ```

    Example (condition-based event):
    ```yaml
    scheduled_events:
      - type: parameter_override
        entity: Pump_05
        column: flow_rate_lpm
        value: 50.0
        condition: "actual_efficiency_pct < 70"
        cooldown: "7d"
        sustain: "24h"
    ```

    Example (ramped setpoint change):
    ```yaml
    scheduled_events:
      - type: setpoint_change
        entity: Reactor_01
        column: temp_setpoint_c
        value: 370.0
        start_time: "2026-03-11T12:00:00Z"
        duration: "2h"
        transition: ramp
    ```
    """

    type: ScheduledEventType = Field(description="Event type")
    entity: Optional[str] = Field(
        default=None,
        description="Entity name (must match a name from entities.names) or None to apply to all entities",
    )
    column: str = Field(description="Column name to modify")
    value: Any = Field(description="Value to apply during event")
    start_time: Optional[str] = Field(
        default=None,
        description="Event start timestamp in ISO8601 Zulu format (e.g., '2026-01-15T06:00:00Z'). Required for time-based events.",
    )
    end_time: Optional[str] = Field(
        default=None,
        description="Event end timestamp in ISO8601 Zulu format (e.g., '2026-01-15T18:00:00Z'). None = permanent change.",
    )
    priority: int = Field(
        default=0, description="Priority for overlapping events (higher = applied last)"
    )

    # V1: Recurrence fields
    recurrence: Optional[str] = Field(
        default=None,
        description=(
            "Repeat interval. Event recurs at this interval from start_time. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '30d', '7d', '4h'."
        ),
    )
    duration: Optional[str] = Field(
        default=None,
        description=(
            "Duration of each occurrence. Alternative to specifying end_time. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '4h', '30m', '2d'."
        ),
    )
    jitter: Optional[str] = Field(
        default=None,
        description=(
            "Random offset ± applied to each recurrence start (deterministic per seed). "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '2d', '6h'."
        ),
    )
    max_occurrences: Optional[int] = Field(
        default=None,
        ge=1,
        description="Stop repeating after N occurrences.",
    )

    # V2: Condition-based fields
    condition: Optional[str] = Field(
        default=None,
        description="Sandboxed Python expression evaluated against current row columns. Supports comparison operators, compound logic (and, or, not), and safe functions (abs, round, min, max). E.g., 'actual_efficiency_pct < 70 and pressure > 50'. Triggers event when true.",
    )
    cooldown: Optional[str] = Field(
        default=None,
        description=(
            "Minimum gap between condition triggers. Prevents rapid re-triggering. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '7d', '12h'."
        ),
    )
    sustain: Optional[str] = Field(
        default=None,
        description=(
            "Condition must be continuously true for this duration before triggering. "
            "Prevents spurious triggers from momentary spikes. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '24h', '30m'."
        ),
    )

    # V3: Transition field
    transition: str = Field(
        default="instant",
        description="How value is applied: 'instant' (default, jump to value) or 'ramp' (linear interpolation over duration).",
    )

    _INTERVAL_PATTERN: re.Pattern = re.compile(r"^\d+[smhd]$")

    @model_validator(mode="after")
    def validate_event_fields(self):
        if self.start_time is None and self.condition is None:
            raise ValueError("Must have at least one of 'start_time' or 'condition'.")
        if self.end_time is not None and self.duration is not None:
            raise ValueError("Cannot specify both 'end_time' and 'duration'.")
        if self.recurrence is not None and self.start_time is None:
            raise ValueError("'recurrence' requires 'start_time'.")
        if self.jitter is not None and self.recurrence is None:
            raise ValueError("'jitter' requires 'recurrence'.")
        if self.max_occurrences is not None and self.recurrence is None:
            raise ValueError("'max_occurrences' requires 'recurrence'.")
        if self.cooldown is not None and self.condition is None:
            raise ValueError("'cooldown' requires 'condition'.")
        if self.sustain is not None and self.condition is None:
            raise ValueError("'sustain' requires 'condition'.")
        if self.transition not in ("instant", "ramp"):
            raise ValueError(f"'transition' must be 'instant' or 'ramp', got '{self.transition}'.")
        if self.transition == "ramp":
            has_time_span = self.start_time is not None and self.end_time is not None
            if self.duration is None and not has_time_span:
                raise ValueError(
                    "'transition=\"ramp\"' requires 'duration' or both 'start_time' and 'end_time'."
                )

        interval_fields = ("recurrence", "duration", "jitter", "cooldown", "sustain")
        for field_name in interval_fields:
            val = getattr(self, field_name)
            if val is not None and not self._INTERVAL_PATTERN.match(val):
                raise ValueError(
                    f"'{field_name}' must match pattern '<number><s|m|h|d>' (e.g., '30d', '4h'), got '{val}'."
                )

        return self


class ChaosConfig(BaseModel):
    """Chaos engineering parameters for realistic data imperfections.

    Example:
    ```yaml
    chaos:
      outlier_rate: 0.01
      outlier_factor: 3.0
      duplicate_rate: 0.005
      downtime_events:
        - entity: pump_01
          start_time: "2026-01-01T10:00:00Z"
          end_time: "2026-01-01T12:00:00Z"
    ```
    """

    outlier_rate: float = Field(
        default=0.0, ge=0.0, le=1.0, description="Probability of outlier values"
    )
    outlier_factor: float = Field(default=3.0, gt=0.0, description="Multiplier for outlier values")
    duplicate_rate: float = Field(
        default=0.0, ge=0.0, le=1.0, description="Probability of duplicating rows"
    )
    downtime_events: List[DowntimeEvent] = Field(
        default_factory=list, description="Time periods with no data generation"
    )


class ColumnGeneratorConfig(BaseModel):
    """Configuration for a simulated column.

    Example:
    ```yaml
    - name: temperature
      data_type: float
      generator:
        type: range
        min: 60.0
        max: 100.0
        distribution: normal
      null_rate: 0.02
      entity_overrides:
        pump_01:
          type: range
          min: 80.0
          max: 120.0
    ```
    """

    name: str = Field(description="Column name")
    data_type: SimulationDataType = Field(description="Data type")
    generator: GeneratorConfig = Field(description="Generator configuration")
    null_rate: float = Field(default=0.0, ge=0.0, le=1.0, description="Probability of NULL values")
    entity_overrides: Dict[str, GeneratorConfig] = Field(
        default_factory=dict, description="Per-entity generator overrides"
    )


class EntityConfig(BaseModel):
    """Entity declaration for simulation.

    Example (auto-generated):
    ```yaml
    entities:
      count: 10
      id_prefix: pump_
    ```

    Example (explicit names):
    ```yaml
    entities:
      names: [pump_01, pump_02, reactor_01]
    ```
    """

    count: Optional[int] = Field(default=None, gt=0, description="Number of entities to generate")
    names: Optional[List[str]] = Field(default=None, description="Explicit entity names")
    id_prefix: str = Field(default="entity_", description="Prefix for auto-generated entity IDs")
    id_format: Literal["sequential", "uuid"] = Field(
        default="sequential", description="ID format: sequential or uuid"
    )

    @model_validator(mode="after")
    def validate_entity_config(self):
        if self.count is not None and self.names is not None:
            raise ValueError("Specify either 'count' or 'names', not both")
        if self.count is None and self.names is None:
            raise ValueError("Must specify either 'count' or 'names'")
        if self.names is not None and len(self.names) == 0:
            raise ValueError("Entity names list cannot be empty")
        return self


class SimulationScope(BaseModel):
    """Simulation scope and boundaries.

    Example (row count):
    ```yaml
    scope:
      start_time: "2026-01-01T00:00:00Z"
      timestep: "5m"
      row_count: 10000
      seed: 42
    ```

    Example (time range):
    ```yaml
    scope:
      start_time: "2026-01-01T00:00:00Z"
      end_time: "2026-01-02T00:00:00Z"
      timestep: "10m"
      seed: 42
    ```
    """

    start_time: str = Field(
        description="Simulation start timestamp in ISO8601 Zulu format (e.g., '2026-01-01T00:00:00Z')"
    )
    timestep: str = Field(
        description=(
            "Time between rows. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '30s', '5m', '1h', '2d'."
        )
    )
    row_count: Optional[int] = Field(
        default=None, gt=0, description="Total rows to generate (mutually exclusive with end_time)"
    )
    end_time: Optional[str] = Field(
        default=None,
        description="Simulation end timestamp in ISO8601 Zulu format (e.g., '2026-01-02T00:00:00Z'). Mutually exclusive with row_count",
    )
    seed: int = Field(default=42, description="Random seed for deterministic generation")

    @model_validator(mode="after")
    def validate_scope(self):
        if self.row_count is not None and self.end_time is not None:
            raise ValueError("Specify either 'row_count' or 'end_time', not both")
        if self.row_count is None and self.end_time is None:
            raise ValueError("Must specify either 'row_count' or 'end_time'")
        return self


class SimulationConfig(StrictModel):
    """Complete simulation configuration.

    Example:
    ```yaml
    read:
      connection: null
      format: simulation
      options:
        simulation:
          scope:
            start_time: "2026-01-01T00:00:00Z"
            timestep: "5m"
            row_count: 10000
            seed: 42
          entities:
            count: 10
            id_prefix: pump_
          columns:
            - name: entity_id
              data_type: string
              generator:
                type: constant
                value: "{entity_id}"
            - name: timestamp
              data_type: timestamp
              generator:
                type: timestamp
            - name: temperature
              data_type: float
              generator:
                type: range
                min: 60.0
                max: 80.0
                distribution: normal
              null_rate: 0.02
          chaos:
            outlier_rate: 0.01
            outlier_factor: 3.0
    ```
    """

    scope: SimulationScope = Field(description="Simulation scope and boundaries")
    entities: EntityConfig = Field(description="Entity configuration")
    columns: List[ColumnGeneratorConfig] = Field(description="Column definitions")
    chaos: Optional[ChaosConfig] = Field(default=None, description="Chaos parameters")
    scheduled_events: List[ScheduledEvent] = Field(
        default_factory=list, description="Scheduled events that modify simulation behavior"
    )

    @model_validator(mode="after")
    def validate_simulation(self):
        # Validate unique column names
        column_names = [c.name for c in self.columns]
        if len(column_names) != len(set(column_names)):
            duplicates = [name for name in column_names if column_names.count(name) > 1]
            raise ValueError(f"Duplicate column names found: {set(duplicates)}")

        # Validate entity overrides reference valid entities
        if self.entities.names:
            valid_entities = set(self.entities.names)
            for col in self.columns:
                for entity in col.entity_overrides.keys():
                    if entity not in valid_entities:
                        raise ValueError(
                            f"Column '{col.name}' override references undefined entity '{entity}'"
                        )

        return self

    def get_key_columns(self) -> List[str]:
        """Get columns suitable for use as keys (sequential, uuid).

        Returns:
            List of column names that can be used as keys
        """
        key_cols = []
        for col in self.columns:
            if col.generator.type in ["sequential", "uuid"]:
                key_cols.append(col.name)
        return key_cols

    def validate_write_compatibility(self, write_mode: str, write_keys: Optional[List[str]] = None):
        """Validate simulation is compatible with write mode.

        Args:
            write_mode: Write mode (append, overwrite, upsert, append_once)
            write_keys: Keys specified in write configuration

        Raises:
            ValueError: If simulation incompatible with write mode
        """
        if write_mode in ["upsert", "append_once"]:
            key_cols = self.get_key_columns()

            if not key_cols:
                raise ValueError(
                    f"Write mode '{write_mode}' requires key columns. "
                    f"Add a column with type 'sequential' or 'uuid' generator. "
                    f"Example: {{name: 'id', generator: {{type: uuid, version: 4}}}}"
                )

            if write_keys:
                # Check that write_keys exist in simulation
                missing = set(write_keys) - set(c.name for c in self.columns)
                if missing:
                    raise ValueError(
                        f"Write keys {missing} not found in simulation columns. "
                        f"Available columns: {[c.name for c in self.columns]}"
                    )


class IncrementalUnit(str, Enum):
    """
    Time units for incremental lookback.

    Values:
    * `hour`
    * `day`
    * `month`
    * `year`
    """

    HOUR = "hour"
    DAY = "day"
    MONTH = "month"
    YEAR = "year"


class IncrementalMode(str, Enum):
    """Mode for incremental loading."""

    ROLLING_WINDOW = "rolling_window"  # Current default: WHERE col >= NOW() - lookback
    STATEFUL = "stateful"  # New: WHERE col > last_hwm


class IncrementalConfig(StrictModel):
    """
    Configuration for automatic incremental loading.

    **When to Use:** Load only new/changed data instead of full table scans.

    **See Also:** [ReadConfig](#readconfig)

    **Modes:**
    1. **Rolling Window** (Default): Uses a time-based lookback from NOW().
       Good for: Stateless loading where you just want "recent" data.
       Args: `lookback`, `unit`

    2. **Stateful**: Tracks the High-Water Mark (HWM) of the key column.
       Good for: Exact incremental ingestion (e.g. CDC-like).
       Args: `state_key` (optional), `watermark_lag` (optional)

    Generates SQL:
    - Rolling: `WHERE column >= NOW() - lookback`
    - Stateful: `WHERE column > :last_hwm`

    Example (Rolling Window):
    ```yaml
    incremental:
      mode: "rolling_window"
      column: "updated_at"
      lookback: 3
      unit: "day"
    ```

    Example (Stateful HWM):
    ```yaml
    incremental:
      mode: "stateful"
      column: "id"
      # Optional: track separate column for HWM state
      state_key: "last_processed_id"
    ```

    Example (Stateful with Watermark Lag):
    ```yaml
    incremental:
      mode: "stateful"
      column: "updated_at"
      # Handle late-arriving data: look back 2 hours from HWM
      watermark_lag: "2h"
    ```

    Example (Oracle Date Format):
    ```yaml
    incremental:
      mode: "rolling_window"
      column: "EVENT_START"
      lookback: 3
      unit: "day"
      # For string columns with Oracle format (DD-MON-YY)
      date_format: "oracle"
    ```

    Supported date_format values:
    - `oracle`: DD-MON-YY for Oracle databases (uses TO_TIMESTAMP)
    - `oracle_sqlserver`: DD-MON-YY format stored in SQL Server (uses TRY_CONVERT)
    - `sql_server`: Uses CONVERT with style 120
    - `us`: MM/DD/YYYY format
    - `eu`: DD/MM/YYYY format
    - `iso`: YYYY-MM-DDTHH:MM:SS format
    """

    model_config = {"populate_by_name": True}

    mode: IncrementalMode = Field(
        default=IncrementalMode.ROLLING_WINDOW,
        description="Incremental strategy: 'rolling_window' or 'stateful'",
    )

    # Columns
    column: str = Field(
        alias="key_column", description="Primary column to filter on (e.g., updated_at)"
    )
    fallback_column: Optional[str] = Field(
        default=None,
        description="Backup column if primary is NULL (e.g., created_at). Generates COALESCE(col, fallback) >= ...",
    )

    # Rolling Window Args
    lookback: Optional[int] = Field(
        default=None, description="Time units to look back (Rolling Window only)"
    )
    unit: Optional[IncrementalUnit] = Field(
        default=None,
        description="Time unit for lookback (Rolling Window only). Options: 'hour', 'day', 'month', 'year'",
    )

    # Stateful Args
    state_key: Optional[str] = Field(
        default=None,
        description="Unique ID for state tracking. Defaults to node name if not provided.",
    )
    watermark_lag: Optional[str] = Field(
        default=None,
        description=(
            "Safety buffer for late-arriving data in stateful mode. "
            "Subtracts this duration from the stored HWM when filtering. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '2h' (2 hours), '30m' (30 minutes), '1d' (1 day). "
            "Use when source has replication lag or eventual consistency."
        ),
    )

    # Date format for string columns
    date_format: Optional[str] = Field(
        default=None,
        description=(
            "Source date format when the column is stored as a string. "
            "Options: 'oracle' (DD-MON-YY for Oracle DB), "
            "'oracle_sqlserver' (DD-MON-YY format in SQL Server), "
            "'sql_server' (uses CONVERT with style 120), "
            "'us' (MM/DD/YYYY), 'eu' (DD/MM/YYYY), 'iso' (YYYY-MM-DDTHH:MM:SS). "
            "When set, SQL pushdown will use appropriate CONVERT/TO_TIMESTAMP functions."
        ),
    )

    @model_validator(mode="after")
    def check_mode_args(self):
        if self.mode == IncrementalMode.ROLLING_WINDOW:
            # Apply defaults if missing (Backward Compatibility)
            if self.lookback is None:
                self.lookback = 1
            if self.unit is None:
                self.unit = IncrementalUnit.DAY
        return self


class ReadConfig(StrictModel):
    """
    Configuration for reading data into a node.

    **When to Use:** First node in a pipeline, or any node that reads from storage.

    **Key Concepts:**
    - `connection`: References a named connection from `connections:` section
    - `format`: File format (csv, parquet, delta, json, sql)
    - `incremental`: Enable incremental loading (only new data)

    **See Also:**
    - [Incremental Loading](../patterns/incremental_stateful.md) - HWM-based loading
    - [IncrementalConfig](#incrementalconfig) - Incremental loading options

    ### 📖 "Universal Reader" Guide

    **Business Problem:**
    "I need to read from files, databases, streams, and even travel back in time to see how data looked yesterday."

    **Recipe 1: The Time Traveler (Delta/Iceberg)**
    *Reproduce a bug by seeing the data exactly as it was.*
    ```yaml
    read:
      connection: "silver_lake"
      format: "delta"
      table: "fact_sales"
      time_travel:
        as_of_timestamp: "2023-10-25T14:00:00Z"
    ```

    **Recipe 2: The Streamer**
    *Process data in real-time.*
    ```yaml
    read:
      connection: "event_hub"
      format: "json"
      streaming: true
    ```

    **Recipe 3: The SQL Query**
    *Push down filtering to the source database.*
    ```yaml
    read:
      connection: "enterprise_dw"
      format: "sql"
      # Use the query option to filter at source!
      query: "SELECT * FROM huge_table WHERE date >= '2024-01-01'"
    ```

    **Recipe 4: Archive Bad Records (Spark)**
    *Capture malformed records for later inspection.*
    ```yaml
    read:
      connection: "landing"
      format: "json"
      path: "events/*.json"
      archive_options:
        badRecordsPath: "/mnt/quarantine/bad_records"
    ```

    **Recipe 5: Optimize JDBC Parallelism (Spark)**
    *Control partition count for SQL sources to reduce task overhead.*
    ```yaml
    read:
      connection: "enterprise_dw"
      format: "sql"
      table: "small_lookup_table"
      options:
        numPartitions: 1  # Single partition for small tables
    ```

    **Performance Tip:** For small tables (<100K rows), use `numPartitions: 1` to avoid
    excessive Spark task scheduling overhead. For large tables, increase partitions
    to enable parallel reads (requires partitionColumn, lowerBound, upperBound).
    """

    connection: Optional[str] = Field(
        default=None,
        description="Connection name from project.yaml (null for synthetic/simulation sources)",
    )
    format: ReadFormat = Field(
        description="Data format: csv, parquet, delta, json, sql, api, excel, avro, cloudFiles"
    )
    table: Optional[str] = Field(default=None, description="Table name for SQL/Delta")
    path: Optional[str] = Field(default=None, description="Path for file-based sources")
    streaming: bool = Field(default=False, description="Enable streaming read (Spark only)")
    schema_ddl: Optional[str] = Field(
        default=None,
        description=(
            "Schema for streaming reads from file sources (required for Avro, JSON, CSV). "
            "Use Spark DDL format: 'col1 STRING, col2 INT, col3 TIMESTAMP'. "
            "Not required for Delta (schema is inferred from table metadata)."
        ),
    )
    query: Optional[str] = Field(
        default=None,
        description="SQL query to filter at source (pushdown). Mutually exclusive with table/path if supported by connector.",
    )
    sql_file: Optional[str] = Field(
        default=None,
        description="Path to external .sql file containing the query, relative to the YAML file defining the node. Mutually exclusive with 'query'.",
    )
    filter: Optional[str] = Field(
        default=None,
        description="SQL WHERE clause filter (pushed down to source for SQL formats). Example: \"DAY > '2022-12-31'\"",
    )
    incremental: Optional[IncrementalConfig] = Field(
        default=None,
        description="Automatic incremental loading strategy (CDC-like). If set, generates query based on target state (HWM).",
    )
    time_travel: Optional[TimeTravelConfig] = Field(
        default=None, description="Time travel options (Delta only)"
    )
    archive_options: Dict[str, Any] = Field(
        default_factory=dict,
        description="Options for archiving bad records (e.g. badRecordsPath for Spark)",
    )
    options: Dict[str, Any] = Field(default_factory=dict, description="Format-specific options")

    @model_validator(mode="after")
    def validate_query_exclusivity(self):
        """Ensure query and sql_file are mutually exclusive."""
        if self.query and self.sql_file:
            raise ValueError(
                "ReadConfig validation failed: 'query' and 'sql_file' are mutually exclusive. "
                "Use 'query' for inline SQL or 'sql_file' for external SQL files, not both."
            )
        return self

    @model_validator(mode="after")
    def move_query_to_options(self):
        """Move top-level query to options."""
        if self.query:
            if "query" in self.options and self.options["query"] != self.query:
                raise ValueError(
                    f"ReadConfig validation failed: 'query' specified in both top-level and options with different values. "
                    f"Top-level query: '{self.query[:50]}{'...' if len(self.query) > 50 else ''}'. "
                    f"Options query: '{str(self.options['query'])[:50]}{'...' if len(str(self.options['query'])) > 50 else ''}'. "
                    f"Remove one of them or ensure they are identical."
                )
            self.options["query"] = self.query
        return self

    @model_validator(mode="after")
    def move_filter_to_options(self):
        """Move top-level filter to options for SQL pushdown."""
        if self.filter:
            if "filter" in self.options and self.options["filter"] != self.filter:
                raise ValueError(
                    f"ReadConfig validation failed: 'filter' specified in both top-level and options with different values. "
                    f"Top-level filter: '{self.filter[:50]}{'...' if len(self.filter) > 50 else ''}'. "
                    f"Options filter: '{str(self.options['filter'])[:50]}{'...' if len(str(self.options['filter'])) > 50 else ''}'. "
                    f"Remove one of them or ensure they are identical."
                )
            self.options["filter"] = self.filter
        return self

    @model_validator(mode="after")
    def check_table_or_path(self):
        """Ensure either table or path is provided."""
        # Special case: simulation format generates data programmatically
        if self.format == ReadFormat.SIMULATION:
            return self

        # 1. Can't set both path and table
        if self.table and self.path:
            raise ValueError(
                f"ReadConfig validation failed: 'table' and 'path' are mutually exclusive. "
                f"Got table='{self.table}' and path='{self.path}'. "
                f"Use 'table' for catalog/database tables or 'path' for file-based sources, but not both."
            )

        # 2. Format-specific rules
        has_query = self.options and "query" in self.options
        has_sql_file = bool(self.sql_file)

        if self.format == ReadFormat.SQL:
            if not (self.table or self.query or has_query or has_sql_file):
                raise ValueError(
                    f"ReadConfig validation failed: For format='sql', either 'table', 'query', or 'sql_file' is required. "
                    f"Got table={self.table}, query={self.query}, sql_file={self.sql_file}. "
                    f"Example: table: 'dbo.Customers' or query: 'SELECT * FROM dbo.Customers WHERE active = 1'"
                )
        elif self.format in [ReadFormat.CSV, ReadFormat.PARQUET, ReadFormat.JSON]:
            if not self.path:
                # Some users might read from table/catalog even for parquet?
                # But usually file formats need path.
                pass

        if not self.table and not self.path and not has_query and not has_sql_file:
            raise ValueError(
                "ReadConfig validation failed: No data source specified. "
                "Provide one of: 'table' (for database/catalog), 'path' (for files), "
                "'query' (for SQL), or 'sql_file' (for external SQL file). Example: table: 'schema.table_name'"
            )

        return self


class TransformStep(StrictModel):
    """
    Single transformation step.

    Supports four step types (exactly one required):

    * `sql` - Inline SQL query string
    * `sql_file` - Path to external .sql file (relative to the YAML file defining the node)
    * `function` - Registered Python function name
    * `operation` - Built-in operation (e.g., drop_duplicates)

    **sql_file Example:**

    If your project structure is:
    ```
    project.yaml              # imports pipelines/silver/silver.yaml
    pipelines/
      silver/
        silver.yaml           # defines the node
        sql/
          transform.sql       # your SQL file
    ```

    In `silver.yaml`, use a path relative to `silver.yaml`:
    ```yaml
    transform:
      steps:
        - sql_file: sql/transform.sql   # relative to silver.yaml
    ```

    **Important:** The path is resolved relative to the YAML file where the node is defined,
    NOT the project.yaml that imports it. Do NOT use absolute paths like `/pipelines/silver/sql/...`.
    """

    sql: Optional[str] = Field(
        default=None,
        description="Inline SQL query. Use `df` to reference the current DataFrame.",
    )
    sql_file: Optional[str] = Field(
        default=None,
        description=(
            "Path to external .sql file, relative to the YAML file defining the node. "
            "Example: 'sql/transform.sql' resolves relative to the node's source YAML."
        ),
    )
    function: Optional[str] = Field(
        default=None,
        description="Name of a registered Python function (@transform or @register).",
    )
    operation: Optional[str] = Field(
        default=None,
        description="Built-in operation name (e.g., drop_duplicates, fill_na).",
    )
    params: Dict[str, Any] = Field(
        default_factory=dict,
        description="Parameters to pass to function or operation.",
    )

    @model_validator(mode="after")
    def check_step_type(self):
        """Ensure exactly one step type is provided."""
        specified = [
            name
            for name, val in [
                ("sql", self.sql),
                ("sql_file", self.sql_file),
                ("function", self.function),
                ("operation", self.operation),
            ]
            if val is not None
        ]
        if len(specified) != 1:
            if len(specified) == 0:
                raise ValueError(
                    "TransformStep validation failed: No step type specified. "
                    "Provide exactly one of: 'sql', 'sql_file', 'function', or 'operation'. "
                    "Example: sql: 'SELECT * FROM df' or operation: 'drop_duplicates'"
                )
            else:
                raise ValueError(
                    f"TransformStep validation failed: Multiple step types specified: "
                    f"{specified}. Use exactly one of: 'sql', 'sql_file', 'function', or 'operation'."
                )
        return self


class TransformConfig(StrictModel):
    """
    Configuration for transformation steps within a node.

    **When to Use:** Custom business logic, data cleaning, SQL transformations.

    **Key Concepts:**
    - `steps`: Ordered list of operations (SQL, functions, or both)
    - Each step receives the DataFrame from the previous step
    - Steps execute in order: step1 → step2 → step3

    **See Also:** [Transformer Catalog](#nodeconfig)

    **Transformer vs Transform:**
    - `transformer`: Single heavy operation (scd2, merge, deduplicate)
    - `transform.steps`: Chain of lighter operations

    ### 🔧 "Transformation Pipeline" Guide

    **Business Problem:**
    "I have complex logic that mixes SQL for speed and Python for complex calculations."

    **The Solution:**
    Chain multiple steps together. Output of Step 1 becomes input of Step 2.

    **Function Registry:**
    The `function` step type looks up functions registered with `@transform` (or `@register`).
    This allows you to use the *same* registered functions as both top-level Transformers and steps in a chain.

    **Recipe: The Mix-and-Match**
    ```yaml
    transform:
      steps:
        # Step 1: SQL Filter (Fast)
        - sql: "SELECT * FROM df WHERE status = 'ACTIVE'"

        # Step 2: Custom Python Function (Complex Logic)
        # Looks up 'calculate_lifetime_value' in the registry
        - function: "calculate_lifetime_value"
          params: { discount_rate: 0.05 }

        # Step 3: Built-in Operation (Standard)
        - operation: "drop_duplicates"
          params: { subset: ["user_id"] }
    ```
    """

    steps: List[Union[str, TransformStep]] = Field(
        description="List of transformation steps (SQL strings or TransformStep configs)"
    )


class ValidationAction(str, Enum):
    """Actions to take when validation tests fail.

    Values:
    * `fail` - Stop pipeline execution and raise error
    * `warn` - Log warning but continue pipeline execution
    """

    FAIL = "fail"
    WARN = "warn"


class OnFailAction(str, Enum):
    """Actions to take on pipeline node failure.

    Values:
    * `alert` - Notify and stop pipeline execution
    * `ignore` - Log error but allow pipeline to continue
    """

    ALERT = "alert"
    IGNORE = "ignore"


class TestType(str, Enum):
    """Supported data quality test types.

    Values:
    * `not_null` - Column must not contain NULL values
    * `unique` - Column values must be unique
    * `accepted_values` - Column values must be in allowed list
    * `row_count` - Table must have minimum/maximum row count
    * `custom_sql` - Custom SQL assertion query
    * `range` - Numeric column must be within min/max range
    * `regex_match` - String column must match regex pattern
    * `volume_drop` - Detect significant drops in row count vs history
    * `schema` - Validate schema matches expectations
    * `distribution` - Check value distribution statistics
    * `freshness` - Data must be recent (not stale)
    """

    __test__ = False  # Prevent pytest collection

    NOT_NULL = "not_null"
    UNIQUE = "unique"
    ACCEPTED_VALUES = "accepted_values"
    ROW_COUNT = "row_count"
    CUSTOM_SQL = "custom_sql"
    RANGE = "range"
    REGEX_MATCH = "regex_match"
    VOLUME_DROP = "volume_drop"  # Phase 4.1: History-Aware
    SCHEMA = "schema"
    DISTRIBUTION = "distribution"
    FRESHNESS = "freshness"


class ContractSeverity(str, Enum):
    """Severity levels for data contract violations.

    Values:
    * `warn` - Log warning but allow data to pass through
    * `fail` - Stop pipeline execution and raise error
    * `quarantine` - Move violating rows to quarantine table, allow clean rows to pass
    """

    WARN = "warn"
    FAIL = "fail"
    QUARANTINE = "quarantine"


class BaseTestConfig(BaseModel):
    """Base configuration for data quality tests.

    All test configurations inherit from this class and specify their test type.

    Attributes:
        type: Type of data quality test to perform
        name: Optional descriptive name for the test
        on_fail: Action to take when test fails (warn, fail, or quarantine)
    """

    type: TestType
    name: Optional[str] = Field(default=None, description="Optional name for the check")
    on_fail: ContractSeverity = Field(
        default=ContractSeverity.FAIL, description="Action on failure"
    )


class VolumeDropTest(BaseTestConfig):
    """
    Checks if row count dropped significantly compared to history.

    **When to Use:** Detect source outages, partial loads, or data pipeline issues.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates), [RowCountTest](#rowcounttest)

    Formula: `(current - avg) / avg < -threshold`

    ```yaml
    contracts:
      - type: volume_drop
        threshold: 0.5  # Fail if > 50% drop from 7-day average
        lookback_days: 7
    ```
    """

    type: Literal[TestType.VOLUME_DROP] = TestType.VOLUME_DROP
    threshold: float = Field(default=0.5, description="Max allowed drop (0.5 = 50% drop)")
    lookback_days: int = Field(default=7, description="Days of history to average")


class NotNullTest(BaseTestConfig):
    """
    Ensures specified columns contain no NULL values.

    **When to Use:** Primary keys, required fields, foreign keys that must resolve.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: not_null
        columns: [order_id, customer_id, created_at]
    ```
    """

    type: Literal[TestType.NOT_NULL] = TestType.NOT_NULL
    columns: List[str] = Field(description="Columns that must not contain nulls")


class UniqueTest(BaseTestConfig):
    """
    Ensures specified columns (or combination) contain unique values.

    **When to Use:** Primary keys, natural keys, deduplication verification.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: unique
        columns: [order_id]  # Single column
      # OR composite key:
      - type: unique
        columns: [customer_id, order_date]  # Composite uniqueness
    ```
    """

    type: Literal[TestType.UNIQUE] = TestType.UNIQUE
    columns: List[str] = Field(
        description="Columns that must be unique (composite key if multiple)"
    )


class AcceptedValuesTest(BaseTestConfig):
    """
    Ensures a column only contains values from an allowed list.

    **When to Use:** Enum-like fields, status columns, categorical data validation.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: accepted_values
        column: status
        values: [pending, approved, rejected]
    ```
    """

    type: Literal[TestType.ACCEPTED_VALUES] = TestType.ACCEPTED_VALUES
    column: str = Field(description="Column to check")
    values: List[Any] = Field(description="Allowed values")


class RowCountTest(BaseTestConfig):
    """
    Validates that row count falls within expected bounds.

    **When to Use:** Ensure minimum data completeness, detect truncated loads, cap batch sizes.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates), [GateConfig](#gateconfig)

    ```yaml
    contracts:
      - type: row_count
        min: 1000
        max: 100000
    ```
    """

    type: Literal[TestType.ROW_COUNT] = TestType.ROW_COUNT
    min: Optional[int] = Field(default=None, description="Minimum row count")
    max: Optional[int] = Field(default=None, description="Maximum row count")


class CustomSQLTest(BaseTestConfig):
    """
    Runs a custom SQL condition and fails if too many rows violate it.

    ```yaml
    contracts:
      - type: custom_sql
        condition: "amount > 0"
        threshold: 0.01  # Allow up to 1% failures
    ```
    """

    type: Literal[TestType.CUSTOM_SQL] = TestType.CUSTOM_SQL
    condition: str = Field(description="SQL condition that should be true for valid rows")
    threshold: float = Field(
        default=0.0, description="Failure rate threshold (0.0 = strictly no failures allowed)"
    )


class RangeTest(BaseTestConfig):
    """
    Ensures column values fall within a specified range.

    **When to Use:** Numeric bounds validation (ages, prices, quantities), date ranges.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: range
        column: age
        min: 0
        max: 150
    ```
    """

    type: Literal[TestType.RANGE] = TestType.RANGE
    column: str = Field(description="Column to check")
    min: Optional[Union[int, float, str]] = Field(
        default=None, description="Minimum value (inclusive)"
    )
    max: Optional[Union[int, float, str]] = Field(
        default=None, description="Maximum value (inclusive)"
    )

    @model_validator(mode="after")
    def validate_min_max(self) -> "RangeTest":
        """Ensures min <= max when both are provided."""
        if self.min is not None and self.max is not None:
            if isinstance(self.min, type(self.max)) and self.min > self.max:
                raise ValueError(f"Range test min ({self.min}) must be <= max ({self.max})")
        return self


class RegexMatchTest(BaseTestConfig):
    """
    Ensures column values match a regex pattern.

    **When to Use:** Format validation (emails, phone numbers, IDs, codes).

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: regex_match
        column: email
        pattern: "^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\\.[a-zA-Z0-9-.]+$"
    ```
    """

    type: Literal[TestType.REGEX_MATCH] = TestType.REGEX_MATCH
    column: str = Field(description="Column to check")
    pattern: str = Field(description="Regex pattern to match")


class SchemaContract(BaseTestConfig):
    """
    Validates that the DataFrame schema matches expected columns.

    **When to Use:** Enforce schema stability, detect upstream schema drift, ensure column presence.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates), [SchemaPolicyConfig](#schemapolicyconfig)

    Uses the `columns` metadata from NodeConfig to verify schema.

    ```yaml
    contracts:
      - type: schema
        strict: true  # Fail if extra columns present
    ```
    """

    type: Literal[TestType.SCHEMA] = TestType.SCHEMA
    strict: bool = Field(default=True, description="If true, fail on unexpected columns")
    on_fail: ContractSeverity = ContractSeverity.FAIL


class DistributionContract(BaseTestConfig):
    """
    Checks if a column's statistical distribution is within expected bounds.

    **When to Use:** Detect data drift, anomaly detection, statistical monitoring.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: distribution
        column: price
        metric: mean
        threshold: ">100"  # Mean must be > 100
        on_fail: warn
    ```
    """

    type: Literal[TestType.DISTRIBUTION] = TestType.DISTRIBUTION
    column: str = Field(description="Column to analyze")
    metric: Literal["mean", "min", "max", "null_percentage"] = Field(
        description="Statistical metric to check"
    )
    threshold: str = Field(description="Threshold expression (e.g., '>100', '<0.05')")
    on_fail: ContractSeverity = ContractSeverity.WARN


class FreshnessContract(BaseTestConfig):
    """
    Validates that data is not stale by checking a timestamp column.

    **When to Use:** Source systems that should update regularly, SLA monitoring.

    **See Also:** [Contracts Overview](#contracts-data-quality-gates)

    ```yaml
    contracts:
      - type: freshness
        column: updated_at
        max_age: "24h"  # Fail if no data newer than 24 hours
    ```
    """

    type: Literal[TestType.FRESHNESS] = TestType.FRESHNESS
    column: str = Field(default="updated_at", description="Timestamp column to check")
    max_age: str = Field(description="Maximum allowed age (e.g., '24h', '7d')")
    on_fail: ContractSeverity = ContractSeverity.FAIL


TestConfig = Annotated[
    Union[
        NotNullTest,
        UniqueTest,
        AcceptedValuesTest,
        RowCountTest,
        CustomSQLTest,
        RangeTest,
        RegexMatchTest,
        VolumeDropTest,
        SchemaContract,
        DistributionContract,
        FreshnessContract,
    ],
    Field(discriminator="type"),
]


# ============================================
# Quarantine Configuration
# ============================================


class QuarantineColumnsConfig(BaseModel):
    """
    Columns added to quarantined rows for debugging and reprocessing.

    Example:
    ```yaml
    quarantine:
      connection: silver
      path: customers_quarantine
      add_columns:
        _rejection_reason: true
        _rejected_at: true
        _source_batch_id: true
        _failed_tests: true
        _original_node: false
    ```
    """

    rejection_reason: bool = Field(
        default=True,
        description="Add _rejection_reason column with test failure description",
    )
    rejected_at: bool = Field(
        default=True,
        description="Add _rejected_at column with UTC timestamp",
    )
    source_batch_id: bool = Field(
        default=True,
        description="Add _source_batch_id column with run ID for traceability",
    )
    failed_tests: bool = Field(
        default=True,
        description="Add _failed_tests column with comma-separated list of failed test names",
    )
    original_node: bool = Field(
        default=False,
        description="Add _original_node column with source node name",
    )


class QuarantineConfig(BaseModel):
    """
    Configuration for quarantine table routing.

    **When to Use:** Capture invalid records for review/reprocessing instead of failing the pipeline.

    **See Also:** [Quarantine Guide](../features/quarantine.md), [ValidationConfig](#validationconfig)

    Routes rows that fail validation tests to a quarantine table
    with rejection metadata for later analysis/reprocessing.

    Example:
    ```yaml
    validation:
      tests:
        - type: not_null
          columns: [customer_id]
          on_fail: quarantine
      quarantine:
        connection: silver
        path: customers_quarantine
        add_columns:
          _rejection_reason: true
          _rejected_at: true
        max_rows: 10000
        sample_fraction: 0.1
    ```
    """

    connection: str = Field(description="Connection for quarantine writes")
    path: Optional[str] = Field(default=None, description="Path for quarantine data")
    table: Optional[str] = Field(default=None, description="Table name for quarantine")
    add_columns: QuarantineColumnsConfig = Field(
        default_factory=QuarantineColumnsConfig,
        description="Metadata columns to add to quarantined rows",
    )
    retention_days: Optional[int] = Field(
        default=90,
        ge=1,
        description="Days to retain quarantined data (auto-cleanup)",
    )
    max_rows: Optional[int] = Field(
        default=None,
        ge=1,
        description="Maximum number of rows to quarantine per run. Limits storage for high-failure batches.",
    )
    sample_fraction: Optional[float] = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="Sample fraction of invalid rows to quarantine (0.0-1.0). Use for sampling large invalid sets.",
    )

    @model_validator(mode="after")
    def validate_destination(self):
        """Ensure either path or table is specified."""
        if not self.path and not self.table:
            raise ValueError("QuarantineConfig requires either 'path' or 'table'")
        return self


# ============================================
# Quality Gate Configuration
# ============================================


class GateOnFail(str, Enum):
    """
    Action when quality gate fails.

    Values:
    * `abort` - Stop pipeline, write nothing (default)
    * `warn_and_write` - Log warning, write all rows anyway
    * `write_valid_only` - Write only rows that passed validation
    """

    ABORT = "abort"
    WARN_AND_WRITE = "warn_and_write"
    WRITE_VALID_ONLY = "write_valid_only"


class GateThreshold(BaseModel):
    """
    Per-test threshold configuration for quality gates.

    Allows setting different pass rate requirements for specific tests.

    Example:
    ```yaml
    gate:
      thresholds:
        - test: not_null
          min_pass_rate: 0.99
        - test: unique
          min_pass_rate: 1.0
    ```
    """

    test: str = Field(description="Test name or type to apply threshold to")
    min_pass_rate: float = Field(
        ge=0.0,
        le=1.0,
        description="Minimum pass rate required (0.0-1.0, e.g., 0.99 = 99%)",
    )


class RowCountGate(BaseModel):
    """
    Row count anomaly detection for quality gates.

    Validates that batch size falls within expected bounds and
    detects significant changes from previous runs.

    Example:
    ```yaml
    gate:
      row_count:
        min: 100
        max: 1000000
        change_threshold: 0.5
    ```
    """

    min: Optional[int] = Field(default=None, ge=0, description="Minimum expected row count")
    max: Optional[int] = Field(default=None, ge=0, description="Maximum expected row count")
    change_threshold: Optional[float] = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="Max allowed change vs previous run (e.g., 0.5 = 50% change triggers failure)",
    )


class GateConfig(BaseModel):
    """
    Quality gate configuration for batch-level validation.

    **When to Use:** Pipeline-level pass/fail thresholds, row count limits, change detection.

    **See Also:** Quality Gates, [ValidationConfig](#validationconfig)

    Gates evaluate the entire batch before writing, ensuring
    data quality thresholds are met.

    Example:
    ```yaml
    gate:
      require_pass_rate: 0.95
      on_fail: abort
      thresholds:
        - test: not_null
          min_pass_rate: 0.99
      row_count:
        min: 100
        change_threshold: 0.5
    ```
    """

    require_pass_rate: float = Field(
        default=0.95,
        ge=0.0,
        le=1.0,
        description="Minimum percentage of rows passing ALL tests",
    )
    on_fail: GateOnFail = Field(
        default=GateOnFail.ABORT,
        description="Action when gate fails",
    )
    thresholds: List[GateThreshold] = Field(
        default_factory=list,
        description="Per-test thresholds (overrides global require_pass_rate)",
    )
    row_count: Optional[RowCountGate] = Field(
        default=None,
        description="Row count anomaly detection",
    )


class ValidationConfig(StrictModel):
    """
    Configuration for data validation (post-transform checks).

    **When to Use:** Output data quality checks that run after transformation but before writing.

    **See Also:** Validation Guide, Quarantine Guide, Contracts Overview (pre-transform checks)

    ### 🛡️ "The Indestructible Pipeline" Pattern

    **Business Problem:**
    "Bad data polluted our Gold reports, causing executives to make wrong decisions. We need to stop it *before* it lands."

    **The Solution:**
    A Quality Gate that runs *after* transformation but *before* writing.

    **Recipe: The Quality Gate**
    ```yaml
    validation:
      mode: "fail"          # fail (stop pipeline) or warn (log only)
      on_fail: "alert"      # alert or ignore

      tests:
        # 1. Completeness
        - type: "not_null"
          columns: ["transaction_id", "customer_id"]

        # 2. Integrity
        - type: "unique"
          columns: ["transaction_id"]

        - type: "accepted_values"
          column: "status"
          values: ["PENDING", "COMPLETED", "FAILED"]

        # 3. Ranges & Patterns
        - type: "range"
          column: "age"
          min: 18
          max: 120

        - type: "regex_match"
          column: "email"
          pattern: "^[\\w\\.-]+@[\\w\\.-]+\\.\\w+$"

        # 4. Business Logic (SQL)
        - type: "custom_sql"
          name: "dates_ordered"
          condition: "created_at <= completed_at"
          threshold: 0.01   # Allow 1% failure
    ```

    **Recipe: Quarantine + Gate**
    ```yaml
    validation:
      tests:
        - type: not_null
          columns: [customer_id]
          on_fail: quarantine
      quarantine:
        connection: silver
        path: customers_quarantine
      gate:
        require_pass_rate: 0.95
        on_fail: abort
    ```
    """

    mode: ValidationAction = Field(
        default=ValidationAction.FAIL,
        description="Execution mode: 'fail' (stop pipeline) or 'warn' (log only)",
    )
    on_fail: OnFailAction = Field(
        default=OnFailAction.ALERT,
        description="Action on failure: 'alert' (send notification) or 'ignore'",
    )
    tests: List[TestConfig] = Field(default_factory=list, description="List of validation tests")
    quarantine: Optional[QuarantineConfig] = Field(
        default=None,
        description="Quarantine configuration for failed rows",
    )
    gate: Optional[GateConfig] = Field(
        default=None,
        description="Quality gate configuration for batch-level validation",
    )
    fail_fast: bool = Field(
        default=False,
        description="Stop validation on first failure. Skips remaining tests for faster feedback.",
    )
    cache_df: bool = Field(
        default=False,
        description="Cache DataFrame before validation (Spark only). Improves performance with many tests.",
    )

    @model_validator(mode="after")
    def validate_quarantine_config(self):
        """Warn if quarantine config exists but no tests use on_fail: quarantine."""
        import warnings

        if self.quarantine and self.tests:
            has_quarantine_tests = any(t.on_fail == ContractSeverity.QUARANTINE for t in self.tests)
            if not has_quarantine_tests:
                warnings.warn(
                    "Quarantine config is defined but no tests have 'on_fail: quarantine'. "
                    "Quarantine will not be used. Add 'on_fail: quarantine' to tests that "
                    "should route failed rows to quarantine.",
                    UserWarning,
                    stacklevel=2,
                )
        return self


class AutoOptimizeConfig(BaseModel):
    """
    Configuration for Delta Lake automatic optimization.

    Example:
    ```yaml
    auto_optimize:
      enabled: true
      vacuum_retention_hours: 168
    ```
    """

    enabled: bool = Field(default=True, description="Enable auto optimization")
    vacuum_retention_hours: int = Field(
        default=168,
        description="Hours to retain history for VACUUM (default 7 days). Set to 0 to disable VACUUM.",
    )


class SqlServerAuditColsConfig(BaseModel):
    """
    Audit column configuration for SQL Server merge operations.

    These columns are automatically populated with GETUTCDATE() during merge:
    - `created_col`: Set on INSERT only
    - `updated_col`: Set on INSERT and UPDATE

    Example:
    ```yaml
    audit_cols:
      created_col: created_ts
      updated_col: updated_ts
    ```
    """

    created_col: Optional[str] = Field(
        default=None,
        description="Column name for creation timestamp (set on INSERT)",
    )
    updated_col: Optional[str] = Field(
        default=None,
        description="Column name for update timestamp (set on INSERT and UPDATE)",
    )


class SqlServerMergeOptions(BaseModel):
    """
    Options for SQL Server MERGE operations (Phase 1).

    Enables incremental sync from Spark to SQL Server using T-SQL MERGE.
    Data is written to a staging table, then merged into the target.

    ### Basic Usage
    ```yaml
    write:
      connection: azure_sql
      format: sql_server
      table: sales.fact_orders
      mode: merge
      merge_keys: [DateId, store_id]
      merge_options:
        update_condition: "source._hash_diff != target._hash_diff"
        exclude_columns: [_hash_diff]
        audit_cols:
          created_col: created_ts
          updated_col: updated_ts
    ```

    ### Conditions
    - `update_condition`: Only update rows matching this condition (e.g., hash diff)
    - `delete_condition`: Delete rows matching this condition (soft delete pattern)
    - `insert_condition`: Only insert rows matching this condition
    """

    update_condition: Optional[str] = Field(
        default=None,
        description=(
            "SQL condition for WHEN MATCHED UPDATE. "
            "Use 'source.' and 'target.' prefixes. "
            "Example: 'source._hash_diff != target._hash_diff'"
        ),
    )
    delete_condition: Optional[str] = Field(
        default=None,
        description=("SQL condition for WHEN MATCHED DELETE. Example: 'source._is_deleted = 1'"),
    )
    insert_condition: Optional[str] = Field(
        default=None,
        description=("SQL condition for WHEN NOT MATCHED INSERT. Example: 'source.is_valid = 1'"),
    )
    exclude_columns: List[str] = Field(
        default_factory=list,
        description="Columns to exclude from MERGE (not written to target table)",
    )
    staging_schema: str = Field(
        default="staging",
        description="Schema for staging table. Table name: {staging_schema}.{table}_staging",
    )
    audit_cols: Optional[SqlServerAuditColsConfig] = Field(
        default=None,
        description="Audit columns for created/updated timestamps",
    )
    validations: Optional["SqlServerMergeValidationConfig"] = Field(
        default=None,
        description="Validation checks before merge (null keys, duplicate keys)",
    )
    auto_create_schema: bool = Field(
        default=False,
        description="Auto-create schema if it doesn't exist (Phase 4). Runs CREATE SCHEMA IF NOT EXISTS.",
    )
    auto_create_table: bool = Field(
        default=False,
        description="Auto-create target table if it doesn't exist (Phase 4). Infers schema from DataFrame.",
    )
    schema_evolution: Optional["SqlServerSchemaEvolutionConfig"] = Field(
        default=None,
        description="Schema evolution configuration (Phase 4). Controls handling of schema differences.",
    )
    batch_size: Optional[int] = Field(
        default=None,
        description=(
            "Rows per write call for Pandas/Polars first-load and staging writes, and the Spark JDBC "
            "batchsize. Bounds client memory; write.options.chunksize bounds each INSERT inside a call."
        ),
    )
    column_types: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "SQL Server types for columns of tables this write creates (Pandas/Polars), e.g. "
            "{period: VARCHAR(10), value: DECIMAL(18,4), _ingested_at: DATETIME2(6)}. Validated "
            "before writing; unlisted text defaults to NVARCHAR(MAX) and timestamps to DATETIME2. "
            "Existing tables keep their definitions."
        ),
    )

    @field_validator("column_types")
    @classmethod
    def _check_column_types(cls, value):
        from odibi.writers.sql_server_types import parse_column_types

        parse_column_types(value)
        return value

    primary_key_on_merge_keys: bool = Field(
        default=False,
        description="Create a clustered primary key on merge_keys when auto-creating table. Enforces uniqueness.",
    )
    index_on_merge_keys: bool = Field(
        default=False,
        description="Create a nonclustered index on merge_keys. Use if primary key already exists elsewhere.",
    )
    incremental: bool = Field(
        default=False,
        description=(
            "Enable incremental merge optimization. When True, reads target table's keys and hashes "
            "to determine which rows changed, then only writes changed rows to staging. "
            "Significantly faster when few rows change between runs."
        ),
    )
    hash_column: Optional[str] = Field(
        default=None,
        description=(
            "Name of pre-computed hash column in DataFrame for change detection. "
            "Used when incremental=True. If not specified, will auto-detect '_hash_diff' column."
        ),
    )
    change_detection_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns to use for computing change detection hash. Used when incremental=True "
            "and no hash_column is specified. If None, uses all non-key columns."
        ),
    )
    bulk_copy: bool = Field(
        default=False,
        description=(
            "Enable bulk copy mode for fast staging table loads. "
            "Writes data to ADLS as staging file, then uses BULK INSERT. "
            "10-50x faster than JDBC for large datasets. Requires staging_connection."
        ),
    )
    staging_connection: Optional[str] = Field(
        default=None,
        description=(
            "Connection name for staging files (ADLS/Blob storage). "
            "Required when bulk_copy=True. The connection must have write access."
        ),
    )
    staging_path: Optional[str] = Field(
        default=None,
        description=(
            "Path prefix for staging files. Defaults to 'odibi_staging/bulk'. "
            "Files are automatically cleaned up after successful load."
        ),
    )
    external_data_source: Optional[str] = Field(
        default=None,
        description=(
            "SQL Server external data source name for BULK INSERT. "
            "If not specified and auto_setup=True, will be auto-generated as 'odibi_{staging_connection}'."
        ),
    )
    keep_staging_files: bool = Field(
        default=False,
        description="Keep staging files after load (for debugging). Default deletes after success.",
    )
    auto_setup: bool = Field(
        default=False,
        description=(
            "Auto-create SQL Server external data source and credential if they don't exist. "
            "Reads auth credentials from staging_connection and creates matching SQL objects. "
            "Requires elevated SQL permissions (ALTER ANY EXTERNAL DATA SOURCE, CONTROL)."
        ),
    )
    force_recreate: bool = Field(
        default=False,
        description=(
            "Force recreation of external data source and credential even if they exist. "
            "Use when you've rotated SAS tokens or storage keys and need to update SQL Server. "
            "Has no effect if auto_setup=False."
        ),
    )
    csv_options: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Custom CSV options for bulk copy when writing to Azure SQL Database. "
            "Passed to Spark CSV writer. Defaults: quote='\"', escape='\"', escapeQuotes='true', "
            "nullValue='', emptyValue='', encoding='UTF-8'. Override any option here."
        ),
    )


class SqlServerOverwriteStrategy(str, Enum):
    """Strategies for SQL Server overwrite operations."""

    TRUNCATE_INSERT = "truncate_insert"  # TRUNCATE then INSERT (fastest, needs permission)
    DROP_CREATE = "drop_create"  # DROP TABLE, CREATE, INSERT (schema refresh)
    DELETE_INSERT = "delete_insert"  # DELETE FROM then INSERT (no special permissions)


class SqlServerSchemaEvolutionMode(str, Enum):
    """
    Schema evolution modes for SQL Server writes (Phase 4).

    Controls how schema differences between DataFrame and target table are handled.
    """

    STRICT = "strict"  # Fail if schemas don't match (default, no auto DDL)
    EVOLVE = "evolve"  # Add new columns via ALTER TABLE (additive only)
    IGNORE = "ignore"  # Ignore schema differences, write matching columns only


class SqlServerSchemaEvolutionConfig(BaseModel):
    """
    Schema evolution configuration for SQL Server operations (Phase 4).

    Controls automatic schema changes when DataFrame schema differs from target table.

    Example:
    ```yaml
    merge_options:
      schema_evolution:
        mode: evolve
        add_columns: true
    ```
    """

    mode: SqlServerSchemaEvolutionMode = Field(
        default=SqlServerSchemaEvolutionMode.STRICT,
        description="Schema evolution mode: strict (fail), evolve (add columns), ignore (skip mismatched)",
    )
    add_columns: bool = Field(
        default=False,
        description="If mode='evolve', automatically add new columns via ALTER TABLE ADD COLUMN",
    )


class SqlServerMergeValidationConfig(BaseModel):
    """
    Validation configuration for SQL Server merge/overwrite operations.

    Validates source data before writing to SQL Server.

    Example:
    ```yaml
    merge_options:
      validations:
        check_null_keys: true
        check_duplicate_keys: true
        fail_on_validation_error: true
    ```
    """

    check_null_keys: bool = Field(
        default=True,
        description="Fail if merge_keys contain NULL values",
    )
    check_duplicate_keys: bool = Field(
        default=True,
        description="Fail if merge_keys have duplicate combinations",
    )
    fail_on_validation_error: bool = Field(
        default=True,
        description="If False, log warning instead of failing on validation errors",
    )


class SqlServerOverwriteOptions(BaseModel):
    """
    Options for SQL Server overwrite operations (Phase 2).

    Enhanced overwrite with multiple strategies for different use cases.

    ### Strategies
    - `truncate_insert`: TRUNCATE TABLE then INSERT (fastest, requires TRUNCATE permission)
    - `drop_create`: DROP TABLE, CREATE TABLE, INSERT (refreshes schema)
    - `delete_insert`: DELETE FROM then INSERT (works with limited permissions)

    ### Example
    ```yaml
    write:
      connection: azure_sql
      format: sql_server
      table: fact.combined_downtime
      mode: overwrite
      overwrite_options:
        strategy: truncate_insert
        audit_cols:
          created_col: created_ts
          updated_col: updated_ts
    ```
    """

    strategy: SqlServerOverwriteStrategy = Field(
        default=SqlServerOverwriteStrategy.TRUNCATE_INSERT,
        description="Overwrite strategy: truncate_insert, drop_create, delete_insert",
    )
    audit_cols: Optional[SqlServerAuditColsConfig] = Field(
        default=None,
        description="Audit columns for created/updated timestamps",
    )
    validations: Optional[SqlServerMergeValidationConfig] = Field(
        default=None,
        description="Validation checks before overwrite",
    )
    auto_create_schema: bool = Field(
        default=False,
        description="Auto-create schema if it doesn't exist (Phase 4). Runs CREATE SCHEMA IF NOT EXISTS.",
    )
    auto_create_table: bool = Field(
        default=False,
        description="Auto-create target table if it doesn't exist (Phase 4). Infers schema from DataFrame.",
    )
    schema_evolution: Optional[SqlServerSchemaEvolutionConfig] = Field(
        default=None,
        description="Schema evolution configuration (Phase 4). Controls handling of schema differences.",
    )
    batch_size: Optional[int] = Field(
        default=None,
        description=(
            "Rows per write call for Pandas/Polars overwrites, and the Spark JDBC batchsize. Bounds "
            "client memory; write.options.chunksize bounds each INSERT inside a call."
        ),
    )
    column_types: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "SQL Server types for columns of tables this write creates (Pandas/Polars), e.g. "
            "{period: VARCHAR(10), value: DECIMAL(18,4), _ingested_at: DATETIME2(6)}. Validated "
            "before writing; unlisted text defaults to NVARCHAR(MAX) and timestamps to DATETIME2. "
            "Existing tables keep their definitions."
        ),
    )

    @field_validator("column_types")
    @classmethod
    def _check_column_types(cls, value):
        from odibi.writers.sql_server_types import parse_column_types

        parse_column_types(value)
        return value

    transactional: bool = Field(
        default=True,
        description=(
            "Run truncate_insert/delete_insert on an existing table in one transaction, so a "
            "failed load rolls back to the previous rows (Pandas/Polars). Large reloads hold "
            "locks and transaction log until commit; set false to clear and load separately."
        ),
    )
    bulk_copy: bool = Field(
        default=False,
        description=(
            "Enable bulk copy mode for fast writes. "
            "Writes data to ADLS as staging file, then uses BULK INSERT. "
            "10-50x faster than JDBC for large datasets. Requires staging_connection."
        ),
    )
    staging_connection: Optional[str] = Field(
        default=None,
        description=(
            "Connection name for staging files (ADLS/Blob storage). "
            "Required when bulk_copy=True. The connection must have write access."
        ),
    )
    staging_path: Optional[str] = Field(
        default=None,
        description=(
            "Path prefix for staging files. Defaults to 'odibi_staging/bulk'. "
            "Files are automatically cleaned up after successful load."
        ),
    )
    external_data_source: Optional[str] = Field(
        default=None,
        description=(
            "SQL Server external data source name for BULK INSERT. "
            "If not specified and auto_setup=True, will be auto-generated as 'odibi_{staging_connection}'."
        ),
    )
    keep_staging_files: bool = Field(
        default=False,
        description="Keep staging files after load (for debugging). Default deletes after success.",
    )
    auto_setup: bool = Field(
        default=False,
        description=(
            "Auto-create SQL Server external data source and credential if they don't exist. "
            "Reads auth credentials from staging_connection and creates matching SQL objects. "
            "Requires elevated SQL permissions (ALTER ANY EXTERNAL DATA SOURCE, CONTROL)."
        ),
    )
    force_recreate: bool = Field(
        default=False,
        description=(
            "Force recreation of external data source and credential even if they exist. "
            "Use when you've rotated SAS tokens or storage keys and need to update SQL Server. "
            "Has no effect if auto_setup=False."
        ),
    )
    csv_options: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Custom CSV options for bulk copy when writing to Azure SQL Database. "
            "Passed to Spark CSV writer. Defaults: quote='\"', escape='\"', escapeQuotes='true', "
            "nullValue='', emptyValue='', encoding='UTF-8'. Override any option here."
        ),
    )


class TriggerConfig(BaseModel):
    """
    Configuration for streaming trigger intervals.

    Specify exactly one of the trigger options.

    Example:
    ```yaml
    trigger:
      processing_time: "10 seconds"
    ```

    Or for one-time processing:
    ```yaml
    trigger:
      once: true
    ```
    """

    processing_time: Optional[str] = Field(
        default=None,
        description="Trigger interval as duration string (e.g., '10 seconds', '1 minute')",
    )
    once: Optional[bool] = Field(
        default=None,
        description="Process all available data once and stop",
    )
    available_now: Optional[bool] = Field(
        default=None,
        description="Process all available data in multiple batches, then stop",
    )
    continuous: Optional[str] = Field(
        default=None,
        description="Continuous processing with checkpoint interval (e.g., '1 second')",
    )

    @model_validator(mode="after")
    def check_exactly_one_trigger(self):
        """Ensure exactly one trigger type is specified."""
        specified = []
        if self.processing_time is not None:
            specified.append(f"processing_time='{self.processing_time}'")
        if self.once is True:
            specified.append("once=True")
        if self.available_now is True:
            specified.append("available_now=True")
        if self.continuous is not None:
            specified.append(f"continuous='{self.continuous}'")

        if len(specified) > 1:
            raise ValueError(
                f"TriggerConfig validation failed: Multiple trigger types specified: {', '.join(specified)}. "
                f"Specify exactly one of: 'processing_time', 'once', 'available_now', or 'continuous'. "
                f"Example: processing_time: '10 seconds' for micro-batch, or once: true for single batch."
            )
        return self


class StreamingWriteConfig(BaseModel):
    """
    Configuration for Spark Structured Streaming writes.

    ### 🚀 "Real-Time Pipeline" Guide

    **Business Problem:**
    "I need to process data continuously as it arrives from Kafka/Event Hubs
    and write it to Delta Lake in near real-time."

    **The Solution:**
    Configure streaming write with checkpoint location for fault tolerance
    and trigger interval for processing frequency.

    **Recipe: Streaming Ingestion**
    ```yaml
    write:
      connection: "silver_lake"
      format: "delta"
      table: "events_stream"
      streaming:
        output_mode: append
        checkpoint_location: "/checkpoints/events_stream"
        trigger:
          processing_time: "10 seconds"
    ```

    **Recipe: One-Time Streaming (Batch-like)**
    ```yaml
    write:
      connection: "silver_lake"
      format: "delta"
      table: "events_batch"
      streaming:
        output_mode: append
        checkpoint_location: "/checkpoints/events_batch"
        trigger:
          available_now: true
    ```
    """

    output_mode: Literal["append", "update", "complete"] = Field(
        default="append",
        description=(
            "Output mode for streaming writes. "
            "'append' - Only new rows. 'update' - Updated rows only. "
            "'complete' - Entire result table (requires aggregation)."
        ),
    )
    checkpoint_location: str = Field(
        description=(
            "Path for streaming checkpoints. Required for fault tolerance. "
            "Must be a reliable storage location (e.g., cloud storage, DBFS)."
        ),
    )
    trigger: Optional[TriggerConfig] = Field(
        default=None,
        description=(
            "Trigger configuration. If not specified, processes data as fast as possible. "
            "Use 'processing_time' for micro-batch intervals, 'once' for single batch, "
            "'available_now' for processing all available data then stopping."
        ),
    )
    query_name: Optional[str] = Field(
        default=None,
        description="Name for the streaming query (useful for monitoring and debugging)",
    )
    await_termination: Optional[bool] = Field(
        default=False,
        description=(
            "Wait for the streaming query to terminate. "
            "Set to True for batch-like streaming with 'once' or 'available_now' triggers."
        ),
    )
    timeout_seconds: Optional[int] = Field(
        default=None,
        description=(
            "Timeout in seconds when await_termination is True. If None, waits indefinitely."
        ),
    )


class LocalDownloadConfig(StrictModel):
    """Download a bounded Spark result to the client's local Delta storage.

    Spark still performs upstream transformations remotely. The complete result
    must fit in client memory; max_rows rejects oversized results without writing.
    Requires a Spark client with toArrow() and the optional Polars dependency.
    """

    max_rows: int = Field(gt=0, strict=True, description="Maximum rows to download, never truncate")


class WriteConfig(StrictModel):
    """
    Configuration for writing data from a node.

    **When to Use:** Any node that persists data to storage.

    **Key Concepts:**
    - `mode`: How to handle existing data (overwrite, append, upsert)
    - `keys`: Required for upsert mode - columns that identify unique records
    - `partition_by`: Columns to partition output by (improves query performance)

    **See Also:**
    - [Performance Tuning](../guides/performance_tuning.md) - Partitioning strategies

    ### 🚀 "Big Data Performance" Guide

    **Business Problem:**
    "My dashboards are slow because the query scans terabytes of data just to find one day's sales."

    **The Solution:**
    Use **Partitioning** for coarse filtering (skipping huge chunks) and **Z-Ordering** for fine-grained skipping (colocating related data).

    **Recipe: Lakehouse Optimized**
    ```yaml
    write:
      connection: "gold_lake"
      format: "delta"
      table: "fact_sales"
      mode: "append"

      # 1. Partitioning: Physical folders.
      # Use for low-cardinality columns often used in WHERE clauses.
      # WARNING: Do NOT partition by high-cardinality cols like ID or Timestamp!
      partition_by: ["country_code", "txn_year_month"]

      # 2. Z-Ordering: Data clustering.
      # Use for high-cardinality columns often used in JOINs or predicates.
      zorder_by: ["customer_id", "product_id"]

      # 3. Table Properties: Engine tuning.
      table_properties:
        "delta.autoOptimize.optimizeWrite": "true"
        "delta.autoOptimize.autoCompact": "true"
    ```
    """

    connection: str = Field(description="Connection name from project.yaml")
    format: ReadFormat = Field(
        description="Output format: csv, parquet, delta, json, sql, api, excel, avro, cloudFiles"
    )
    table: Optional[str] = Field(default=None, description="Table name for SQL/Delta")
    path: Optional[str] = Field(default=None, description="Path for file-based outputs")
    register_table: Optional[str] = Field(
        default=None, description="Register file output as external table (Spark/Delta only)"
    )
    mode: WriteMode = Field(
        default=WriteMode.OVERWRITE,
        description="Write mode. Options: 'overwrite', 'append', 'upsert', 'append_once', 'merge'. Use 'append_once' for idempotent Bronze ingestion (requires 'keys' in options). See WriteMode enum for details.",
    )
    partition_by: List[str] = Field(
        default_factory=list,
        description="List of columns to physically partition the output by (folder structure). Use for low-cardinality columns (e.g. date, country).",
    )
    zorder_by: List[str] = Field(
        default_factory=list,
        description="List of columns to Z-Order by. Improves read performance for high-cardinality columns used in filters/joins (Delta only).",
    )
    table_properties: Dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Delta table properties. Overrides global performance.delta_table_properties. "
            "Example: {'delta.columnMapping.mode': 'name'} to allow special characters in column names."
        ),
    )
    merge_schema: bool = Field(
        default=False, description="Allow schema evolution (mergeSchema option in Delta)"
    )
    overwrite_schema: bool = Field(
        default=False,
        description=(
            "Allow schema overwrite on mode=overwrite (overwriteSchema option in Delta). "
            "Use when the incoming schema differs from the existing table schema."
        ),
    )
    first_run_query: Optional[str] = Field(
        default=None,
        description=(
            "SQL query for full-load on first run (High Water Mark pattern). "
            "If set, uses this query when target table doesn't exist, then switches to incremental. "
            "Only applies to SQL reads."
        ),
    )
    options: Dict[str, Any] = Field(default_factory=dict, description="Format-specific options")
    download: Optional[LocalDownloadConfig] = Field(
        default=None,
        description="Explicit Spark-to-client local Delta download; requires max_rows and Polars",
    )
    auto_optimize: Optional[Union[bool, AutoOptimizeConfig]] = Field(
        default=None,
        description="Auto-run OPTIMIZE and VACUUM after write (Delta only)",
    )
    add_metadata: Optional[Union[bool, WriteMetadataConfig]] = Field(
        default=None,
        description=(
            "Add metadata columns for Bronze layer lineage. "
            "Set to `true` to add all applicable columns, or provide a WriteMetadataConfig for selective columns. "
            "Columns: _extracted_at, _source_file (file sources), _source_connection, _source_table (SQL sources)."
        ),
    )
    skip_if_unchanged: bool = Field(
        default=False,
        description=(
            "Skip write if DataFrame content is identical to previous write. "
            "Computes SHA256 hash of entire DataFrame and compares to stored hash in Delta table metadata. "
            "Useful for snapshot tables without timestamps to avoid redundant appends. "
            "Only supported for Delta format."
        ),
    )
    skip_hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns to include in hash computation for skip_if_unchanged. "
            "If None, all columns are used. Specify a subset to ignore volatile columns like timestamps."
        ),
    )
    skip_hash_sort_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns to sort by before hashing for deterministic comparison. "
            "Required if row order may vary between runs. Typically your business key columns."
        ),
    )
    streaming: Optional[StreamingWriteConfig] = Field(
        default=None,
        description=(
            "Streaming write configuration for Spark Structured Streaming. "
            "When set, uses writeStream instead of batch write. "
            "Requires a streaming DataFrame from a streaming read source."
        ),
    )
    merge_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Key columns for SQL Server MERGE operations. Required when mode='merge'. "
            "These columns form the ON clause of the MERGE statement."
        ),
    )
    merge_options: Optional[SqlServerMergeOptions] = Field(
        default=None,
        description="Options for SQL Server MERGE operations (conditions, staging, audit cols)",
    )
    overwrite_options: Optional[SqlServerOverwriteOptions] = Field(
        default=None,
        description="Options for SQL Server overwrite operations (strategy, audit cols)",
    )

    @model_validator(mode="after")
    def check_table_or_path(self):
        """Ensure either table or path is provided."""
        if not self.table and not self.path:
            raise ValueError("Either 'table' or 'path' must be provided for write config")
        if self.table and self.path:
            raise ValueError("WriteConfig: 'table' and 'path' are mutually exclusive.")
        return self

    @model_validator(mode="after")
    def check_download(self):
        if self.download is not None:
            if (
                self.format != "delta"
                or not self.path
                or self.mode
                not in (
                    WriteMode.OVERWRITE,
                    WriteMode.APPEND,
                )
            ):
                raise ValueError(
                    "download requires Delta path output with overwrite or append mode"
                )
            if (
                self.options
                or self.register_table
                or self.auto_optimize
                or self.zorder_by
                or self.table_properties
                or self.streaming
                or self.skip_if_unchanged
                or self.first_run_query
                or self.merge_options
                or self.overwrite_options
            ):
                raise ValueError(
                    "download supports partition_by, merge_schema, overwrite_schema and add_metadata, "
                    "not options, remote registration, maintenance, streaming or stateful writes"
                )
        return self

    @model_validator(mode="after")
    def check_merge_keys(self):
        """Ensure merge_keys is provided when mode is merge."""
        if self.mode == WriteMode.MERGE and not self.merge_keys:
            raise ValueError(
                "WriteConfig: 'merge_keys' is required when mode='merge'. "
                "Specify the key columns for the MERGE ON clause."
            )
        return self

    @model_validator(mode="after")
    def check_upsert_append_once_keys(self):
        """Ensure 'keys' is provided in options when mode is upsert or append_once."""
        if self.mode in (WriteMode.UPSERT, WriteMode.APPEND_ONCE) and not self.options.get("keys"):
            raise ValueError(
                f"WriteConfig: 'keys' is required in options when mode='{self.mode.value}'. "
                "Specify the key columns used to identify unique records."
            )
        return self


class ColumnMetadata(BaseModel):
    """Metadata for a column in the data dictionary."""

    description: Optional[str] = Field(default=None, description="Column description")
    pii: bool = Field(default=False, description="Contains PII?")
    tags: List[str] = Field(
        default_factory=list, description="Tags (e.g. 'business_key', 'measure')"
    )


class SchemaMode(str, Enum):
    """Schema handling modes for data operations.

    Values:
    * `enforce` - Strict schema validation, fail on any schema mismatch
    * `evolve` - Allow schema to evolve with configurable handling of new/missing columns
    """

    ENFORCE = "enforce"
    EVOLVE = "evolve"


class OnNewColumns(str, Enum):
    """Actions to take when new columns appear in source data.

    Values:
    * `ignore` - Drop new columns silently
    * `fail` - Raise error and stop pipeline
    * `add_nullable` - Add new columns to schema as nullable
    """

    IGNORE = "ignore"
    FAIL = "fail"
    ADD_NULLABLE = "add_nullable"


class OnMissingColumns(str, Enum):
    """Actions to take when expected columns are missing from source data.

    Values:
    * `fail` - Raise error and stop pipeline
    * `fill_null` - Create missing columns with NULL values
    """

    FAIL = "fail"
    FILL_NULL = "fill_null"


class PrivacyMethod(str, Enum):
    """Supported privacy anonymization methods."""

    HASH = "hash"  # SHA256 hash
    MASK = "mask"  # Mask all but last 4 chars
    REDACT = "redact"  # Replace with [REDACTED]


class PrivacyConfig(BaseModel):
    """
    Configuration for PII anonymization.

    ### 🔐 Privacy & PII Protection

    **How It Works:**
    1. Mark columns as `pii: true` in the `columns` metadata
    2. Configure a `privacy` block with the anonymization method
    3. During node execution, all columns marked as PII (and inherited from dependencies) are anonymized
    4. Upstream PII markings are inherited by downstream nodes

    **Example:**
    ```yaml
    columns:
      customer_email:
        pii: true  # Mark as PII
      customer_id:
        pii: false

    privacy:
      method: hash       # hash, mask, or redact
      salt: "secret_key" # Optional: makes hash unique/secure
      declassify: []     # Remove columns from PII protection
    ```

    **Methods:**
    - `hash`: SHA256 hash (length 64). With salt, prevents pre-computed rainbow tables.
    - `mask`: Show only last 4 chars, replace rest with `*`. Example: `john@email.com` → `****@email.com`
    - `redact`: Replace entire value with `[REDACTED]`

    **Important:**
    - `pii: true` alone does NOTHING. You must set a `privacy.method` to actually mask data.
    - PII inheritance: If dependency outputs PII columns, this node inherits them unless declassified.
    - Salt is optional but recommended for hash to prevent attacks.
    """

    method: PrivacyMethod = Field(
        ...,
        description="Anonymization method: 'hash' (SHA256), 'mask' (show last 4), or 'redact' ([REDACTED])",
    )
    salt: Optional[str] = Field(
        default=None,
        description="Salt for hashing (optional but recommended). Appended before hashing to create unique hashes. Example: 'company_secret_key_2025'",
    )
    declassify: List[str] = Field(
        default_factory=list,
        description="List of columns to remove from PII protection (stops inheritance from upstream). Example: ['customer_id']",
    )


class SchemaPolicyConfig(BaseModel):
    """
    Configuration for Schema Management (Drift Handling).

    Controls how the node handles differences between input data and target table schema.
    """

    mode: SchemaMode = Field(
        default=SchemaMode.ENFORCE, description="Schema evolution mode: 'enforce' or 'evolve'"
    )
    on_new_columns: Optional[OnNewColumns] = Field(
        default=None,
        description="Action for new columns in input: 'ignore', 'fail', 'add_nullable'",
    )
    on_missing_columns: OnMissingColumns = Field(
        default=OnMissingColumns.FILL_NULL,
        description="Action for missing columns in input: 'fail', 'fill_null'",
    )

    @model_validator(mode="after")
    def set_defaults(self):
        if self.mode == SchemaMode.EVOLVE:
            if self.on_new_columns is None:
                self.on_new_columns = OnNewColumns.ADD_NULLABLE
        else:  # ENFORCE
            if self.on_new_columns is None:
                self.on_new_columns = OnNewColumns.IGNORE
        return self


class NodeConfig(StrictModel):
    """
    Configuration for a single node.

    ### 🧠 "The Smart Node" Pattern

    **Business Problem:**
    "We need complex dependencies, caching for heavy computations, and the ability to run only specific parts of the pipeline."

    **The Solution:**
    Nodes are the building blocks. They handle dependencies (`depends_on`), execution control (`tags`, `enabled`), and performance (`cache`).

    ### 🕸️ DAG & Dependencies
    **The Glue of the Pipeline.**
    Nodes don't run in isolation. They form a Directed Acyclic Graph (DAG).

    *   **`depends_on`**: Critical! If Node B reads from Node A (in memory), you MUST list `["Node A"]`.
        *   *Implicit Data Flow*: If a node has no `read` block, it automatically picks up the DataFrame from its first dependency.

    ### 🧠 Smart Read & Incremental Loading

    **Automated History Management.**

    Odibi intelligently determines whether to perform a **Full Load** or an **Incremental Load** based on the state of the target.

    **The "Smart Read" Logic:**
    1.  **First Run (Full Load):** If the target table (defined in `write`) does **not exist**:
        *   Incremental filtering rules are **ignored**.
        *   The entire source dataset is read.
        *   Use `write.first_run_query` (optional) to override the read query for this initial bootstrap (e.g., to backfill only 1 year of history instead of all time).

    2.  **Subsequent Runs (Incremental Load):** If the target table **exists**:
        *   **Rolling Window:** Filters source data where `column >= NOW() - lookback`.
        *   **Stateful:** Filters source data where `column > last_high_water_mark`.

    This ensures you don't need separate "init" and "update" pipelines. One config handles both lifecycle states.

    ### 🏷️ Orchestration Tags
    **Run What You Need.**
    Tags allow you to execute slices of your pipeline.
    *   `odibi run --tag daily` -> Runs all nodes with "daily" tag.
    *   `odibi run --tag critical` -> Runs high-priority nodes.

    ### 🤖 Choosing Your Logic: Transformer vs. Transform

    **1. The "Transformer" (Top-Level)**
    *   **What it is:** A pre-packaged, heavy-duty operation that defines the *entire purpose* of the node.
    *   **When to use:** When applying a standard Data Engineering pattern (e.g., SCD2, Merge, Deduplicate).
    *   **Analogy:** "Run this App."
    *   **Syntax:** `transformer: "scd2"` + `params: {...}`

    **2. The "Transform Steps" (Process Chain)**
    *   **What it is:** A sequence of smaller steps (SQL, functions, operations) executed in order.
    *   **When to use:** For custom business logic, data cleaning, or feature engineering pipelines.
    *   **Analogy:** "Run this Script."
    *   **Syntax:** `transform: { steps: [...] }`

    *Note: You can use both! The `transformer` runs first, then `transform` steps refine the result.*

    ### 🔗 Chaining Operations
    **You can mix and match!**
    The execution order is always:
    1.  **Read** (or Dependency Injection)
    2.  **Transformer** (The "App" logic, e.g., Deduplicate)
    3.  **Transform Steps** (The "Script" logic, e.g., cleanup)
    4.  **Validation**
    5.  **Write**

    *Constraint:* You must define **at least one** of `read`, `transformer`, `transform`, or `write`.

    ### ⚡ Example: App vs. Script

    **Scenario 1: The Full ETL Flow (Chained)**
    *Shows explicit Read, Transform Chain, and Write.*

    ```yaml
    # 1. Ingest (The Dependency)
    - name: "load_raw_users"
      read: { connection: "s3_landing", format: "json", path: "users/*.json" }
      write: { connection: "bronze", format: "parquet", path: "users_raw" }

    # 2. Process (The Consumer)
    - name: "clean_users"
      depends_on: ["load_raw_users"]

      # "clean_text" is a registered function from the Transformer Catalog
      transform:
        steps:
          - sql: "SELECT * FROM df WHERE email IS NOT NULL"
          - function: "clean_text"
            params: { columns: ["email"], case: "lower" }

      write: { connection: "silver", format: "delta", table: "dim_users" }
    ```

    **Scenario 2: The "App" Node (Top-Level Transformer)**
    *Shows a node that applies a pattern (Deduplicate) to incoming data.*

    ```yaml
    - name: "deduped_users"
      depends_on: ["clean_users"]

      # The "App": Deduplication (From Transformer Catalog)
      transformer: "deduplicate"
      params:
        keys: ["user_id"]
        order_by: "updated_at DESC"

      write: { connection: "gold", format: "delta", table: "users_unique" }
    ```

    **Scenario 3: The Tagged Runner (Reporting)**
    *Shows how tags allow running specific slices (e.g., `odibi run --tag daily`).*

    ```yaml
    - name: "daily_report"
      tags: ["daily", "reporting"]
      depends_on: ["deduped_users"]

      # Ad-hoc aggregation script
      transform:
        steps:
          - sql: "SELECT date_trunc('day', updated_at) as day, count(*) as total FROM df GROUP BY 1"

      write: { connection: "local_data", format: "csv", path: "reports/daily_stats.csv" }
    ```

    **Scenario 4: The "Kitchen Sink" (All Operations)**
    *Shows Read -> Transformer -> Transform -> Write execution order.*

    **Why this works:**
    1.  **Internal Chaining (`df`):** In every step (Transformer or SQL), `df` refers to the output of the *previous* step.
    2.  **External Access (`depends_on`):** If you added `depends_on: ["other_node"]`, you could also run `SELECT * FROM other_node` in your SQL steps!

    ```yaml
    - name: "complex_flow"
      # 1. Read -> Creates initial 'df'
      read: { connection: "bronze", format: "parquet", path: "users" }

      # 2. Transformer (The "App": Deduplicate first)
      # Takes 'df' (from Read), dedups it, returns new 'df'
      transformer: "deduplicate"
      params: { keys: ["user_id"], order_by: "updated_at DESC" }

      # 3. Transform Steps (The "Script": Filter AFTER deduplication)
      # SQL sees the deduped data as 'df'
      transform:
        steps:
          - sql: "SELECT * FROM df WHERE status = 'active'"

      # 4. Write -> Saves the final filtered 'df'
      write: { connection: "silver", format: "delta", table: "active_unique_users" }
    ```

    ### 📚 Transformer Catalog

    These are the built-in functions you can use in two ways:

    1.  **As a Top-Level Transformer:** `transformer: "name"` (Defines the node's main logic)
    2.  **As a Step in a Chain:** `transform: { steps: [{ function: "name" }] }` (Part of a sequence)

    *Note: `merge` and `scd2` are special "Heavy Lifters" and should generally be used as Top-Level Transformers.*

    **Data Engineering Patterns**
    *   `merge`: Upsert/Merge into target (Delta/SQL). *([Params](#mergeparams))*
    *   `scd2`: Slowly Changing Dimensions Type 2. *([Params](#scd2params))*
    *   `deduplicate`: Remove duplicates using window functions. *([Params](#deduplicateparams))*

    **Relational Algebra**
    *   `join`: Join two datasets. *([Params](#joinparams))*
    *   `union`: Stack datasets vertically. *([Params](#unionparams))*
    *   `pivot`: Rotate rows to columns. *([Params](#pivotparams))*
    *   `unpivot`: Rotate columns to rows (melt). *([Params](#unpivotparams))*
    *   `aggregate`: Group by and sum/count/avg. *([Params](#aggregateparams))*

    **Data Quality & Cleaning**
    *   `validate_and_flag`: Check rules and flag invalid rows. *([Params](#validateandflagparams))*
    *   `clean_text`: Trim and normalize case. *([Params](#cleantextparams))*
    *   `filter_rows`: SQL-based filtering. *([Params](#filterrowsparams))*
    *   `fill_nulls`: Replace NULLs with defaults. *([Params](#fillnullsparams))*

    **Feature Engineering**
    *   `derive_columns`: Create new cols via SQL expressions. *([Params](#derivecolumnsparams))*
    *   `case_when`: Conditional logic (if-else). *([Params](#casewhenparams))*
    *   `generate_surrogate_key`: Create MD5 keys from columns. *([Params](#surrogatekeyparams))*
    *   `date_diff`, `date_add`, `date_trunc`: Date arithmetic.

    **Scenario 1: The Full ETL Flow**
    *(Show two nodes: one loader, one processor)*

    ```yaml
    # 1. Ingest (The Dependency)
    - name: "load_raw_users"
      read: { connection: "s3_landing", format: "json", path: "users/*.json" }
      write: { connection: "bronze", format: "parquet", path: "users_raw" }

    # 2. Process (The Consumer)
    - name: "clean_users"
      depends_on: ["load_raw_users"]  # <--- Explicit dependency

      # Explicit Transformation Steps
      transform:
        steps:
          - sql: "SELECT * FROM df WHERE email IS NOT NULL"
          - function: "clean_text"
            params: { columns: ["email"], case: "lower" }

      write: { connection: "silver", format: "delta", table: "dim_users" }
    ```

    **Scenario 2: The "App" Node (Transformer)**
    *(Show a node that is a Transformer, no read needed if it picks up from dependency)*

    ```yaml
    - name: "deduped_users"
      depends_on: ["clean_users"]

      # The "App": Deduplication
      transformer: "deduplicate"
      params:
        keys: ["user_id"]
        order_by: "updated_at DESC"

      write: { connection: "gold", format: "delta", table: "users_unique" }
    ```

    **Scenario 3: The Tagged Runner**
    *Run only this with `odibi run --tag daily`*
    ```yaml
    - name: "daily_report"
      tags: ["daily", "reporting"]
      # ...
    ```

    **Scenario 4: Pre/Post SQL Hooks**
    *Setup and cleanup with SQL statements.*
    ```yaml
    - name: "optimize_sales"
      depends_on: ["load_sales"]
      pre_sql:
        - "SET spark.sql.shuffle.partitions = 200"
        - "CREATE TEMP VIEW staging AS SELECT * FROM bronze.raw_sales"
      transform:
        steps:
          - sql: "SELECT * FROM staging WHERE amount > 0"
      post_sql:
        - "OPTIMIZE gold.fact_sales ZORDER BY (customer_id)"
        - "VACUUM gold.fact_sales RETAIN 168 HOURS"
      write:
        connection: "gold"
        format: "delta"
        table: "fact_sales"
    ```

    **Scenario 5: Materialization Strategies**
    *Choose how output is persisted.*
    ```yaml
    # Option 1: View (no physical storage, logical model)
    - name: "vw_active_customers"
      materialized: "view"  # Creates SQL view instead of table
      transform:
        steps:
          - sql: "SELECT * FROM customers WHERE status = 'active'"
      write:
        connection: "gold"
        table: "vw_active_customers"

    # Option 2: Incremental (append to existing Delta table)
    - name: "fact_events"
      materialized: "incremental"  # Uses APPEND mode
      read:
        connection: "bronze"
        table: "raw_events"
        incremental:
          mode: "stateful"
          column: "event_time"
      write:
        connection: "silver"
        format: "delta"
        table: "fact_events"

    # Option 3: Table (default - full overwrite)
    - name: "dim_products"
      materialized: "table"  # Default behavior
      # ...
    ```
    """

    name: str = Field(description="Unique node name")
    description: Optional[str] = Field(default=None, description="Human-readable description")
    explanation: Optional[str] = Field(
        default=None,
        description=(
            "Markdown-formatted explanation of the node's transformation logic. "
            "Rendered in the Data Story HTML report. Supports tables, code blocks, "
            "and rich formatting. Use to document business rules, data mappings, "
            "and transformation rationale for stakeholder communication. "
            "Mutually exclusive with 'explanation_file'."
        ),
    )
    explanation_file: Optional[str] = Field(
        default=None,
        description=(
            "Path to external Markdown file containing the explanation, relative to the YAML file. "
            "Use for longer documentation to keep YAML files clean. "
            "Mutually exclusive with 'explanation'."
        ),
    )
    runbook_url: Optional[str] = Field(
        default=None,
        description="URL to troubleshooting guide or runbook. Shown as 'Troubleshooting guide →' link on failures.",
    )
    enabled: bool = Field(default=True, description="If False, node is skipped during execution")
    tags: List[str] = Field(
        default_factory=list,
        description="Operational tags for selective execution (e.g., 'daily', 'critical'). Use with `odibi run --tag`.",
    )
    depends_on: List[str] = Field(
        default_factory=list,
        description="List of parent nodes that must complete before this node runs. The output of these nodes is available for reading.",
    )

    columns: Dict[str, ColumnMetadata] = Field(
        default_factory=dict,
        description="Data Dictionary defining the output schema. Used for documentation, PII tagging, and validation.",
    )

    # Operations (at least one required)
    read: Optional[ReadConfig] = Field(
        default=None,
        description="Input operation (Load). If missing, data is taken from the first dependency.",
    )
    inputs: Optional[Dict[str, Union[str, Dict[str, Any]]]] = Field(
        default=None,
        description=(
            "Multi-input support for cross-pipeline dependencies. "
            "Map input names to either: "
            "(a) $pipeline.node reference (e.g., '$read_bronze.shift_events') "
            "(b) Explicit read config dict. "
            "Cannot be used with 'read'. "
            "Example: inputs: {events: '$read_bronze.events', calendar: {connection: 'goat', path: 'cal'}}"
        ),
    )
    transform: Optional[TransformConfig] = Field(
        default=None,
        description="Chain of fine-grained transformation steps (SQL, functions). Runs after 'transformer' if both are present.",
    )
    write: Optional[WriteConfig] = Field(
        default=None, description="Output operation (Save to file/table)."
    )
    streaming: bool = Field(
        default=False, description="Enable streaming execution for this node (Spark only)"
    )
    transformer: Optional[str] = Field(
        default=None,
        description="Name of the 'App' logic to run (e.g., 'deduplicate', 'scd2'). See Transformer Catalog for options.",
    )
    params: Dict[str, Any] = Field(default_factory=dict, description="Parameters for transformer")

    # Optional features
    pre_sql: List[str] = Field(
        default_factory=list,
        description=(
            "List of SQL statements to execute before node runs. "
            "Use for setup: temp tables, variable initialization, grants. "
            "Example: ['SET spark.sql.shuffle.partitions=200', "
            "'CREATE TEMP VIEW src AS SELECT * FROM raw']"
        ),
    )
    post_sql: List[str] = Field(
        default_factory=list,
        description=(
            "List of SQL statements to execute after node completes. "
            "Use for cleanup, optimization, or audit logging. "
            "Example: ['OPTIMIZE gold.fact_sales', 'VACUUM gold.fact_sales RETAIN 168 HOURS']"
        ),
    )
    materialized: Optional[Literal["table", "view", "incremental"]] = Field(
        default=None,
        description=(
            "Materialization strategy. Options: "
            "'table' (default physical write), "
            "'view' (creates SQL view instead of table), "
            "'incremental' (uses append mode for Delta tables). "
            "Views are useful for Gold layer logical models."
        ),
    )

    cache: bool = Field(default=False, description="Cache result for reuse")
    log_level: Optional[LogLevel] = Field(
        default=None, description="Override log level for this node"
    )
    on_error: ErrorStrategy = Field(
        default=ErrorStrategy.FAIL_LATER, description="Failure handling strategy"
    )
    validation: Optional[ValidationConfig] = None
    contracts: List[TestConfig] = Field(
        default_factory=list,
        description="Pre-condition contracts (Circuit Breakers). Runs on input data before transformation.",
    )
    schema_policy: Optional[SchemaPolicyConfig] = Field(
        default=None, description="Schema drift handling policy"
    )
    privacy: Optional[PrivacyConfig] = Field(
        default=None, description="Privacy Suite: PII anonymization settings"
    )
    sensitive: Union[bool, List[str]] = Field(
        default=False, description="If true or list of columns, masks sample data in stories"
    )

    # Internal: tracks which YAML file this node was defined in (for sql_file resolution)
    source_yaml: Optional[str] = Field(
        default=None,
        alias="_source_yaml",
        description="Internal: source YAML file path for sql_file resolution",
    )

    model_config = {"populate_by_name": True}

    @model_validator(mode="before")
    @classmethod
    def check_hallucinated_fields(cls, data):
        """Detect commonly hallucinated field names and suggest correct ones."""
        if not isinstance(data, dict):
            return data

        _HALLUCINATED_FIELDS = {
            "source": "read",
            "sink": "write",
            "target": "write",
            "outputs": "write",
            "sql": "query (inside read:)",
        }

        found = []
        for wrong, correct in _HALLUCINATED_FIELDS.items():
            if wrong in data:
                found.append(f"'{wrong}:' is not a valid field — use '{correct}:' instead")

        if found:
            node_name = data.get("name", "<unnamed>")
            raise ValueError(
                f"Node '{node_name}' contains hallucinated field name(s):\n"
                + "\n".join(f"  - {f}" for f in found)
                + "\nSee docs/skills/05_pipeline_yaml_authoring.md for valid fields."
            )
        return data

    @field_validator("name")
    @classmethod
    def validate_node_name_format(cls, v):
        """Ensure node names are valid SQL identifiers (alphanumeric + underscore)."""
        if not _VALID_NAME_RE.match(v):
            sanitized = re.sub(r"[^a-zA-Z0-9_]", "_", v).strip("_")
            raise ValueError(
                f"Node name '{v}' contains invalid characters. "
                f"Names must match {_VALID_NAME_PATTERN} (alphanumeric + underscore, no leading digits). "
                f"Suggested fix: '{sanitized}'"
            )
        return v

    @model_validator(mode="after")
    def check_at_least_one_operation(self):
        """Ensure at least one operation is defined."""
        if not any([self.read, self.inputs, self.transform, self.write, self.transformer]):
            raise ValueError(
                f"Node '{self.name}' must have at least one of: read, inputs, transform, write, transformer"
            )
        return self

    @model_validator(mode="after")
    def check_download_node(self):
        if self.write and self.write.download is not None:
            if self.schema_policy or self.materialized or (self.read and self.read.incremental):
                raise ValueError(
                    "write.download does not support schema_policy, materialized or incremental nodes"
                )
            if self.streaming or (self.read and self.read.streaming):
                raise ValueError("write.download supports batch reads only")
        return self

    @model_validator(mode="after")
    def check_read_inputs_exclusive(self):
        """Ensure read and inputs are mutually exclusive."""
        if self.read and self.inputs:
            raise ValueError(
                f"Node '{self.name}': Cannot have both 'read' and 'inputs'. "
                "Use 'read' for single-source nodes or 'inputs' for multi-source cross-pipeline dependencies."
            )
        return self

    @model_validator(mode="after")
    def check_transformer_params(self):
        if self.transformer and not self.params:
            raise ValueError(
                f"Node '{self.name}': 'transformer' is set but 'params' is empty. "
                "Either remove transformer or provide matching params."
            )
        return self

    @model_validator(mode="after")
    def check_pattern_required_params(self):
        """Validate that required pattern params are present when a known pattern is used."""
        if not self.transformer or not self.params:
            return self
        # Lazy import to avoid circular dependency (patterns import config)
        from odibi.patterns import _PATTERNS

        pattern_cls = _PATTERNS.get(self.transformer)
        if pattern_cls is None:
            return self
        aliases = getattr(pattern_cls, "param_aliases", {})
        missing = []
        for p in pattern_cls.required_params:
            if self.params.get(p):
                continue
            alt_names = aliases.get(p, [])
            if not any(self.params.get(a) for a in alt_names):
                missing.append(p)
        if missing:
            raise ValueError(
                f"Node '{self.name}': Pattern '{self.transformer}' requires params {missing}. "
                f"Provided: {list(self.params.keys())}. "
                f"Optional params: {pattern_cls.optional_params}."
            )
        # NOTE: we intentionally do NOT reject "unknown" pattern params here. The
        # patterns' optional_params lists are not an authoritative whitelist — some
        # consumed params (e.g. scd2's track_cols) aren't declared — so a strict
        # check would false-positive on legitimate params. Required-param checking
        # above is the safe guard.
        return self

    @model_validator(mode="after")
    def check_explanation_exclusivity(self):
        """Ensure explanation and explanation_file are mutually exclusive."""
        if self.explanation and self.explanation_file:
            raise ValueError(
                f"Node '{self.name}': Cannot have both 'explanation' and 'explanation_file'. "
                "Use 'explanation' for inline Markdown or 'explanation_file' for external files."
            )
        return self


# ============================================
# Pipeline Configuration
# ============================================


class PipelineConfig(StrictModel):
    """
    Configuration for a pipeline.

    Example:
    ```yaml
    pipelines:
      - pipeline: "user_onboarding"
        description: "Ingest and process new users"
        layer: "silver"
        owner: "data-team@example.com"
        freshness_sla: "6h"
        nodes:
          - name: "node1"
            ...
    ```
    """

    pipeline: str = Field(description="Pipeline name")
    description: Optional[str] = Field(default=None, description="Pipeline description")
    layer: Optional[str] = Field(default=None, description="Logical layer (bronze/silver/gold)")
    owner: Optional[str] = Field(
        default=None,
        description="Pipeline owner (email or name)",
    )
    freshness_sla: Optional[str] = Field(
        default=None,
        description=(
            "Expected data freshness SLA. "
            "Format: number followed by unit — s (seconds), m (minutes), h (hours), or d (days). "
            "Examples: '6h', '1d', '30m'."
        ),
    )
    freshness_anchor: Literal["run_completion", "table_max_timestamp", "watermark_state"] = Field(
        default="run_completion",
        description="What defines freshness. Only 'run_completion' implemented initially.",
    )
    nodes: List[NodeConfig] = Field(description="List of nodes in this pipeline")
    tags: List[str] = Field(
        default_factory=list,
        description="Free-form labels for the pipeline (documentation/grouping).",
    )
    auto_cache_threshold: Optional[int] = Field(
        default=3,
        ge=2,
        description=(
            "Auto-cache nodes with N or more downstream dependencies. "
            "Prevents redundant ADLS re-reads when a node is used by multiple downstream nodes. "
            "Default: 3. Set to null to disable auto-caching. "
            "Individual nodes can override with explicit cache: true/false."
        ),
    )

    @field_validator("pipeline")
    @classmethod
    def validate_pipeline_name_format(cls, v):
        """Ensure pipeline names are valid identifiers (alphanumeric + underscore)."""
        if not _VALID_NAME_RE.match(v):
            sanitized = re.sub(r"[^a-zA-Z0-9_]", "_", v).strip("_")
            raise ValueError(
                f"Pipeline name '{v}' contains invalid characters. "
                f"Names must match {_VALID_NAME_PATTERN} (alphanumeric + underscore, no leading digits). "
                f"Suggested fix: '{sanitized}'"
            )
        return v

    @field_validator("nodes")
    @classmethod
    def check_unique_node_names(cls, nodes: List[NodeConfig]) -> List[NodeConfig]:
        """Ensure all node names are unique within the pipeline."""
        names = [node.name for node in nodes]
        if len(names) != len(set(names)):
            duplicates = [name for name in names if names.count(name) > 1]
            raise ValueError(f"Duplicate node names found: {set(duplicates)}")
        return nodes

    @model_validator(mode="after")
    def auto_populate_depends_on_from_inputs(self):
        """
        Auto-populate depends_on for same-pipeline references in inputs.

        If a node has inputs like $silver.other_node and this is the silver pipeline,
        automatically add 'other_node' to depends_on for correct execution order.
        """
        node_names = {node.name for node in self.nodes}

        for node in self.nodes:
            if not node.inputs:
                continue

            for input_name, ref in node.inputs.items():
                if not isinstance(ref, str) or not ref.startswith("$"):
                    continue

                # Parse $pipeline.node reference
                parts = ref[1:].split(".", 1)
                if len(parts) != 2:
                    continue

                ref_pipeline, ref_node = parts

                # Check if reference is to same pipeline
                if ref_pipeline == self.pipeline and ref_node in node_names:
                    # Add to depends_on if not already there
                    if ref_node not in node.depends_on:
                        node.depends_on.append(ref_node)

        return self


# ============================================
# Project Configuration
# ============================================


class BackoffStrategy(str, Enum):
    EXPONENTIAL = "exponential"
    LINEAR = "linear"
    CONSTANT = "constant"


class RetryConfig(BaseModel):
    """
    Retry configuration for transient failures.

    Automatically retries failed operations (database timeouts, network issues, rate limits)
    with configurable backoff strategy.

    Example:
    ```yaml
    retry:
      enabled: true
      max_attempts: 3
      backoff: "exponential"
    ```
    """

    enabled: bool = Field(
        default=True,
        description="Enable automatic retry on transient failures (timeouts, connection errors)",
    )
    max_attempts: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Maximum number of retry attempts before failing. Total attempts = 1 + max_attempts.",
    )
    backoff: BackoffStrategy = Field(
        default=BackoffStrategy.EXPONENTIAL,
        description=(
            "Wait strategy between retries. 'exponential' (2^n seconds, recommended), "
            "'linear' (n seconds), or 'constant' (fixed 1 second)."
        ),
    )


class LoggingConfig(BaseModel):
    """
    Logging configuration.

    Example:
    ```yaml
    logging:
      level: "INFO"
      structured: true
    ```
    """

    level: LogLevel = LogLevel.INFO
    structured: bool = Field(default=False, description="Output JSON logs")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Extra metadata in logs")


class PerformanceConfig(BaseModel):
    """
    Performance tuning configuration.

    Example:
    ```yaml
    performance:
      use_arrow: true
      spark_config:
        "spark.sql.shuffle.partitions": "200"
        "spark.sql.adaptive.enabled": "true"
        "spark.databricks.delta.optimizeWrite.enabled": "true"
      delta_table_properties:
        "delta.columnMapping.mode": "name"
    ```

    **Spark Config Notes:**
    - Configs are applied via `spark.conf.set()` at runtime
    - For existing sessions (e.g., Databricks), only runtime-settable configs will take effect
    - Session-level configs (e.g., `spark.executor.memory`) require session restart
    - Common runtime-safe configs: shuffle partitions, adaptive query execution, Delta optimizations
    """

    use_arrow: bool = Field(
        default=True,
        description="Use Apache Arrow-backed DataFrames (Pandas only). Reduces memory and speeds up I/O.",
    )
    spark_config: Dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Spark configuration settings applied at runtime via spark.conf.set(). "
            "Example: {'spark.sql.shuffle.partitions': '200', 'spark.sql.adaptive.enabled': 'true'}. "
            "Note: Some configs require session restart and cannot be set at runtime."
        ),
    )
    delta_table_properties: Dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Default table properties applied to all Delta writes. "
            "Example: {'delta.columnMapping.mode': 'name'} to allow special characters in column names."
        ),
    )
    skip_null_profiling: bool = Field(
        default=False,
        description=(
            "Skip null profiling in metadata collection phase. "
            "Reduces execution time for large DataFrames by avoiding an additional Spark job."
        ),
    )
    skip_catalog_writes: bool = Field(
        default=False,
        description=(
            "Skip catalog metadata writes (register_asset, track_schema, log_pattern, record_lineage) "
            "after each node write. Significantly improves performance for high-throughput pipelines "
            "like Bronze layer ingestion. Set to true when catalog tracking is not needed."
        ),
    )
    skip_run_logging: bool = Field(
        default=False,
        description=(
            "Skip batch catalog writes at pipeline end (log_runs_batch, register_outputs_batch). "
            "Saves 10-20s per pipeline run. Enable when you don't need run history in the catalog. "
            "Stories are still generated and contain full execution details."
        ),
    )


class StoryConfig(StrictModel):
    """
    Story generation configuration.

    Stories are ODIBI's core value - execution reports with lineage.
    They must use a connection for consistent, traceable output.

    Example:
    ```yaml
    story:
      connection: "local_data"
      path: "stories/"
      retention_days: 30
      failure_sample_size: 100
      max_failure_samples: 500
      max_sampled_validations: 5
    ```

    **Failure Sample Settings:**
    - `failure_sample_size`: Number of failed rows to capture per validation (default: 100)
    - `max_failure_samples`: Total failed rows across all validations (default: 500)
    - `max_sampled_validations`: After this many validations, show only counts (default: 5)
    """

    connection: str = Field(
        description="Connection name for story output (uses connection's path resolution)"
    )
    path: str = Field(description="Path for stories (relative to connection base_path)")
    max_sample_rows: int = Field(
        default=10,
        ge=0,
        le=100,
        description=(
            "Maximum rows to include in data samples within story reports. "
            "Higher values give more debugging context but increase file size. "
            "Set to 0 to disable data sampling."
        ),
    )
    auto_generate: bool = True
    retention_days: Optional[int] = Field(default=30, ge=1, description="Days to keep stories")
    retention_count: Optional[int] = Field(
        default=100, ge=1, description="Max number of stories to keep"
    )

    # Failure sample settings (troubleshooting)
    failure_sample_size: int = Field(
        default=100,
        ge=0,
        le=1000,
        description="Number of failed rows to capture per validation rule",
    )
    max_failure_samples: int = Field(
        default=500,
        ge=0,
        le=5000,
        description="Maximum total failed rows across all validations",
    )
    max_sampled_validations: int = Field(
        default=5,
        ge=1,
        le=20,
        description="After this many validations, show only counts (no samples)",
    )

    # Performance settings
    async_generation: bool = Field(
        default=False,
        description=(
            "Generate stories asynchronously (fire-and-forget). "
            "Pipeline returns immediately while story writes in background. "
            "Improves multi-pipeline performance by ~5-10s per pipeline."
        ),
    )

    # Lineage settings
    generate_lineage: bool = Field(
        default=True,
        description=(
            "Generate combined lineage graph from all stories. "
            "Creates a unified view of data flow across pipelines."
        ),
    )

    # Documentation generation
    docs: Optional["DocsConfig"] = Field(
        default=None,
        description=(
            "Documentation generation settings. "
            "Generates README.md, TECHNICAL_DETAILS.md, NODE_CARDS/*.md from Story data."
        ),
    )

    @model_validator(mode="after")
    def check_retention_policy(self):
        if self.retention_days is None and self.retention_count is None:
            raise ValueError(
                "StoryConfig validation failed: No retention policy specified. "
                "Provide at least one of: 'retention_days' (e.g., 30) or 'retention_count' (e.g., 100). "
                "This controls how long/many story files are kept before cleanup."
            )
        return self


class DocsOutputConfig(BaseModel):
    """Configuration for which documentation artifacts to generate."""

    readme: bool = Field(default=True, description="Generate README.md")
    technical_details: bool = Field(default=True, description="Generate TECHNICAL_DETAILS.md")
    node_cards: bool = Field(default=True, description="Generate NODE_CARDS/*.md")
    run_memo: bool = Field(default=True, description="Generate per-run RUN_MEMO.md")


class DocsIncludeConfig(BaseModel):
    """Configuration for what content to include in documentation."""

    sql: bool = Field(default=True, description="Include executed SQL in node cards")
    config_snapshot: bool = Field(default=True, description="Include YAML config snapshots")
    schema_tables: bool = Field(default=True, description="Include schema tables", alias="schema")

    model_config = {"populate_by_name": True}


class DocsConfig(BaseModel):
    """
    Documentation generation configuration.

    Generates structured markdown documentation from Story artifacts.
    Project-level docs (README, TECHNICAL_DETAILS, NODE_CARDS) update on successful runs.
    Per-run docs (RUN_MEMO) generate for every run.

    Example:
    ```yaml
    story:
      connection: local_data
      path: stories/
      docs:
        enabled: true
        output_path: docs/generated/
        outputs:
          readme: true
          technical_details: true
          node_cards: true
          run_memo: true
        include:
          sql: true
          config_snapshot: true
          schema: true
          samples: false
    ```
    """

    enabled: bool = Field(default=False, description="Enable documentation generation")
    output_path: str = Field(
        default="docs/generated/",
        description="Output directory for project-level docs (relative to workspace)",
    )
    outputs: DocsOutputConfig = Field(
        default_factory=DocsOutputConfig,
        description="Which artifacts to generate",
    )
    include: DocsIncludeConfig = Field(
        default_factory=DocsIncludeConfig,
        description="What content to include",
    )


class SyncFromConfig(BaseModel):
    """
    Configuration for syncing system data from a source location.

    Used to pull system data (runs, state) from another backend into the target.

    Example:
    ```yaml
    sync_from:
      connection: local_parquet
      path: .odibi/system/
    ```
    """

    connection: str = Field(description="Connection name for the source system data")
    path: Optional[str] = Field(
        default=None,
        description="Path to source system data (for file-based sources)",
    )
    schema_name: Optional[str] = Field(
        default=None,
        description="Schema name for SQL Server source (if applicable)",
    )


class RetentionConfig(BaseModel):
    """
    Retention configuration for system tables.

    Controls how long observability data is retained before cleanup.

    Example:
    ```yaml
    retention_days:
      daily_stats: 365
      failures: 90
      observability_errors: 90
    ```
    """

    daily_stats: int = Field(default=365, description="Days to retain daily stats")
    failures: int = Field(default=90, description="Days to retain failure records")
    observability_errors: int = Field(default=90, description="Days to retain observability errors")


class SyncToConfig(BaseModel):
    """
    Configuration for syncing system catalog to a secondary destination.

    Enables automatic replication of Delta-based system tables to SQL Server
    (for dashboards/queries) or another blob storage (for cross-region backup).

    The primary system catalog remains the source of truth with full Delta
    capabilities (ACID, time travel, schema evolution). The sync target
    receives copies for visibility and querying.

    Example with SQL Server:
    ```yaml
    system:
      connection: adls_prod          # Primary - Delta tables
      path: _odibi_system
      environment: prod
      sync_to:
        connection: sql_server_prod  # Secondary - SQL tables
        schema_name: odibi_system
        mode: incremental
        on: after_run
    ```

    Example with another blob (cross-region):
    ```yaml
    system:
      connection: adls_us_east
      sync_to:
        connection: adls_us_west     # Replicate Delta tables
        path: _odibi_system_replica
        mode: incremental
    ```
    """

    connection: str = Field(description="Target connection name (SQL Server or blob storage)")
    schema_name: Optional[str] = Field(
        default="odibi_system",
        description="Schema name for SQL Server targets. Ignored for blob targets.",
    )
    path: Optional[str] = Field(
        default="_odibi_system",
        description="Path for blob storage targets. Ignored for SQL Server targets.",
    )
    mode: Literal["full", "incremental"] = Field(
        default="incremental",
        description=(
            "Sync mode: 'incremental' syncs only new/changed records since last sync. "
            "'full' replaces all data in target (slower but ensures consistency)."
        ),
    )
    on: Literal["after_run", "manual"] = Field(
        default="after_run",
        description=(
            "When to trigger sync: 'after_run' syncs automatically after each pipeline run. "
            "'manual' requires explicit 'odibi catalog sync' command."
        ),
    )
    tables: Optional[List[str]] = Field(
        default=None,
        description=(
            "Subset of tables to sync. If not specified, syncs high-priority tables: "
            "meta_runs, meta_pipeline_runs, meta_node_runs, meta_tables, meta_failures."
        ),
    )
    async_sync: bool = Field(
        default=True,
        description="Run sync asynchronously (don't block pipeline completion)",
    )
    sync_last_days: Optional[int] = Field(
        default=None,
        description=(
            "For incremental mode, only sync records from the last N days. "
            "Useful for large tables. If not set, syncs all new records."
        ),
    )


class SystemConfig(StrictModel):
    """
    Configuration for the Odibi System Catalog (The Brain).

    Stores metadata, state, and pattern configurations. The primary connection
    must be a storage connection (blob/local/unity_catalog) that supports Delta tables.

    Example:
    ```yaml
    system:
      connection: adls_bronze        # Primary - must be blob/local storage
      path: _odibi_system
      environment: dev
    ```

    With Unity Catalog (Databricks Serverless / Free Edition):
    ```yaml
    system:
      connection: uc_metadata        # unity_catalog connection type
      path: meta_                    # Used as table name prefix
      environment: dev
    ```

    With sync to SQL Server (for dashboards/queries):
    ```yaml
    system:
      connection: adls_prod          # Primary - Delta tables
      environment: prod
      sync_to:
        connection: sql_server_prod  # Secondary - SQL for visibility
        schema_name: odibi_system
    ```

    With sync to another blob (cross-region backup):
    ```yaml
    system:
      connection: adls_us_east
      sync_to:
        connection: adls_us_west
        path: _odibi_system_replica
    ```
    """

    connection: str = Field(
        description=(
            "Connection for primary system tables. Must be blob storage (azure_blob), "
            "local filesystem, or unity_catalog - NOT SQL Server. "
            "Delta tables require storage or UC backends."
        )
    )
    path: str = Field(default="_odibi_system", description="Path relative to connection root")
    environment: Optional[str] = Field(
        default=None,
        description=(
            "Environment tag (e.g., 'dev', 'qat', 'prod'). "
            "Written to all system table records for cross-environment querying."
        ),
    )
    schema_name: Optional[str] = Field(
        default=None,
        description="Deprecated. Use sync_to.schema_name for SQL Server targets.",
    )
    sync_to: Optional[SyncToConfig] = Field(
        default=None,
        description=(
            "Secondary destination to sync system catalog data to. "
            "Use for SQL Server dashboards or cross-region Delta replication."
        ),
    )
    sync_from: Optional[SyncFromConfig] = Field(
        default=None,
        description=(
            "Source to sync system data from. Enables pushing local development "
            "data to centralized system tables."
        ),
    )
    cost_per_compute_hour: Optional[float] = Field(
        default=None,
        description="Estimated cost per compute hour (USD) for cost tracking",
    )
    databricks_billing_enabled: bool = Field(
        default=False,
        description="Attempt to query Databricks billing tables for actual costs",
    )
    retention_days: Optional[RetentionConfig] = Field(
        default=None,
        description="Retention periods for system tables",
    )
    optimize_catalog: bool = Field(
        default=False,
        description=(
            "Run OPTIMIZE + VACUUM on all system catalog Delta tables after each pipeline run. "
            "Compacts small files created by frequent MERGE operations. "
            "Adds ~15-20s but prevents accumulation of small files "
            "that degrade read performance over time. Set to false to skip."
        ),
    )
    sync_timeout_seconds: float = Field(
        default=30.0,
        description=(
            "Maximum time (seconds) to wait for async catalog sync to complete. "
            "Reduced from 300s default to 30s for better performance. "
            "Sync is incremental, so incomplete syncs will catch up on next run."
        ),
    )
    async_derived_updates: bool = Field(
        default=True,
        description=(
            "Run derived table updates (meta_daily_stats, meta_pipeline_health, etc.) "
            "asynchronously in background thread. Saves ~20-30s per pipeline. "
            "Updates complete eventually - safe for reporting tables."
        ),
    )
    async_lineage: bool = Field(
        default=True,
        description=(
            "Build lineage incrementally as each pipeline completes, then merge at end. "
            "Saves ~40s by parallelizing lineage construction with pipeline execution. "
            "Lineage still generated, just built in background."
        ),
    )
    skip_sync_wait_in_databricks: bool = Field(
        default=True,
        description=(
            "Skip waiting for catalog sync to complete when running in Databricks. "
            "Databricks clusters stay alive, so background sync threads complete safely. "
            "Saves ~90s overhead. Set to false to always wait for sync completion."
        ),
    )


class LineageConfig(BaseModel):
    """
    Configuration for OpenLineage integration.

    Example:
    ```yaml
    lineage:
      url: "http://localhost:5000"
      namespace: "my_project"
    ```
    """

    url: Optional[str] = Field(default=None, description="OpenLineage API URL")
    namespace: str = Field(default="odibi", description="Namespace for jobs")
    api_key: Optional[str] = Field(default=None, description="API Key")


class ProjectConfig(StrictModel):
    """
    Complete project configuration from YAML.

    ### 🏢 "Enterprise Setup" Guide

    **Business Problem:**
    "We need a robust production environment with alerts, retries, and proper logging."

    **Recipe: Production Ready**
    ```yaml
    project: "Customer360"
    engine: "spark"

    # 1. Resilience
    retry:
        enabled: true
        max_attempts: 3
        backoff: "exponential"

    # 2. Observability
    logging:
        level: "INFO"
        structured: true  # JSON logs for Splunk/Datadog

    # 3. Alerting
    alerts:
        - type: "slack"
        url: "${SLACK_WEBHOOK_URL}"
        on_events: ["on_failure"]

    # ... connections and pipelines ...
    ```
    """

    # === MANDATORY ===
    project: str = Field(description="Project name")
    engine: EngineType = Field(default=EngineType.PANDAS, description="Execution engine")
    connections: Dict[str, ConnectionConfig] = Field(
        description="Named connections (at least one required)"
    )
    pipelines: List[PipelineConfig] = Field(
        description="Pipeline definitions (at least one required)"
    )
    story: StoryConfig = Field(description="Story generation configuration (mandatory)")
    system: SystemConfig = Field(description="System Catalog configuration (mandatory)")

    # === OPTIONAL (with sensible defaults) ===
    lineage: Optional["LineageConfig"] = Field(
        default=None, description="OpenLineage configuration"
    )
    description: Optional[str] = Field(default=None, description="Project description")
    version: str = Field(default="1.0.0", description="Project version")
    owner: Optional[str] = Field(default=None, description="Project owner/contact")
    vars: Dict[str, Any] = Field(
        default_factory=dict, description="Global variables for substitution (e.g. ${vars.env})"
    )

    # Global settings (optional with defaults in Pydantic)
    retry: RetryConfig = Field(
        default_factory=RetryConfig,
        description=(
            "Retry configuration for transient failures. "
            "Applies to all nodes unless overridden. Default: enabled with 3 attempts, exponential backoff."
        ),
    )
    logging: LoggingConfig = Field(
        default_factory=LoggingConfig,
        description=(
            "Logging configuration for pipeline execution. "
            "Set level (DEBUG/INFO/WARNING/ERROR), enable structured JSON logs, add metadata."
        ),
    )
    alerts: List[AlertConfig] = Field(default_factory=list, description="Alert configurations")
    performance: PerformanceConfig = Field(
        default_factory=PerformanceConfig, description="Performance tuning"
    )

    # === PHASE 3 ===
    environments: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Structure: same as ProjectConfig but with only overridden fields. Not yet validated strictly.",
    )

    # === SEMANTIC LAYER ===
    semantic: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Semantic layer configuration. Can be inline or reference external file. "
            "Contains metrics, dimensions, and materializations for self-service analytics. "
            "Example: semantic: { config: 'semantic_config.yaml' } or inline definitions."
        ),
    )

    @model_validator(mode="after")
    def validate_story_connection_exists(self):
        """Ensure story.connection is defined in connections."""
        if self.story.connection not in self.connections:
            available = ", ".join(sorted(self.connections.keys())) or "(none defined)"
            raise ValueError(
                f"ProjectConfig validation failed: Story connection '{self.story.connection}' not found in connections. "
                f"Available connections: [{available}]. "
                f"Add '{self.story.connection}' to your connections section or update story.connection to use an existing one."
            )
        return self

    @model_validator(mode="after")
    def ensure_system_config(self):
        """
        Validate system config connection exists and is a valid type.
        """
        if self.system is None:
            raise ValueError(
                "ProjectConfig validation failed: 'system' configuration is mandatory. "
                "Add a system section with connection and path for the Odibi System Catalog. "
                "Example: system: { connection: 'adls_bronze', path: '_odibi_system' }"
            )

        # Ensure the system connection exists
        if self.system.connection not in self.connections:
            available = ", ".join(sorted(self.connections.keys())) or "(none defined)"
            raise ValueError(
                f"ProjectConfig validation failed: System connection '{self.system.connection}' not found in connections. "
                f"Available connections: [{available}]. "
                f"Add '{self.system.connection}' to your connections section or update system.connection to use an existing one."
            )

        # Validate primary connection is NOT SQL Server (Delta tables require storage)
        primary_conn = self.connections.get(self.system.connection)
        if primary_conn:
            conn_type = (
                primary_conn.get("type")
                if isinstance(primary_conn, dict)
                else getattr(primary_conn, "type", None)
            )
            if conn_type in ("sql_server", "azure_sql"):
                raise ValueError(
                    f"ProjectConfig validation failed: System connection '{self.system.connection}' "
                    f"is type '{conn_type}', but the primary system catalog requires storage "
                    "(blob/local) for Delta tables. SQL Server cannot store Delta tables directly.\n\n"
                    "Solution: Use a storage connection for system.connection, and add sync_to "
                    "to replicate data to SQL Server for dashboards/queries:\n\n"
                    "system:\n"
                    "  connection: your_blob_connection  # Primary - Delta tables\n"
                    "  environment: prod\n"
                    "  sync_to:\n"
                    f"    connection: {self.system.connection}  # Secondary - SQL for visibility\n"
                    "    schema_name: odibi_system\n"
                )

        # Validate sync_to connection exists if configured
        if self.system.sync_to:
            if self.system.sync_to.connection not in self.connections:
                available = ", ".join(sorted(self.connections.keys())) or "(none defined)"
                raise ValueError(
                    f"ProjectConfig validation failed: sync_to connection '{self.system.sync_to.connection}' "
                    f"not found in connections. Available connections: [{available}]."
                )

        return self

    @model_validator(mode="after")
    def validate_environments_structure(self):
        """Validate environments block contains only overrideable fields."""
        if not self.environments:
            return self

        # Fields that can be overridden per environment
        overrideable_fields = {
            "engine",
            "connections",
            "system",
            "performance",
            "logging",
            "retry",
            "alerts",
            "story",
            "lineage",
            "vars",
            "pipelines",
        }

        for env_name, env_overrides in self.environments.items():
            if not isinstance(env_overrides, dict):
                raise ValueError(
                    f"Environment '{env_name}' must be a dictionary of overrides, "
                    f"got {type(env_overrides).__name__}"
                )
            invalid_keys = set(env_overrides.keys()) - overrideable_fields
            if invalid_keys:
                raise ValueError(
                    f"Environment '{env_name}' contains non-overrideable fields: "
                    f"{sorted(invalid_keys)}. "
                    f"Only these fields can be overridden: {sorted(overrideable_fields)}"
                )

        return self

    @model_validator(mode="after")
    def validate_node_connection_references(self):
        """Ensure all node read/write connections reference defined connections."""
        available = set(self.connections.keys())
        errors = []

        for pipeline in self.pipelines:
            for node in pipeline.nodes:
                if node.read and node.read.connection:
                    if node.read.connection not in available:
                        errors.append(
                            f"Node '{node.name}' (pipeline '{pipeline.pipeline}'): "
                            f"read.connection '{node.read.connection}' not found"
                        )
                if node.write and node.write.connection not in available:
                    errors.append(
                        f"Node '{node.name}' (pipeline '{pipeline.pipeline}'): "
                        f"write.connection '{node.write.connection}' not found"
                    )

        if errors:
            available_str = ", ".join(sorted(available)) or "(none defined)"
            raise ValueError(
                "Connection reference error(s):\n"
                + "\n".join(f"  - {e}" for e in errors)
                + f"\nAvailable connections: [{available_str}]. "
                + "Add the missing connection(s) to the 'connections:' section or fix the typo."
            )
        return self


def load_config_from_file(
    path: str,
    env: str = None,
    environment: Optional[Mapping[str, str]] = None,
) -> ProjectConfig:
    """
    Load and validate configuration from file.

    Handles the full loading pipeline:
    1. YAML parsing with env var substitution and imports
    2. Recipe resolution (expand recipe references in nodes)
    3. Pydantic validation

    On validation failure, error messages are augmented with line/column
    positions from the source YAML file when the failing path can be located
    in the original (pre-recipe-resolution, pre-import-merge) tree. Paths that
    came from imported files or resolved recipes are reported without line
    info.

    Args:
        path: Path to YAML file

    Returns:
        ProjectConfig

    Raises:
        ValueError: When Pydantic validation fails. The message is augmented
            with file path and line/column positions where available.
    """
    from pydantic import ValidationError as _PydanticValidationError

    from odibi.recipes import resolve_recipes
    from odibi.utils import load_yaml_with_env
    from odibi.utils.config_loader import build_yaml_line_map

    config_dict = load_yaml_with_env(path, env=env, environment=environment)
    config_dict = resolve_recipes(config_dict)
    try:
        return ProjectConfig(**config_dict)
    except _PydanticValidationError as e:
        line_map: Dict[Tuple[Any, ...], Tuple[int, int]] = {}
        try:
            with open(path, "r", encoding="utf-8") as f:
                line_map = build_yaml_line_map(f.read())
        except Exception:
            line_map = {}

        lines = []
        for err in e.errors():
            loc = tuple(err.get("loc", ()))
            loc_str = ".".join(str(x) for x in loc) if loc else "<root>"
            line_info = line_map.get(loc)
            # Walk up the path until we find a known position (handles errors
            # on fields that exist via recipe-resolved or imported nodes).
            ancestor: Optional[Tuple[Any, ...]] = None
            if line_info is None:
                for i in range(len(loc) - 1, -1, -1):
                    candidate = loc[:i]
                    if candidate in line_map:
                        ancestor = candidate
                        line_info = line_map[candidate]
                        break
            msg = err.get("msg", "")
            if line_info is not None:
                if ancestor is not None and ancestor != loc:
                    anc_str = ".".join(str(x) for x in ancestor) if ancestor else "<root>"
                    lines.append(
                        f"  {path}:{line_info[0]}:{line_info[1]} - "
                        f"{loc_str}: {msg} (nearest located ancestor: {anc_str})"
                    )
                else:
                    lines.append(f"  {path}:{line_info[0]}:{line_info[1]} - {loc_str}: {msg}")
            else:
                lines.append(
                    f"  {path} - {loc_str}: {msg} "
                    f"(line not available — likely from imported file or resolved recipe)"
                )

        raise ValueError(f"Configuration validation failed for {path}:\n" + "\n".join(lines)) from e
