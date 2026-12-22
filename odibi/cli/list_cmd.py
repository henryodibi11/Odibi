"""CLI commands for listing available transformers, patterns, and connections."""

from __future__ import annotations

import inspect
import json
import sys
from typing import Any, Dict, List, Optional

from pydantic import BaseModel

from odibi.connections.factory import register_builtins
from odibi.patterns import _PATTERNS
from odibi.plugins import _CONNECTION_FACTORIES
from odibi.registry import FunctionRegistry
from odibi.transformers import register_standard_library


def _connection_config_class(type_name: str) -> type | None:
    """Return the Pydantic config class for a connection type name."""
    from odibi import config as cfg

    _map: dict[str, type] = {
        "local": cfg.LocalConnectionConfig,
        "azure_blob": cfg.AzureBlobConnectionConfig,
        "azure_adls": cfg.AzureBlobConnectionConfig,
        "delta": cfg.DeltaConnectionConfig,
        "unity_catalog": cfg.UnityCatalogConnectionConfig,
        "sql_server": cfg.SQLServerConnectionConfig,
        "azure_sql": cfg.SQLServerConnectionConfig,
        "http": cfg.HttpConnectionConfig,
        "custom": cfg.CustomConnectionConfig,
    }
    return _map.get(type_name)


def _ensure_initialized():
    """Ensure transformers and connections are registered."""
    if not FunctionRegistry.list_functions():
        register_standard_library()
    if not _CONNECTION_FACTORIES:
        register_builtins()


def list_transformers_command(args) -> int:
    """List all registered transformers."""
    _ensure_initialized()

    transformers = FunctionRegistry.list_functions()
    transformers.sort()

    if args.format == "json":
        result = []
        for name in transformers:
            info = FunctionRegistry.get_function_info(name)
            params = []
            for pname, pinfo in info.get("parameters", {}).items():
                if pname == "current":
                    continue
                params.append(
                    {
                        "name": pname,
                        "required": pinfo.get("required", False),
                        "default": _serialize_default(pinfo.get("default")),
                    }
                )
            result.append(
                {
                    "name": name,
                    "parameters": params,
                    "docstring": _get_first_line(info.get("docstring")),
                }
            )
        print(json.dumps(result, indent=2))
    else:
        print(f"Available Transformers ({len(transformers)}):")
        print("=" * 60)
        for name in transformers:
            info = FunctionRegistry.get_function_info(name)
            doc = _get_first_line(info.get("docstring")) or "No description"
            print(f"  {name:<30} {doc}")

    return 0


def list_patterns_command(args) -> int:
    """List all registered patterns."""
    patterns = list(_PATTERNS.keys())
    patterns.sort()

    if args.format == "json":
        result = []
        for name in patterns:
            pattern_cls = _PATTERNS[name]
            doc = inspect.getdoc(pattern_cls) or ""
            params = _extract_pattern_params(pattern_cls)
            result.append(
                {
                    "name": name,
                    "class": pattern_cls.__name__,
                    "docstring": _get_first_line(doc),
                    "parameters": params,
                }
            )
        print(json.dumps(result, indent=2))
    else:
        print(f"Available Patterns ({len(patterns)}):")
        print("=" * 60)
        for name in patterns:
            pattern_cls = _PATTERNS[name]
            doc = _get_first_line(inspect.getdoc(pattern_cls)) or "No description"
            print(f"  {name:<20} {doc}")

    return 0


def list_connections_command(args) -> int:
    """List all registered connection types."""
    _ensure_initialized()

    connections = list(_CONNECTION_FACTORIES.keys())
    connections.sort()

    if args.format == "json":
        result = []
        for name in connections:
            cfg_cls = _connection_config_class(name)
            doc = _get_first_line(cfg_cls.__doc__) if cfg_cls else "No description"
            result.append({"name": name, "description": doc})
        print(json.dumps(result, indent=2))
    else:
        print(f"Available Connection Types ({len(connections)}):")
        print("=" * 60)
        for name in connections:
            cfg_cls = _connection_config_class(name)
            doc = _get_first_line(cfg_cls.__doc__) if cfg_cls else "No description"
            print(f"  {name:<20} {doc}")

    return 0


def _recipe_registry(args):
    from odibi.recipes import get_recipe_registry
    from odibi.utils import load_yaml_with_env

    if not getattr(args, "config", None):
        return get_recipe_registry()
    try:
        project = load_yaml_with_env(args.config)
        return get_recipe_registry(project.get("recipes"))
    except (OSError, ValueError, TypeError) as exc:
        # Loader exceptions can include substituted credentials or YAML excerpts.
        print(
            f"Cannot load project recipes ({type(exc).__name__}). Check imports, environment and definitions.",
            file=sys.stderr,
        )
        return None


def _project_parameters(recipe):
    return {
        name: {
            **spec.model_dump(exclude={"default", "allowed"}, exclude_none=True),
            "required": spec.required,
        }
        for name, spec in recipe.parameters.items()
    }


def explain_command(args) -> int:
    """Explain a transformer, pattern, or connection."""
    _ensure_initialized()

    name = getattr(args, "recipe_name", None) or args.name
    if getattr(args, "recipe_name", None) and args.name != "recipe":
        print("Usage: odibi explain recipe NAME [--config PROJECT]", file=sys.stderr)
        return 1
    if getattr(args, "config", None):
        registry = _recipe_registry(args)
        if registry is None:
            return 1
        recipe = registry.get(name)
        if recipe is None:
            print(f"Unknown recipe: {name}", file=sys.stderr)
            return 1
        print(f"Recipe: {name}")
        for key, spec in _project_parameters(recipe).items():
            print(f"  {key}: {json.dumps(spec)}")
        for key in recipe.required_vars:
            print(f"  {key}: required")
        for key in recipe.optional_vars:
            print(f"  {key}: optional")
        print("Template fields:", ", ".join(recipe.template))
        return 0
    found = False

    # Check transformers
    if FunctionRegistry.has_function(name):
        found = True
        info = FunctionRegistry.get_function_info(name)
        print(f"Transformer: {name}")
        print("=" * 60)
        print()
        if info.get("docstring"):
            print(info["docstring"])
            print()
        # Prefer the Pydantic params model: its fields are what YAML `params:` accepts.
        param_model = FunctionRegistry.get_param_model(name)
        if isinstance(param_model, type) and issubclass(param_model, BaseModel):
            params = []
            for fname, field in param_model.model_fields.items():
                required = field.is_required()
                params.append(
                    {
                        "name": field.alias or fname,
                        "required": required,
                        "default": None
                        if required
                        else field.get_default(call_default_factory=True),
                        "description": field.description,
                    }
                )
        else:
            params = [
                {"name": pname, **pinfo}
                for pname, pinfo in info.get("parameters", {}).items()
                if pname != "current"
            ]
        print("Parameters:")
        for param in params:
            required = "required" if param.get("required") else "optional"
            default = param.get("default")
            default_str = f" (default: {default})" if default is not None else ""
            desc = f" — {param['description']}" if param.get("description") else ""
            print(f"  - {param['name']}: {required}{default_str}{desc}")
        print()
        print("Example YAML:")
        print("  transform:")
        print("    steps:")
        print(f"      - function: {name}")
        print("        params:")
        for param in params:
            if param.get("required"):
                print(f"          {param['name']}: <value>")

    # Check patterns
    if name in _PATTERNS:
        if found:
            print("\n" + "-" * 60 + "\n")
        found = True
        pattern_cls = _PATTERNS[name]
        doc = inspect.getdoc(pattern_cls) or "No documentation"
        print(f"Pattern: {name}")
        print("=" * 60)
        print()
        print(doc)
        print()
        print("Example YAML:")
        print("  pattern:")
        print(f"    type: {name}")
        print("    params:")
        params = _extract_pattern_params(pattern_cls)
        for param in params:
            if param.get("required"):
                print(f"      {param['name']}: <value>")

    # Check connections
    if name in _CONNECTION_FACTORIES:
        if found:
            print("\n" + "-" * 60 + "\n")
        found = True
        cfg_cls = _connection_config_class(name)
        print(f"Connection: {name}")
        print("=" * 60)
        print()
        if cfg_cls:
            doc = inspect.getdoc(cfg_cls) or "No documentation"
            print(doc)
            print()
            print("Parameters:")
            for fname, f in cfg_cls.model_fields.items():
                if fname in ("type", "validation_mode"):
                    continue
                label = f.alias or fname
                req = "required" if f.is_required() else "optional"
                desc = f" — {f.description}" if f.description else ""
                default = ""
                if not f.is_required() and f.default is not None:
                    default = f" (default: {f.default})"
                print(f"  - {label} ({req}){desc}{default}")
        else:
            print("No Pydantic model found for this connection type.")
            print()
            print("Use `odibi templates show {name}` for YAML examples.")

    # Check recipes
    from odibi.recipes import get_recipe_registry

    registry = get_recipe_registry()
    recipe = registry.get(name)
    if recipe is not None:
        if found:
            print("\n" + "-" * 60 + "\n")
        found = True
        print(f"Recipe: {name}")
        print("=" * 60)
        print()
        if recipe.description:
            print(recipe.description.strip())
            print()
        if recipe.required_vars:
            print("Required Variables:")
            for var in recipe.required_vars:
                print(f"  - {var}")
            print()
        if recipe.optional_vars:
            print("Optional Variables (with defaults):")
            for var, default in recipe.optional_vars.items():
                print(f"  - {var}: {default}")
            print()
        print("Template:")
        import yaml

        template_yaml = yaml.dump(recipe.template, sort_keys=False, default_flow_style=False)
        for line in template_yaml.strip().split("\n"):
            print(f"  {line}")
        print()
        print("Example YAML:")
        print("  nodes:")
        print("    - name: my_node")
        print(f"      recipe: {name}")
        if recipe.required_vars:
            print("      recipe_vars:")
            for var in recipe.required_vars:
                print(f"        {var}: <value>")

    if not found:
        recipe_names = list(registry.list_recipes().keys())
        print(f"Unknown: '{name}'")
        print()
        print("Try one of:")
        print(f"  Transformers: {', '.join(FunctionRegistry.list_functions()[:5])}...")
        print(f"  Patterns: {', '.join(_PATTERNS.keys())}")
        print(f"  Connections: {', '.join(_CONNECTION_FACTORIES.keys())}")
        if recipe_names:
            print(f"  Recipes: {', '.join(recipe_names[:5])}...")
        return 1

    return 0


def _get_first_line(text: Optional[str]) -> Optional[str]:
    """Get first line of docstring."""
    if not text:
        return None
    lines = text.strip().split("\n")
    return lines[0].strip() if lines else None


def _serialize_default(value: Any) -> Any:
    """Serialize default value for JSON output."""
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (list, dict)):
        return value
    return str(value)


def _extract_pattern_params(pattern_cls) -> List[Dict[str, Any]]:
    """Extract parameter info from pattern class docstring."""
    doc = inspect.getdoc(pattern_cls) or ""
    params = []

    # Parse Configuration Options section from docstring
    in_config = False
    for line in doc.split("\n"):
        line = line.strip()
        if "Configuration Options" in line or "params dict" in line:
            in_config = True
            continue
        if in_config:
            if line.startswith("- **") and "**" in line[4:]:
                # Parse "- **name** (type): description"
                end = line.index("**", 4)
                name = line[4:end]
                required = "required" in line.lower()
                params.append({"name": name, "required": required})
            elif line and not line.startswith("-") and not line.startswith("*"):
                # End of params section
                if params:
                    break

    # Fallback: common params for known patterns
    if not params:
        if pattern_cls.__name__ == "DimensionPattern":
            params = [
                {"name": "natural_key", "required": True},
                {"name": "surrogate_key", "required": True},
                {"name": "scd_type", "required": False},
                {"name": "track_cols", "required": False},
            ]
        elif pattern_cls.__name__ == "FactPattern":
            params = [
                {"name": "grain", "required": True},
                {"name": "dimensions", "required": False},
                {"name": "measures", "required": False},
            ]
        elif pattern_cls.__name__ == "SCD2Pattern":
            params = [
                {"name": "natural_key", "required": True},
                {"name": "track_cols", "required": True},
                {"name": "target", "required": True},
            ]
        elif pattern_cls.__name__ == "MergePattern":
            params = [
                {"name": "merge_key", "required": True},
                {"name": "target", "required": True},
            ]
        elif pattern_cls.__name__ == "AggregationPattern":
            params = [
                {"name": "group_by", "required": True},
                {"name": "aggregations", "required": True},
            ]
        elif pattern_cls.__name__ == "DateDimensionPattern":
            params = [
                {"name": "start_date", "required": True},
                {"name": "end_date", "required": True},
            ]

    return params


def list_recipes_command(args) -> int:
    """List all available recipes."""
    registry = _recipe_registry(args)
    if registry is None:
        return 1
    project = bool(getattr(args, "config", None))
    recipes = registry.list_recipes()

    if not recipes:
        print("No recipes available.")
        return 0

    names = sorted(recipes.keys())

    if args.format == "json":
        result = []
        for name in names:
            recipe = recipes[name]
            result.append(
                {
                    "name": name,
                    "description": "" if project else recipe.description or "",
                    "required_vars": recipe.required_vars,
                    "optional_vars": dict.fromkeys(recipe.optional_vars)
                    if project
                    else recipe.optional_vars,
                    **({"parameters": _project_parameters(recipe)} if project else {}),
                    "template_keys": list(recipe.template.keys()),
                }
            )
        print(json.dumps(result, indent=2))
    else:
        print(f"Available Recipes ({len(names)}):")
        print("=" * 70)
        for name in names:
            recipe = recipes[name]
            desc = (
                ", ".join(recipe.template)
                if project
                else (recipe.description or "No description").strip().split("\n")[0]
            )
            if len(desc) > 50:
                desc = desc[:47] + "..."
            print(f"  {name:<28} {desc}")

    return 0


def add_list_parser(subparsers):
    """Add list subcommand parsers."""
    # odibi list
    list_parser = subparsers.add_parser(
        "list", help="List available transformers, patterns, connections, or recipes"
    )
    list_subparsers = list_parser.add_subparsers(dest="list_command")

    # odibi list transformers
    trans_parser = list_subparsers.add_parser(
        "transformers", help="List all registered transformers"
    )
    trans_parser.add_argument(
        "--format",
        "-f",
        choices=["table", "json"],
        default="table",
        help="Output format (default: table)",
    )

    # odibi list patterns
    pattern_parser = list_subparsers.add_parser("patterns", help="List all registered patterns")
    pattern_parser.add_argument(
        "--format",
        "-f",
        choices=["table", "json"],
        default="table",
        help="Output format (default: table)",
    )

    # odibi list connections
    conn_parser = list_subparsers.add_parser(
        "connections", help="List all registered connection types"
    )
    conn_parser.add_argument(
        "--format",
        "-f",
        choices=["table", "json"],
        default="table",
        help="Output format (default: table)",
    )

    # odibi list recipes
    recipe_parser = list_subparsers.add_parser("recipes", help="List all available recipes")
    recipe_parser.add_argument("--config", help="Include project recipes and imports")
    recipe_parser.add_argument(
        "--format",
        "-f",
        choices=["table", "json"],
        default="table",
        help="Output format (default: table)",
    )


def add_explain_parser(subparsers):
    """Add explain subcommand parser."""
    explain_parser = subparsers.add_parser(
        "explain", help="Explain a transformer, pattern, or connection"
    )
    explain_parser.add_argument(
        "name", help="Name of the transformer, pattern, connection or recipe to explain"
    )
    explain_parser.add_argument("recipe_name", nargs="?", help="Recipe name after 'recipe'")
    explain_parser.add_argument("--config", help="Explain a recipe from a project and its imports")


def list_command(args) -> int:
    """Handle list subcommands."""
    if args.list_command == "transformers":
        return list_transformers_command(args)
    elif args.list_command == "patterns":
        return list_patterns_command(args)
    elif args.list_command == "connections":
        return list_connections_command(args)
    elif args.list_command == "recipes":
        return list_recipes_command(args)
    else:
        print("Usage: odibi list <transformers|patterns|connections|recipes>")
        return 1
