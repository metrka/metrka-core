"""
Validate Silver YAML contracts before they reach pipeline.

Module checks that contract files are parseable, structurally complete
and internally consistent so schema mistakes fail fast.
"""

from __future__ import annotations

import collections
import logging
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

from metrka_core.transform.cast_types import SILVER_CAST_TYPE_NAMES, is_date_like_cast_type
from metrka_core.transform.ops.casting import parse_decimal_cast_type
from metrka_core.transform.ops.split import SPLIT_KEYS, SPLIT_PART_RULE_KEYS, published_column_rules
from metrka_core.transform.profiles import ProfileError, expand_profiles
from metrka_core.utils.yaml_loading import safe_load

logger = logging.getLogger(__name__)


ALLOWED_COLUMNS_RULE_KEYS = {
    "rename_to",
    "cast_to",
    "format_in",
    "case",
    "normalize_values",
    "split",
    "meta",
}

ALLOWED_CASE_TYPES = {"upper", "lower", "title"}
_SERIES_PATTERN = re.compile(r"[a-z][a-z0-9_]*\Z")


class ContractValidationError(ValueError):
    """Raised when a Silver contract file is not safe to execute."""


def validate_contract_file(path: Path) -> dict[str, Any]:
    """
    Validation order:
    1. YAML loads
    2. every table has columns
    3. every column has rename_to and cast_to
    4. split rules name a separator and at least two parts, each with its own cast_to
    5. no duplicate final columns per table, counting split parts
    6. canonical_order exactly matches final columns
    7. supported rule keys only
    8. normalize_values rules are structurally valid and carry non-empty reasons
    9. supported cast types only
    10. meta.series, when given, is a series slug

    Returns parsed YAML mapping if valid.
    Raises ContractValidationError if invalid.

    """
    logger.info("Validating Silver contract: %s", path)
    data = _validate_contract_loads(path)

    # A table that uses a profile is checked as it will be built: profile plus its words.
    try:
        data = expand_profiles(data, contract_path=path)
    except ProfileError as error:
        raise ContractValidationError(str(error)) from error
    tables = _validate_tables_exist(data, path)

    for table_name, table_cfg in tables.items():
        logger.debug("Validating Silver contract table: %s", table_name)
        columns = _validate_table_has_columns(table_name, table_cfg)
        renamed_columns = _validate_columns_have_required_fields(table_name, columns)
        split_parts = _validate_split_rules(table_name, columns)
        _validate_no_duplicate_renamed_columns(table_name, renamed_columns + split_parts)
        # A column split with exclude_column: true is not published; its parts are.
        renamed_columns = list(published_column_rules(columns))
        _validate_canonical_order_matches(table_name, table_cfg, renamed_columns)
        _validate_supported_rule_keys(table_name, columns)
        _validate_normalize_values_rules(table_name, columns)
        _validate_supported_cast_types(table_name, columns)
        _validate_parent_child_reconciliation(table_name, table_cfg, renamed_columns)

    contract_series(data, where=str(path))

    logger.info("Silver contract validation passed: %s tables=%d", path, len(tables))

    return data


def contract_series(contract: Mapping[str, Any], *, where: str) -> str | None:
    """Return the series the contract's meta names, or None when it names none.

    A series links datasets that are periods of one publication, such as a source that
    publishes each year as its own file. Each period is its own dataset with its own
    contract and the series tells readers of the catalog that they belong together.
    """

    meta = contract.get("meta")
    series = meta.get("series") if isinstance(meta, Mapping) else None

    if series is None:
        return None

    if not isinstance(series, str) or _SERIES_PATTERN.fullmatch(series) is None:
        raise ContractValidationError(
            f"{where}: meta.series must be lowercase letters, digits and underscores, "
            f"starting with a letter, such as hrsa_uds_awardees; got {series!r}"
        )

    return series


def _validate_contract_loads(path: Path) -> dict[str, Any]:
    """Load YAML and guard against missing files, parse errors and non-mapping roots."""
    if not path.exists():
        raise ContractValidationError(f"Contract file does not exist: {path}")

    try:
        with path.open("r", encoding="utf-8") as f:
            data = safe_load(f)
    except yaml.YAMLError as e:
        raise ContractValidationError(f"{path}: YAML parse error: {e}") from e

    if not isinstance(data, dict):
        raise ContractValidationError(f"{path}: top-level YAML must be a mapping")
    return data


def _validate_tables_exist(data: dict[str, Any], path: Path) -> dict[str, Any]:
    """Require a non-empty tables block so the contract has executable table definitions."""
    tables = data.get("tables")

    if not isinstance(tables, dict) or not tables:
        raise ContractValidationError(f"{path}: missing or empty 'tables' mapping")
    return tables


def _validate_table_has_columns(table_name: str, table_cfg: Any) -> dict[str, Any]:
    """Require each table to define columns so schema transformation has rules to apply."""
    if not isinstance(table_cfg, dict):
        raise ContractValidationError(f"{table_name}: table config must be a mapping")

    columns = table_cfg.get("columns")
    if not isinstance(columns, dict) or not columns:
        raise ContractValidationError(f"{table_name}: missing or empty 'columns' mapping")

    return columns


def _validate_columns_have_required_fields(table_name: str, columns: dict[str, Any]) -> list[str]:
    """Require every source column rule to define rename_to and cast_to."""

    renamed_columns: list[str] = []

    for source_col, rule in columns.items():
        if not isinstance(rule, dict):
            raise ContractValidationError(
                f"{table_name}.{source_col}: column rule must be a mapping"
            )

        rename_to = rule.get("rename_to")
        cast_to = rule.get("cast_to")

        if not isinstance(rename_to, str) or not rename_to.strip():
            raise ContractValidationError(
                f"{table_name}.{source_col}: missing or invalid 'rename_to'"
            )

        if not isinstance(cast_to, str) or not cast_to.strip():
            raise ContractValidationError(
                f"{table_name}.{source_col}: missing or invalid 'cast_to'"
            )

        renamed_columns.append(rename_to)
    return renamed_columns


def _validate_split_rules(table_name: str, columns: dict[str, Any]) -> list[str]:
    """Check every split rule and return the names of the columns it adds."""

    parts: list[str] = []

    for source_col, rule in columns.items():
        if "split" not in rule:
            continue

        where = f"{table_name}.{source_col}.split"
        split = rule["split"]

        if (
            not isinstance(split, dict)
            or not {"separator", "into"} <= set(split)
            or not set(split) <= SPLIT_KEYS
        ):
            raise ContractValidationError(
                f"{where} must be a mapping with separator, into and optionally exclude_column"
            )

        if not isinstance(split.get("exclude_column", False), bool):
            raise ContractValidationError(f"{where}.exclude_column must be true or false")

        separator = split["separator"]

        if not isinstance(separator, str) or not separator:
            raise ContractValidationError(f"{where}.separator must be a non-empty string")

        if rule["cast_to"] != "string":
            raise ContractValidationError(
                f"{table_name}.{source_col}: a split column must use cast_to: string"
            )

        into = split["into"]

        if not isinstance(into, dict) or len(into) < 2:
            raise ContractValidationError(
                f"{where}.into must map at least two column names to their rules"
            )

        for part, part_rule in into.items():
            if not isinstance(part, str) or not part.strip():
                raise ContractValidationError(
                    f"{where}.into column names must be non-empty strings"
                )

            part_where = f"{where}.into.{part}"

            if not isinstance(part_rule, dict):
                raise ContractValidationError(f"{part_where} must be a mapping")

            unknown_keys = sorted(set(part_rule) - SPLIT_PART_RULE_KEYS)

            if unknown_keys:
                raise ContractValidationError(
                    f"{part_where}: unsupported rule keys: {unknown_keys}"
                )

            if "case" in part_rule and part_rule["case"] not in ALLOWED_CASE_TYPES:
                raise ContractValidationError(
                    f"{part_where}: unsupported case {part_rule['case']!r}. "
                    f"Allowed: {ALLOWED_CASE_TYPES}"
                )

            cast_to = part_rule.get("cast_to")

            if not isinstance(cast_to, str) or not cast_to.strip():
                raise ContractValidationError(f"{part_where}: missing or invalid 'cast_to'")

            _validate_cast_rule(part_where, part_rule)
            parts.append(part)

    return parts


def _validate_no_duplicate_renamed_columns(table_name: str, rename_columns: list[str]) -> None:
    """Reject duplicate rename_to targets that would overwrite columns after renaming."""
    counts = collections.Counter(rename_columns)
    duplicates = sorted([name for name, count in counts.items() if count > 1])
    if duplicates:
        raise ContractValidationError(
            f"{table_name}: duplicate renamed columns found: {duplicates}"
        )


def _validate_canonical_order_matches(
    table_name: str, table_cfg: dict[str, Any], renamed_columns: list[str]
) -> None:
    """Ensure canonical_order exactly matches final renamed columns for the table."""
    canonical_order = table_cfg.get("canonical_order")

    if canonical_order is None:
        raise ContractValidationError(f"{table_name} is missing canonical_order")

    if not isinstance(canonical_order, list):
        raise ContractValidationError(f"{table_name}: 'canonical_order' must be a list")
    if not all(isinstance(x, str) and x.strip() for x in canonical_order):
        raise ContractValidationError(
            f"{table_name}: 'canonical_order' must contain only non-empty strings"
        )
    counts = collections.Counter(canonical_order)
    duplicate_order = sorted([name for name, count in counts.items() if count > 1])
    if duplicate_order:
        raise ContractValidationError(
            f"{table_name}: duplicate columns in canonical_order: {duplicate_order}"
        )
    renamed_set = set(renamed_columns)
    canonical_set = set(canonical_order)

    missing_from_order = sorted(renamed_set - canonical_set)
    unknown_in_order = sorted(canonical_set - renamed_set)

    if missing_from_order:
        raise ContractValidationError(
            f"{table_name}: canonical_order is missing renamed columns: {missing_from_order}"
        )
    if unknown_in_order:
        raise ContractValidationError(
            f"{table_name}: canonical_order contains unknown columns: {unknown_in_order}"
        )


def _validate_supported_rule_keys(table_name: str, columns: dict[str, Any]) -> None:
    """Reject unsupported column rule keys and unsupported case normalization values."""
    for source_col, rule in columns.items():
        unknown_keys = sorted(set(rule.keys()) - ALLOWED_COLUMNS_RULE_KEYS)
        if unknown_keys:
            raise ContractValidationError(
                f"{table_name}.{source_col}: unsupported rule keys: {unknown_keys}"
            )

        if "case" in rule and rule["case"] not in ALLOWED_CASE_TYPES:
            raise ContractValidationError(
                f"{table_name}.{source_col}: unsupported case '{rule['case']}'. Allowed: {ALLOWED_CASE_TYPES} "
            )


def _validate_normalize_values_rules(table_name: str, columns: dict[str, Any]) -> None:
    """Validate explicit before-to-after value mappings."""

    supported_value_types = (str, int, float, bool)

    final_column_names = {
        str(column_rule.get("rename_to", source_column))
        for source_column, column_rule in columns.items()
        if isinstance(column_rule, dict)
    }

    for source_column, column_rule in columns.items():
        if "normalize_values" not in column_rule:
            continue

        normalize_config = column_rule["normalize_values"]

        if not isinstance(normalize_config, dict):
            raise ContractValidationError(
                f"{table_name}.{source_column}: normalize_values must be a mapping"
            )

        unknown_config_keys = sorted(set(normalize_config) - {"reason", "mappings"})

        if unknown_config_keys:
            raise ContractValidationError(
                f"{table_name}.{source_column}: "
                "unsupported normalize_values keys: "
                f"{unknown_config_keys}"
            )

        default_reason = normalize_config.get("reason")

        if not isinstance(default_reason, str) or not default_reason.strip():
            raise ContractValidationError(
                f"{table_name}.{source_column}: "
                "normalize_values.reason is required and "
                "must be a non-empty string"
            )

        normalize_rules = normalize_config.get("mappings")

        if not isinstance(normalize_rules, dict) or not normalize_rules:
            raise ContractValidationError(
                f"{table_name}.{source_column}: "
                "normalize_values.mappings must be a "
                "non-empty mapping"
            )

        for before_value, replacement_rule in normalize_rules.items():
            if not isinstance(before_value, supported_value_types):
                raise ContractValidationError(
                    f"{table_name}.{source_column}: "
                    "normalize_values source values must "
                    "be scalar values"
                )

            if not isinstance(replacement_rule, dict):
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: replacement rule "
                    "must be a mapping"
                )

            unknown_keys = sorted(
                set(replacement_rule)
                - {"replace_with", "record_details", "detail_columns", "reason"}
            )

            if unknown_keys:
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: unsupported "
                    f"replacement keys: {unknown_keys}"
                )

            if "replace_with" not in replacement_rule:
                raise ContractValidationError(
                    f"{table_name}.{source_column}.{before_value}: missing replace_with"
                )

            reason = replacement_rule.get("reason", default_reason)

            if not isinstance(reason, str) or not reason.strip():
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: reason is required and "
                    "must be a non-empty string"
                )

            record_details = replacement_rule.get("record_details", False)

            if not isinstance(record_details, bool):
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: record_details must "
                    "be true or false"
                )

            detail_columns = replacement_rule.get("detail_columns", [])

            if not isinstance(detail_columns, list) or any(
                not isinstance(column_name, str) or not column_name.strip()
                for column_name in detail_columns
            ):
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: detail_columns must "
                    "be a list of non-empty strings"
                )

            if len(detail_columns) != len(set(detail_columns)):
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: detail_columns must "
                    "not contain duplicates"
                )

            if detail_columns and not record_details:
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: detail_columns requires "
                    "record_details: true"
                )

            unknown_detail_columns = sorted(set(detail_columns) - final_column_names)

            if unknown_detail_columns:
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: unknown final "
                    "detail_columns: "
                    f"{unknown_detail_columns}"
                )

            after_value = replacement_rule["replace_with"]

            # null publishes the value as missing, such as "Suppressed" in a count column.
            if after_value is not None and not isinstance(after_value, supported_value_types):
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: replace_with must "
                    "be a scalar value or null"
                )

            if before_value == after_value:
                raise ContractValidationError(
                    f"{table_name}.{source_column}."
                    f"{before_value}: normalize_values "
                    "must change the value"
                )


def _validate_supported_cast_types(table_name: str, columns: dict[str, Any]) -> None:
    """Validate simple and parameterized Silver cast types."""
    for source_col, rule in columns.items():
        _validate_cast_rule(f"{table_name}.{source_col}", rule)


def _validate_cast_rule(where: str, rule: dict[str, Any]) -> None:
    """Check one column's cast type and, for a date-like type, its format_in."""

    cast_to = rule["cast_to"]

    is_simple_type = cast_to in SILVER_CAST_TYPE_NAMES
    is_decimal_type = parse_decimal_cast_type(cast_to) is not None

    if not is_simple_type and not is_decimal_type:
        raise ContractValidationError(f"{where}: unsupported cast_to {cast_to!r} ")

    format_in = rule.get("format_in")

    if is_date_like_cast_type(cast_to) and (
        not isinstance(format_in, str) or not format_in.strip()
    ):
        raise ContractValidationError(
            f"{where}: 'cast_to' requires a non-empty string 'format_in' rule"
        )


def _validate_parent_child_reconciliation(
    table_name: str, table_cfg: dict[str, Any], final_columns: list[str]
) -> None:
    config = table_cfg.get("parent_child_reconciliation")

    if config is None:
        return

    if not isinstance(config, dict):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation must be a mapping"
        )

    allowed_keys = {
        "group_by",
        "parent",
        "measure_column",
        "residual",
        "remove_parent",
        "negative_difference",
        "missing_child_values",
        "children_name",
    }
    unknown_keys = sorted(set(config) - allowed_keys)

    if unknown_keys:
        raise ContractValidationError(
            f"{table_name}: unsupported parent_child_reconciliation keys: {unknown_keys}"
        )

    children_name = config.get("children_name")

    if children_name is not None and (
        not isinstance(children_name, str) or not children_name.strip()
    ):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.children_name must be a text, "
            "such as 'counties'"
        )

    available_columns = set(final_columns)

    group_by = config.get("group_by")

    if (
        not isinstance(group_by, list)
        or not group_by
        or any(not isinstance(column, str) or not column.strip() for column in group_by)
    ):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.group_by "
            "must be a non-empty list of column names"
        )

    if len(group_by) != len(set(group_by)):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.group_by must not contain duplicates"
        )

    unknown_group_columns = sorted(set(group_by) - available_columns)

    if unknown_group_columns:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.group_by "
            f"contains unknown columns: {unknown_group_columns}"
        )

    parent = config.get("parent")

    if not isinstance(parent, dict):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.parent must be a mapping"
        )

    if set(parent) != {"column", "equals"}:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.parent "
            "must define exactly 'column' and 'equals'"
        )

    parent_column = parent["column"]

    if not isinstance(parent_column, str) or parent_column not in available_columns:
        raise ContractValidationError(f"{table_name}: unknown parent column {parent_column!r}")

    if not isinstance(parent["equals"], (str, int, float, bool)):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.parent.equals must be a scalar value"
        )

    measure_column = config.get("measure_column")

    if not isinstance(measure_column, str) or measure_column not in available_columns:
        raise ContractValidationError(f"{table_name}: unknown measure_column {measure_column!r}")

    final_column_rules = published_column_rules(table_cfg["columns"])
    measure_cast_type = final_column_rules[measure_column]["cast_to"]

    is_numeric_measure = (
        measure_cast_type in {"int", "float"}
        or parse_decimal_cast_type(measure_cast_type) is not None
    )

    if not is_numeric_measure:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.measure_column "
            f"{measure_column!r} must use a numeric cast type"
        )

    residual = config.get("residual")

    if not isinstance(residual, dict):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.residual must be a mapping"
        )

    if set(residual) != {"label_column", "label_value"}:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.residual "
            "must define exactly 'label_column' and 'label_value'"
        )

    label_column = residual["label_column"]

    if not isinstance(label_column, str) or label_column not in available_columns:
        raise ContractValidationError(
            f"{table_name}: unknown residual label_column {label_column!r}"
        )

    if not isinstance(residual["label_value"], (str, int, float, bool)):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.residual.label_value must be a scalar value"
        )

    remove_parent = config.get("remove_parent")

    if not isinstance(remove_parent, bool):
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.remove_parent must be true or false"
        )

    negative_difference = config.get("negative_difference")

    if negative_difference not in {"fail", "warn"}:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.negative_difference must be "
            "'fail' or 'warn'"
        )

    missing_child_values = config.get("missing_child_values", "fail")

    if missing_child_values not in {"fail", "allow"}:
        raise ContractValidationError(
            f"{table_name}: parent_child_reconciliation.missing_child_values must be "
            "'fail' or 'allow'"
        )
