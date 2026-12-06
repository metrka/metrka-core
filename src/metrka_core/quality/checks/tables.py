"""Checks for a Silver table and its columns."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from decimal import Decimal
from numbers import Number
from typing import Any

import pandas as pd

from metrka_core.quality.models import Outcome

_EXAMPLE_LIMIT = 5


def has_rows(table: pd.DataFrame, *, min_rows: int = 1) -> Outcome:
    """The table has at least ``min_rows`` row(s)."""

    row_count = len(table)

    return Outcome.of(
        row_count >= min_rows,
        f"Table has {row_count} row(s); minimum is {min_rows}.",
        expected={"min_rows": min_rows},
        actual={"row_count": row_count},
    )


def columns_match(table: pd.DataFrame, *, expected: Sequence[str], allow_extra: bool) -> Outcome:
    """The table has every column the contract declares."""

    actual = [str(column) for column in table.columns]
    missing = sorted(set(expected) - set(actual))
    unexpected = sorted(set(actual) - set(expected))
    passed = not missing and (allow_extra or not unexpected)

    return Outcome.of(
        passed,
        "Columns match the contract."
        if passed
        else f"Missing columns: {missing}; unexpected columns: {unexpected}.",
        expected={"columns": list(expected), "allow_extra_columns": allow_extra},
        actual={"columns": actual, "missing_columns": missing, "unexpected_columns": unexpected},
    )


def not_null(table: pd.DataFrame, *, column: str) -> Outcome:
    """Every value in the column is present."""

    return _rows_rule(
        table, column, table[column].isna(), "has no missing values", broken="is missing"
    )


def is_null(table: pd.DataFrame, *, column: str) -> Outcome:
    """Every value in the column is missing."""

    return _rows_rule(
        table, column, table[column].notna(), "is always missing", broken="has a value"
    )


def unique(table: pd.DataFrame, *, columns: Sequence[str]) -> Outcome:
    """No two rows share the same values in ``columns``."""

    duplicated = table.duplicated(subset=list(columns), keep=False)
    count = int(duplicated.sum())
    examples = table.loc[duplicated, list(columns)].head(_EXAMPLE_LIMIT)

    return Outcome.of(
        count == 0,
        f"Rows are unique by {list(columns)}."
        if count == 0
        else f"{count} row(s) share values in {list(columns)}.",
        expected={"unique_by": list(columns)},
        actual={
            "duplicated_row_count": count,
            "examples": [
                [_plain(value) for value in row] for row in examples.itertuples(index=False)
            ],
        },
    )


def min_value(table: pd.DataFrame, *, column: str, minimum: float) -> Outcome:
    """Every present value is at least ``minimum``."""

    values = _decimals(table[column])
    return _rows_rule(
        table, column, values < _decimal(minimum), f"is >= {minimum}", broken=f"is below {minimum}"
    )


def max_value(table: pd.DataFrame, *, column: str, maximum: float) -> Outcome:
    """Every present value is at most ``maximum``."""

    values = _decimals(table[column])
    return _rows_rule(
        table, column, values > _decimal(maximum), f"is <= {maximum}", broken=f"is above {maximum}"
    )


def between(table: pd.DataFrame, *, column: str, low: float, high: float) -> Outcome:
    """Every present value is within ``low``..``high`` inclusive."""

    values = _decimals(table[column])
    outside = (values < _decimal(low)) | (values > _decimal(high))
    return _rows_rule(
        table, column, outside, f"is between {low} and {high}", broken=f"is outside {low} to {high}"
    )


def allowed_values(table: pd.DataFrame, *, column: str, values: Sequence[Any]) -> Outcome:
    """Every present value is one of ``values``."""

    series = table[column]
    not_allowed = series.notna() & ~series.isin(list(values))
    return _rows_rule(
        table,
        column,
        not_allowed,
        f"is one of {list(values)}",
        broken=f"is not one of {list(values)}",
    )


def matches_pattern(table: pd.DataFrame, *, column: str, pattern: str) -> Outcome:
    """Every present value, written as text, matches the regular expression."""

    values = table[column].dropna().astype(str)
    return _rows_rule(
        table,
        column,
        ~values.str.fullmatch(pattern),
        f"matches {pattern}",
        broken=f"does not match {pattern}",
    )


def forbidden_values(table: pd.DataFrame, *, column: str, values: Sequence[Any]) -> Outcome:
    """No value is one of ``values``."""

    forbidden = table[column].isin(list(values))
    return _rows_rule(
        table,
        column,
        forbidden,
        f"is never one of {list(values)}",
        broken=f"is one of {list(values)}",
    )


def totals_not_lower(
    groups: Sequence[Mapping[str, Any]],
    *,
    measure_column: str,
    parent: str,
    children: str,
    group_by: Sequence[str] = (),
    residual: str | None = None,
) -> Outcome:
    """The ``parent`` total is at least the sum of the ``children`` in ``measure_column``.

    ``groups`` are the metrics the total reconciliation recorded, one per group: the
    group values, the parent and child totals and their difference. The total row is
    gone from the finished table, so the check reads them instead of the table.

    The texts name the rows as a reader knows them: ``parent`` is the total row's value
    (Florida), ``children`` the rows that add up to it (counties), ``group_by`` the columns
    of one group (reporting_year), and ``residual`` the row the reconciliation adds for
    the part of a total the children do not cover (Unallocated).
    """

    compared = [group for group in groups if group.get("difference") is not None]

    if not compared:
        return Outcome.skipped(f"No {parent} totals of {measure_column} were compared.")

    lower = [group for group in compared if _decimal(group["difference"]) < 0]
    each = _each_group(group_by)
    at_least = f"the {parent} total is at least the sum of the {children}."

    if not lower:
        summary = f"In every {each} ({len(compared)} in all), {at_least}"
    else:
        sentences = [_lower_total_text(group, parent, children) for group in lower]
        if residual is not None:
            added_for = f"that {each}" if len(lower) == 1 else "them"
            sentences.append(f"No {residual} row was added for {added_for}.")
        others = len(compared) - len(lower)
        if others:
            sentences.append(f"In every other {each} ({others} in all), {at_least}")
        summary = " ".join(sentences)

    return Outcome.of(
        not lower,
        summary,
        expected={"column": measure_column, "rule": f"{parent} total >= sum of the {children}"},
        actual={
            "compared_total_count": len(compared),
            "lower_total_count": len(lower),
            "lower_totals": [
                {
                    "group": group.get("group"),
                    "parent_total": group.get("parent_total"),
                    "child_total": group.get("child_total"),
                    "difference": group.get("difference"),
                }
                for group in lower
            ],
        },
    )


def _lower_total_text(group: Mapping[str, Any], parent: str, children: str) -> str:
    """One lower total with both sums, when the metrics have them."""

    lower_by = _amount(-_decimal(group["difference"]))
    parent_total, child_total = group.get("parent_total"), group.get("child_total")
    where = _group_text(group.get("group"))

    if parent_total is None or child_total is None:
        return f"In {where}, the {parent} total is {lower_by} lower than the sum of the {children}."

    return (
        f"In {where}, the {parent} total ({_amount(parent_total)}) is {lower_by} lower than "
        f"the sum of the {children} ({_amount(child_total)})."
    )


def _each_group(group_by: Sequence[str]) -> str:
    """What one group is called: ``reporting_year``, or a combination of columns."""

    columns = list(group_by)

    if not columns:
        return "group"

    if len(columns) == 1:
        return columns[0]

    return f"combination of {', '.join(columns[:-1])} and {columns[-1]}"


def _amount(value: object) -> str:
    """A number with thousands separators: 83,101."""

    return f"{_decimal(value):,}"


def _group_text(group: object) -> str:
    """Name a group by its values, such as ``reporting_year 2023``."""

    if not isinstance(group, Mapping) or not group:
        return "group"

    return ", ".join(f"{column} {value}" for column, value in group.items())


def _rows_rule(
    table: pd.DataFrame, column: str, bad: pd.Series, rule: str, *, broken: str
) -> Outcome:
    """Turn a mask of rows that break a column rule into an outcome.

    ``rule`` says what every row should do and ``broken`` what a failing row does, so a
    failure reads "3 row(s) where count is missing" and not "breaks: has no missing values".
    """

    if table.empty:
        return Outcome.skipped(f"No rows to check for {column}.")

    bad = bad.reindex(table.index, fill_value=False).astype(bool)
    count = int(bad.sum())

    return Outcome.of(
        count == 0,
        f"{column} {rule}." if count == 0 else f"{count} row(s) where {column} {broken}.",
        expected={"column": column, "rule": rule},
        actual={
            "failed_row_count": count,
            "examples": [_plain(value) for value in table.loc[bad, column].head(_EXAMPLE_LIMIT)],
        },
    )


def _decimals(series: pd.Series) -> pd.Series:
    """Present values as exact decimals, so 0.1 in YAML equals 0.1 in data."""

    return series.dropna().map(_decimal)


def _decimal(value: object) -> Decimal:
    return Decimal(str(value))


def _plain(value: object) -> object:
    """Make a table value safe for JSON evidence."""

    if value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NA:
        return None

    if isinstance(value, (bool, str)):
        return value

    if isinstance(value, Number) and not isinstance(value, Decimal):
        return value.item() if hasattr(value, "item") else value

    return str(value)
