"""A Silver contract names the series of its dataset in meta.series."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from metrka_core.transform.validation import (
    ContractValidationError,
    contract_series,
    validate_contract_file,
)

AWARDEES = {
    "columns": {"Year": {"rename_to": "reporting_year", "cast_to": "int"}},
    "canonical_order": ["reporting_year"],
}


def _write(path: Path, document: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    return path


def _contract_path(tmp_path: Path, meta: dict[str, Any]) -> Path:
    """A dataset folder for one year of a source, with a one-table contract."""

    return _write(
        tmp_path / "source" / "awardees_1999" / "conf" / "awardees_1999.yaml",
        {"meta": meta, "tables": {"awardees": AWARDEES}},
    )


def test_a_contract_names_its_series(tmp_path: Path) -> None:
    contract = validate_contract_file(_contract_path(tmp_path, {"series": "hrsa_uds_awardees"}))

    assert contract_series(contract, where="awardees_1999") == "hrsa_uds_awardees"


def test_a_contract_without_a_series_names_none(tmp_path: Path) -> None:
    contract = validate_contract_file(_contract_path(tmp_path, {"title": "Awardees"}))

    assert contract_series(contract, where="awardees_1999") is None


@pytest.mark.parametrize(
    "series", ["", "HRSA_UDS", "hrsa-uds", "1999_awardees", "hrsa_uds\n", 1999, ["hrsa_uds"]]
)
def test_a_series_is_written_like_a_dataset_folder_name(tmp_path: Path, series: object) -> None:
    contract_path = _contract_path(tmp_path, {"series": series})

    with pytest.raises(ContractValidationError) as raised:
        validate_contract_file(contract_path)

    message = str(raised.value)
    assert str(contract_path) in message
    assert "meta.series must be lowercase letters, digits and underscores" in message


def test_a_source_profile_can_name_the_series(tmp_path: Path) -> None:
    _write(
        tmp_path / "source" / "profiles" / "uds_source.yaml",
        {"version": 1, "meta": {"series": "hrsa_uds_awardees"}},
    )

    contract = validate_contract_file(_contract_path(tmp_path, {"uses": "uds_source"}))

    assert contract_series(contract, where="awardees_1999") == "hrsa_uds_awardees"
