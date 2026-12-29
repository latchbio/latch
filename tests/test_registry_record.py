"""Test how Record.load fills in columns that have no stored value."""

import pytest
from graphql import DocumentNode, print_ast

from latch.registry import record as record_module
from latch.registry import table as table_module
from latch.registry.record import Record
from latch.registry.table import Table
from latch.registry.types import InvalidValue

STRING = {"primitive": "string"}

COLUMN_DEFS = [
    {"key": "required", "type": {"type": STRING, "allowEmpty": False}, "def": None},
    {"key": "optional", "type": {"type": STRING, "allowEmpty": True}, "def": None},
    {"key": "filled", "type": {"type": STRING, "allowEmpty": False}, "def": None},
]

FILLED = {"valid": True, "value": "hello"}


def record_query(
    document: DocumentNode, variables: dict[str, str]
) -> dict[str, object]:
    assert "query RecordQuery" in print_ast(document)
    assert variables == {"id": "1"}
    return {
        "catalogSample": {
            "id": "1",
            "name": "sample",
            "creationTime": "2024-01-01T00:00:00Z",
            "catalogEventsBySampleId": {"nodes": []},
            "catalogSampleColumnDataBySampleId": {
                "nodes": [{"key": "filled", "data": FILLED}]
            },
            "experiment": {
                "id": "10",
                "catalogExperimentColumnDefinitionsByExperimentId": {
                    "nodes": COLUMN_DEFS
                },
            },
        }
    }


def table_query(
    document: DocumentNode, variables: dict[str, object]
) -> dict[str, object]:
    assert variables["id"] == "10"
    text = print_ast(document)
    if "allSamplesJoinInfoPaginated" in text:
        return {
            "catalogExperiment": {
                "allSamplesJoinInfoPaginated": {
                    "nodes": [
                        {
                            "id": "1",
                            "name": "sample",
                            "creationTime": "2024-01-01T00:00:00Z",
                            "lastUpdated": None,
                            "key": "filled",
                            "data": FILLED,
                        }
                    ]
                }
            }
        }

    return {
        "catalogExperiment": {
            "id": "10",
            "displayName": "table",
            "catalogExperimentColumnDefinitionsByExperimentId": {"nodes": COLUMN_DEFS},
            "projectId": "100",
        }
    }


@pytest.fixture
def loaded_values(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    monkeypatch.setattr(record_module, "execute", record_query)
    return Record("1").get_values()


def test_empty_required_cell_is_invalid_value(loaded_values: dict[str, object]) -> None:
    assert loaded_values["required"] == InvalidValue("")


def test_empty_optional_cell_is_none(loaded_values: dict[str, object]) -> None:
    assert "optional" in loaded_values
    assert loaded_values["optional"] is None


def test_filled_cell_is_unchanged(loaded_values: dict[str, object]) -> None:
    assert loaded_values["filled"] == "hello"


def test_load_agrees_with_list_records_on_empty_required_cell(
    monkeypatch: pytest.MonkeyPatch, loaded_values: dict[str, object]
) -> None:
    monkeypatch.setattr(table_module, "execute", table_query)
    pages = list(Table("10").list_records())
    assert len(pages) == 1
    listed = pages[0]["1"].get_values()

    assert listed["required"] == InvalidValue("")
    assert loaded_values["required"] == listed["required"]
    assert loaded_values["filled"] == listed["filled"]
