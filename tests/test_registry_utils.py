import pytest

from latch.registry.types import InvalidValue
from latch.registry.utils import (
    RegistryTransformerException,
    to_python_literal,
    to_registry_literal,
)

STRING = {"primitive": "string"}
INTEGER = {"primitive": "integer"}
UNION = {"union": {"str": STRING, "int": INTEGER}}


@pytest.mark.parametrize(
    "registry_type",
    [
        STRING,
        INTEGER,
        {"array": STRING},
        UNION,
        {"union": {"null": {"primitive": "null"}, "inner": UNION}},
    ],
)
def test_invalid_value_round_trips(registry_type: dict):
    literal = to_registry_literal(InvalidValue("bad"), registry_type)

    assert literal == {"valid": False, "rawValue": "bad"}
    assert to_python_literal(literal, registry_type) == InvalidValue("bad")


def test_invalid_value_inside_array_of_unions_round_trips():
    registry_type = {"array": UNION}
    literal = to_registry_literal(["ok", InvalidValue("bad"), 3], registry_type)

    assert to_python_literal(literal, registry_type) == ["ok", InvalidValue("bad"), 3]


@pytest.mark.parametrize(("value", "tag"), [("hello", "str"), (7, "int")])
def test_valid_union_value_round_trips(value: object, tag: str):
    literal = to_registry_literal(value, UNION)

    assert literal == {"tag": tag, "value": {"value": value, "valid": True}}
    assert to_python_literal(literal, UNION) == value


def test_tagged_invalid_union_value_is_still_converted():
    literal = {"tag": "int", "value": {"valid": False, "rawValue": "x"}}

    assert to_python_literal(literal, UNION) == InvalidValue("x")


def test_union_value_with_unknown_tag_raises():
    literal = {"tag": "missing", "value": {"value": "x", "valid": True}}

    with pytest.raises(RegistryTransformerException):
        to_python_literal(literal, UNION)
