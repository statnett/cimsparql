from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import pandera.pandas as pa
import pytest
from pandas.testing import assert_frame_equal
from pandera.typing import DataFrame

from cimsparql import type_mapper
from cimsparql.data_models import CoercingSchema
from cimsparql.graphdb import RestApi, ServiceConfig

if TYPE_CHECKING:
    from typing import Any

    from pytest_httpserver import HTTPServer


def init_triple_store_server(httpserver: HTTPServer, sparql_result: dict[str, Any] | None = None) -> ServiceConfig:
    """Create a triple store server that returns sparql_result_data when a call is made."""
    sparql_result = sparql_result or empty_sparql_result()
    httpserver.expect_request("/sparql").respond_with_json(sparql_result)
    return ServiceConfig(server=httpserver.url_for("/sparql"), rest_api=RestApi.DIRECT_SPARQL_ENDPOINT)


def empty_sparql_result() -> dict[str, Any]:
    return {"head": {"vars": []}, "results": {"bindings": []}}


def test_python_type_map_bool():
    type_converter = type_mapper.XSD_TYPE_MAP["boolean"]
    assert callable(type_converter)
    assert type_converter("TRUE")
    assert not type_converter("FALSE")


def test_map_data_types():
    types = {"http://c#Degrees": float, "http://c#Status": bool, "http://c#Amount": int}
    tm = type_mapper.TypeMapper(custom_additions=types)

    angles = pd.DataFrame(
        {
            "angle": ["1.0", "2.0", "3.0"],
            "active": ["true", "true", "false"],
            "number": ["1", "2", "3"],
        }
    )

    expect_angles = angles.astype({"angle": float, "active": bool, "number": int})

    col_map = {
        "angle": "http://c#Degrees",
        "active": "http://c#Status",
        "number": "http://c#Amount",
    }
    result = tm.map_data_types(angles, col_map)

    assert_frame_equal(result, expect_angles)


@pytest.mark.parametrize(
    ("dtype", "test"),
    [
        ("boolean", ("true", True)),
        ("boolean", ("false", False)),
        ("boolean", ("1", True)),
        ("boolean", ("0", False)),
        ("date", ("2021-12-14", pd.Timestamp("2021-12-14 00:00:00"))),
        (
            "dateTime",
            ("2002-10-14T12:00:00", dt.datetime(2002, 10, 14, 12, 0, 0)),  # noqa: DTZ001
        ),
        ("dateTime", ("2002-10-14T12:00:00Z", pd.Timestamp("2002-10-14 12:00:00+0000", tz="UTC"))),
        ("duration", ("P365D", dt.timedelta(365))),
        ("duration", ("-P365D", dt.timedelta(-365))),
        (
            "duration",
            ("P3DT5H20M30.123S", dt.timedelta(days=3, seconds=5 * 3600 + 20 * 60 + 30.123)),
        ),
        ("decimal", ("2.3", Decimal("2.3"))),
        ("time", ("21:32:52", pd.Timestamp("21:32:52"))),
        ("time", ("21:32:52Z", pd.Timestamp("21:32:52", tz="UTC"))),
    ],
)
def test_xsd_types(dtype: str, test: tuple[str, Any]):
    value, expect = test
    type_converter = type_mapper.XSD_TYPE_MAP[dtype]
    assert callable(type_converter)
    assert type_converter(value) == expect


@pytest.mark.parametrize(
    ("cim_version", "have_cim_version"),
    [
        ("cim9", False),
        ("http://iec.ch/TC57/2010/CIM-schema-cim15", True),
        ("http://iec.ch/TC57/2013/CIM-schema-cim16", True),
        ("http://iec.ch/TC57/CIM100", True),
    ],
)
def test_have_cim_version(cim_version: str, have_cim_version: bool):
    tm = type_mapper.TypeMapper()
    assert tm.have_cim_version(cim_version) == have_cim_version


class FloatSchema(CoercingSchema):
    float_col: float = pa.Field(nullable=True)


FloatDataFrame = DataFrame[FloatSchema]


@pytest.mark.parametrize(
    ("in_data", "out_data"),
    [
        ({"float_col": ["1.0", "2.0"]}, {"float_col": [1.0, 2.0]}),
        ({"float_col": ["1.0", None]}, {"float_col": [1.0, np.nan]}),
    ],
)
def test_coerce_missing_type(in_data: dict[str, Any], out_data: dict[str, Any]):
    in_df, out_df = pd.DataFrame(in_data), pd.DataFrame(out_data)
    mapper = type_mapper.TypeMapper()

    col_map = {"float_col": "http://non-existent#type"}
    df = FloatDataFrame(mapper.map_data_types(in_df, col_map))
    pd.testing.assert_frame_equal(df, out_df)


def test_coerce_float_from_literal():
    mapper = type_mapper.TypeMapper()

    # Set the type to literal which could happen if the triple store contains non-typed entries.
    # The panders schemas should still be able to cast into the correct type
    col_map = {"float_col": "literal"}
    df = pd.DataFrame({"float_col": ["1.0", None]})

    # None should now be preserved by the mapper
    df = mapper.map_data_types(df, col_map)
    float_value = df.loc[1, "float_col"]
    assert isinstance(float_value, float)
    assert pd.isna(float_value)
