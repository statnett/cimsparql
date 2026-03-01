"""Miscellaneous predefined EQ queries."""

import re
from collections.abc import Iterator
from enum import StrEnum, auto
from pathlib import Path

sparql_folder = Path(__file__).parent / "sparql"


class CimVersion(StrEnum):
    cim100 = auto()
    cim16 = auto()
    cim15 = auto()


# Sort order of CIM_PREFIX is important, should have latest version first.
CIM_PREFIX: dict[CimVersion, str] = {
    CimVersion.cim100: r"PREFIX cim: <http://iec.ch/TC57/CIM100#>",
    CimVersion.cim16: r"PREFIX cim: <http://iec.ch/TC57/2013/CIM-schema-cim16#>",
    CimVersion.cim15: r"PREFIX cim: <http://iec.ch/TC57/2010/CIM-schema-cim15#>",
}


class QueryName(StrEnum):
    lines = auto()
    connectivity_nodes = auto()
    converters = auto()
    full_model = auto()
    ground_disconnectors = auto()
    loads = auto()
    normal_rate = auto()
    switches = auto()
    synchronous_machines = auto()
    transformer_branches = auto()


def file_cim_versions(version: CimVersion) -> Iterator[CimVersion]:
    return_value = version == next(iter(CIM_PREFIX))

    for file_version in CIM_PREFIX:
        if return_value or (return_value := version == file_version):
            yield file_version


def read_query(name: QueryName, version: CimVersion, versions: Iterator[CimVersion] | None = None) -> str:
    versions = versions or file_cim_versions(version)
    try:
        this_version = next(versions)
    except StopIteration as e:
        raise FileNotFoundError from e

    filename = sparql_folder / this_version / f"{name}.sparql"
    if filename.exists():
        with filename.open() as file:
            return re.sub(CIM_PREFIX[this_version], CIM_PREFIX[version], file.read())
    return read_query(name, version, versions)
