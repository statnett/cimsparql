import pytest

from cimsparql.queries import CIM_PREFIX, CimVersion, QueryName, file_cim_versions, read_query


@pytest.mark.parametrize(
    ("version", "file_versions"),
    [
        (CimVersion.cim100, [CimVersion.cim100, CimVersion.cim16, CimVersion.cim15]),
        (CimVersion.cim16, [CimVersion.cim16, CimVersion.cim15]),
        (CimVersion.cim15, [CimVersion.cim15]),
    ],
)
def test_file_cim_version(version: CimVersion, file_versions: list[CimVersion]):
    assert list(file_cim_versions(version)) == file_versions


@pytest.mark.parametrize("cim_version", CimVersion)
def test_all_cimversions_defined_in_prefix(cim_version: CimVersion):
    assert cim_version in CIM_PREFIX


@pytest.mark.parametrize("cim_version", CimVersion)
@pytest.mark.parametrize("query_name", QueryName)
def test_can_read_all_queries_for_all_versions(query_name: QueryName, cim_version: CimVersion):
    assert read_query(query_name, cim_version)
