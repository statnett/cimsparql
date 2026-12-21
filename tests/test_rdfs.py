import logging
from json import dumps
from pathlib import Path

import pytest
from pyoxigraph import QuerySolutions, RdfFormat, Store, Variable

from cimsparql.templates import TYPE_MAPPER_QUERY

logger = logging.getLogger(__name__)

root = Path(__file__).parent.parent

library = root / "application-profiles-library" / "CGMES"


@pytest.mark.skipif(not library.exists(), reason="Must populate CGMES profiles")
def test_make_cim_types_json():
    store = Store()
    for profiles in {
        library / "PastReleases" / "v2-4" / "Original" / "RDFS",
        library / "CurrentRelease" / "RDFS",
    }:
        for file in profiles.glob("*.rdf"):
            with file.open() as rdf_file:
                store.bulk_load(rdf_file.read(), format=RdfFormat.RDF_XML)
    result = store.query(TYPE_MAPPER_QUERY.safe_substitute())
    assert isinstance(result, QuerySolutions)
    cim_types = {data[Variable("sparql_type")].value: data[Variable("range")].value for data in result}
    with (root / "src" / "pkg_data" / "cim_types.json").open("w") as file:
        file.write(dumps(cim_types, sort_keys=True, indent=2) + "\n")
