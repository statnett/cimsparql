import functools
import logging
import os
import re
from collections.abc import Generator
from pathlib import Path

from pyoxigraph import DefaultGraph, Quad, RdfFormat, Store

import tests.t_utils.common as t_common
from cimsparql.adaptions import XmlModelAdaptor
from cimsparql.graphdb import GraphDBClient, RestApi, ServiceConfig, new_repo_blazegraph
from cimsparql.local_client import LocalClient
from cimsparql.model import ModelConfig, SingleClientModel, get_federated_cim_model, get_single_client_model

this_dir = Path(__file__).parent

RDFS_DIR = (
    this_dir.parent.parent / "application-profiles-library" / "CGMES" / "PastReleases" / "v2-4" / "Original" / "RDFS"
)
RDFS_GRAPH = "http://cim-rdfs"

logger = logging.getLogger()


def micro_t1_nl_graphdb() -> t_common.ModelTest:
    repo = os.getenv("GRAPHDB_MICRO_NL_REPO", "abot-micro-nl")
    model = None
    try:
        s_cfg = ServiceConfig(repo=repo, max_delay_seconds=1)
        m_cfg = ModelConfig(system_state_repo=f"repository:{repo}", eq_repo=f"repository:{repo}")
        if os.getenv("GRAPHDB_SERVER"):
            model = get_single_client_model(s_cfg, m_cfg)
    except Exception:
        logger.exception("Failed to get single model")
    return t_common.ModelTest(model, must_run_in_ci=False, cleanup=False)


def split_tpsvssh(fname: Path) -> tuple[str, str]:
    tpsvssh_lines = list[str]()
    remaining_lines = list[str]()

    tpsvssh_contexts = {
        "http://entsoe.eu/CIM/StateVariables/4/1",
        "http://entsoe.eu/CIM/SteadyStateHypothesis/1/1",
        "http://entsoe.eu/CIM/Topology/4/1",
    }

    # Regex extracts the content between < > of the last occurrence on each line
    prog = re.compile(r"<([^>]+)>[^>]+$")
    with fname.open() as infile:
        for line in infile:
            m = prog.search(line)
            if m and m.group(1) in tpsvssh_contexts:
                tpsvssh_lines.append(line)
            else:
                remaining_lines.append(line)
    return "".join(tpsvssh_lines), "".join(remaining_lines)


@functools.lru_cache
def federated_micro_t1() -> t_common.ModelTest:
    model = None
    url = t_common.rdf4j_url()
    if not url:
        return t_common.ModelTest()
    try:
        tpsvssh_client = t_common.init_repo_rdf4j(url, "federated_micro_t1_nl_tpsvssh")
        eq_client = t_common.init_repo_rdf4j(url, "federated_micro_t1_nl_eq")

        adaptor = XmlModelAdaptor.from_folder(this_dir.parent / "data" / "micro")
        adaptor.adapt(eq_client.service_cfg.url)

        logger.info("Number of quads: %d", len(list(adaptor.all_quads())))
        tpsvssh_ctx = adaptor.tpsvssh_contexts()
        tpsvssh = adaptor.nq_bytes(set(tpsvssh_ctx))

        eq_ctx = adaptor.eq_contexts()
        remaining = adaptor.nq_bytes(set(eq_ctx))

        logger.info("Federated micro model stats: EQ bytes: %d, TP/SH/SSH bytes: %d", len(remaining), len(tpsvssh))
        tpsvssh_client.upload_rdf(tpsvssh, "n-quads")
        eq_client.upload_rdf(remaining, "n-quads")
        upload_rdfs(eq_client)

        m_cfg = ModelConfig(
            system_state_repo=tpsvssh_client.service_cfg.url + ",infer=false",
            eq_repo=eq_client.service_cfg.url + ",infer=false",
        )
        model = get_federated_cim_model(eq_client, tpsvssh_client, m_cfg)
    except Exception:
        logger.exception("Failed to get federated cim model")
    return t_common.ModelTest(model, name="micro-federated")


def rdfs_files() -> Generator[Path]:
    return RDFS_DIR.glob("EquipmentProfileCoreOperation*.rdf")


def upload_rdfs(client: GraphDBClient, graph: str = RDFS_GRAPH) -> None:
    for f in rdfs_files():
        client.upload_rdf(f, "rdf/xml", {"context": f"<{graph}>"})


def load_rdfs(store: Store) -> None:
    for f in rdfs_files():
        store.load(path=f, format=RdfFormat.RDF_XML, to_graph=DefaultGraph())


def upload_micro_model(client: GraphDBClient) -> None:
    adaptor = XmlModelAdaptor.from_folder(this_dir.parent / "data" / "micro")
    adaptor.adapt(client.service_cfg.url)
    graph = "<http://mygraph.com/demo/1/1>"
    client.upload_rdf(adaptor.nq_bytes(), "n-quads", {"context": graph})


@functools.lru_cache
def micro_t1_nl() -> t_common.ModelTest:
    """Micro model in RDF4J. It is cached, so multiple calls with the same url returns the same model."""
    model = None
    try:
        if url := t_common.rdf4j_url():
            client = t_common.init_repo_rdf4j(url, "micro_t1_nl")
            upload_micro_model(client)
            upload_rdfs(client)
            model = SingleClientModel(client)
        else:
            return t_common.ModelTest()
    except Exception:
        logger.exception("Failed to get single client model")
    return t_common.ModelTest(model, name="micro-combined")


@functools.lru_cache
def small_grid_model(url: str, api: RestApi) -> t_common.ModelTest:
    def bg_http(url: str, name: str) -> GraphDBClient:
        return new_repo_blazegraph(url, name, "http")

    model = None
    test_folder = Path(__file__).parent.parent / "data" / "small"
    try:
        init_func = t_common.init_repo_rdf4j if api == RestApi.RDF4J else bg_http
        eq_client = init_func(url, "smallgrid_eq")
        adaptor = XmlModelAdaptor.from_folder(test_folder)
        adaptor.adapt(eq_client.service_cfg.url)
        tpsvssh_client = init_func(url, "smallgrid_tpsvssh")
        tpsvssh_ctx = set(adaptor.tpsvssh_contexts())
        tpsvssh_client.upload_rdf(adaptor.nq_bytes(tpsvssh_ctx), "n-quads")

        remaining = adaptor.nq_bytes({ctx for ctx in adaptor.contexts() if ctx not in tpsvssh_ctx})

        eq_client.upload_rdf(remaining, "n-quads")

        m_cfg = ModelConfig(
            system_state_repo=tpsvssh_client.service_cfg.url,
            eq_repo=eq_client.service_cfg.url,
        )
        model = get_federated_cim_model(eq_client, tpsvssh_client, m_cfg)
    except Exception:
        logger.exception("Failed to get federated model")
    return t_common.ModelTest(model, name="small-grid-federated")


@functools.lru_cache
def pyoxigraph_model(model_kind: str) -> t_common.ModelTest:
    eq_graph = "http://EQ-model"

    test_folder = Path(__file__).parent.parent / "data" / model_kind
    adaptor = XmlModelAdaptor.from_folder(test_folder)
    adaptor.adapt(eq_graph)

    store = Store()

    # Add tpsvssh context to the default graph
    for quad in adaptor.all_quads():
        store.add(Quad(quad.subject, quad.predicate, quad.object, DefaultGraph()))

    load_rdfs(store)

    # Create a client where 'SERVICE <IRI>' will be stripped from queries
    client = LocalClient(store=store, strip_service_specifier=True)
    model = SingleClientModel(client)
    return t_common.ModelTest(model=model, name=f"pyoxigraph-{model_kind}", cleanup=False)


def micro_models() -> list[t_common.ModelTest]:
    return [micro_t1_nl(), federated_micro_t1(), pyoxigraph_model("micro")]


def smallgrid_models() -> list[t_common.ModelTest]:
    if url := t_common.rdf4j_url():
        rdfj4_model = small_grid_model(url, RestApi.RDF4J)
        return [rdfj4_model]
    return []
