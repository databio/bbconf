"""
Tests for the embedding adapters (bbconf.embedding_server), with fake servers
(httpx.MockTransport), so no live server, database, or model is needed. The
client itself (bbconf/_vendor/embedclient) is tested where it is developed.
"""

import gzip
import json
import os
import subprocess
import sys
from types import SimpleNamespace

import httpx
import numpy as np
import pytest
from gtars.models import RegionSet as GRegionSet

from bbconf._vendor import embedclient
from bbconf._vendor.embedclient import _client
from bbconf.config_parser.bedbaseconfig import BedBaseConfig
from bbconf.config_parser.models import ConfigEmbeddingServer
from bbconf.embedding_server import RegionEmbeddingServer, TextEmbeddingServer
from bbconf.exceptions import EmbeddingInputError, EmbeddingServerError
from bbconf.modules.bedfiles import BedAgentBedFile

from .conftest import DATA_PATH

BED_FILE = os.path.join(DATA_PATH, "files", "bbad85f21962bb8d972444f7f9a3a932.bed.gz")
TEXT_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
SPARSE_MODEL = "prithivida/Splade_PP_en_v2"
REGION_MODEL = "databio/r2v-encode-hg38"


@pytest.fixture(autouse=True)
def fresh_client(monkeypatch):
    """No shared connections between tests, and no real waiting."""
    embedclient.reset_connections()
    clock = [0.0]

    def sleep(seconds):
        clock[0] += seconds

    def monotonic():
        clock[0] += 0.001
        return clock[0]

    monkeypatch.setattr(_client, "_sleep", sleep)
    monkeypatch.setattr(_client, "_monotonic", monotonic)
    yield
    monkeypatch.setattr(_client, "_TRANSPORT", None)
    embedclient.reset_connections()


def use(**servers):
    """Make every client talk to these fake servers, by host name."""

    def route(request: httpx.Request) -> httpx.Response:
        return servers[request.url.host](request)

    _client._TRANSPORT = httpx.MockTransport(route)
    embedclient.reset_connections()


def fake_tei(model_id=TEXT_MODEL, pooling="mean", dim=4, **info_extra):
    """A TEI server. Returns its handler and the requests it saw."""
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/info":
            info = {
                "model_id": model_id,
                "model_type": {"embedding": {"pooling": pooling}},
                **info_extra,
            }
            return httpx.Response(200, json=info)
        inputs = json.loads(request.content)["inputs"]
        if request.url.path == "/embed":
            return httpx.Response(200, json=[[0.5] * dim for _ in inputs])
        if request.url.path == "/embed_sparse":
            sparse = [{"index": 42, "value": 1.5}, {"index": 7, "value": 0.25}]
            return httpx.Response(200, json=[sparse for _ in inputs])
        return httpx.Response(
            404, json={"error": "no route", "error_type": "Validation"}
        )

    return handler, seen


def fake_region_server(model_id=REGION_MODEL, dim=3, api_version="1"):
    """A region embedding API server. Returns its handler and the requests it saw."""
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/info":
            info = {
                "api_version": api_version,
                "model_id": model_id,
                "model_type": "region2vec",
                "embedding_dim": dim,
            }
            return httpx.Response(200, json=info)
        if request.url.path == "/embed_bed":
            if not request.content:
                return httpx.Response(
                    400, json={"error": "no regions", "error_type": "Empty"}
                )
            body = {
                "embeddings": [[0.1] * dim],
                "n_regions": 1,
                "n_tokens": 1,
                "n_unmatched": 0,
            }
            return httpx.Response(200, json=body)
        return httpx.Response(404)

    return handler, seen


def unreachable(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused", request=request)


def test_text_embed():
    handler, seen = fake_tei()
    use(tei=handler)
    server = TextEmbeddingServer(TEXT_MODEL, url="http://tei/", api_key="secret")

    vectors = server.embed("a query")  # used like fastembed's embed()
    assert len(vectors) == 1 and vectors[0].dtype == np.float32
    assert server.forward("a query").shape == (4,)
    assert len(server.embed(["a", "b"])) == 2
    assert seen[-1].headers["Authorization"] == "Bearer secret"
    assert seen[-1].url.path == "/embed"


def test_sparse_embed_is_sorted_by_index():
    handler, seen = fake_tei(model_id=SPARSE_MODEL, pooling="splade")
    use(tei=handler)
    server = TextEmbeddingServer(SPARSE_MODEL, kind="sparse", url="http://tei")
    assert server.forward_sparse("a query") == ([7, 42], [0.25, 1.5])
    assert server.embed_sparse(["a", "b"]) == [([7, 42], [0.25, 1.5])] * 2
    assert seen[-1].url.path == "/embed_sparse"
    assert "Authorization" not in seen[-1].headers


def test_region_embed_file_and_region_set():
    handler, seen = fake_region_server()
    use(regions=handler)
    server = RegionEmbeddingServer(REGION_MODEL, url="http://regions")

    vector = server.forward(BED_FILE)
    assert vector.dtype == np.float32 and vector.shape == (3,)
    request = seen[-1]
    assert request.url.path == "/embed_bed"
    assert request.url.params["pooling"] == "mean"
    assert "Authorization" not in request.headers

    # a RegionSet read from a file is sent as that file, unchanged
    server.forward(GRegionSet(BED_FILE))
    with open(BED_FILE, "rb") as f:
        assert seen[-1].content == f.read()

    # a RegionSet built in memory is sent as the same regions, gzipped
    server.forward(GRegionSet.from_regions(list(GRegionSet(BED_FILE))))
    sent = gzip.decompress(seen[-1].content).decode().splitlines()
    assert len(sent) == len(gzip.open(BED_FILE, "rt").read().splitlines())


def test_region_set_is_sent_in_its_own_order(tmp_path):
    # The local model embeds a RegionSet in its own order. A set built in memory
    # has no file to send, so its regions are written out in that order, which
    # is what makes the remote vector equal the local one bit for bit. (A set
    # read from a file is sent as the file: the server parses it the same way.)
    path = tmp_path / "unsorted.bed"
    path.write_text("chr2\t100\t200\nchr1\t500\t600\nchr1\t100\t250\nchr10\t5\t9\n")
    region_set = GRegionSet.from_regions(list(GRegionSet(str(path))))
    handler, seen = fake_region_server()
    use(regions=handler)
    RegionEmbeddingServer(REGION_MODEL, url="http://regions").forward(region_set)

    lines = gzip.decompress(seen[-1].content).decode().splitlines()
    sent = [(c, int(s), int(e)) for c, s, e, *_ in (x.split("\t") for x in lines)]
    assert sent == [(r.chr, r.start, r.end) for r in region_set]
    assert sent == [
        ("chr1", 100, 250),
        ("chr1", 500, 600),
        ("chr10", 5, 9),
        ("chr2", 100, 200),
    ]


REFUSAL = (
    "region 5 (chr1:0-248956422) overlaps 70000 universe regions; the limit is 65536"
)


def refuses(handler, route, status, error):
    """This server, except that `route` refuses every input with `status`."""

    def refusing(request: httpx.Request) -> httpx.Response:
        if request.url.path == route:
            return httpx.Response(
                status, json={"error": error, "error_type": "Validation"}
            )
        return handler(request)

    return refusing


@pytest.mark.parametrize("status", [400, 413, 422])
def test_refused_input_is_embedding_input_error(status, tmp_path):
    # The client's status and reason pass through; neither names the server's address.
    region_handler, _ = fake_region_server()
    tei_handler, _ = fake_tei()
    use(
        regions=refuses(region_handler, "/embed_bed", status, REFUSAL),
        tei=refuses(tei_handler, "/embed", 413, "batch size 2 > maximum 1"),
    )
    server = RegionEmbeddingServer(REGION_MODEL, url="http://regions")
    with pytest.raises(EmbeddingInputError) as e:
        server.forward(BED_FILE)
    assert (e.value.status, e.value.reason) == (status, REFUSAL)
    assert str(e.value) == REFUSAL and "http://" not in str(e.value)
    assert not isinstance(e.value, EmbeddingServerError)

    with pytest.raises(EmbeddingInputError) as e:
        TextEmbeddingServer(TEXT_MODEL, url="http://tei").embed("x")
    assert e.value.status == 413

    # refused by the client, before sending
    empty = tmp_path / "empty.bed"
    empty.write_text("")
    with pytest.raises(EmbeddingInputError) as e:
        server.forward(str(empty))
    assert e.value.status is None and "empty" in e.value.reason

    with pytest.raises(EmbeddingInputError) as e:
        server.forward(str(tmp_path / "missing.bed"))
    assert e.value.status is None and str(tmp_path) not in str(e.value)


def switchable(handler, up, name):
    """This server while up[name] is true; refuses connections while it is false."""

    def maybe(request: httpx.Request) -> httpx.Response:
        return handler(request) if up[name] else unreachable(request)

    return maybe


@pytest.mark.parametrize("down", ["dense", "sparse"])
def test_search_queries_fail_fast_but_indexing_waits(down):
    up = {"dense": True, "sparse": True}
    use(
        dense=switchable(fake_tei()[0], up, "dense"),
        sparse=switchable(
            fake_tei(model_id=SPARSE_MODEL, pooling="splade")[0], up, "sparse"
        ),
    )
    dense = TextEmbeddingServer(TEXT_MODEL, url="http://dense")
    sparse = TextEmbeddingServer(SPARSE_MODEL, kind="sparse", url="http://sparse")
    dense.check()
    sparse.check()
    bed_agent = object.__new__(BedAgentBedFile)
    bed_agent.config = SimpleNamespace(
        dense_encoder=dense,
        sparse_encoder=sparse,
        qdrant_client=SimpleNamespace(
            query_points=lambda **k: SimpleNamespace(points=[])
        ),
        config=SimpleNamespace(qdrant=SimpleNamespace(hybrid_collection="h")),
    )
    up[down] = False

    start = _client._monotonic()
    with pytest.raises(EmbeddingServerError):
        bed_agent.hybrid_search("liver", with_metadata=False)
    assert _client._monotonic() - start < 5

    index = dense.embed if down == "dense" else sparse.embed_sparse
    start = _client._monotonic()
    with pytest.raises(EmbeddingServerError):
        index("doc")
    assert _client._monotonic() - start > 5


@pytest.mark.parametrize("kind", ["text", "region"])
def test_server_down_at_startup_fails_a_query_within_5_seconds(kind):
    up = {"tei": False, "regions": False}
    use(
        tei=switchable(fake_tei()[0], up, "tei"),
        regions=switchable(fake_region_server()[0], up, "regions"),
    )
    if kind == "text":
        server = TextEmbeddingServer(TEXT_MODEL, url="http://tei")
        query, shape = (lambda: server.forward("q")), (4,)
    else:
        server = RegionEmbeddingServer(REGION_MODEL, url="http://regions")
        query, shape = (lambda: server.forward(BED_FILE)), (3,)
    server.check()  # warns; startup goes on
    start = _client._monotonic()
    with pytest.raises(EmbeddingServerError):
        query()
    assert _client._monotonic() - start < 5  # the 10 s /info budget would give about 9
    up.update(tei=True, regions=True)  # the server is back, no restart
    assert query().shape == shape


def test_check_learns_dim():
    handler, _ = fake_tei(dim=4)
    use(tei=handler)
    text = TextEmbeddingServer(TEXT_MODEL, url="http://tei")
    text.check()
    assert text.dim == 4

    handler, _ = fake_tei(model_id=SPARSE_MODEL, pooling="splade")
    use(tei=handler)
    sparse = TextEmbeddingServer(SPARSE_MODEL, kind="sparse", url="http://tei")
    sparse.check()
    assert sparse.dim is None

    handler, _ = fake_region_server(dim=100)
    use(regions=handler)
    region = RegionEmbeddingServer(REGION_MODEL, url="http://regions")
    region.check()
    assert region.dim == 100


def test_deployed_servers_pass_the_check():
    # a float32 MiniLM server that truncates at 256 tokens, and an int8 SPLADE one
    handler, _ = fake_tei(
        served_model_name="all-MiniLM-L6-v2",
        model_dtype="float32",
        max_input_length=256,
    )
    use(tei=handler)
    TextEmbeddingServer(TEXT_MODEL, url="http://tei").check()

    handler, _ = fake_tei(
        model_id=SPARSE_MODEL,
        pooling="splade",
        served_model_name="splade-pp-en-v2-int8",
        model_dtype="int8",
    )
    use(tei=handler)
    cfg = object.__new__(BedBaseConfig)
    cfg._servers = ConfigEmbeddingServer(sparse_url="http://tei")
    cfg._config = SimpleNamespace(path=SimpleNamespace(sparse_model=SPARSE_MODEL))
    assert cfg._init_sparce_model() is not None
    # the dense model is still held to float32
    with pytest.raises(EmbeddingServerError, match="int8"):
        TextEmbeddingServer(SPARSE_MODEL, kind="sparse", url="http://tei").check()


def test_check_model_mismatch_raises():
    handler, _ = fake_tei(model_id="BAAI/bge-small-en-v1.5")
    use(tei=handler)
    with pytest.raises(EmbeddingServerError, match="bge-small"):
        TextEmbeddingServer(TEXT_MODEL, url="http://tei").check()

    handler, _ = fake_region_server(model_id="databio/other-model")
    use(regions=handler)
    with pytest.raises(EmbeddingServerError, match="other-model"):
        RegionEmbeddingServer(REGION_MODEL, url="http://regions").check()

    handler, _ = fake_region_server(api_version="2.0")
    use(regions=handler)
    with pytest.raises(EmbeddingServerError, match="version 2.0"):
        RegionEmbeddingServer(REGION_MODEL, url="http://regions").check()


def answers(status):
    """A server that answers every request with this error status."""
    return lambda request: httpx.Response(
        status, json={"error": "no", "error_type": "Validation"}
    )


@pytest.mark.parametrize(
    "handler, reason",
    [(unreachable, "unreachable"), (answers(404), "404"), (answers(401), "401")],
)
def test_server_problem_does_not_stop_startup(handler, reason, caplog):
    use(tei=handler, regions=handler)
    collection = SimpleNamespace(
        config=SimpleNamespace(
            params=SimpleNamespace(vectors={"dense": SimpleNamespace(size=384)})
        )
    )
    cfg = object.__new__(BedBaseConfig)
    cfg._servers = ConfigEmbeddingServer(
        text_url="http://tei", region_url="http://regions", api_key="k"
    )
    cfg._config = SimpleNamespace(
        path=SimpleNamespace(text2vec=TEXT_MODEL, region2vec=REGION_MODEL),
        qdrant=SimpleNamespace(
            hybrid_collection="h", text_collection=None, file_collection="bedbase"
        ),
    )
    cfg.qdrant_client = SimpleNamespace(
        get_collection=lambda collection_name: collection
    )
    cfg.dense_encoder = cfg._init_dense_encoder()
    cfg.r2v_encoder = cfg._init_r2v_encoder()
    cfg._check_server_dims()
    assert cfg._text_dim() == 384  # from the collection, not the server
    assert reason in caplog.text
    with pytest.raises(EmbeddingServerError, match=reason):
        cfg.dense_encoder.embed("a query")
    with pytest.raises(EmbeddingServerError, match=reason):
        cfg.r2v_encoder.forward(BED_FILE)


def test_missing_local_library_is_not_skipped(monkeypatch):
    # Without its library the sparse encoder is None, so search uses the dense
    # vectors alone. An encoder that fails on every call would break search.
    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    cfg = object.__new__(BedBaseConfig)
    cfg._servers = ConfigEmbeddingServer()
    cfg._config = SimpleNamespace(path=SimpleNamespace(sparse_model="not/loaded"))
    with pytest.warns(UserWarning, match="SparseEncoder"):
        assert cfg._init_sparce_model() is None


def test_qdrant_dim_mismatch_raises():
    handler, _ = fake_region_server(dim=3)
    use(regions=handler)
    region = RegionEmbeddingServer(REGION_MODEL, url="http://regions")
    region.check()
    collection = SimpleNamespace(
        config=SimpleNamespace(
            params=SimpleNamespace(vectors=SimpleNamespace(size=100))
        )
    )
    cfg = object.__new__(BedBaseConfig)
    cfg.dense_encoder, cfg.r2v_encoder = None, region
    cfg.qdrant_client = SimpleNamespace(
        get_collection=lambda collection_name: collection
    )
    cfg._config = SimpleNamespace(
        qdrant=SimpleNamespace(
            hybrid_collection="h", text_collection=None, file_collection="bedbase"
        )
    )
    with pytest.raises(EmbeddingServerError, match="3-d .* 100-d"):
        cfg._check_server_dims()


def test_bedfile_uses_servers():
    region_handler, _ = fake_region_server()
    tei_handler, _ = fake_tei(model_id=SPARSE_MODEL, pooling="splade")
    use(regions=region_handler, tei=tei_handler)
    bed_agent = object.__new__(BedAgentBedFile)
    bed_agent.config = SimpleNamespace(
        qdrant_file_backend=object(),
        r2v_encoder=RegionEmbeddingServer(REGION_MODEL, url="http://regions"),
        sparse_encoder=TextEmbeddingServer(
            SPARSE_MODEL, kind="sparse", url="http://tei"
        ),
    )
    assert bed_agent._embed_file(BED_FILE).shape == (1, 3)
    sparse = bed_agent._embed_sparse("a query")
    assert sparse.indices == [7, 42] and sparse.values == [0.25, 1.5]


def test_config_blanks_are_unset():
    cfg = ConfigEmbeddingServer(
        text_url="",
        sparse_url="$SPARSE_URL",
        region_url="http://regions",
        api_key="$KEY",
    )
    assert cfg.text_url is None and cfg.sparse_url is None and cfg.api_key is None
    assert cfg.region_url == "http://regions"
    assert ConfigEmbeddingServer().region_url is None
    assert (
        ConfigEmbeddingServer(text_max_input_length="$LIMIT").text_max_input_length
        is None
    )
    assert (
        ConfigEmbeddingServer(text_max_input_length="512").text_max_input_length == 512
    )


def test_text_limit_setting_accepts_a_model_with_another_limit():
    handler, _ = fake_tei(max_input_length=512)
    use(tei=handler)
    cfg = object.__new__(BedBaseConfig)
    cfg._config = SimpleNamespace(path=SimpleNamespace(text2vec=TEXT_MODEL))
    cfg._servers = ConfigEmbeddingServer(text_url="http://tei", api_key="k")
    with pytest.raises(EmbeddingServerError, match="512"):
        cfg._init_dense_encoder()
    cfg._servers = ConfigEmbeddingServer(
        text_url="http://tei", api_key="k", text_max_input_length=512
    )
    assert cfg._init_dense_encoder().embed("a")[0].shape == (4,)


def test_remote_mode_imports_no_model_libraries():
    code = """
import sys
from bbconf.bbagent import BedBaseAgent
from bbconf.embedding_server import RegionEmbeddingServer, TextEmbeddingServer
TextEmbeddingServer("m", url="http://tei"), RegionEmbeddingServer("m", url="http://r")
heavy = ("torch", "sentence_transformers", "geniml.region2vec")
print([m for m in heavy if m in sys.modules])
"""
    out = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip() == "[]"


def _local_model_available(load) -> bool:
    try:
        load()
        return True
    except Exception:
        return False


def test_local_vectors_are_what_the_models_make(tmp_path):
    """
    The in-process path through the client gives the vectors the models give when
    called directly, as bbconf did before: fastembed dense, sentence-transformers
    SparseEncoder sparse, and the float32 mean of Region2VecExModel's vectors.
    """
    fastembed = pytest.importorskip("fastembed")
    sentence_transformers = pytest.importorskip("sentence_transformers")
    region2vec = pytest.importorskip("geniml.region2vec.main")
    if not _local_model_available(lambda: fastembed.TextEmbedding(TEXT_MODEL)):
        pytest.skip("the text model is not available")
    if not _local_model_available(
        lambda: sentence_transformers.SparseEncoder(SPARSE_MODEL)
    ):
        pytest.skip("the sparse model is not available")
    if not _local_model_available(lambda: region2vec.Region2VecExModel(REGION_MODEL)):
        pytest.skip("the region model is not available")

    text = "H3K27ac ChIP-seq in K562 cells with a long description " * 10
    dense = TextEmbeddingServer(TEXT_MODEL)
    assert dense.embed(text)[0].tolist() == list(
        list(fastembed.TextEmbedding(TEXT_MODEL).embed(text))[0]
    )

    sparse = TextEmbeddingServer(
        SPARSE_MODEL, kind="sparse", local_engine="sentence-transformers"
    )
    direct = sentence_transformers.SparseEncoder(SPARSE_MODEL).encode(text).coalesce()
    assert sparse.embed_sparse(text) == [
        (direct.indices().tolist()[0], direct.values().tolist())
    ]

    unsorted = tmp_path / "unsorted.bed"
    unsorted.write_text("chr2\t100\t900\nchr1\t500\t1200\nchr1\t100\t650\n")
    model = region2vec.Region2VecExModel(REGION_MODEL)
    region = RegionEmbeddingServer(REGION_MODEL)
    for query in (BED_FILE, str(unsorted), GRegionSet(str(unsorted))):
        regions = query if isinstance(query, GRegionSet) else GRegionSet(query)
        expected = np.mean(model.encode(regions), axis=0)
        got = region.forward(query)
        assert got.dtype == expected.dtype
        assert np.array_equal(got, expected)
