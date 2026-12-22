"""
Adapters between bbconf and the shared embedding client (`EmbedClient`).

Each adapter embeds with one model, either through an HTTP server (the
`embedding_server` config block names the full URL of each model) or in this
process ("local" mode, the default when no URL is set). The same calls work in
both modes, so the rest of bbconf does not care which one it has.

- Text: `embed` and `embed_sparse` for documents (indexing), `forward` and
  `forward_sparse` for search queries.
- Regions: `forward`.

Remote mode imports no model library; local mode imports them when first used.
"""

import logging
import os
import tempfile

import numpy as np
from gtars.models import RegionSet as GRegionSet

from bbconf._vendor.embedclient import (
    EmbedClient,
    EmbedError,
    EmbedInputError,
    EmbedModelMismatch,
)
from bbconf.const import PKG_NAME
from bbconf.exceptions import (
    BedBaseConfError,
    EmbeddingInputError,
    EmbeddingServerError,
)

_LOGGER = logging.getLogger(PKG_NAME)


def _bbconf_error(e: EmbedError) -> BedBaseConfError:
    """
    bbconf's error for one the client raised. A refused input keeps the client's
    status and reason, which name no server address or file path, so callers may
    show the reason to users; anything else is a server problem, for the log.
    """
    if isinstance(e, EmbedInputError):
        return EmbeddingInputError(e.reason, status=e.status)
    return EmbeddingServerError(str(e))


def _file_of(regions: GRegionSet) -> str | None:
    """
    The BED file a RegionSet was read from, if it is still on disk; else None.
    Sending that file skips rewriting the regions (about 3 s per million). It
    holds exactly the set's regions: gtars gives a derived or in-memory set no
    path, and sort(), its only in-place change, does not matter because the
    server parses the file with the same RegionSet, which sorts it the same way.
    """
    try:
        path = regions.path
    except ValueError:  # "RegionSet has no associated path"
        return None
    return path if path and os.path.isfile(path) else None


class _Embedder:
    """One model, served at one base URL or run in this process."""

    label = "embedding"

    def __init__(
        self,
        model: str,
        *,
        kind: str,
        url: str | None = None,
        api_key: str | None = None,
        **client_options,
    ):
        """
        Args:
            model: Model name, as in the `path` block of the config.
            kind: "dense", "sparse" or "region".
            url: Full base URL of the model's server. Without it, the model runs
                in this process.
            api_key: Bearer key for the server; blank or None sends no key.
            **client_options: other `EmbedClient` options, for example the local
                mode's `max_length`, `batch_size`, `threads`, `cache_dir` and
                `local_engine`, or `expected_dtype`.
        """
        self.model = model
        self.dim: int | None = None  # known after a successful check()
        try:
            self.client = EmbedClient(
                model,
                kind=kind,
                url=url,
                api_key=api_key or "",
                mode="remote" if url else "local",
                **client_options,
            )
        except EmbedError as e:
            raise EmbeddingServerError(str(e)) from e

    @property
    def remote(self) -> bool:
        return self.client.mode == "remote"

    @property
    def url(self) -> str:
        return self.client.base_url or "in this process"

    def check(self) -> None:
        """
        Compare the served model with the configured one, and learn the vector size.

        Raises EmbeddingServerError if the server serves another model or speaks
        another API version, or if a model run in this process can not be loaded.
        Any other server problem (unreachable, no such model, rejected key) logs a
        warning and returns, so one bad server does not stop startup; the client
        checks that server again on its first call.
        """
        try:
            info = self.client.check()
        except EmbedError as e:
            if isinstance(e, EmbedModelMismatch) or not self.remote:
                raise EmbeddingServerError(str(e)) from e
            _LOGGER.warning(f"Skipping startup check: {e}")
            return
        self.dim = info.dim
        size = f" ({self.dim}-d)" if self.dim else ""
        _LOGGER.info(f"{self.label}: {self.client.describe()}{size}")


class TextEmbeddingServer(_Embedder):
    """
    Dense or sparse text embeddings. `embed` matches fastembed's
    `TextEmbedding.embed`, and `forward` matches geniml's query2vec. The sparse
    pair, `embed_sparse` and `forward_sparse`, works the same way.
    """

    label = "text embedding"

    def __init__(self, model: str, *, kind: str = "dense", **options):
        super().__init__(model, kind=kind, **options)

    def embed(self, text: str | list[str]) -> list[np.ndarray]:
        """Documents (indexing), with the client's long budget."""
        inputs = [text] if isinstance(text, str) else list(text)
        try:
            vectors = self.client.embed(inputs)
        except EmbedError as e:
            raise _bbconf_error(e) from e
        return [np.asarray(v, dtype=np.float32) for v in vectors]

    def forward(self, query: str) -> np.ndarray:
        """
        One search query, with the client's short query budget (5 s, the server's
        first check included).
        """
        try:
            vector = self.client.embed_query(query)
        except EmbedError as e:
            raise _bbconf_error(e) from e
        return np.asarray(vector, dtype=np.float32)

    def embed_sparse(
        self, text: str | list[str]
    ) -> list[tuple[list[int], list[float]]]:
        """
        Sparse (SPLADE) vectors of documents (indexing), one (indices, values)
        pair per text, with the client's long budget.
        """
        inputs = [text] if isinstance(text, str) else list(text)
        try:
            vectors = self.client.embed_sparse(inputs)
        except EmbedError as e:
            raise _bbconf_error(e) from e
        return [(list(v.indices), list(v.values)) for v in vectors]

    def forward_sparse(self, query: str) -> tuple[list[int], list[float]]:
        """
        Sparse vector of one search query, as (indices, values), with the
        client's short query budget.
        """
        try:
            vector = self.client.embed_sparse_query(query)
        except EmbedError as e:
            raise _bbconf_error(e) from e
        return list(vector.indices), list(vector.values)


class RegionEmbeddingServer(_Embedder):
    """
    Region embeddings. `forward` returns what geniml's `BED2Vec` returns: the
    float32 mean of the region vectors of a BED file.
    """

    label = "region embedding"

    def __init__(self, model: str, **options):
        super().__init__(model, kind="region", **options)

    def forward(self, query: str | GRegionSet) -> np.ndarray:
        """
        A server that has not answered since startup gets the client's 5 s query
        budget to answer first, so BED searches and UMAP placements do not queue
        behind one another while it is down. The file itself gets 60 s. Indexing
        comes through here too and only meets that case when the server was down at
        startup.

        Args:
            query: Path to a BED file (plain or gzipped), or a gtars RegionSet.
        """
        try:
            if not self.remote:
                # the model in this process takes the RegionSet as it is
                vector = self.client.embed_bed(query, pooling="mean")
                return np.asarray(vector, dtype=np.float32)
            path = _file_of(query) if isinstance(query, GRegionSet) else query
            if path is not None:
                vector = self.client.embed_bed(path, pooling="mean", query=True)
            else:
                # the RegionSet's own (sorted) order is what the local model embeds
                with tempfile.TemporaryDirectory(prefix="bbconf-") as tmp:
                    path = os.path.join(tmp, "regions.bed.gz")
                    query.to_bed_gz(path)
                    vector = self.client.embed_bed(path, pooling="mean", query=True)
        except EmbedError as e:
            raise _bbconf_error(e) from e
        return np.asarray(vector, dtype=np.float32)
