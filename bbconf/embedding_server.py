"""
Adapters between bbconf and the shared embedding client (`EmbedClient`).

Each adapter embeds with one model, either through an HTTP server (the
`embedding_server` config block names the full URL of each model) or in this
process ("local" mode, the default when no URL is set). The same calls work in
both modes, so the rest of bbconf does not care which one it has.

- Text (dense and sparse): `embed`, `forward`, `embed_sparse`.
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
    EmbedModelMismatch,
    _local,
)
from bbconf.const import PKG_NAME
from bbconf.exceptions import EmbeddingServerError

_LOGGER = logging.getLogger(PKG_NAME)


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
        warning and returns, so one bad server does not stop startup; calls to
        that server raise EmbeddingServerError.
        """
        try:
            info = self.client.check()
        except EmbedError as e:
            if isinstance(e, EmbedModelMismatch) or not self.remote:
                raise EmbeddingServerError(str(e)) from e
            _LOGGER.warning(f"Skipping startup check: {e}")
            return
        # only the region API reports a version
        version = str(info.raw.get("api_version", "1"))
        if version.split(".")[0] != "1":
            raise EmbeddingServerError(
                f"{self.label} server at {self.url} speaks API version {version}, "
                "expected 1"
            )
        self.dim = info.dim
        size = f" ({self.dim}-d)" if self.dim else ""
        _LOGGER.info(f"{self.label}: {self.client.describe()}{size}")


class TextEmbeddingServer(_Embedder):
    """
    Dense or sparse text embeddings. `embed` matches fastembed's
    `TextEmbedding.embed`, and `forward` matches geniml's query2vec.
    """

    label = "text embedding"

    def __init__(self, model: str, *, kind: str = "dense", **options):
        super().__init__(model, kind=kind, **options)

    def embed(self, text: str | list[str]) -> list[np.ndarray]:
        inputs = [text] if isinstance(text, str) else list(text)
        try:
            vectors = self.client.embed(inputs)
        except EmbedError as e:
            raise EmbeddingServerError(str(e)) from e
        return [np.asarray(v, dtype=np.float32) for v in vectors]

    def forward(self, query: str) -> np.ndarray:
        return self.embed(query)[0]

    def embed_sparse(self, text: str) -> tuple[list[int], list[float]]:
        """Sparse (SPLADE) vector of one text, as (indices, values)."""
        try:
            vector = self.client.embed_sparse([text])[0]
        except EmbedError as e:
            raise EmbeddingServerError(str(e)) from e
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
        Args:
            query: Path to a BED file (plain or gzipped), or a gtars RegionSet.
        """
        try:
            if not self.remote:
                # Call the model directly: the client's per-region Python lists
                # take about 3 KB a region, 3 GB for a BED file of 1M regions.
                regions = query if isinstance(query, GRegionSet) else GRegionSet(query)
                model = _local.load("region", self.model)
                return np.mean(model.encode(regions), axis=0)
            if isinstance(query, GRegionSet):
                # the RegionSet's own (sorted) order is what the local model embeds
                with tempfile.TemporaryDirectory(prefix="bbconf-") as tmp:
                    path = os.path.join(tmp, "regions.bed.gz")
                    query.to_bed_gz(path)
                    vector = self.client.embed_bed(path, pooling="mean")
            else:
                vector = self.client.embed_bed(query, pooling="mean")
        except EmbedError as e:
            raise EmbeddingServerError(str(e)) from e
        return np.asarray(vector, dtype=np.float32)
