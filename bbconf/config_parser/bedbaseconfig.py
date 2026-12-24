from __future__ import annotations

import logging
import os
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import boto3
import qdrant_client
import s3fs
import yacman
import zarr
from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, EndpointConnectionError
from geniml.search import BED2BEDSearchInterface
from geniml.search.backends import QdrantBackend
from qdrant_client import QdrantClient, models
from zarr import Group as Z_GROUP

from bbconf.config_parser.const import (
    S3_BEDSET_PATH_FOLDER,
    S3_FILE_PATH_FOLDER,
    S3_PLOTS_PATH_FOLDER,
)
from bbconf.config_parser.models import ConfigEmbeddingServer, ConfigFile
from bbconf.const import PKG_NAME, ZARR_TOKENIZED_FOLDER
from bbconf.db_utils import BaseEngine
from bbconf.embedding_server import RegionEmbeddingServer, TextEmbeddingServer
from bbconf.exceptions import (
    BadAccessMethodError,
    BedBaseConfError,
    BedbaseS3ConnectionError,
    EmbeddingServerError,
)
from bbconf.helpers import get_absolute_path, get_bedbase_cfg
from bbconf.models.base_models import FileModel
from bbconf.models.bed_models import BedFiles, BedPlots
from bbconf.models.bedset_models import BedSetPlots
from bbconf.models.drs_models import AccessMethod, AccessURL

if TYPE_CHECKING:
    # Both are imported only when configured: umap takes ~160 MB of memory
    from geniml.search.interfaces import BiVectorSearchInterface
    from umap import UMAP

_LOGGER = logging.getLogger(PKG_NAME)


class BedBaseConfig:
    """
    Class to handle BEDbase configuration file and create objects for different modules.
    """

    def __init__(self, config: Path | str, init_ml: bool = True):
        """
        Initialize BedBaseConfig object.

        Args:
            config: Path to the configuration file.
            init_ml: Initialize machine learning models used for search.
        """

        self.cfg_path = get_bedbase_cfg(config)
        self._config = self._read_config_file(self.cfg_path)
        self._db_engine = self._init_db_engine()
        self._servers = self._config.embedding_server or ConfigEmbeddingServer()

        try:
            self.qdrant_client: QdrantClient | None = self._init_qdrant_client()
        except Exception as err:
            _LOGGER.error(
                f"Unable to create Qdrant client. Skipping ML model initialization. Error: {err}"
            )
            self.qdrant_client = None
            init_ml = False

        if init_ml:
            self.dense_encoder: TextEmbeddingServer = self._init_dense_encoder()
            self.sparse_encoder: TextEmbeddingServer | None = self._init_sparce_model()
            # off unless path.umap_model is set
            self.umap_encoder: UMAP | None = self._init_umap_model()
            self.r2v_encoder: RegionEmbeddingServer | None = self._init_r2v_encoder()
            self._check_server_dims()
            text_dim = self._text_dim()

            self._init_qdrant_hybrid(
                qdrant_cl=self.qdrant_client,
                dimensions=text_dim,
            )

            self.qdrant_file_backend: QdrantBackend | None = (
                self._init_qdrant_file_backend(qdrant_cl=self.qdrant_client)
            )

            self.b2b_search_interface = self._init_b2b_search_interface(
                qdrant_file_backend=self.qdrant_file_backend,
                region_encoder=self.r2v_encoder,
            )

            # bi-vector text search: off unless qdrant.text_collection is set
            self._qdrant_text_backend: QdrantBackend | None = (
                self._init_qdrant_text_backend(
                    qdrant_cl=self.qdrant_client,
                    dimensions=text_dim,
                )
            )
            self.bivec_search_interface: BiVectorSearchInterface | None = (
                self._init_bivec_interface(
                    qdrant_file_backend=self.qdrant_file_backend,
                    qdrant_text_backend=self._qdrant_text_backend,
                    text_encoder=self.dense_encoder,
                )
            )
        else:
            _LOGGER.info(
                "Skipping initialization of ML models, init_ml parameter set to False."
            )
            self.dense_encoder = None
            self.sparse_encoder = None
            self.umap_encoder = None
            self.r2v_encoder = None
            self.qdrant_file_backend = None
            self._qdrant_text_backend = None
            self.b2b_search_interface = None
            self.bivec_search_interface = None

        self._boto3_client = self._init_boto3_client()

    @staticmethod
    def _read_config_file(config_path: str) -> ConfigFile:
        """
        Read configuration file and insert default values if not set.

        Args:
            config_path: Configuration file path.

        Returns:
            Parsed ConfigFile object.
        """

        _config = yacman.YAMLConfigManager.from_yaml_file(filepath=config_path).exp
        return ConfigFile(**_config)

    @property
    def config(self) -> ConfigFile:
        """
        Get configuration.

        Returns:
            Configuration object.
        """
        return self._config

    @property
    def db_engine(self) -> BaseEngine:
        """
        Get database engine.

        Returns:
            Database engine.
        """
        return self._db_engine

    @property
    def boto3_client(self) -> boto3.client:
        """
        Get boto3 client.

        Returns:
            Boto3 client.
        """
        return self._boto3_client

    @property
    def zarr_root(self) -> Z_GROUP | None:
        """
        Get zarr root object (Group).

        Returns:
            Zarr root group object.
        """

        try:
            s3fc_obj = s3fs.S3FileSystem(
                endpoint_url=self._config.s3.endpoint_url,
                key=self._config.s3.aws_access_key_id,
                secret=self._config.s3.aws_secret_access_key,
            )
        except BotoCoreError as e:
            _LOGGER.error(f"Error in creating s3fs object: {e}")
            warnings.warn(f"Error in creating s3fs object: {e}", UserWarning)
            return None

        s3_path = f"s3://{self._config.s3.bucket}/{ZARR_TOKENIZED_FOLDER}"

        zarr_store = s3fs.S3Map(
            root=s3_path, s3=s3fc_obj, check=False, create=self._config.s3.modify_access
        )
        cache = zarr.LRUStoreCache(zarr_store, max_size=2**28)

        return zarr.group(store=cache, overwrite=False)

    def _init_db_engine(self) -> BaseEngine:
        """
        Create database engine object using credentials provided in config file
        """

        _LOGGER.info("Initializing database engine...")
        return BaseEngine(
            host=self._config.database.host,
            port=self._config.database.port,
            database=self._config.database.database,
            user=self._config.database.user,
            password=self._config.database.password,
            drivername=f"{self._config.database.dialect}+{self._config.database.driver}",
            run_migrations=self._config.database.run_migrations,
            statement_timeout_seconds=self._config.database.statement_timeout_seconds,
        )

    def _init_qdrant_client(self) -> QdrantClient:
        """
        Create qdrant client object using credentials provided in config file
        """

        _LOGGER.info("Initializing qdrant client...")

        try:
            qdrant_cl = QdrantClient(
                url=self.config.qdrant.host,
                port=self.config.qdrant.port,
                api_key=self.config.qdrant.api_key,
            )

        except qdrant_client.http.exceptions.ResponseHandlingException as err:
            raise BedBaseConfError(
                f"Error in Connection to qdrant! skipping... Error: {err}"
            )

        return qdrant_cl

    def _init_qdrant_file_backend(
        self, qdrant_cl: QdrantClient
    ) -> QdrantBackend | None:
        """
        Create the Qdrant backend for BED file (region) vectors.

        Args:
            qdrant_cl: QdrantClient object.

        Returns:
            QdrantBackend or None
        """

        _LOGGER.info("Initializing qdrant file backend...")

        if not isinstance(qdrant_cl, QdrantClient):
            _LOGGER.error(
                "Unable to create Qdrant file collection, qdrant client is None."
            )
            return None

        try:
            return QdrantBackend(
                qdrant_client=qdrant_cl,
                collection=self.config.qdrant.file_collection,
            )
        except Exception as e:
            _LOGGER.error(f"Unable to create Qdrant collection: {e}")
            return None

    def _init_qdrant_text_backend(
        self, qdrant_cl: QdrantClient, dimensions: int | None
    ) -> QdrantBackend | None:
        """
        Create the Qdrant backend for the text vectors of bi-vector search.

        Args:
            qdrant_cl: QdrantClient object.
            dimensions: Size of the text embedding vectors.

        Returns:
            QdrantBackend, or None if qdrant.text_collection is not set.
        """
        collection = self.config.qdrant.text_collection
        if not collection:
            return None

        _LOGGER.info("Initializing qdrant bivec text backend...")

        if not isinstance(qdrant_cl, QdrantClient):
            _LOGGER.error(
                "Unable to create Qdrant bivec text collection, qdrant client is None."
            )
            return None

        try:
            return QdrantBackend(
                qdrant_client=qdrant_cl,
                dim=dimensions,
                collection=collection,
            )
        except Exception as e:
            _LOGGER.error(f"Unable to create Qdrant collection: {e}")
            return None

    def _init_qdrant_hybrid(
        self, qdrant_cl: QdrantClient, dimensions: int | None
    ) -> None:
        """
        Create qdrant client with sparse and text embedding object using credentials provided in config file.

        Args:
            qdrant_cl: QdrantClient object.
            dimensions: Size of the dense text embedding vectors.

        Returns:
            None, Initializes or creates the hybrid collection on the provided QdrantClient.
        """

        _LOGGER.info("Initializing qdrant sparse collection...")

        if not isinstance(qdrant_cl, QdrantClient):
            _LOGGER.error(
                "Unable to create Qdrant hybrid collection, qdrant client is None."
            )
            return None

        collection_name = self.config.qdrant.hybrid_collection

        try:
            if not qdrant_cl.collection_exists(collection_name):
                _LOGGER.info(
                    "Collection 'bedbase_query_search' does not exist, creating it."
                )

                qdrant_cl.create_collection(
                    collection_name=collection_name,
                    vectors_config={
                        "dense": models.VectorParams(
                            size=dimensions, distance=models.Distance.COSINE
                        ),
                    },
                    sparse_vectors_config={
                        "sparse": models.SparseVectorParams(
                            index=models.SparseIndexParams(
                                on_disk=False,
                            )
                        )
                    },
                    quantization_config=models.ScalarQuantization(
                        scalar=models.ScalarQuantizationConfig(
                            type=models.ScalarType.INT8,
                            quantile=0.99,
                            always_ram=True,
                        ),
                    ),
                )

                qdrant_cl.create_payload_index(
                    collection_name=collection_name,
                    field_name="assay",
                    field_type=models.PayloadSchemaType.KEYWORD,
                )
                qdrant_cl.create_payload_index(
                    collection_name=collection_name,
                    field_name="genome_alias",
                    field_type=models.PayloadSchemaType.KEYWORD,
                )

        except Exception as err:
            _LOGGER.error(
                f"Error in creating Qdrant hybrid collection! skipping... Error: {err}. Qdrant host: {self._config.qdrant.host}"
            )
            warnings.warn(
                f"error in creating Qdrant hybrid collection! skipping... Error: {err}",
                UserWarning,
            )
            return None

    def _init_bivec_interface(
        self,
        qdrant_file_backend: QdrantBackend | None,
        qdrant_text_backend: QdrantBackend | None,
        text_encoder: TextEmbeddingServer,
    ) -> BiVectorSearchInterface | None:
        """
        Create the bi-vector search interface: a text query finds text vectors,
        whose payloads name BED files.

        Args:
            qdrant_file_backend: QdrantBackend for file vectors.
            qdrant_text_backend: QdrantBackend for text vectors; None turns
                bi-vector search off.
            text_encoder: Text model or server for encoding text queries.

        Returns:
            BiVectorSearchInterface, or None if bi-vector search is off.
        """
        if qdrant_text_backend is None or qdrant_file_backend is None:
            return None

        from geniml.search.backends import BiVectorBackend
        from geniml.search.interfaces import BiVectorSearchInterface

        _LOGGER.info("Initializing BiVectorBackend...")
        search_backend = BiVectorBackend(
            metadata_backend=qdrant_text_backend, bed_backend=qdrant_file_backend
        )
        _LOGGER.info("Initializing BiVectorSearchInterface...")
        return BiVectorSearchInterface(
            backend=search_backend,
            query2vec=text_encoder,
        )

    def _init_b2b_search_interface(
        self,
        qdrant_file_backend: QdrantBackend,
        region_encoder: RegionEmbeddingServer,
    ) -> BED2BEDSearchInterface | None:
        """
        Create Bed 2 BED search interface and return this object.

        Returns:
            Bed2BEDSearchInterface object.
        """
        try:
            _LOGGER.info("Initializing search bed 2 bed search interfaces...")
            return BED2BEDSearchInterface(
                backend=qdrant_file_backend,
                query2vec=region_encoder,
            )
        except Exception as e:
            _LOGGER.error("Error in creating BED2BEDSearchInterface object: " + str(e))
            warnings.warn(
                "Error in creating BED2BEDSearchInterface object: " + str(e),
                UserWarning,
            )
            return None

    def _init_r2v_encoder(self) -> RegionEmbeddingServer | None:
        """
        Create the region encoder for the model in `path`: a client for the region
        embedding server, if one is configured, or the model run in this process.
        """
        if self._servers.region_url:
            server = RegionEmbeddingServer(
                self.config.path.region2vec,
                url=self._servers.region_url,
                api_key=self._servers.api_key,
            )
            server.check()
            return server
        try:
            _LOGGER.info(
                f"Initializing region2vec encoder... Model used: {self.config.path.region2vec}"
            )
            server = RegionEmbeddingServer(self.config.path.region2vec)
            server.check()
            return server
        except Exception as e:
            _LOGGER.error(f"Error in creating Region2VecExModel object: {e}")
            warnings.warn(
                f"Error in creating Region2VecExModel object: {e}", UserWarning
            )
            return None

    def _init_dense_encoder(self) -> TextEmbeddingServer:
        """
        Create the dense encoder for the model in `path`: a client for the text
        embedding server, if one is configured, or the model run in this process.
        """
        if not self._servers.text_url:
            _LOGGER.info(
                f"Initializing dense encoder... Model used: {self.config.path.text2vec}"
            )
        limit = self._servers.text_max_input_length
        server = TextEmbeddingServer(
            self.config.path.text2vec,
            url=self._servers.text_url,
            api_key=self._servers.api_key,
            **({} if limit is None else {"max_input_length": limit}),
        )
        server.check()
        return server

    def _init_sparce_model(self) -> TextEmbeddingServer | None:
        """
        Create the sparse encoder for the model in `path`: a client for the sparse
        embedding server, if one is configured, or the model run in this process.
        """
        if self._servers.sparse_url:
            server = TextEmbeddingServer(
                self.config.path.sparse_model,
                kind="sparse",
                url=self._servers.sparse_url,
                api_key=self._servers.api_key,
                expected_dtype=None,  # a quantized SPLADE server is accepted
            )
            server.check()
            return server
        try:
            _LOGGER.info(
                f"Initializing sparse encoder... Model used: {self.config.path.sparse_model}"
            )
            # the full repository name and sentence-transformers' SparseEncoder
            # make the vectors the sparse index was built with
            server = TextEmbeddingServer(
                self.config.path.sparse_model,
                kind="sparse",
                local_engine="sentence-transformers",
            )
            server.check()
            return server
        except Exception as e:
            _LOGGER.error(f"Error in creating SparseEncoder object: {e}")
            warnings.warn(f"Error in creating SparseEncoder object: {e}", UserWarning)
            return None

    def _text_dim(self) -> int | None:
        """
        Size of the dense text vectors, used when creating Qdrant collections
        """
        # None only if the server was down at startup and there is no collection
        return self.dense_encoder.dim or self._collection_dim(
            self.config.qdrant.hybrid_collection, "dense"
        )

    def _collection_dim(self, collection: str | None, vector: str | None = None):
        """
        Vector size of an existing Qdrant collection, or None
        """
        try:
            info = self.qdrant_client.get_collection(collection_name=collection)
            vectors = info.config.params.vectors
            return (vectors[vector] if isinstance(vectors, dict) else vectors).size
        except Exception:
            return None

    def _check_server_dims(self) -> None:
        """
        Stop startup if an embedding server returns vectors of another size
        than the Qdrant collection they are searched in
        """
        qdrant = self.config.qdrant
        for server, collection, vector in (
            (self.dense_encoder, qdrant.hybrid_collection, "dense"),
            (self.dense_encoder, qdrant.text_collection, None),
            (self.r2v_encoder, qdrant.file_collection, None),
        ):
            if server is None or not server.remote or not collection:
                continue
            size = self._collection_dim(collection, vector)
            if server.dim and size and server.dim != size:
                raise EmbeddingServerError(
                    f"{server.label} server at {server.url} returns {server.dim}-d "
                    f"vectors, but Qdrant collection '{collection}' holds {size}-d"
                )

    def _init_umap_model(self) -> UMAP | None:
        """
        Load the UMAP model from path.umap_model (a path or URL), if it is set.
        It needs the `umap` extra.
        """

        model_path = self.config.path.umap_model
        if not model_path:
            return None

        try:
            import joblib
            from umap import UMAP
        except ImportError as e:
            raise BedBaseConfError(
                f"path.umap_model is set, but umap is not installed ({e}). "
                'Install it with: pip install "bbconf[umap]"'
            ) from e

        umap_model = None
        if model_path.startswith(("http://", "https://")):
            import tempfile

            import requests

            try:
                # Download to a temporary file: loading from the download held
                # in memory needs twice the memory (the model is about 800 MB).
                with (
                    requests.get(
                        model_path, stream=True, timeout=(10, 300)
                    ) as response,
                    tempfile.TemporaryFile() as file,
                ):
                    response.raise_for_status()
                    for chunk in response.iter_content(chunk_size=1 << 20):
                        file.write(chunk)
                    file.seek(0)
                    umap_model = joblib.load(file)
                _LOGGER.info(f"UMAP model loaded from URL: {model_path}")
            except requests.RequestException as e:
                _LOGGER.error(f"Error downloading UMAP model from URL: {e}")
                return None
        else:
            try:
                with open(model_path, "rb") as file:
                    umap_model = joblib.load(file)
                _LOGGER.info(f"UMAP model loaded from local path: {model_path}")
            except FileNotFoundError as e:
                _LOGGER.error(f"Error loading UMAP model from local path: {e}")
                return None

        if not isinstance(umap_model, UMAP):
            _LOGGER.error(f"Loaded object is not a UMAP instance: {type(umap_model)}")
            return None
        umap_model.random_state = 42
        return umap_model

    def _init_boto3_client(
        self,
    ) -> BaseClient | None:
        """
        Create boto3 client object using credentials provided in config file.

        Returns:
            Boto3 client.
        """
        try:
            return boto3.client(
                "s3",
                endpoint_url=self._config.s3.endpoint_url,
                aws_access_key_id=self._config.s3.aws_access_key_id,
                aws_secret_access_key=self._config.s3.aws_secret_access_key,
            )
        except Exception as e:
            _LOGGER.error(f"Error in creating boto3 client object: {e}")
            warnings.warn(f"Error in creating boto3 client object: {e}", UserWarning)
            return None

    def upload_s3(self, file_path: str, s3_path: Path | str) -> None:
        """
        Upload file to s3.

        Args:
            file_path: Local path to the file.
            s3_path: Path to the file in s3 with file name.

        Returns:
            None.
        """
        if not self._boto3_client:
            _LOGGER.warning(
                "Could not upload file to s3. Connection to s3 not established. Skipping.."
            )
            raise BedbaseS3ConnectionError(
                "Could not upload file to s3. Connection error."
            )
        if not os.path.exists(file_path):
            raise BedBaseConfError(f"File {os.path.abspath(file_path)} does not exist.")
        _LOGGER.info(f"Uploading file to s3: {s3_path}")
        return self._boto3_client.upload_file(file_path, self.config.s3.bucket, s3_path)

    def upload_files_s3(
        self,
        identifier: str,
        files: BedFiles | BedPlots | BedSetPlots,
        base_path: str,
        type: Literal["files", "plots", "bedsets"] = "files",
    ) -> BedFiles | BedPlots | BedSetPlots:
        """
        Upload files to s3.

        Args:
            identifier: Bed file identifier.
            files: Dictionary with files to upload.
            base_path: Local path to the output files.
            type: Type of files to upload [files, plots, bedsets].

        Returns:
            None.
        """

        if type == "files":
            s3_output_base_folder = S3_FILE_PATH_FOLDER
        elif type == "plots":
            s3_output_base_folder = S3_PLOTS_PATH_FOLDER
        elif type == "bedsets":
            s3_output_base_folder = S3_BEDSET_PATH_FOLDER
        else:
            raise BedBaseConfError(
                f"Invalid type: {type}. Should be 'files', 'plots', or 'bedsets'"
            )

        for key, value in files:
            if not value:
                continue
            file_base_name = os.path.basename(value.path)
            file_path = get_absolute_path(value.path, base_path)
            s3_path = os.path.join(
                s3_output_base_folder,
                identifier[0],
                identifier[1],
                file_base_name,
            )
            self.upload_s3(file_path, s3_path=s3_path)

            setattr(value, "name", key)
            setattr(value, "size", os.path.getsize(file_path))
            setattr(value, "path", s3_path)

            if value.path_thumbnail:
                file_base_name_thumbnail = os.path.basename(value.path_thumbnail)
                file_path_thumbnail = get_absolute_path(value.path_thumbnail, base_path)
                s3_path_thumbnail = os.path.join(
                    s3_output_base_folder,
                    identifier[0],
                    identifier[1],
                    file_base_name_thumbnail,
                )
                self.upload_s3(file_path_thumbnail, s3_path=s3_path_thumbnail)
                setattr(value, "path_thumbnail", s3_path_thumbnail)

        return files

    def delete_s3(self, s3_path: str) -> None:
        """
        Delete file from s3.

        Args:
            s3_path: Path to the file in s3.

        Returns:
            None.
        """
        if not self._boto3_client:
            _LOGGER.warning(
                "Could not delete file from s3. Connection to s3 not established. Skipping.."
            )
            raise BedbaseS3ConnectionError(
                "Could not delete file from s3. Connection error."
            )
        try:
            _LOGGER.info(f"Deleting file from s3: {s3_path}")
            return self._boto3_client.delete_object(
                Bucket=self.config.s3.bucket, Key=s3_path
            )
        except EndpointConnectionError:
            raise BedbaseS3ConnectionError(
                "Could not delete file from s3. Connection error."
            )

    def delete_files_s3(self, files: list[FileModel]) -> None:
        """
        Delete files from s3.

        Args:
            files: List of file objects.

        Returns:
            None.
        """
        for file in files:
            self.delete_s3(file.path)
            if file.path_thumbnail:
                self.delete_s3(file.path_thumbnail)
        return None

    def get_prefixed_uri(self, postfix: str, access_id: str) -> str:
        """
        Return uri with correct prefix (schema).

        Args:
            postfix: Postfix of the uri (or everything after uri schema).
            access_id: Access method name, e.g. http, s3, etc.

        Returns:
            Full uri path.
        """

        if self.config.access_methods is None:
            _LOGGER.error("No access methods are defined in the config.")
            raise BadAccessMethodError("No access methods are defined in the config.")
        try:
            prefix = getattr(self.config.access_methods, access_id).prefix
            return os.path.join(prefix, postfix)
        except (KeyError, AttributeError):
            _LOGGER.error(f"Access method {access_id} is not defined.")
            raise BadAccessMethodError(f"Access method {access_id} is not defined.")

    def construct_access_method_list(self, rel_path: str) -> list[AccessMethod]:
        """
        Construct access method list for a given record.

        Args:
            rel_path: Relative path to the record.

        Returns:
            List of access methods.
        """
        if self.config.access_methods is None:
            return []
        access_methods = []
        for access_id in self.config.access_methods.model_dump().keys():
            access_dict = AccessMethod(
                type=access_id,
                access_id=access_id,
                access_url=AccessURL(url=self.get_prefixed_uri(rel_path, access_id)),
                region=self.config.access_methods.model_dump()[access_id].get(
                    "region", None
                ),
            )
            access_methods.append(access_dict)
        return access_methods
