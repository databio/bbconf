import datetime
import os
import re
import threading
from collections.abc import Sequence
from logging import getLogger

import numpy as np
from cachetools import TTLCache
from geniml.bbclient import BBClient
from geniml.search.backends import QdrantBackend
from gtars.models import RegionSet as GRegionSet
from pydantic import BaseModel
from qdrant_client import models
from qdrant_client.http.exceptions import UnexpectedResponse
from qdrant_client.http.models import PointStruct
from qdrant_client.models import PointIdsList
from sqlalchemy import (
    Select,
    and_,
    cast,
    delete,
    func,
    or_,
    select,
    text,
    union,
    update,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, aliased, defer, selectinload
from sqlalchemy.orm.attributes import InstrumentedAttribute, flag_modified
from tqdm import tqdm

from bbconf.bulk import gentle_batches, wait_until_calm
from bbconf.config_parser.bedbaseconfig import BedBaseConfig
from bbconf.const import (
    DEFAULT_LICENSE,
    DEFAULT_QDRANT_GENOME_DIGESTS,
    PKG_NAME,
    ZARR_TOKENIZED_FOLDER,
)
from bbconf.db_utils import (
    Bed,
    BedMetadata,
    BedStats,
    Files,
    GenomeRefStats,
    TokenizedBed,
    Universes,
)
from bbconf.exceptions import (
    BedBaseConfError,
    BedFIleExistsError,
    BEDFileNotFoundError,
    QdrantInstanceNotInitializedError,
    TokenizeFileExistsError,
    TokenizeFileNotExistError,
    UniverseNotFoundError,
)
from bbconf.helpers import parse_accession
from bbconf.models.bed_models import (
    BedBatchResult,
    BedClassification,
    BedEmbeddingResult,
    BedFiles,
    BedListResult,
    BedListSearchResult,
    BedMetadataAll,
    BedMetadataBasic,
    BedPlots,
    BedSetMinimal,
    BedStatsModel,
    FileModel,
    QdrantSearchResult,
    RefGenValidModel,
    RefGenValidReturnModel,
    StandardMeta,
    TokenizedBedResponse,
    TokenizedPathResponse,
    UniverseMetadata,
    VectorMetadata,
)
from bbconf.models.bedset_models import BedSetDistributions
from bbconf.modules.aggregation import aggregate_collection

_LOGGER = getLogger(PKG_NAME)

# Maximum number of identifiers accepted by get_batch in a single call. Larger
# requests are rejected rather than served, to protect the DB/server.
MAX_BATCH_SIZE = 1000

# sql_search looks no further than this many matching files.
MAX_SEARCH_MATCHES = 10_000

# QDRANT_GENOME = "hg38"


def _bed_id_from_point_id(point_id) -> str:
    """
    Convert a Qdrant point id to a plain 32-character BED id.

    Qdrant stores BED ids as UUIDs and returns them with dashes.

    Args:
        point_id: Qdrant point id (dashed UUID string or UUID).

    Returns:
        BED id without dashes.
    """
    return str(point_id).replace("-", "")


class BedAgentBedFile:
    """
    Class that represents a BED file in the Database.

    Provides methods to add, delete, get BED files and metadata from the database.
    """

    def __init__(self, config: BedBaseConfig, bbagent_obj=None):
        """
        Initialize BedAgentBedFile.

        Args:
            config: Config object with database and qdrant engine and credentials.
            bbagent_obj: BedBaseAgent object (Parent object).
        """
        self._sa_engine = config.db_engine.engine
        self._db_engine = config.db_engine
        self._boto3_client = config.boto3_client
        self.config = config
        self.bb_agent = bbagent_obj

        # Ids found by recent sql_search calls. At most 10,000 ids each (1 MB).
        self._matches = TTLCache(maxsize=16, ttl=600)
        self._matches_lock = threading.Lock()

    def get(self, identifier: str, full: bool = False) -> BedMetadataAll:
        """
        Get file metadata by identifier.

        Args:
            identifier: Bed file identifier.
            full: If True, return full metadata, including statistics and files.

        Returns:
            BED file metadata.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")

            return self._build_metadata(bed_object, full=full)

    def _build_metadata(self, bed_object: Bed, full: bool = False) -> BedMetadataAll:
        """
        Build a BedMetadataAll model from a Bed ORM object.

        For ``full=True`` this assembles plots, files, stats, bedsets, and
        universe metadata (which lazy-load relationships, so the caller must
        keep the SQLAlchemy session open). For ``full=False`` only scalar
        columns and the (joined-loaded) annotations are accessed, so the
        Bed object may be detached from its session.

        Args:
            bed_object: Bed ORM object to build metadata from.
            full: If True, return full metadata, including statistics and files.

        Returns:
            BED file metadata.
        """
        identifier = bed_object.id

        bed_plots = BedPlots()
        bed_files = BedFiles()

        if full:
            for result in bed_object.files:
                # PLOTS
                if result.name in BedPlots.model_fields:
                    setattr(
                        bed_plots,
                        result.name,
                        FileModel(
                            **result.__dict__,
                            object_id=f"bed.{identifier}.{result.name}",
                            access_methods=self.config.construct_access_method_list(
                                result.path
                            ),
                        ),
                    )
                # FILES
                elif result.name in BedFiles.model_fields:
                    (
                        setattr(
                            bed_files,
                            result.name,
                            FileModel(
                                **result.__dict__,
                                object_id=f"bed.{identifier}.{result.name}",
                                access_methods=self.config.construct_access_method_list(
                                    result.path
                                ),
                            ),
                        ),
                    )

                else:
                    _LOGGER.error(
                        f"Unknown file type: {result.name}. And is not in the model fields. Skipping.."
                    )
            if bed_object.stats:
                bed_stats = BedStatsModel(**bed_object.stats.__dict__)
            else:  # a file that was never processed has no row in bed_stats
                bed_stats = BedStatsModel()
            bed_bedsets = []
            for relation in bed_object.bedsets:
                bed_bedsets.append(
                    BedSetMinimal(
                        id=relation.bedset.id,
                        description=relation.bedset.description,
                        name=relation.bedset.name,
                        bedfile_count=relation.bedset.bedfile_count,
                    )
                )

            if bed_object.universe:
                universe_meta = UniverseMetadata(**bed_object.universe.__dict__)
            else:
                universe_meta = UniverseMetadata()
        else:
            bed_plots = None
            bed_files = None
            bed_stats = None
            universe_meta = None
            bed_bedsets = []

        return BedMetadataAll(
            id=bed_object.id,
            name=bed_object.name,
            stats=bed_stats,
            plots=bed_plots,
            files=bed_files,
            description=bed_object.description,
            submission_date=bed_object.submission_date,
            last_update_date=bed_object.last_update_date,
            genome_alias=bed_object.genome_alias,
            genome_digest=bed_object.genome_digest,
            bed_compliance=bed_object.bed_compliance,
            data_format=bed_object.data_format,
            is_universe=bed_object.is_universe,
            compliant_columns=bed_object.compliant_columns,
            non_compliant_columns=bed_object.non_compliant_columns,
            license_id=bed_object.license_id or DEFAULT_LICENSE,
            universe_metadata=universe_meta,
            bedsets=bed_bedsets,
            processed=bed_object.processed,
            annotation=StandardMeta(
                **bed_object.annotations.__dict__ if bed_object.annotations else {}
            ),
        )

    def get_stats(self, identifier: str, distributions: bool = False) -> BedStatsModel:
        """
        Get file statistics by identifier.

        Args:
            identifier: Bed file identifier.
            distributions: Include distribution arrays in the result.

        Returns:
            Project statistics as BedStats object.
        """

        statement = select(BedStats).where(and_(BedStats.id == identifier))
        if not distributions:
            # Skip fetching the (potentially large) distributions JSONB column
            # from the database entirely instead of loading and discarding it.
            statement = statement.options(defer(BedStats.distributions))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
            bed_stats = BedStatsModel(**bed_object.__dict__)

        return bed_stats

    def get_batch(
        self,
        identifiers: list,
        full: bool = False,
        distributions: bool = False,
    ) -> BedBatchResult:
        """
        Get multiple bed file records by identifiers with batched DB queries.

        Args:
            identifiers: List of bed file identifiers.
            full: If True, include scalar stats for each record.
            distributions: If True, include distribution arrays in stats.

        Returns:
            BedBatchResult with matching records.

        Raises:
            ValueError: if more than ``MAX_BATCH_SIZE`` identifiers are requested.
        """
        if len(identifiers) > MAX_BATCH_SIZE:
            raise ValueError(
                f"Too many identifiers requested: {len(identifiers)}. "
                f"The maximum batch size is {MAX_BATCH_SIZE}."
            )

        stats_load = selectinload(Bed.stats)
        if not distributions:
            # Skip fetching the (potentially large) distributions JSONB column
            # from the database entirely instead of loading and discarding it.
            stats_load = stats_load.defer(BedStats.distributions)

        statement = (
            select(Bed)
            .where(Bed.id.in_(identifiers))
            .options(selectinload(Bed.annotations), stats_load)
        )

        results = []
        with Session(self._sa_engine) as session:
            for bed_object in session.scalars(statement):
                if full and bed_object.stats:
                    bed_stats = BedStatsModel(**bed_object.stats.__dict__)
                else:
                    bed_stats = None

                results.append(
                    BedMetadataAll(
                        id=bed_object.id,
                        name=bed_object.name,
                        description=bed_object.description,
                        submission_date=bed_object.submission_date,
                        last_update_date=bed_object.last_update_date,
                        genome_alias=bed_object.genome_alias,
                        genome_digest=bed_object.genome_digest,
                        bed_compliance=bed_object.bed_compliance,
                        data_format=bed_object.data_format,
                        is_universe=bed_object.is_universe,
                        license_id=bed_object.license_id or DEFAULT_LICENSE,
                        processed=bed_object.processed,
                        annotation=StandardMeta(
                            **bed_object.annotations.__dict__
                            if bed_object.annotations
                            else {}
                        ),
                        stats=bed_stats,
                        compliant_columns=bed_object.compliant_columns,
                        non_compliant_columns=bed_object.non_compliant_columns,
                    )
                )

        return BedBatchResult(
            count=len(results),
            limit=len(identifiers),
            offset=0,
            results=results,
        )

    def aggregate_distributions(self, bed_ids: list) -> BedSetDistributions:
        """
        Aggregate per-file distributions into collection-level stats.

        Thin wrapper around the standalone ``aggregate_collection`` function.

        Args:
            bed_ids: List of bed file identifiers.

        Returns:
            BedSetDistributions with aggregated distributions.
        """

        return aggregate_collection(self._sa_engine, bed_ids)

    def get_plots(self, identifier: str) -> BedPlots:
        """
        Get file plots by identifier.

        Args:
            identifier: Bed file identifier.

        Returns:
            Project plots.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
            bed_plots = BedPlots()
            for result in bed_object.files:
                if result.name in BedPlots.model_fields:
                    setattr(
                        bed_plots,
                        result.name,
                        FileModel(
                            **result.__dict__,
                            object_id=f"bed.{identifier}.{result.name}",
                            access_methods=self.config.construct_access_method_list(
                                result.path
                            ),
                        ),
                    )
        return bed_plots

    def get_neighbours(
        self, identifier: str, limit: int = 10, offset: int = 0
    ) -> BedListSearchResult:
        """
        Get nearest neighbours of bed file from qdrant.

        Args:
            identifier: Bed file identifier.
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            List of nearest neighbours.
        """
        if not self.exists(identifier):
            raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
        if not isinstance(self.config.qdrant_file_backend, QdrantBackend):
            raise QdrantInstanceNotInitializedError(
                "Qdrant file backend is not available."
            )
        s = identifier
        try:
            results = self.config.qdrant_file_backend.qd_client.query_points(
                collection_name=self.config.config.qdrant.file_collection,
                query="-".join([s[:8], s[8:12], s[12:16], s[16:20], s[20:]]),
                limit=limit,
                offset=offset,
            )
            # Hydrate all neighbours with a single batched query instead of one
            # SELECT per neighbour (was an N+1). annotations is joined-loaded,
            # but selectinload keeps that explicit for this detached-object path.
            ids = [_bed_id_from_point_id(result.id) for result in results.points]
            with Session(self._sa_engine) as session:
                beds = {
                    bed.id: bed
                    for bed in session.scalars(
                        select(Bed)
                        .where(Bed.id.in_(ids))
                        .options(selectinload(Bed.annotations))
                    ).all()
                }
            result_list = [
                QdrantSearchResult(
                    id=bed_id,
                    payload=result.payload,
                    score=result.score,
                    metadata=self._build_metadata(beds[bed_id], full=False),
                )
                for bed_id, result in zip(ids, results.points)
                # skip stale Qdrant points that no longer exist in the database
                if bed_id in beds
            ]
        except UnexpectedResponse as err:
            _LOGGER.error(
                f"Qdrant request failed. Error: {err}. Returning empty result set."
            )
            result_list = []

        return BedListSearchResult(
            count=self.bb_agent.count_beds(),
            limit=limit,
            offset=offset,
            results=result_list,
        )

    def get_files(self, identifier: str) -> BedFiles:
        """
        Get file files by identifier.

        Args:
            identifier: Bed file identifier.

        Returns:
            Project files.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
            bed_files = BedFiles()
            for result in bed_object.files:
                if result.name in BedFiles.model_fields:
                    name = result.name
                    setattr(
                        bed_files,
                        name,
                        FileModel(
                            **result.__dict__,
                            object_id=f"bed.{identifier}.{result.name}",
                            access_methods=self.config.construct_access_method_list(
                                result.path
                            ),
                        ),
                    )
        return bed_files

    def get_classification(self, identifier: str) -> BedClassification:
        """
        Get file classification by identifier.

        Args:
            identifier: Bed file identifier.

        Returns:
            Project classification.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
            bed_classification = BedClassification(**bed_object.__dict__)

        return bed_classification

    def get_objects(self, identifier: str) -> dict[str, FileModel]:
        """
        Get all object related to bedfile.

        Args:
            identifier: Bed file identifier.

        Returns:
            Project objects dict.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))
        return_dict = {}

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
            for result in bed_object.files:
                return_dict[result.name] = FileModel(**result.__dict__)

        return return_dict

    def get_embedding(self, identifier: str) -> BedEmbeddingResult:
        """
        Get bed file embedding of bed file from qdrant.

        Args:
            identifier: Bed file identifier.

        Returns:
            Bed file embedding.
        """
        if not self.exists(identifier):
            raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")
        if not isinstance(self.config.qdrant_file_backend, QdrantBackend):
            raise QdrantInstanceNotInitializedError(
                "Qdrant file backend is not available."
            )
        result = self.config.qdrant_file_backend.qd_client.retrieve(
            collection_name=self.config.config.qdrant.file_collection,
            ids=[identifier],
            with_vectors=True,
            with_payload=True,
        )
        if not result:
            raise BEDFileNotFoundError(
                f"Bed file with id: {identifier} not found in qdrant database."
            )
        return BedEmbeddingResult(
            identifier=identifier, embedding=result[0].vector, payload=result[0].payload
        )

    def get_ids_list(
        self,
        limit: int = 100,
        offset: int = 0,
        genome: str = None,
        bed_compliance: str = None,
        after: str | None = None,
    ) -> BedListResult:
        """
        Get list of bed file identifiers.

        To enumerate everything, page with ``after=<last id>`` (keyset paging).
        Offset paging costs grow with the offset, since Postgres reads and
        discards ``offset`` rows per page; keyset paging is constant cost.

        Args:
            limit: Number of results to return.
            offset: Offset to start from. Ignored when ``after`` is set.
            genome: Filter by genome.
            bed_compliance: Filter by bed type. e.g. 'bed6+4'.
            after: Return records with id greater than this. Keyset paging;
                ignores ``offset``.

        Returns:
            List of bed file identifiers. ``count`` is the total number of
            matching records on the first page (``offset == 0`` and no
            ``after``), up to an hour old, and ``None`` on every other page.
        """
        # Pick the ids first, from an index alone, then load those rows by key.
        # One joined query looks simpler, but Postgres then reads bed_metadata
        # from its first row on every page: ``after`` limits only ``bed``.
        statement = select(Bed.id)
        if genome:
            statement = statement.where(Bed.genome_alias == genome)
        if bed_compliance:
            statement = statement.where(Bed.bed_compliance == bed_compliance)
        if after is not None:
            statement = statement.where(Bed.id > after)
            offset = 0
        statement = statement.order_by(Bed.id).limit(limit).offset(offset)

        with Session(self._sa_engine) as session:
            results = self._basic_records(session, session.scalars(statement).all())

        count = None
        if offset == 0 and after is None:
            count = self.bb_agent.count_beds(
                genome=genome, bed_compliance=bed_compliance
            )

        return BedListResult(count=count, limit=limit, offset=offset, results=results)

    @staticmethod
    def _basic_records(session: Session, ids: Sequence[str]) -> list[BedMetadataBasic]:
        """
        Load the records of a page of files, ordered by id.

        Two lookups by key: one for ``bed``, one for ``bed_metadata``. A long page
        is loaded in parts: for many ids at once, Postgres reads the whole table.

        Args:
            session: Open session.
            ids: File identifiers of one page, in order.

        Returns:
            One record per identifier that exists.
        """
        records = []
        for start in range(0, len(ids), MAX_BATCH_SIZE):
            statement = (
                select(Bed)
                .where(Bed.id.in_(ids[start : start + MAX_BATCH_SIZE]))
                .order_by(Bed.id)
                .options(selectinload(Bed.annotations))
            )
            records.extend(
                BedMetadataBasic(
                    **bed.__dict__,
                    annotation=StandardMeta(
                        **(bed.annotations.__dict__ if bed.annotations else {})
                    ),
                )
                for bed in session.scalars(statement)
            )
        return records

    def get_reference_validation(self, identifier: str) -> RefGenValidReturnModel:
        """
        Get results of reference genome validation for the bed file.

        Args:
            identifier: Bed file identifier.

        Returns:
            Reference genome validation results.
        """

        if not self.exists(identifier):
            raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")

        with Session(self._sa_engine) as session:
            statement = select(GenomeRefStats).where(
                GenomeRefStats.bed_id == identifier
            )

            results = session.scalars(statement)

            result_list = []

            results = [item for item in results]

            if not results:
                return RefGenValidReturnModel(
                    id=identifier,
                    provided_genome=None,
                    compared_genome=[],
                )

            for result in results:
                result_list.append(
                    RefGenValidModel(
                        provided_genome=result.provided_genome,
                        compared_genome=(
                            result.genome_object.alias if result.genome_object else None
                        ),
                        genome_digest=result.genome_digest,
                        xs=result.xs,
                        oobr=result.oobr,
                        sequence_fit=result.sequence_fit,
                        assigned_points=result.assigned_points,
                        tier_ranking=result.tier_ranking,
                    )
                )

        return RefGenValidReturnModel(
            id=identifier,
            provided_genome=result.provided_genome,
            compared_genome=result_list,
        )

    def add(
        self,
        identifier: str,
        stats: dict,
        metadata: dict = None,
        plots: dict = None,
        files: dict = None,
        classification: dict = None,
        ref_validation: dict[str, BaseModel] | None = None,
        license_id: str = DEFAULT_LICENSE,
        upload_qdrant: bool = False,
        upload_s3: bool = False,
        local_path: str = None,
        overwrite: bool = False,
        nofail: bool = False,
        processed: bool = True,
    ) -> None:
        """
        Add bed file to the database.

        Args:
            identifier: Bed file identifier.
            stats: Bed file results {statistics, plots, files, metadata}.
            metadata: Bed file metadata.
            plots: Bed file plots.
            files: Bed file files.
            classification: Bed file classification.
            ref_validation: Reference validation data. RefGenValidModel.
            license_id: Bed file license id (default: 'DUO:0000042'). Full list of licenses:
                https://raw.githubusercontent.com/EBISPOT/DUO/master/duo.csv
            upload_qdrant: Add bed file to qdrant indexes.
            upload_s3: Upload files to s3.
            local_path: Local path to the output files.
            overwrite: Overwrite bed file if it already exists.
            nofail: Do not raise an error for error in s3/qdrant or record exists and not overwrite.
            processed: True if bedfile was processed and statistics and plots were calculated.

        Returns:
            None.
        """

        _LOGGER.info(f"Adding bed file to database. bed_id: {identifier}")

        if self.exists(identifier):
            _LOGGER.warning(f"Bed file with id: {identifier} exists in the database.")
            if not overwrite:
                bed_metadata = StandardMeta(**metadata)

                ## UPDATE ONLY sources:
                self._update_sources(
                    identifier=identifier,
                    global_sample_id=bed_metadata.global_sample_id,
                    global_experiment_id=bed_metadata.global_experiment_id,
                )

                ## IF we want to update all metadata on add if exists: (DO not remove this code)
                # with Session(self._sa_engine) as session:
                #     statement = select(Bed).where(Bed.id == identifier)
                #     bed_object = session.scalar(statement)
                #     self._update_metadata(
                #         sa_session=session,
                #         bed_object=bed_object,
                #         bed_metadata=bed_metadata,
                #     )
                if not nofail:
                    raise BedFIleExistsError(
                        f"Bed file with id: {identifier} already exists in the database."
                    )
                _LOGGER.warning("Overwrite set to False. Skipping..")
                return None
            else:
                self.delete(identifier)

        if license_id not in self.bb_agent.list_of_licenses:
            raise BedBaseConfError(
                f"License: {license_id} is not in the list of licenses. Please provide a valid license."
                f"List of licenses: {self.bb_agent.list_of_licenses}"
            )

        stats = BedStatsModel(**stats)
        # TODO: we should not check for specific keys, of the plots!
        plots = BedPlots(**plots)
        files = BedFiles(**files)
        bed_metadata = StandardMeta(**metadata)

        classification = BedClassification(**classification)

        if upload_qdrant:
            if classification.genome_alias == "hg38":
                _LOGGER.info(f"Uploading bed file to qdrant.. [{identifier}]")
                self.upload_file_qdrant(
                    identifier,
                    files.bed_file.path,
                    bed_metadata.model_dump(exclude_none=False),
                )
                _LOGGER.info(f"File uploaded to qdrant. {identifier}")
            else:
                _LOGGER.warning(
                    f"Could not upload to qdrant. Genome: {classification.genome_alias} is not supported."
                )
        else:
            _LOGGER.info("upload_qdrant set to false. Skipping qdrant..")

        # Upload files to s3
        if upload_s3:
            if files:
                files = self.config.upload_files_s3(
                    identifier, files=files, base_path=local_path, type="files"
                )

            if plots:
                plots = self.config.upload_files_s3(
                    identifier, files=plots, base_path=local_path, type="plots"
                )
        with Session(self._sa_engine) as session:
            new_bed = Bed(
                id=identifier,
                **classification.model_dump(),
                description=bed_metadata.description,
                license_id=license_id,
                indexed=upload_qdrant,
                processed=processed,
            )
            session.add(new_bed)
            if upload_s3:
                for k, v in files:
                    if v:
                        new_file = Files(
                            **v.model_dump(
                                exclude_none=True,
                                exclude_unset=True,
                                exclude={"object_id", "access_methods"},
                            ),
                            bedfile_id=identifier,
                            type="file",
                        )
                        session.add(new_file)
                for k, v in plots:
                    if v:
                        new_plot = Files(
                            **v.model_dump(
                                exclude_none=True,
                                exclude_unset=True,
                                exclude={"object_id", "access_methods"},
                            ),
                            bedfile_id=identifier,
                            type="plot",
                        )
                        session.add(new_plot)

            new_bedstat = BedStats(**stats.model_dump(), id=identifier)
            new_metadata = BedMetadata(
                **bed_metadata.model_dump(exclude={"description"}), id=identifier
            )

            session.add(new_bedstat)
            session.add(new_metadata)

            if ref_validation:
                new_gen_refs = self._create_ref_validation_models(
                    ref_validation=ref_validation,
                    bed_id=identifier,
                    provided_genome=classification.genome_alias,
                )
                session.add_all(new_gen_refs)

                # for ref_gen_check, data in ref_validation.items():
                #     new_gen_ref = GenomeRefStats(
                #         **RefGenValidModel(
                #             **data.model_dump(),
                #             provided_genome=classification.genome_alias,
                #             compared_genome=ref_gen_check,
                #             genome_digest=ref_gen_check,
                #         ).model_dump(),
                #         bed_id=identifier,
                #     )
                #     session.add(new_gen_ref)
            session.commit()

        return None

    def update(
        self,
        identifier: str,
        stats: dict | None = None,
        metadata: dict | None = None,
        plots: dict | None = None,
        files: dict | None = None,
        classification: dict | None = None,
        ref_validation: dict[str, BaseModel] | None = None,
        license_id: str = DEFAULT_LICENSE,
        upload_qdrant: bool = False,
        upload_s3: bool = True,
        local_path: str = None,
        overwrite: bool = False,
        nofail: bool = False,
        processed: bool = False,
    ) -> None:
        """
        Update bed file to the database.

        Args:
            identifier: Bed file identifier.
            stats: Bed file results {statistics, plots, files, metadata}.
            metadata: Bed file metadata.
            plots: Bed file plots.
            files: Bed file files.
            classification: Bed file classification.
            ref_validation: Reference validation data. RefGenValidModel.
            license_id: Bed file license id (default: 'DUO:0000042').
            upload_qdrant: Add bed file to qdrant indexes.
            upload_s3: Upload files to s3.
            local_path: Local path to the output files.
            overwrite: Overwrite bed file if it already exists.
            nofail: Do not raise an error for error in s3/qdrant or record exists and not overwrite.
            processed: True if bedfile was processed and statistics and plots were calculated.

        Returns:
            None.
        """
        if not self.exists(identifier):
            raise BEDFileNotFoundError(
                f"Bed file with id: {identifier} not found. Cannot update."
            )
        _LOGGER.info(f"Updating bed file: '{identifier}'")

        if license_id not in self.bb_agent.list_of_licenses and not license_id:
            raise BedBaseConfError(
                f"License: {license_id} is not in the list of licenses. Please provide a valid license."
                f"List of licenses: {self.bb_agent.list_of_licenses}"
            )

        stats = BedStatsModel(**stats if stats else {})
        plots = BedPlots(**plots if plots else {})
        files = BedFiles(**files if files else {})
        bed_metadata = StandardMeta(**metadata if metadata else {})
        classification = BedClassification(**classification if classification else {})

        if upload_qdrant:
            if classification.genome_alias == "hg38":
                _LOGGER.info(f"Uploading bed file to qdrant.. [{identifier}]")
                self.upload_file_qdrant(
                    identifier,
                    files.bed_file.path,
                    bed_metadata.model_dump(exclude_none=False),
                )
                _LOGGER.info(f"File uploaded to qdrant. {identifier}")
            else:
                _LOGGER.warning(
                    f"Could not upload to qdrant. Genome: {classification.genome_alias} is not supported."
                )

        with Session(self._sa_engine) as session:
            bed_statement = select(Bed).where(and_(Bed.id == identifier))
            bed_object = session.scalar(bed_statement)

            self._update_classification(
                sa_session=session, bed_object=bed_object, classification=classification
            )

            self._update_metadata(
                sa_session=session,
                bed_object=bed_object,
                bed_metadata=bed_metadata,
            )
            self._update_stats(sa_session=session, bed_object=bed_object, stats=stats)

            if upload_s3:
                self._update_plots(
                    sa_session=session,
                    bed_object=bed_object,
                    plots=plots,
                    local_path=local_path,
                )
                self._update_files(
                    sa_session=session,
                    bed_object=bed_object,
                    files=files,
                    local_path=local_path,
                )

            self._update_ref_validation(
                sa_session=session,
                bed_id=identifier,
                ref_validation=ref_validation,
                provided_genome=bed_object.genome_alias or "",
            )

            bed_object.processed = processed
            bed_object.indexed = upload_qdrant
            bed_object.last_update_date = datetime.datetime.now(datetime.timezone.utc)
            if bed_metadata.description:
                bed_object.description = bed_metadata.description

            session.commit()

        return None

    @staticmethod
    def _update_classification(
        sa_session: Session, bed_object: Bed, classification: BedClassification
    ) -> None:
        """
        Update bed file classification.

        Args:
            sa_session: Sqlalchemy session.
            bed_object: Bed sqlalchemy object.
            classification: Bed file classification as BedClassification object.

        Returns:
            None.
        """
        classification_dict = classification.model_dump(
            exclude_defaults=True, exclude_none=True, exclude_unset=True
        )
        for k, v in classification_dict.items():
            setattr(bed_object, k, v)

        sa_session.commit()

    @staticmethod
    def _update_stats(
        sa_session: Session, bed_object: Bed, stats: BedStatsModel
    ) -> None:
        """
        Update bed file statistics.

        Args:
            sa_session: Sqlalchemy session.
            bed_object: Bed sqlalchemy object.
            stats: Bed file statistics as BedStatsModel object.

        Returns:
            None.
        """

        stats_dict = stats.model_dump(
            exclude_defaults=True, exclude_none=True, exclude_unset=True
        )
        if not bed_object.stats:
            new_bedstat = BedStats(**stats.model_dump(), id=bed_object.id)
            sa_session.add(new_bedstat)
        else:
            for k, v in stats_dict.items():
                setattr(bed_object.stats, k, v)

        sa_session.commit()

    def _update_metadata(
        self, sa_session: Session, bed_object: Bed, bed_metadata: StandardMeta
    ) -> None:
        """
        Update bed file metadata.

        Args:
            sa_session: Sqlalchemy session.
            bed_object: Bed sqlalchemy object.
            bed_metadata: Bed file metadata as StandardMeta object.

        Returns:
            None.
        """

        self._update_sources(
            identifier=bed_object.id,
            global_sample_id=bed_metadata.global_sample_id,
            global_experiment_id=bed_metadata.global_experiment_id,
        )

        bed_metadata.global_experiment_id = None
        bed_metadata.global_sample_id = None

        metadata_dict = bed_metadata.model_dump(
            exclude_defaults=True, exclude_none=True, exclude_unset=True
        )
        if not bed_object.annotations:
            new_metadata = BedMetadata(
                **bed_metadata.model_dump(exclude={"description"}), id=bed_object.id
            )
            sa_session.add(new_metadata)
        else:
            for k, v in metadata_dict.items():
                setattr(bed_object.annotations, k, v)

        sa_session.commit()

    def _update_plots(
        self,
        sa_session: Session,
        bed_object: Bed,
        plots: BedPlots,
        local_path: str = None,
    ) -> None:
        """
        Update bed file plots.

        Args:
            sa_session: Sqlalchemy session.
            bed_object: Bed sqlalchemy object.
            plots: Bed file plots.
            local_path: Local path to the output files.
        """

        _LOGGER.info("Updating bed file plots..")
        if plots:
            plots = self.config.upload_files_s3(
                bed_object.id, files=plots, base_path=local_path, type="plots"
            )
        plots_dict = plots.model_dump(
            exclude_defaults=True, exclude_none=True, exclude_unset=True
        )
        if not plots_dict:
            return None

        for k, v in plots:
            if v:
                new_plot = Files(
                    **v.model_dump(
                        exclude_none=True,
                        exclude_unset=True,
                        exclude={"object_id", "access_methods"},
                    ),
                    bedfile_id=bed_object.id,
                    type="plot",
                )
                try:
                    sa_session.add(new_plot)
                    sa_session.commit()
                except IntegrityError as _:
                    sa_session.rollback()
                    _LOGGER.debug(
                        f"Plot with name: {v.name} already exists. Updating.."
                    )

        return None

    def _update_files(
        self,
        sa_session: Session,
        bed_object: Bed,
        files: BedFiles,
        local_path: str = None,
    ) -> None:
        """
        Update bed files.

        Args:
            sa_session: Sqlalchemy session.
            bed_object: Bed sqlalchemy object.
            files: Bed file files.
        """

        _LOGGER.info("Updating bed files..")
        if files:
            files = self.config.upload_files_s3(
                bed_object.id, files=files, base_path=local_path, type="files"
            )

        files_dict = files.model_dump(
            exclude_defaults=True, exclude_none=True, exclude_unset=True
        )
        if not files_dict:
            return None

        for k, v in files:
            if v:
                new_file = Files(
                    **v.model_dump(
                        exclude_none=True,
                        exclude_unset=True,
                        exclude={"object_id", "access_methods"},
                    ),
                    bedfile_id=bed_object.id,
                    type="file",
                )

                try:
                    sa_session.add(new_file)
                    sa_session.commit()
                except IntegrityError as _:
                    sa_session.rollback()
                    _LOGGER.debug(
                        f"File with name: {v.name} already exists. Updating.."
                    )

    def _update_ref_validation(
        self,
        sa_session: Session,
        bed_id: str,
        ref_validation: dict[str, BaseModel],
        provided_genome: str = "",
    ) -> None:
        """
        Update reference validation data.

        This function won't update the reference validation data, if it exists, it will skip it.

        Args:
            sa_session: Sqlalchemy session.
            bed_id: Bed sqlalchemy object.
            ref_validation: Bed file metadata.
            provided_genome: Genome reference that was provided by user.
        """

        if not ref_validation:
            return None

        sa_session.execute(
            delete(GenomeRefStats).where(GenomeRefStats.bed_id == bed_id)
        )

        new_gen_refs = self._create_ref_validation_models(
            ref_validation=ref_validation,
            bed_id=bed_id,
            provided_genome=provided_genome,
        )
        sa_session.add_all(new_gen_refs)

        # One commit for both deletes and inserts
        sa_session.commit()

        return None

    def _create_ref_validation_models(
        self,
        ref_validation: dict[str, BaseModel],
        bed_id: str,
        provided_genome: str = None,
    ) -> list[GenomeRefStats]:

        compatibility = {}

        for k, v in ref_validation.items():
            if v.tier_ranking < 4:
                compatibility[k] = v

        # Add all new GenomeRefStats objects in one go
        new_gen_refs: list[GenomeRefStats] = [
            GenomeRefStats(
                **RefGenValidModel(
                    **data.model_dump(),
                    provided_genome=provided_genome,
                    compared_genome=ref_gen_check,
                    genome_digest=ref_gen_check,
                ).model_dump(),
                bed_id=bed_id,
            )
            for ref_gen_check, data in compatibility.items()
        ]
        return new_gen_refs

    def delete(self, identifier: str) -> None:
        """
        Delete bed file from the database.

        Args:
            identifier: Bed file identifier.

        Returns:
            None.
        """
        _LOGGER.info(f"Deleting bed file from database. bed_id: {identifier}")
        if not self.exists(identifier):
            raise BEDFileNotFoundError(f"Bed file with id: {identifier} not found.")

        with Session(self._sa_engine) as session:
            statement = select(Bed).where(and_(Bed.id == identifier))
            bed_object = session.scalar(statement)

            files = [FileModel(**k.__dict__) for k in bed_object.files]
            delete_qdrant = bed_object.indexed

            session.delete(bed_object)
            session.commit()

        if delete_qdrant:
            self.delete_qdrant_point(identifier)
        self.config.delete_files_s3(files)

    def upload_file_qdrant(
        self,
        bed_id: str,
        bed_file: str | GRegionSet,
        payload: dict = None,
    ) -> None:
        """
        Convert bed file to vector and add it to qdrant database.

        Warning: only hg38 genome can be added to qdrant!

        Args:
            bed_id: Bed file id.
            bed_file: Path to the bed file, or RegionSet object.
            payload: Additional metadata to store alongside vectors.

        Returns:
            None.
        """

        _LOGGER.debug(f"Adding bed file to qdrant. bed_id: {bed_id}")

        if not isinstance(self.config.qdrant_file_backend, QdrantBackend):
            raise QdrantInstanceNotInitializedError("Could not upload file.")

        bed_embedding = self._embed_file(bed_file)

        self.config.qdrant_file_backend.load(
            ids=[bed_id],
            vectors=bed_embedding,
            payloads=[{**payload}],
        )
        return None

    def _embed_file(self, bed_file: str | GRegionSet) -> np.ndarray:
        """
        Create embedding for bed file.

        Args:
            bed_file: Path to the bed file, or RegionSet object.

        Returns:
            Numpy array of embeddings.
        """
        if self.config.qdrant_file_backend is None:
            raise QdrantInstanceNotInitializedError
        if not self.config.r2v_encoder:
            raise BedBaseConfError(
                "Could not add region to qdrant. Invalid type, or path. "
            )

        if not isinstance(bed_file, (str, GRegionSet)):
            raise BedBaseConfError(
                "Could not add region to qdrant. Invalid type, or path. "
            )
        return self.config.r2v_encoder.forward(bed_file).reshape(1, -1)

    def _embed_sparse(self, query: str) -> models.SparseVector:
        """
        Sparse vector of one search query, with the local model or the server
        (short budget).
        """
        indices, values = self.config.sparse_encoder.forward_sparse(query)
        return models.SparseVector(indices=indices, values=values)

    def _get_umap_file(self, bed_file: str | GRegionSet) -> np.ndarray:
        """
        Create UMAP for bed file. Needs path.umap_model (off by default).

        Args:
            bed_file: Bed file path or region set.
        """

        if self.config.umap_encoder is None:
            raise BedBaseConfError(
                "UMAP model is not initialized. Set path.umap_model to turn it on."
            )

        bed_embedding = self._embed_file(bed_file)
        bed_umap = self.config.umap_encoder.transform(bed_embedding)
        return bed_umap

    def text_to_bed_search(
        self,
        query: str,
        limit: int = 10,
        offset: int = 0,
        with_metadata: bool = True,
    ) -> BedListSearchResult:
        """
        Search for bed files by text query with bi-vector search. It is off
        unless qdrant.text_collection is set; BEDbase's text search is
        hybrid_search.

        Args:
            query: Text query.
            limit: Number of results to return.
            offset: Offset to start from.
            with_metadata: If True, will return metadata for each result.

        Returns:
            List of bed file metadata.
        """
        if self.config.bivec_search_interface is None:
            raise BedBaseConfError(
                "Bi-vector search is off. Set qdrant.text_collection to turn it on."
            )
        _LOGGER.info(f"Looking for: {query}")

        results = self.config.bivec_search_interface.query_search(
            query, limit=limit, offset=offset
        )
        results_list = []
        for result in results:
            result_id = _bed_id_from_point_id(result["id"])
            try:
                if with_metadata:
                    result_meta = self.get(result_id)
                else:
                    result_meta = None
            except BEDFileNotFoundError as e:
                _LOGGER.warning(
                    f"Could not retrieve metadata for bed file: {result_id}. Error: {e}"
                )
                continue
            results_list.append(
                QdrantSearchResult(
                    **{**result, "id": result_id},
                    metadata=result_meta if with_metadata else None,
                )
            )

        if with_metadata:
            count = self.config.qdrant_client.get_collection(
                collection_name=self.config.config.qdrant.file_collection
            ).points_count
        else:
            count = 0
        return BedListSearchResult(
            count=count,
            limit=limit,
            offset=offset,
            results=results_list,
        )

    def bed_to_bed_search(
        self,
        region_set: GRegionSet,
        limit: int = 10,
        offset: int = 0,
    ) -> BedListSearchResult:
        """
        Search for bed files by using region set in qdrant database.

        Args:
            region_set: RegionSet object to search for (bed file).
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            BedListSetResults.
        """
        results = self.config.b2b_search_interface.query_search(
            region_set, limit=limit, offset=offset
        )
        results_list = []
        for result in results:
            result_id = _bed_id_from_point_id(result["id"])
            try:
                result_meta = self.get(result_id)
            except BEDFileNotFoundError as e:
                _LOGGER.warning(
                    f"Could not retrieve metadata for bed file: {result_id}. Error: {e}"
                )
                continue
            if result_meta:
                results_list.append(
                    QdrantSearchResult(
                        **{**result, "id": result_id}, metadata=result_meta
                    )
                )

        # Count of the searchable pool (indexed bed vectors), not the total number
        # of bed files in the database (which overcounts unindexed genomes).
        count = self.config.qdrant_client.count(
            collection_name=self.config.config.qdrant.file_collection,
            exact=True,
        ).count
        return BedListSearchResult(
            count=count,
            limit=limit,
            offset=offset,
            results=results_list,
        )

    def sql_search(
        self,
        query: str,
        genome: str = None,
        assay: str = None,
        limit: int = 10,
        offset: int = 0,
    ) -> BedListSearchResult:
        """
        Exact search. What is searched depends on the query:

        - empty: every file that passes the filters
        - a 32-character id: that file
        - a GEO or ENCODE accession (GSE, GSM, ENCSR, ENCFF): its files, and files
          with the accession in their name or description
        - other text: name, description, cell line, cell type and tissue that
          contain it, ignoring case. Text of 1 or 2 characters must equal the
          whole value.

        Results are ordered by id. The matching ids are kept for a few minutes, so
        the next pages of the same search cost only the rows on them.

        Args:
            query: Text query.
            genome: Genome alias to filter results.
            assay: Filter by assay type.
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            Matching files. ``count`` stops at ``MAX_SEARCH_MATCHES``: that many or
            more match, and no more than that can be paged through.
        """
        query = query.strip()
        key = self._search_key(query, genome, assay)
        with self._matches_lock:
            ids = self._matches.get(key)

        with Session(self._sa_engine) as session:
            if ids is None:
                # One process, not three: memory on the server is short.
                session.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
                # Always read a table from its start, or a search with more than
                # MAX_SEARCH_MATCHES matches finds other files each time it runs.
                session.execute(text("SET LOCAL synchronize_seqscans = off"))
                ids = session.scalars(self._matching_ids(query, genome, assay)).all()
                with self._matches_lock:
                    self._matches[key] = ids
            records = self._basic_records(session, ids[offset : offset + limit])

        return BedListSearchResult(
            count=len(ids),
            limit=limit,
            offset=offset,
            results=[
                QdrantSearchResult(id=record.id, score=1, metadata=record)
                for record in records
            ],
        )

    @staticmethod
    def _search_key(query: str, genome: str | None, assay: str | None) -> tuple:
        """Under what ``sql_search`` keeps the matching ids."""
        return query.strip().lower(), genome, assay

    def search_is_cached(
        self, query: str, genome: str | None = None, assay: str | None = None
    ) -> bool:
        """
        Whether ``sql_search`` still has the matching ids of this search.

        If so, it reads only the rows of one page.

        Args:
            query: Text query.
            genome: Genome alias filter.
            assay: Assay filter.

        Returns:
            True if the search itself does not have to run again.
        """
        return self._search_key(query, genome, assay) in self._matches

    @staticmethod
    def _matching_ids(query: str, genome: str | None, assay: str | None) -> Select:
        """
        Build the statement that finds the ids for ``sql_search``.

        Every branch can use an index, and reads at most ``MAX_SEARCH_MATCHES`` ids.

        Args:
            query: Text query, stripped.
            genome: Genome alias filter.
            assay: Assay filter.

        Returns:
            Statement that returns ids in order.
        """
        files = select(Bed.id).join(BedMetadata, BedMetadata.id == Bed.id)
        if genome:
            files = files.where(Bed.genome_alias == genome)
        if assay:
            files = files.where(BedMetadata.assay == assay)

        if re.fullmatch("[0-9a-fA-F]{32}", query):
            return files.where(Bed.id == query.lower())
        if not query:
            return files.order_by(Bed.id).limit(MAX_SEARCH_MATCHES)

        if accession := parse_accession(query):
            column = (
                BedMetadata.global_experiment_id
                if accession.is_experiment
                else BedMetadata.global_sample_id
            )
            stored = cast([accession.stored], postgresql.ARRAY(postgresql.VARCHAR))
            # Also in the text: 15,000 accessions stand only there. Not as the
            # start of a longer number: GSE19 is not GSE192947.
            _, _, number = accession.stored.partition(":")
            word = f"{number}(?![0-9])"
            conditions = (
                column.contains(stored),
                or_(*(c.regexp_match(word, "i") for c in (Bed.name, Bed.description))),
            )
        else:
            pattern = re.sub(r"([\\%_])", r"\\\1", query)
            if len(query) >= 3:  # shorter text has no trigram to look up
                pattern = f"%{pattern}%"
            conditions = (
                or_(*(c.ilike(pattern) for c in columns))
                for columns in (
                    (Bed.name, Bed.description),
                    (BedMetadata.cell_line, BedMetadata.cell_type, BedMetadata.tissue),
                )
            )

        # One search per table: a single OR over both tables cannot use the
        # indexes. Each stops early, so a common word does not read it all.
        found = union(
            *(
                files.where(condition).limit(MAX_SEARCH_MATCHES).subquery().select()
                for condition in conditions
            )
        ).subquery()
        return select(found.c.id).order_by(found.c.id).limit(MAX_SEARCH_MATCHES)

    def _purge_index_flag(self, session: Session, flag: InstrumentedAttribute) -> None:
        """
        Mark all files as not indexed, one batch at a time.

        Args:
            session: Sqlalchemy session.
            flag: Bed.indexed or Bed.file_indexed.
        """
        _LOGGER.info("Purging indexed files in the database ...")
        ids = session.scalars(select(Bed.id).where(flag.is_(True))).all()
        session.commit()
        for batch in gentle_batches(ids):
            session.execute(
                update(Bed).where(Bed.id.in_(batch)).values({flag: False}),
                execution_options={"synchronize_session": False},
            )
            session.commit()
        _LOGGER.info("Purged indexed files in the database successfully!")

    def reindex_qdrant(self, batch: int = 100, purge: bool = False) -> None:
        """
        Re-upload all files to qdrant.
        Warning: only hg38 genome can be added to qdrant!

        If you want to fully reindex/reupload to qdrant, first delete collection and create new one.
        Upload all files to qdrant.

        Args:
            batch: Number of files to upload in one batch.
            purge: Resets file_indexed in database for all files to False. To
                continue a reindex that stopped after this step, leave it out.
        """
        bb_client = BBClient()

        with Session(self._sa_engine) as session:
            if purge:
                self._purge_index_flag(session, Bed.file_indexed)

            statement = (
                select(Bed.id)
                .join(BedMetadata, Bed.id == BedMetadata.id)
                .where(
                    and_(
                        Bed.file_indexed.is_(False),
                        # Bed.genome_alias == QDRANT_GENOME,
                        # BedMetadata.global_experiment_id.contains(['encode']) # If we want only encode data
                        Bed.genome_digest.in_(DEFAULT_QDRANT_GENOME_DIGESTS),
                    )
                )
                .limit(150000)
            )

            ids = session.scalars(statement).all()
            session.commit()
            if not ids:
                _LOGGER.info("No files to reindex in qdrant.")
                return None

            with tqdm(total=len(ids), position=0, leave=True) as pbar:
                for start in range(0, len(ids), batch):
                    wait_until_calm()
                    chunk = select(Bed).where(Bed.id.in_(ids[start : start + batch]))
                    points_list = []
                    for record in session.scalars(chunk).all():
                        try:
                            bed_region_set_obj = GRegionSet(bb_client.seek(record.id))
                        except FileNotFoundError:
                            bed_region_set_obj = bb_client.load_bed(record.id)
                        except RuntimeError:
                            _LOGGER.warning(f"Unable to open file: {record.id}")
                            continue
                        except Exception:
                            _LOGGER.warning(
                                f"File not found or corrupted. Skipping.. {record.id}"
                            )
                            continue

                        pbar.set_description(f"Processing file: {record.id}")

                        file_embedding = self._embed_file(bed_region_set_obj)

                        bed_metadata = VectorMetadata(
                            id=record.id,
                            name=record.name,
                            description=record.description,
                            genome_alias=record.genome_alias,
                            genome_digest=record.genome_digest,
                            cell_line=record.annotations.cell_line,
                            cell_type=record.annotations.cell_type,
                            tissue=record.annotations.tissue,
                            target=record.annotations.target,
                            treatment=record.annotations.treatment,
                            assay=record.annotations.assay,
                            species_name=record.annotations.species_name,
                        )

                        record.file_indexed = True

                        points_list.append(
                            PointStruct(
                                id=record.id,
                                vector=file_embedding.tolist()[0],
                                payload=(bed_metadata.model_dump()),
                            )
                        )
                        pbar.update(1)

                    if not points_list:
                        continue
                    pbar.set_description("Uploading points to qdrant using batch...")
                    operation_info = self.config.qdrant_file_backend.qd_client.upsert(
                        collection_name=self.config.config.qdrant.file_collection,
                        points=points_list,
                    )
                    assert operation_info.status == "completed"
                    session.commit()
                    pbar.write(f"Indexed {len(points_list)} files.")

            return None

    def delete_qdrant_point(self, identifier: str) -> None:
        """
        Delete bed file from qdrant.

        Args:
            identifier: Bed file identifier.

        Returns:
            None.
        """

        result = self.config.qdrant_file_backend.qd_client.delete(
            collection_name=self.config.config.qdrant.file_collection,
            points_selector=PointIdsList(
                points=[identifier],
            ),
        )
        if result.status == "completed":
            _LOGGER.info(
                f"File with id: {identifier} successfully deleted from qdrant."
            )
        return None

    def exists(self, identifier: str) -> bool:
        """
        Check if bed file exists in the database.

        Args:
            identifier: Bed file identifier.

        Returns:
            True if bed file exists, False otherwise.
        """
        statement = select(Bed).where(and_(Bed.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                return False
            return True

    def exists_universe(self, identifier: str) -> bool:
        """
        Check if universe exists in the database.

        Args:
            identifier: Universe identifier.

        Returns:
            True if universe exists, False otherwise.
        """
        statement = select(Universes).where(and_(Universes.id == identifier))

        with Session(self._sa_engine) as session:
            bed_object = session.scalar(statement)
            if not bed_object:
                return False
            return True

    def add_universe(
        self, bedfile_id: str, bedset_id: str = None, construct_method: str = None
    ) -> str:
        """
        Add universe to the database.

        Args:
            bedfile_id: Bed file identifier.
            bedset_id: Bedset identifier.
            construct_method: Method used to construct the universe.

        Returns:
            Universe identifier.
        """

        if not self.exists(bedfile_id):
            raise BEDFileNotFoundError
        with Session(self._sa_engine) as session:
            new_univ = Universes(
                id=bedfile_id, bedset_id=bedset_id, method=construct_method
            )
            session.add(new_univ)
            session.commit()

        _LOGGER.info(f"Universe added to the database successfully. id: {bedfile_id}")
        return bedfile_id

    def delete_universe(self, identifier: str) -> None:
        """
        Delete universe from the database.

        Args:
            identifier: Universe identifier.

        Returns:
            None.
        """
        if not self.exists_universe(identifier):
            raise UniverseNotFoundError(f"Universe not found. id: {identifier}")

        with Session(self._sa_engine) as session:
            statement = delete(Universes).where(and_(Universes.id == identifier))
            session.execute(statement)
            session.commit()

    def add_tokenized(
        self, bed_id: str, universe_id: str, token_vector: list, overwrite: bool = False
    ) -> str:
        """
        Add tokenized bed file to the database.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.
            token_vector: List of tokens.
            overwrite: Overwrite tokenized file if it already exists.

        Returns:
            Token path.
        """

        with Session(self._sa_engine) as session:
            if not self.exists_universe(universe_id):
                raise UniverseNotFoundError(
                    f"Universe not found in the database. id: {universe_id}"
                    f"Please add universe first."
                )

            if self.exist_tokenized(bed_id, universe_id):
                if not overwrite:
                    raise TokenizeFileExistsError(
                        "Tokenized file already exists in the database. "
                        "Set overwrite to True to overwrite it."
                    )
                else:
                    self.delete_tokenized(bed_id, universe_id)

            path = self._add_zarr_s3(
                bed_id=bed_id,
                universe_id=universe_id,
                tokenized_vector=token_vector,
                overwrite=overwrite,
            )
            path = os.path.join(f"s3://{self.config.config.s3.bucket}", path)
            new_token = TokenizedBed(bed_id=bed_id, universe_id=universe_id, path=path)

            session.add(new_token)
            session.commit()
        return path

    def _add_zarr_s3(
        self,
        universe_id: str,
        bed_id: str,
        tokenized_vector: list,
        overwrite: bool = False,
    ) -> str:
        """
        Add zarr file to the database.

        Args:
            universe_id: Universe identifier.
            bed_id: Bed file identifier.
            tokenized_vector: Tokenized vector.

        Returns:
            Zarr path.
        """
        univers_group = self.config.zarr_root.require_group(universe_id)

        if not univers_group.get(bed_id):
            _LOGGER.info("Saving tokenized vector to s3")
            path = univers_group.create_dataset(bed_id, data=tokenized_vector).path
        elif overwrite:
            _LOGGER.info("Overwriting tokenized vector in s3")
            path = univers_group.create_dataset(
                bed_id, data=tokenized_vector, overwrite=True
            ).path
        else:
            raise TokenizeFileExistsError(
                "Tokenized file already exists in the database. "
                "Set overwrite to True to overwrite it."
            )

        return str(os.path.join(ZARR_TOKENIZED_FOLDER, path))

    def get_tokenized(self, bed_id: str, universe_id: str) -> TokenizedBedResponse:
        """
        Get zarr file from the database.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.

        Returns:
            Zarr path.
        """

        if not self.exist_tokenized(bed_id, universe_id):
            raise TokenizeFileNotExistError("Tokenized file not found in the database.")
        univers_group = self.config.zarr_root.require_group(universe_id)

        return TokenizedBedResponse(
            universe_id=universe_id,
            bed_id=bed_id,
            tokenized_bed=list(univers_group[bed_id]),
        )

    def delete_tokenized(self, bed_id: str, universe_id: str) -> None:
        """
        Delete tokenized bed file from the database.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.

        Returns:
            None.
        """
        if not self.exist_tokenized(bed_id, universe_id):
            raise TokenizeFileNotExistError("Tokenized file not found in the database.")
        univers_group = self.config.zarr_root.require_group(universe_id)

        del univers_group[bed_id]

        with Session(self._sa_engine) as session:
            statement = delete(TokenizedBed).where(
                and_(
                    TokenizedBed.bed_id == bed_id,
                    TokenizedBed.universe_id == universe_id,
                )
            )
            session.execute(statement)
            session.commit()

        return None

    def _get_tokenized_path(self, bed_id: str, universe_id: str) -> str:
        """
        Get tokenized path to tokenized file.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.

        Returns:
            Token path.
        """
        if not self.exist_tokenized(bed_id, universe_id):
            raise TokenizeFileNotExistError("Tokenized file not found in the database.")

        with Session(self._sa_engine) as session:
            statement = select(TokenizedBed).where(
                and_(
                    TokenizedBed.bed_id == bed_id,
                    TokenizedBed.universe_id == universe_id,
                ),
            )
            tokenized_object = session.scalar(statement)
            return str(tokenized_object.path)

    def exist_tokenized(self, bed_id: str, universe_id: str) -> bool:
        """
        Check if tokenized bed file exists in the database.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.

        Returns:
            True if tokenized bed file exists, False otherwise.
        """
        with Session(self._sa_engine) as session:
            statement = select(TokenizedBed).where(
                and_(
                    TokenizedBed.bed_id == bed_id,
                    TokenizedBed.universe_id == universe_id,
                )
            )
            tokenized_object = session.scalar(statement)
            if not tokenized_object:
                return False
            return True

    def get_tokenized_link(
        self, bed_id: str, universe_id: str
    ) -> TokenizedPathResponse:
        """
        Get tokenized link to tokenized file.

        Args:
            bed_id: Bed file identifier.
            universe_id: Universe identifier.

        Returns:
            Token link.

        Raises:
            TokenizeFileNotExistError: If the tokenized file does not exist.
        """
        file_path = self._get_tokenized_path(bed_id, universe_id)

        return TokenizedPathResponse(
            endpoint_url=self.config.config.s3.endpoint_url,
            file_path=file_path,
            bed_id=bed_id,
            universe_id=universe_id,
        )

    def get_missing_plots(
        self, plot_name: str, limit: int = 1000, offset: int = 0
    ) -> list[str]:
        """
        Get list of bed files that are missing plot.

        Args:
            plot_name: Plot name.
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            List of bed file identifiers.
        """
        if plot_name not in list(BedPlots.model_fields.keys()):
            raise BedBaseConfError(
                f"Plot name: {plot_name} is not valid. Valid names: {list(BedPlots.model_fields.keys())}"
            )

        with Session(self._sa_engine) as session:
            # Alias for subquery
            t2_alias = aliased(Files)

            # Define the subquery
            subquery = (
                select(t2_alias).where(and_(t2_alias.name == plot_name)).subquery()
            )

            query = (
                select(Bed.id)
                .outerjoin(subquery, Bed.id == subquery.c.bedfile_id)
                .where(subquery.c.bedfile_id.is_(None))
                .limit(limit)
                .offset(offset)
            )

            results = session.scalars(query)

            results = [result for result in results]

        return results

    def get_missing_stats(self, limit: int = 1000, offset: int = 0) -> list[str]:
        """
        Get list of bed files that are missing statistics.

        Args:
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            List of bed file identifiers.
        """

        with Session(self._sa_engine) as session:
            query = (
                select(BedStats)
                .where(BedStats.number_of_regions.is_(None))
                .limit(limit)
                .offset(offset)
            )

            results = session.scalars(query)

            results = [result.id for result in results]

        return results

    def get_missing_files(self, limit: int = 1000, offset: int = 0) -> list[str]:
        """
        Get list of bed files that are missing files (bigBed files).

        Args:
            limit: Number of results to return.
            offset: Offset to start from.

        Returns:
            List of bed file identifiers.
        """

        with Session(self._sa_engine) as session:
            # Alias for subquery
            t2_alias = aliased(Files)

            # Define the subquery
            subquery = select(t2_alias).where(t2_alias.name == "bigbed_file").subquery()

            query = (
                select(Bed.id)
                .outerjoin(subquery, Bed.id == subquery.c.bedfile_id)
                .where(subquery.c.bedfile_id.is_(None))
                .limit(limit)
                .offset(offset)
            )

            results = session.scalars(query)

            results = [result for result in results]

        return results

    def get_unprocessed(
        self, limit: int = 1000, offset: int = 0, genome: str | list | None = None
    ) -> BedListResult:
        """
        Get bed files that are not processed.

        Args:
            limit: Number of results to return.
            offset: Offset to start from.
            genome: Genome alias or list of genome aliases to filter by. e.g. "hg38" or
                ["hg38", "mm10"]. By default None, which means no filtering by genome.

        Returns:
            List of bed file identifiers.
        """

        if isinstance(genome, str):
            genome = [genome]

        with Session(self._sa_engine) as session:
            query = select(Bed).where(Bed.processed.is_(False))

            count_query = select(func.count()).where(Bed.processed.is_(False))

            if genome:
                or_statement = or_(*[Bed.genome_alias == k for k in genome])
                query = query.where(or_statement)
                count_query = count_query.where(or_statement)

            query = query.limit(limit).offset(offset)

            count = session.execute(count_query).one()[0]

            bed_results = session.scalars(query)

            results = []
            for bed_object in bed_results:
                results.append(
                    BedMetadataBasic(
                        id=bed_object.id,
                        name=bed_object.name,
                        genome_alias=bed_object.genome_alias,
                        genome_digest=bed_object.genome_digest,
                        bed_compliance=bed_object.bed_compliance,
                        data_format=bed_object.data_format,
                        description=bed_object.description,
                        annotation=StandardMeta(
                            **(
                                bed_object.annotations.__dict__
                                if bed_object.annotations
                                else {}
                            )
                        ),
                        last_update_date=bed_object.last_update_date,
                        submission_date=bed_object.submission_date,
                        is_universe=bed_object.is_universe,
                        license_id=bed_object.license_id,
                    )
                )

        return BedListResult(
            count=count,
            limit=limit,
            offset=offset,
            results=results,
        )

    def _update_sources(
        self,
        identifier: str,
        global_sample_id: list[str] | None = None,
        global_experiment_id: list[str] | None = None,
    ) -> None:
        """
        Add global sample and experiment ids to the bed file if they are missing.

        Args:
            identifier: Bed file identifier.
            global_sample_id: List of global sample ids.
            global_experiment_id: List of global experiment ids.

        Returns:
            None.
        """
        _LOGGER.info(f"Updating sources for bed file: {identifier}")

        with Session(self._sa_engine) as session:
            bed_statement = select(BedMetadata).where(
                and_(BedMetadata.id == identifier)
            )

            bedmetadata_object = session.scalar(bed_statement)

            if (
                global_sample_id
                and global_sample_id[0] not in bedmetadata_object.global_sample_id
            ):
                bedmetadata_object.global_sample_id.append(global_sample_id[0])

                flag_modified(bedmetadata_object, "global_sample_id")

            if (
                global_experiment_id
                and global_experiment_id[0]
                not in bedmetadata_object.global_experiment_id
            ):
                bedmetadata_object.global_experiment_id.append(global_experiment_id[0])
                flag_modified(bedmetadata_object, "global_experiment_id")

            session.commit()

    def reindex_hybrid_search(self, batch: int = 1000, purge: bool = False) -> None:
        """
        Reindex all bed files for semantic database.

        Each batch of files is embedded with one call per model (the embedding
        client splits it into requests the server accepts), then uploaded to
        Qdrant and marked as indexed.

        Args:
            batch: Number of files to embed and upload in one batch.
            purge: Resets indexed in database for all files to False. To
                continue a reindex that stopped after this step, leave it out.

        Returns:
            None.
        """

        # Add column that will indicate if this file is indexed or not
        statement = (
            select(Bed.id)
            .join(BedMetadata, Bed.id == BedMetadata.id)
            .where(Bed.indexed.is_(False))
        )
        collection = self.config.config.qdrant.hybrid_collection

        with Session(self._sa_engine) as session:
            if purge:
                self._purge_index_flag(session, Bed.indexed)

            ids = session.scalars(statement).all()
            session.commit()

            with tqdm(total=len(ids), position=0, leave=True) as pbar:
                for start in range(0, len(ids), batch):
                    wait_until_calm()
                    chunk = session.scalars(
                        select(Bed).where(Bed.id.in_(ids[start : start + batch]))
                    ).all()
                    texts = [
                        f"biosample is {result.annotations.cell_line} / {result.annotations.cell_type} / "
                        f"{result.annotations.tissue} with target {result.annotations.target} "
                        f"assay {result.annotations.assay}."
                        f"File name {result.name} with summary {result.description}"
                        for result in chunk
                    ]
                    dense_vectors = self.config.dense_encoder.embed(texts)
                    sparse_vectors = (
                        self.config.sparse_encoder.embed_sparse(texts)
                        if self.config.sparse_encoder
                        else None
                    )

                    points = []
                    for i, result in enumerate(chunk):
                        point_vectors = {"dense": dense_vectors[i].tolist()}
                        if sparse_vectors is not None:
                            indices, values = sparse_vectors[i]
                            point_vectors["sparse"] = models.SparseVector(
                                indices=indices, values=values
                            )
                        data = VectorMetadata(
                            id=result.id,
                            name=result.name,
                            description=result.description,
                            genome_alias=result.genome_alias,
                            genome_digest=result.genome_digest,
                            cell_line=result.annotations.cell_line,
                            cell_type=result.annotations.cell_type,
                            tissue=result.annotations.tissue,
                            target=result.annotations.target,
                            treatment=result.annotations.treatment,
                            assay=result.annotations.assay,
                            species_name=result.annotations.species_name,
                        )
                        points.append(
                            PointStruct(
                                id=result.id,
                                vector=point_vectors,
                                payload=data.model_dump(),
                            )
                        )

                    pbar.set_description("Uploading points to qdrant using batch...")
                    operation_info = self.config.qdrant_client.upsert(
                        collection_name=collection,
                        points=points,
                        # wait for the last batch only
                        wait=start + batch >= len(ids),
                    )
                    _LOGGER.info(operation_info.status)
                    assert (
                        operation_info.status == "completed"
                        or operation_info.status == "acknowledged"
                    )
                    for result in chunk:
                        result.indexed = True
                    session.commit()
                    pbar.write(f"Indexed {start + len(chunk)} of {len(ids)} files.")
                    pbar.update(len(chunk))

        return None

    def hybrid_search(
        self,
        query: str = "liver",
        genome_alias: str = "",
        assay: str = "",
        limit: int = 100,
        offset: int = 0,
        with_metadata: bool = True,
    ) -> BedListSearchResult:
        """
        Run semantic search for bed files using qdrant, with sparse and dense
        embeddings.

        Args:
            query: Text query to search for.
            genome_alias: Genome alias to filter results.
            assay: Filter by assay type.
            limit: Number of results to return.
            offset: Offset to start from.
            with_metadata: If True, metadata will be returned in the results. Default is True.

        Returns:
            List of bed file metadata.
        """

        must_statement = []

        if genome_alias:
            must_statement.append(
                models.FieldCondition(
                    key="genome_alias",
                    match=models.MatchValue(value=genome_alias),
                )
            )
        if assay:
            must_statement.append(
                models.FieldCondition(
                    key="assay",
                    match=models.MatchValue(value=assay),
                )
            )

        dense_query = self.config.dense_encoder.forward(query).tolist()
        if self.config.sparse_encoder:
            sparse_embeddings = self._embed_sparse(query)

            hybrid_query = [
                # Dense retrieval: semantic understanding
                models.Prefetch(
                    query=dense_query, using="dense", limit=limit + offset + 100
                ),
                # Sparse retrieval: exact technical term matching
                models.Prefetch(
                    query=sparse_embeddings, using="sparse", limit=limit + offset + 100
                ),
            ]
        else:
            hybrid_query = [
                # Dense retrieval: semantic understanding
                models.Prefetch(
                    query=dense_query, using="dense", limit=limit + offset + 100
                ),
            ]

        results = self.config.qdrant_client.query_points(
            collection_name=self.config.config.qdrant.hybrid_collection,
            limit=limit,
            offset=offset,
            prefetch=hybrid_query,
            query=models.FusionQuery(fusion=models.Fusion.RRF),
            with_payload=True,
            with_vectors=True,
            search_params=models.SearchParams(
                exact=True,
            ),
            query_filter=(
                models.Filter(must=must_statement) if must_statement else None
            ),
        )

        result_list = []
        for result in results.points:
            result_id = _bed_id_from_point_id(result.id)

            if with_metadata:
                metadata = self.get(result_id, full=False)
            else:
                metadata = None

            result_list.append(
                QdrantSearchResult(
                    id=result_id,
                    payload=result.payload,
                    score=result.score,
                    metadata=metadata,
                )
            )

        if with_metadata:
            count = self.bb_agent.count_beds()
        else:
            count = 0

        return BedListSearchResult(
            count=count,
            limit=limit,
            offset=offset,
            results=result_list,
        )
