import logging

from geniml.io.utils import compute_md5sum_bedset
from sqlalchemy import Float, Numeric, func, or_, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from bbconf.config_parser import BedBaseConfig
from bbconf.const import PKG_NAME
from bbconf.db_utils import Bed, BedFileBedSetRelation, BedSets, BedStats, Files
from bbconf.exceptions import (
    BedBaseConfError,
    BEDFileNotFoundError,
    BedSetExistsError,
    BedSetNotFoundError,
    BedSetTrackHubLimitError,
)
from bbconf.helpers import trackdb_value
from bbconf.models.bed_models import BedStatsModel, StandardMeta
from bbconf.models.bedset_models import (
    BedMetadataBasic,
    BedSetBedFiles,
    BedSetDistributions,
    BedSetListResult,
    BedSetMetadata,
    BedSetPEP,
    BedSetPlots,
    BedSetStats,
    FileModel,
)
from bbconf.modules.aggregation import aggregate_collection

_LOGGER = logging.getLogger(PKG_NAME)


class BedAgentBedSet:
    """
    Class that represents Bedset in Database.

    This class has method to add, delete, get files and metadata from the database.
    """

    def __init__(self, config: BedBaseConfig):
        """
        Initialize BedAgentBedSet.

        Args:
            config: Config object.
        """
        self.config = config
        self._db_engine = self.config.db_engine

    def get(self, identifier: str, full: bool = False) -> BedSetMetadata:
        """
        Get file metadata by identifier.

        Args:
            identifier: Bed file identifier.
            full: Return full record with stats, plots, files and metadata.

        Returns:
            BED file metadata.
        """

        statement = select(BedSets).where(BedSets.id == identifier)

        with Session(self._db_engine.engine) as session:
            bedset_obj = session.scalar(statement)
            if not bedset_obj:
                raise BedSetNotFoundError(identifier)
            list_of_bedfiles = [
                bedset_obj.bedfile_id for bedset_obj in bedset_obj.bedfiles
            ]
            if full:
                plots = BedSetPlots()
                for plot in bedset_obj.files:
                    setattr(plots, plot.name, FileModel(**plot.__dict__))

                stats = BedSetStats(
                    mean=BedStatsModel(**(bedset_obj.bedset_means or {})),
                    sd=BedStatsModel(**(bedset_obj.bedset_standard_deviation or {})),
                ).model_dump()

                # Include collection-level distribution stats if available.
                if bedset_obj.bedset_stats:
                    distributions = BedSetDistributions(
                        **bedset_obj.bedset_stats
                    ).model_dump()
                else:
                    distributions = None
            else:
                plots = None
                stats = None
                distributions = None

            bedset_metadata = BedSetMetadata(
                id=bedset_obj.id,
                name=bedset_obj.name,
                description=bedset_obj.description,
                md5sum=bedset_obj.md5sum,
                statistics=stats,
                distributions=distributions,
                plots=plots,
                bed_ids=list_of_bedfiles,
                bedfile_count=bedset_obj.bedfile_count,
                submission_date=bedset_obj.submission_date,
                last_update_date=bedset_obj.last_update_date,
                author=bedset_obj.author,
                source=bedset_obj.source,
            )

        return bedset_metadata

    def get_plots(self, identifier: str) -> BedSetPlots:
        """
        Get plots for bedset by identifier.

        Args:
            identifier: Bedset identifier.

        Returns:
            Bedset plots.
        """
        statement = select(BedSets).where(BedSets.id == identifier)

        with Session(self._db_engine.engine) as session:
            bedset_object = session.scalar(statement)
            if not bedset_object:
                raise BedSetNotFoundError(f"Bed file with id: {identifier} not found.")
            bedset_files = BedSetPlots()
            for result in bedset_object.files:
                if result.name in BedSetPlots.model_fields:
                    setattr(
                        bedset_files,
                        result.name,
                        FileModel(
                            **result.__dict__,
                            object_id=f"bed.{identifier}.{result.name}",
                            access_methods=self.config.construct_access_method_list(
                                result.path
                            ),
                        ),
                    )
        return bedset_files

    def get_objects(self, identifier: str) -> dict[str, FileModel]:
        """
        Get objects for bedset by identifier.

        Args:
            identifier: Bedset identifier.

        Returns:
            Bedset objects.
        """
        statement = select(BedSets).where(BedSets.id == identifier)
        return_dict = {}

        with Session(self._db_engine.engine) as session:
            bedset_object = session.scalar(statement)
            if not bedset_object:
                raise BedSetNotFoundError(f"Bedset with id: {identifier} not found.")
            for result in bedset_object.files:
                return_dict[result.name] = FileModel(
                    **result.__dict__,
                    object_id=f"bed.{identifier}.{result.name}",
                    access_methods=self.config.construct_access_method_list(
                        result.path
                    ),
                )

        return return_dict

    def get_statistics(self, identifier: str) -> BedSetStats:
        """
        Get statistics for bedset by identifier.

        Args:
            identifier: Bedset identifier.

        Returns:
            Bedset statistics.
        """
        statement = select(BedSets).where(BedSets.id == identifier)
        with Session(self._db_engine.engine) as session:
            bedset_object = session.scalar(statement)
            if not bedset_object:
                raise BedSetNotFoundError(f"Bedset with id: {identifier} not found.")
            return BedSetStats(
                mean=BedStatsModel(**(bedset_object.bedset_means or {})),
                sd=BedStatsModel(**(bedset_object.bedset_standard_deviation or {})),
            )

    def get_distributions(self, identifier: str) -> BedSetDistributions:
        """
        Get distribution statistics for bedset by identifier.

        Returns aggregated distribution data from the bedset_stats JSONB column.
        Falls back to wrapping old scalar stats if the JSONB is not populated.

        Args:
            identifier: Bedset identifier.

        Returns:
            BedSetDistributions with aggregated distributions.
        """
        statement = select(BedSets).where(BedSets.id == identifier)
        with Session(self._db_engine.engine) as session:
            bedset_object = session.scalar(statement)
            if not bedset_object:
                raise BedSetNotFoundError(f"Bedset with id: {identifier} not found.")
            if bedset_object.bedset_stats:
                return BedSetDistributions(**bedset_object.bedset_stats)
            # Fallback: wrap old scalar columns.
            n_files = bedset_object.bedfile_count
            return BedSetDistributions(
                n_files=n_files,
                scalar_summaries=_old_stats_to_scalar_summaries(
                    bedset_object.bedset_means,
                    bedset_object.bedset_standard_deviation,
                    n_files,
                ),
            )

    def get_bedset_pep(self, identifier: str) -> dict:
        """
        Create pep file for a bedset.

        Args:
            identifier: Bedset identifier.

        Returns:
            Pep dict.
        """

        statement = select(BedFileBedSetRelation).where(
            BedFileBedSetRelation.bedset_id == identifier
        )

        with Session(self._db_engine.engine) as session:
            bedfile_bedset = session.scalars(statement)
            bedfiles = [res.bedfile for res in bedfile_bedset]

            if len(bedfiles) == 0:
                raise BedSetNotFoundError(identifier)
            else:
                bedfile_meta_list = []

                for bedfile in bedfiles:
                    try:
                        annotation = bedfile.annotations.__dict__
                    except AttributeError:
                        annotation = {}

                    bedfile_metadata = BedSetPEP(
                        sample_name=bedfile.id,
                        original_name=bedfile.name,
                        genome_alias=bedfile.genome_alias,
                        genome_digest=bedfile.genome_digest,
                        bed_compliance=bedfile.bed_compliance,
                        data_format=bedfile.data_format,
                        description=bedfile.description,
                        url=f"https://data2.bedbase.org/files/{bedfile.id[0]}/{bedfile.id[1]}/{bedfile.id}.bed.gz",
                        **annotation,
                    )
                    bedfile_meta_list.append(bedfile_metadata.model_dump())

                bedset = session.scalar(select(BedSets).where(BedSets.id == identifier))

                pep_config = {
                    "pep_version": "2.1.0",
                    "name": bedset.id,
                    "description": bedset.description,
                    "md5sum": bedset.md5sum,
                    "author": bedset.author,
                    "source": bedset.source,
                }

        return {
            "_config": pep_config,
            "_sample_dict": bedfile_meta_list,
            "_subsample_list": [],
        }

    def get_track_hub_file(self, identifier: str) -> str:
        """
        Get track hub file for bedset.

        Args:
            identifier: Bedset identifier.

        Returns:
            Track hub file.
        """
        statement = select(BedFileBedSetRelation).where(
            BedFileBedSetRelation.bedset_id == identifier
        )

        trackDb_txt = ""

        with Session(self._db_engine.engine) as session:
            bs2bf_objects = session.scalars(statement)
            if not bs2bf_objects:
                raise BedSetNotFoundError(f"Bedset with id: {identifier} not found.")

            relationship_objects = [relationship for relationship in bs2bf_objects]

            if len(relationship_objects) > 20:
                raise BedSetTrackHubLimitError(
                    "Number of bedfiles exceeds 20. Unable to process request for track hub."
                )

            for bs2bf_obj in relationship_objects:
                bed_obj = bs2bf_obj.bedfile

                try:
                    bigbed_url = None
                    for bedfile in bed_obj.files:
                        if bedfile.name == "bigbed_file":
                            bigbed_url = self.config.get_prefixed_uri(
                                postfix=bedfile.path, access_id="http"
                            )
                            break
                    if not bigbed_url:
                        _LOGGER.debug(
                            f"BigBed file for bedfile {bs2bf_obj.bedfile_id} not found."
                        )
                        continue
                except AttributeError:
                    _LOGGER.debug(
                        f"BigBed file for bedfile {bs2bf_obj.bedfile_id} not found."
                    )
                    continue
                name = bed_obj.name or bed_obj.id
                description = (bed_obj.description or "").strip()
                long_label = f"{name}: {description}" if description else name
                trackDb_txt += (
                    # track must start with a letter and use only [A-Za-z0-9_-]
                    f"track\tbedbase_{bed_obj.id}\n"
                    "type\tbigBed\n"
                    f"bigDataUrl\t{bigbed_url}\n"
                    f"shortLabel\t{trackdb_value(name, 17) or bed_obj.id[:17]}\n"
                    f"longLabel\t{trackdb_value(long_label, 76) or bed_obj.id}\n"
                    "visibility\tfull\n\n"
                )
        return trackDb_txt

    def create(
        self,
        identifier: str,
        name: str,
        bedid_list: list[str],
        description: str | None = None,
        statistics: bool = False,
        annotation: dict | None = None,
        plots: dict | None = None,
        upload_s3: bool = False,
        local_path: str = "",
        no_fail: bool = False,
        overwrite: bool = False,
        processed: bool = True,
        summary_seconds: int | None = None,
    ) -> None:
        """
        Create bedset in the database.

        If the database is down or stops a query, this raises that error and saves
        nothing, not a bedset without its summary.

        Args:
            identifier: Bedset identifier.
            name: Bedset name.
            description: Bedset description.
            bedid_list: List of bed file identifiers.
            statistics: Calculate statistics for bedset.
            annotation: Bedset annotation (author, source).
            plots: Dictionary with plots.
            upload_s3: Upload bedset to s3.
            local_path: Local path to the output files.
            no_fail: Do not raise an error if bedset already exists.
            overwrite: Overwrite the record in the database.
            processed: Flag to indicate that bedset is processed. [Default: True].
            summary_seconds: Time limit for each query of the summary, instead of
                the connection's own limit. For sets of several thousand files.

        Returns:
            None.
        """
        _LOGGER.info(f"Creating bedset '{identifier}'")

        if statistics:
            stats = self._calculate_statistics(bedid_list)
            # Also compute collection-level distribution aggregation
            # (populated for gtars-processed beds; skipped gracefully otherwise).
            try:
                dist_stats = aggregate_collection(
                    self._db_engine.engine,
                    bedid_list,
                    statement_seconds=summary_seconds,
                )
            except (OperationalError, PoolTimeoutError):
                raise
            except Exception:
                _LOGGER.exception(
                    "Distribution aggregation failed (beds may lack distributions); continuing without bedset_stats."
                )
                dist_stats = None
        else:
            stats = None
            dist_stats = None
        if self.exists(identifier):
            if no_fail and not overwrite:
                _LOGGER.warning(
                    f"Bedset '{identifier}' already exists. no_fail=True. Skipping updating bedset."
                )
                return None

            if not overwrite:
                raise BedSetExistsError(
                    f"BEDset already exist in the database: {identifier}"
                )

            self.delete(identifier)

        if not isinstance(annotation, dict):
            annotation = {}

        if no_fail:
            bedid_list = list(set(bedid_list))

        new_bedset = BedSets(
            id=identifier,
            name=name,
            description=description,
            summary=annotation.get("summary"),
            bedset_means=stats.mean.model_dump() if stats else None,
            bedset_standard_deviation=stats.sd.model_dump() if stats else None,
            bedset_stats=dist_stats.model_dump() if dist_stats else None,
            md5sum=compute_md5sum_bedset(bedid_list),
            author=annotation.get("author"),
            source=annotation.get("source"),
            processed=processed,
            bedfile_count=len(bedid_list),
        )

        if upload_s3:
            plots = BedSetPlots(**plots) if plots else BedSetPlots()
            plots = self.config.upload_files_s3(
                identifier, files=plots, base_path=local_path, type="bedsets"
            )

        try:
            with Session(self._db_engine.engine) as session:
                session.add(new_bedset)

                for bedfile in bedid_list:
                    session.add(
                        BedFileBedSetRelation(bedset_id=identifier, bedfile_id=bedfile)
                    )
                if upload_s3:
                    for k, v in plots:
                        if v:
                            new_file = Files(
                                **v.model_dump(exclude_none=True, exclude_unset=True),
                                bedset_id=identifier,
                                type="plot",
                            )
                            session.add(new_file)

                session.commit()
        except IntegrityError as _:
            raise BEDFileNotFoundError(
                "Failed to create bedset. One of the bedfiles does not exist."
            )
        except (OperationalError, PoolTimeoutError):
            raise
        except Exception as _:
            if not no_fail:
                raise BedBaseConfError("Failed to create bedset. SQL error.")

        _LOGGER.info(f"Bedset '{identifier}' was created successfully")
        return None

    def _calculate_statistics(self, bed_ids: list[str]) -> BedSetStats:
        """
        Calculate statistics for bedset.

        Args:
            bed_ids: List of bed file identifiers.

        Returns:
            Statistics.
        """

        _LOGGER.info("Calculating bedset statistics")
        numeric_columns = [
            name
            for name, field in BedStatsModel.model_fields.items()
            if field.annotation in (float, float | None)
        ]

        bedset_sd = {}
        bedset_mean = {}
        with Session(self._db_engine.engine) as session:
            for column_name in numeric_columns:
                mean_bedset_statement = select(
                    func.round(
                        func.avg(getattr(BedStats, column_name)).cast(Numeric), 4
                    ).cast(Float)
                ).where(BedStats.id.in_(bed_ids))

                sd_bedset_statement = select(
                    func.round(
                        func.stddev(getattr(BedStats, column_name)).cast(Numeric),
                        4,
                    ).cast(Float)
                ).where(BedStats.id.in_(bed_ids))

                bedset_sd[column_name] = session.execute(sd_bedset_statement).one()[0]
                bedset_mean[column_name] = session.execute(mean_bedset_statement).one()[
                    0
                ]

            bedset_stats = BedSetStats(
                mean=bedset_mean,
                sd=bedset_sd,
            )

        _LOGGER.info("Bedset statistics were calculated successfully")
        return bedset_stats

    def get_ids_list(
        self, query: str | None = None, limit: int = 10, offset: int = 0
    ) -> BedSetListResult:
        """
        Find (search) bedsets from the database.

        Use `get(identifier)` to
            fetch a single bedset's member ids. `bedfile_count` is populated
            directly from the denormalized column, so it's free.

        Args:
            query: Search query.
            limit: Limit of results.
            offset: Offset of results.

        Returns:
            List of bedsets.
        """
        statement = select(BedSets)
        count_statement = select(func.count(BedSets.id))
        if query:
            query = query.strip()
            sql_search_str = f"%{query}%"
            statement = statement.where(
                or_(
                    BedSets.name.ilike(sql_search_str),
                    BedSets.description.ilike(sql_search_str),
                )
            )
            count_statement = count_statement.where(
                or_(
                    BedSets.name.ilike(sql_search_str),
                    BedSets.description.ilike(sql_search_str),
                )
            )

        with Session(self._db_engine.engine) as session:
            bedset_list = session.scalars(
                statement.order_by(BedSets.id).limit(limit).offset(offset)
            )
            bedset_count = session.execute(count_statement).one()

            result_list = [
                BedSetMetadata(
                    id=bedset_obj.id,
                    name=bedset_obj.name,
                    description=bedset_obj.description,
                    md5sum=bedset_obj.md5sum,
                    bedfile_count=bedset_obj.bedfile_count,
                    submission_date=bedset_obj.submission_date,
                    last_update_date=bedset_obj.last_update_date,
                    author=bedset_obj.author,
                    source=bedset_obj.source,
                )
                for bedset_obj in bedset_list
            ]

        return BedSetListResult(
            count=bedset_count[0],
            limit=limit,
            offset=offset,
            results=result_list,
        )

    def get_bedset_bedfiles(self, identifier: str) -> BedSetBedFiles:
        """
        Get list of bedfiles in bedset.

        Args:
            identifier: Bedset identifier.

        Returns:
            List of bedfiles.
        """
        sub_statement = select(BedFileBedSetRelation.bedfile_id).where(
            BedFileBedSetRelation.bedset_id == identifier
        )
        statement = select(Bed).where(Bed.id.in_(sub_statement))

        with Session(self._db_engine.engine) as session:
            bedfiles_list = session.scalars(statement)
            results = [
                BedMetadataBasic(
                    **bedfile_obj.__dict__,
                    annotation=StandardMeta(
                        **(
                            bedfile_obj.annotations.__dict__
                            if bedfile_obj.annotations
                            else {}
                        )
                    ),
                )
                for bedfile_obj in bedfiles_list
            ]

        return BedSetBedFiles(
            count=len(results),
            results=results,
        )

    def delete(self, identifier: str) -> None:
        """
        Delete bed file from the database.

        Args:
            identifier: Bedset identifier.

        Returns:
            None.
        """
        if not self.exists(identifier):
            raise BedSetNotFoundError(identifier)

        _LOGGER.info(f"Deleting bedset '{identifier}'")

        with Session(self._db_engine.engine) as session:
            statement = select(BedSets).where(BedSets.id == identifier)

            bedset_obj = session.scalar(statement)
            files = [FileModel(**k.__dict__) for k in bedset_obj.files]

            session.delete(bedset_obj)
            session.commit()

        if files:
            self.config.delete_files_s3(files)

    def exists(self, identifier: str) -> bool:
        """
        Check if bedset exists in the database.

        Args:
            identifier: Bedset identifier.

        Returns:
            True if bedset exists, False otherwise.
        """
        statement = select(BedSets).where(BedSets.id == identifier)
        with Session(self._db_engine.engine) as session:
            result = session.execute(statement).one_or_none()
        if result:
            return True
        return False

    def get_unprocessed(self, limit: int = 100, offset: int = 0) -> BedSetListResult:
        """
        Get unprocessed bedset from the database.

        Args:
            limit: Limit of results.
            offset: Offset of results.

        Returns:
            Bedset metadata.
        """

        with Session(self._db_engine.engine) as session:
            statement = (
                select(BedSets)
                .where(BedSets.processed.is_(False))
                .limit(limit)
                .offset(offset)
            )
            count_statement = select(func.count()).where(BedSets.processed.is_(False))

            count = session.execute(count_statement).one()[0]

            bedset_object_list = session.scalars(statement)

            results = []

            for bedset_obj in bedset_object_list:
                list_of_bedfiles = [
                    bedset_obj.bedfile_id for bedset_obj in bedset_obj.bedfiles
                ]

                results.append(
                    BedSetMetadata(
                        id=bedset_obj.id,
                        name=bedset_obj.name,
                        description=bedset_obj.description,
                        md5sum=bedset_obj.md5sum,
                        statistics=None,
                        plots=None,
                        bed_ids=list_of_bedfiles,
                        bedfile_count=bedset_obj.bedfile_count,
                        submission_date=bedset_obj.submission_date,
                        last_update_date=bedset_obj.last_update_date,
                        author=bedset_obj.author,
                        source=bedset_obj.source,
                    )
                )

        return BedSetListResult(
            count=count,
            limit=limit,
            offset=offset,
            results=results,
        )

    def add_bedfile(self, identifier: str, bedfile: str) -> None:
        raise NotImplementedError

    def delete_bedfile(self, identifier: str, bedfile: str) -> None:
        raise NotImplementedError


def _old_stats_to_scalar_summaries(
    bedset_means: dict | None,
    bedset_sd: dict | None,
    n_files: int = 0,
) -> dict | None:
    """Convert old bedset_means/bedset_standard_deviation to scalar_summaries.

    Maps the key scalar fields from old-style BedSetStats(mean, sd) to the new
    BedSetDistributions.scalar_summaries format so that bedsets created before
    distribution aggregation still expose scalar summaries.

    ``histogram`` is None: the old columns store only a mean and sd, so there
    are no per-file values to bin. The key is present so the shape matches the
    aggregation path and consumers can branch on it rather than on its absence.
    """
    if not bedset_means:
        return None

    scalar_keys = [
        "number_of_regions",
        "mean_region_width",
        "median_tss_dist",
        "gc_content",
    ]
    result = {}
    for key in scalar_keys:
        mean_val = bedset_means.get(key)
        sd_val = (bedset_sd or {}).get(key)
        if mean_val is not None:
            result[key] = {
                "mean": mean_val,
                "sd": sd_val or 0.0,
                "n": n_files,
                "histogram": None,
            }

    return result or None
