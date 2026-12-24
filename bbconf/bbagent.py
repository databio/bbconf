import datetime
import logging
import statistics
import threading
import time
from collections import Counter
from concurrent.futures import Future
from functools import cached_property
from pathlib import Path

import numpy as np
from sqlalchemy.engine import ScalarResult
from sqlalchemy.orm import Session
from sqlalchemy.sql import and_, distinct, func, or_, select

from bbconf.config_parser.bedbaseconfig import BedBaseConfig
from bbconf.db_utils import (
    Bed,
    BedMetadata,
    BedSets,
    BedStats,
    Files,
    GeoGsmStatus,
    License,
    ReferenceGenome,
    UsageBedMeta,
    UsageBedSetMeta,
    UsageFiles,
    UsageSearch,
)
from bbconf.models.base_models import (
    AllFilesInfo,
    BinValues,
    FileInfo,
    FileStats,
    GEOStatistics,
    StatsReturn,
    UsageItem,
    UsageModel,
    UsageResponse,
    UsageStats,
)
from bbconf.modules.analysis_files import BedAgentAnalysisFile
from bbconf.modules.bedfiles import BedAgentBedFile
from bbconf.modules.bedsets import BedAgentBedSet
from bbconf.modules.objects import BBObjects
from bbconf.modules.snapshots import BedAgentSnapshot

from .const import PKG_NAME

_LOGGER = logging.getLogger(PKG_NAME)

# Counts that read a whole table or index. Each is kept for an hour.
COUNTS = {
    "files": select(Bed.genome_alias, Bed.bed_compliance, func.count()).group_by(
        Bed.genome_alias, Bed.bed_compliance
    ),
    "assays": select(BedMetadata.assay, func.count()).group_by(BedMetadata.assay),
    "bedsets": select(func.count(BedSets.id)),
}
COUNT_SECONDS = 3600
COUNT_RETRY_SECONDS = 300  # after a count that failed, if there is an older one


class BedBaseAgent:
    def __init__(
        self,
        config: Path | str,
        init_ml: bool = True,
    ):
        """
        Initialize connection to the pep_db database. You can use the basic connection parameters
        or libpq connection string.

        Args:
            config: Path to the configuration file.
            init_ml: Initialize ML models for search (default: True).
        """

        self.config = BedBaseConfig(config, init_ml)

        self._bed = BedAgentBedFile(self.config, self)
        self._bedset = BedAgentBedSet(self.config)
        self._objects = BBObjects(self.config)
        self._snapshot = BedAgentSnapshot(self.config)
        self._analysis_files = BedAgentAnalysisFile(self.config)

        # Name in COUNTS: (rows, when to count again), and the counts that run now.
        # The lock guards these two dicts only. It is never held during a query.
        self._counts_cache: dict[str, tuple[list, float]] = {}
        self._counts_running: dict[str, Future] = {}
        self._counts_lock = threading.Lock()

    @property
    def bed(self) -> BedAgentBedFile:
        return self._bed

    @property
    def bedset(self) -> BedAgentBedSet:
        return self._bedset

    @property
    def objects(self) -> BBObjects:
        return self._objects

    @property
    def snapshot(self) -> BedAgentSnapshot:
        return self._snapshot

    @property
    def analysis_files(self) -> BedAgentAnalysisFile:
        return self._analysis_files

    def __repr__(self) -> str:
        repr = f"BedBaseAgent(config={self.config})"
        repr += f"\n{self.bed}"
        repr += f"\n{self.bedset}"
        repr += f"\n{self.objects}"
        return repr

    def get_stats(self) -> StatsReturn:
        """
        Get the number of BED files, BED sets and genomes, up to an hour old.

        Returns:
            Statistics.
        """
        genomes = {alias for alias, _, _ in self._counted("files")}
        return StatsReturn(
            bedfiles_number=self.count_beds(),
            bedsets_number=self._counted("bedsets")[0][0],
            genomes_number=len(genomes - {None}),
        )

    def get_detailed_stats(self, concise: bool = False) -> FileStats:
        """
        Get comprehensive statistics for all bed files.

        Args:
            concise: If True, return only top 20 items for each category.

        Returns:
            FileStats object containing detailed statistics.
        """

        _LOGGER.info("Getting detailed statistics for all bed files")

        numeric_stats_statement = (
            select(
                BedStats.number_of_regions,
                BedStats.mean_region_width,
                Files.size,
            )
            .select_from(Bed)
            .join(BedStats, BedStats.id == Bed.id)
            .join(Files, Files.bedfile_id == Bed.id)
            .where(
                Files.name == "bed_file",
                BedStats.number_of_regions.is_not(None),
                BedStats.mean_region_width.is_not(None),
                Files.size.is_not(None),
            )
        )

        with Session(self.config.db_engine.engine) as session:
            bed_compliance = {
                f[0]: f[1]
                for f in session.execute(
                    select(Bed.bed_compliance, func.count(Bed.bed_compliance))
                    .where(Bed.bed_compliance.is_not(None))
                    .group_by(Bed.bed_compliance)
                    .order_by(func.count(Bed.bed_compliance).desc())
                ).all()
            }
            data_format = {
                f[0]: f[1]
                for f in session.execute(
                    select(Bed.data_format, func.count(Bed.data_format))
                    .where(Bed.data_format.is_not(None))
                    .group_by(Bed.data_format)
                    .order_by(func.count(Bed.data_format).desc())
                ).all()
            }
            file_genomes = {
                f[0]: f[1]
                for f in session.execute(
                    select(Bed.genome_alias, func.count(Bed.genome_alias))
                    .where(Bed.genome_alias.is_not(None))
                    .group_by(Bed.genome_alias)
                    .order_by(func.count(Bed.genome_alias).desc())
                ).all()
            }
            file_organism = {
                f[0]: f[1]
                for f in session.execute(
                    select(
                        BedMetadata.species_name, func.count(BedMetadata.species_name)
                    )
                    .where(BedMetadata.species_name.is_not(None))
                    .group_by(BedMetadata.species_name)
                    .order_by(func.count(BedMetadata.species_name).desc())
                ).all()
            }
            file_assay = {
                f[0]: f[1]
                for f in session.execute(
                    select(BedMetadata.assay, func.count(BedMetadata.assay))
                    .where(BedMetadata.assay.is_not(None))
                    .group_by(BedMetadata.assay)
                    .order_by(func.count(BedMetadata.assay).desc())
                ).all()
            }
            cell_line = {
                f[0]: f[1]
                for f in session.execute(
                    select(BedMetadata.cell_line, func.count(BedMetadata.cell_line))
                    .where(BedMetadata.cell_line.is_not(None))
                    .group_by(BedMetadata.cell_line)
                    .order_by(func.count(BedMetadata.cell_line).desc())
                ).all()
            }

            bed_comments = self._stats_comments(session)
            geo_status = self._stats_geo_status(session)

            numeric_rows = session.execute(numeric_stats_statement).all()

            geo_stats = self._get_geo_stats(session)

        slice_value = 20

        number_of_regions = [row[0] for row in numeric_rows]
        list_mean_width = [row[1] for row in numeric_rows]
        list_file_size = [row[2] for row in numeric_rows]

        number_of_regions_bins = self._bin_number_of_regions(number_of_regions)
        list_mean_width_bins = self._bin_mean_region_width(list_mean_width)
        list_file_size_bins = self._bin_file_size(list_file_size)

        if concise:
            bed_compliance_concise = dict(list(bed_compliance.items())[0:slice_value])
            bed_compliance_concise["other"] = sum(
                list(bed_compliance.values())[slice_value:]
            )
            if "" in bed_compliance_concise:
                bed_compliance_concise["other"] = (
                    bed_compliance_concise["other"] + bed_compliance_concise[""]
                )
                bed_compliance_concise.pop("")

            file_genomes_concise = dict(list(file_genomes.items())[0:slice_value])
            file_genomes_concise["other"] = sum(
                list(file_genomes.values())[slice_value:]
            ) + file_genomes.get("other", 0)
            if "" in file_genomes_concise:
                file_genomes_concise["other"] = (
                    file_genomes_concise["other"] + file_genomes_concise[""]
                )
                file_genomes_concise.pop("")

            file_organism_concise = dict(list(file_organism.items())[0:slice_value])
            file_organism_concise["other"] = sum(
                list(file_organism.values())[slice_value:]
            ) + file_organism.get("other", 0)
            if "" in file_organism_concise:
                file_organism_concise["other"] = (
                    file_organism_concise["other"] + file_organism_concise[""]
                )
                file_organism_concise.pop("")
            file_assay_concise = dict(list(file_assay.items())[0:slice_value])
            file_assay_concise["other"] = sum(
                list(file_assay.values())[slice_value:]
            ) + file_assay.get("other", 0)
            if "" in file_assay_concise:
                file_assay_concise["other"] = (
                    file_assay_concise["other"] + file_assay_concise[""]
                )
                file_assay_concise.pop("")
            if "OTHER" in file_assay_concise:
                file_assay_concise["other"] = (
                    file_assay_concise["other"] + file_assay_concise["OTHER"]
                )
                file_assay_concise.pop("OTHER")

            cell_line_concise = dict(list(cell_line.items())[0:slice_value])
            cell_line_concise["other"] = sum(
                list(cell_line.values())[slice_value:]
            ) + cell_line.get("other", 0)
            if "" in cell_line_concise:
                cell_line_concise["other"] = (
                    cell_line_concise["other"] + cell_line_concise[""]
                )
                cell_line_concise.pop("")

            return FileStats(
                data_format=data_format,
                bed_compliance=bed_compliance_concise,
                file_genome=file_genomes_concise,
                file_organism=file_organism_concise,
                file_assay=file_assay_concise,
                cell_line=cell_line_concise,
                bed_comments=bed_comments,
                geo_status=geo_status,
                mean_region_width=list_mean_width_bins,
                file_size=list_file_size_bins,
                number_of_regions=number_of_regions_bins,
                geo=geo_stats,
            )

        return FileStats(
            data_format=data_format,
            bed_compliance=bed_compliance,
            file_genome=file_genomes,
            file_organism=file_organism,
            file_assay=file_assay,
            cell_line=cell_line,
            bed_comments=bed_comments,
            geo_status=geo_status,
            mean_region_width=list_mean_width_bins,
            file_size=list_file_size_bins,
            number_of_regions=number_of_regions_bins,
            geo=geo_stats,
        )

    def get_detailed_usage(self) -> UsageStats:
        """
        Get detailed usage statistics for the bedbase platform.
        This method will only return top 20 items for each category.

        Returns:
            UsageStats object containing detailed usage statistics.
        """

        _LOGGER.info("Getting detailed usage statistics.")

        with Session(self.config.db_engine.engine) as session:
            bed_metadata = {
                f[0]: f[1]
                for f in session.execute(
                    select(UsageBedMeta.bed_id, func.sum(UsageBedMeta.count))
                    .group_by(UsageBedMeta.bed_id)
                    .order_by(func.sum(UsageBedMeta.count).desc())
                    .limit(20)
                ).all()
            }
            bedset_metadata = {
                f[0]: f[1]
                for f in session.execute(
                    select(UsageBedSetMeta.bedset_id, func.sum(UsageBedSetMeta.count))
                    .group_by(UsageBedSetMeta.bedset_id)
                    .order_by(func.sum(UsageBedSetMeta.count).desc())
                    .limit(20)
                ).all()
            }

            bed_search_terms = {
                f[0]: f[1]
                for f in session.execute(
                    select(UsageSearch.query, func.sum(UsageSearch.count))
                    .where(UsageSearch.type == "bed")
                    .group_by(UsageSearch.query)
                    .order_by(func.sum(UsageSearch.count).desc())
                    .limit(20)
                ).all()
                if f[0]
            }

            bedset_search_terms = {
                f[0]: f[1]
                for f in session.execute(
                    select(UsageSearch.query, func.sum(UsageSearch.count))
                    .where(UsageSearch.type == "bedset")
                    .group_by(UsageSearch.query)
                    .order_by(func.sum(UsageSearch.count).desc())
                    .limit(20)
                ).all()
                if f[0]
            }

            bed_downloads = {
                f[0].split("/")[-1].split(".")[0]: f[1]
                for f in session.execute(
                    select(UsageFiles.file_path, func.sum(UsageFiles.count))
                    .group_by(UsageFiles.file_path)
                    .order_by(func.sum(UsageFiles.count).desc())
                    .limit(20)
                ).all()
            }

        return UsageStats(
            bed_metadata=bed_metadata,
            bedset_metadata=bedset_metadata,
            bed_search_terms=bed_search_terms,
            bedset_search_terms=bedset_search_terms,
            bed_downloads=bed_downloads,
        )

    def get_usage(
        self,
        event_type: str,
        date_from: datetime.datetime | None = None,
        date_to: datetime.datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> UsageResponse:
        """
        Get per-key usage counts for a single event type, optionally restricted
        to a date range.

        Unlike get_detailed_usage (which sums across all time and is hardcoded to
        the top 20 keys), this method groups by key and sums the counts of the
        time-bucketed rows whose window overlaps the requested date range, and
        supports pagination. It is read-only and does not modify any usage data.

        Args:
            event_type: One of "files", "bed_meta", "bedset_meta", "bed_search",
                "bedset_search".
            date_from: Include only rows whose window ends on or after this date
                (date_to >= date_from). None means no lower bound.
            date_to: Include only rows whose window starts on or before this date
                (date_from <= date_to). None means no upper bound.
            limit: Maximum number of keys to return (>= 1).
            offset: Number of keys to skip (for pagination).

        Returns:
            UsageResponse with per-key counts ordered by count descending.
        """
        # model, key column, and (for UsageSearch) the `type` filter value.
        usage_map = {
            "files": (UsageFiles, UsageFiles.file_path, None),
            "bed_meta": (UsageBedMeta, UsageBedMeta.bed_id, None),
            "bedset_meta": (UsageBedSetMeta, UsageBedSetMeta.bedset_id, None),
            "bed_search": (UsageSearch, UsageSearch.query, "bed"),
            "bedset_search": (UsageSearch, UsageSearch.query, "bedset"),
        }

        if event_type not in usage_map:
            raise ValueError(
                f"Invalid event_type '{event_type}'. Must be one of: "
                f"{', '.join(usage_map)}."
            )
        if limit < 1 or offset < 0:
            raise ValueError("limit must be >= 1 and offset >= 0.")

        model, key_column, search_type = usage_map[event_type]

        _LOGGER.info(f"Getting usage statistics for event type '{event_type}'.")

        statement = (
            select(key_column, func.sum(model.count))
            .group_by(key_column)
            .order_by(func.sum(model.count).desc())
        )

        statement = statement.where(key_column.isnot(None), key_column != "")
        if search_type is not None:
            statement = statement.where(model.type == search_type)
        if date_from is not None:
            statement = statement.where(model.date_to >= date_from)
        if date_to is not None:
            statement = statement.where(model.date_from <= date_to)

        statement = statement.limit(limit).offset(offset)

        # bed downloads are keyed by file path; shorten to the bed id, matching
        # get_detailed_usage.
        shorten_key = event_type == "files"

        with Session(self.config.db_engine.engine) as session:
            results = [
                UsageItem(
                    key=(f[0].split("/")[-1].split(".")[0] if shorten_key else f[0]),
                    count=f[1],
                )
                for f in session.execute(statement).all()
            ]

        return UsageResponse(
            event_type=event_type,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            offset=offset,
            count=len(results),
            results=results,
        )

    def _counted(self, name: str) -> list[tuple]:
        """
        Rows of one of the ``COUNTS``, up to an hour old.

        One caller counts. Meanwhile the others get the old rows at once. Only if
        there are no old rows do they wait, and then they share the new rows or the
        error: nobody repeats a count that just failed. If a count fails and there
        are old rows, those stay in use.

        Args:
            name: Key of ``COUNTS``.

        Returns:
            Rows of the query.
        """
        with self._counts_lock:
            rows, expires = self._counts_cache.get(name, (None, 0.0))
            # Any running count will do: one table is read again at a time.
            if rows is not None and (
                time.monotonic() < expires or self._counts_running
            ):
                return rows
            running = self._counts_running.get(name)
            mine = running is None
            if mine:
                running = self._counts_running[name] = Future()
        if not mine:
            return running.result()

        keep = COUNT_RETRY_SECONDS
        try:
            with Session(self.config.db_engine.engine) as session:
                rows = session.execute(COUNTS[name]).all()
            keep = COUNT_SECONDS
        except Exception as err:
            if rows is None:
                running.set_exception(err)
                raise
            reason = getattr(err, "orig", None) or err
            _LOGGER.warning(f"Counting {name} failed, keeping the old count: {reason}")
        finally:
            with self._counts_lock:
                del self._counts_running[name]
                if rows is not None:
                    self._counts_cache[name] = rows, time.monotonic() + keep
        running.set_result(rows)
        return rows

    def genomes_are_cached(self) -> bool:
        """
        Whether ``count_beds`` and ``get_list_genomes`` have an answer in memory.

        If so, they do not wait for a count (except for the one caller an hour who
        does the new one). This itself never waits.
        """
        return "files" in self._counts_cache

    def assays_are_cached(self) -> bool:
        """Whether ``get_list_assays`` has an answer in memory. Never waits."""
        return "assays" in self._counts_cache

    def stats_are_cached(self) -> bool:
        """Whether ``get_stats`` has an answer in memory. Never waits."""
        return self.genomes_are_cached() and "bedsets" in self._counts_cache

    def count_beds(
        self, genome: str | None = None, bed_compliance: str | None = None
    ) -> int:
        """
        Number of files, up to an hour old.

        Args:
            genome: Count only this genome alias.
            bed_compliance: Count only this BED type, e.g. "bed6+4".

        Returns:
            Number of files.
        """
        return sum(
            count
            for alias, compliance, count in self._counted("files")
            if (not genome or alias == genome)
            and (not bed_compliance or compliance == bed_compliance)
        )

    def get_list_genomes(self) -> list[str]:
        """
        Get list of genomes, the most used first. Up to an hour old.

        Returns:
            List of genomes.
        """
        totals = Counter()
        for alias, _, count in self._counted("files"):
            totals[alias] += count
        return [alias for alias, _ in totals.most_common() if alias]

    def get_list_assays(self) -> list[str]:
        """
        Get list of assays, the most used first. Up to an hour old.

        Returns:
            List of assays.
        """
        rows = self._counted("assays")
        return [assay for assay, _ in sorted(rows, key=lambda r: -r[1]) if assay]

    @cached_property
    def list_of_licenses(self) -> list[str]:
        """
        Get list of licenses from the database.

        Returns:
            List of licenses.
        """
        statement = select(License.id)
        with Session(self.config.db_engine.engine) as session:
            licenses = session.execute(statement).all()
        return [result[0] for result in licenses]

    def add_usage(self, stats: UsageModel) -> None:

        with Session(self.config.db_engine.engine) as session:
            # FILES USAGE
            reported_items_files = session.scalars(
                select(UsageFiles).where(UsageFiles.date_to > func.now())
            )
            reported_dict_files = {
                item.file_path: item for item in reported_items_files
            }

            for key, value in stats.files.items():
                if key in reported_dict_files:
                    reported_dict_files[key].count += value
                else:
                    new_stats = UsageFiles(
                        file_path=key,
                        count=value,
                        date_from=stats.date_from,
                        date_to=stats.date_to,
                    )
                    session.add(new_stats)

            # METADATA USAGE
            reported_items_metadata = session.scalars(
                select(UsageBedMeta).where(UsageBedMeta.date_to > func.now())
            )

            reported_dict_metadata = {
                item.bed_id: item for item in reported_items_metadata
            }

            for key, value in stats.bed_meta.items():
                if key in reported_dict_metadata:
                    reported_dict_metadata[key].count += value
                else:
                    new_stats = UsageBedMeta(
                        bed_id=key,
                        count=value,
                        date_from=stats.date_from,
                        date_to=stats.date_to,
                    )
                    session.add(new_stats)

            # BEDSET METADATA USAGE
            reported_items_bedset_metadata = session.scalars(
                select(UsageBedSetMeta).where(UsageBedSetMeta.date_to > func.now())
            )

            reported_dict_bedset_metadata = {
                item.bedset_id: item for item in reported_items_bedset_metadata
            }

            for key, value in stats.bedset_meta.items():
                if key in reported_dict_bedset_metadata:
                    reported_dict_bedset_metadata[key].count += value
                else:
                    new_stats = UsageBedSetMeta(
                        bedset_id=key,
                        count=value,
                        date_from=stats.date_from,
                        date_to=stats.date_to,
                    )
                    session.add(new_stats)

            # SEARCH USAGE

            reported_items_bed_search = session.scalars(
                select(UsageSearch).where(
                    UsageSearch.type == "bed", UsageSearch.date_to > func.now()
                )
            )
            reported_dict_bed_search = {
                item.query: item for item in reported_items_bed_search
            }

            for key, value in stats.bed_search.items():
                if key in reported_dict_bed_search:
                    reported_dict_bed_search[key].count += value
                else:
                    new_stats = UsageSearch(
                        query=key,
                        count=value,
                        type="bed",
                        date_from=stats.date_from,
                        date_to=stats.date_to,
                    )
                    session.add(new_stats)

            # SEARCH BEDSET USAGE
            reporeted_items_bedset_search = session.scalars(
                select(UsageSearch).where(
                    UsageSearch.type == "bedset", UsageSearch.date_to > func.now()
                )
            )
            reported_dict_bedset_search = {
                item.query: item for item in reporeted_items_bedset_search
            }

            for key, value in stats.bedset_search.items():
                if key in reported_dict_bedset_search:
                    reported_dict_bedset_search[key].count += value
                else:
                    new_stats = UsageSearch(
                        query=key,
                        count=value,
                        type="bedset",
                        date_from=stats.date_from,
                        date_to=stats.date_to,
                    )
                    session.add(new_stats)

            session.commit()

    def _stats_comments(self, sa_session: Session) -> dict[str, int]:
        """
        Get statistics about comments that are present in bed files.

        Args:
            sa_session: SQLAlchemy session.

        Returns:
            Dict mapping comment type to count.
        """
        _LOGGER.info("Analyzing bed table for comments in bed files...")

        total_statement = select(func.count(Bed.id)).where(Bed.header.is_not(None))
        correct_statement = select(func.count(Bed.id)).where(Bed.header.like("#%"))
        track_name_statement = select(func.count(Bed.id)).where(
            Bed.header.like("track name%")
        )
        track_type_statement = select(func.count(Bed.id)).where(
            Bed.header.like("track type%")
        )
        browser_statement = select(func.count(Bed.id)).where(
            Bed.header.like("browser%")
        )

        total_bed_comments = (
            sa_session.execute(total_statement).one_or_none() or (0,)
        )[0]
        correct_bed_comments = (
            sa_session.execute(correct_statement).one_or_none() or (0,)
        )[0]
        track_name_comments = (
            sa_session.execute(track_name_statement).one_or_none() or (0,)
        )[0]
        track_type_comments = (
            sa_session.execute(track_type_statement).one_or_none() or (0,)
        )[0]
        browser_comments = (
            sa_session.execute(browser_statement).one_or_none() or (0,)
        )[0]

        header_comments = (
            total_bed_comments
            - correct_bed_comments
            - track_name_comments
            - track_type_comments
            - browser_comments
        )

        return {
            "correct_bed_comments": correct_bed_comments,
            "track_name_comments": track_name_comments,
            "track_type_comments": track_type_comments,
            "browser_comments": browser_comments,
            "header_comments": header_comments,
        }

    def _stats_geo_status(self, sa_session: Session) -> dict[str, int]:
        """
        Get statistics about status of GEO bed file processing.

        Args:
            sa_session: SQLAlchemy session.

        Returns:
            Dict mapping status type to count.
        """

        success_statement = select(
            func.count(distinct(GeoGsmStatus.sample_name))
        ).where(GeoGsmStatus.status == "SUCCESS")

        failed_count_statement = select(
            func.count(distinct(GeoGsmStatus.sample_name))
        ).where(and_(GeoGsmStatus.status == "FAIL"))
        mean_region_width_statement = select(
            func.count(distinct(GeoGsmStatus.sample_name))
        ).where(
            or_(
                GeoGsmStatus.error.like("%Initial QC failed for%"),
                GeoGsmStatus.error.like("%Quality control failed%"),
            )
        )
        size_greater_then_statement = select(
            func.count(distinct(GeoGsmStatus.sample_name))
        ).where(GeoGsmStatus.error.like("%File size is too big.%"))

        success_count = (sa_session.execute(success_statement).one_or_none() or (0,))[0]
        failed_count = (
            sa_session.execute(failed_count_statement).one_or_none() or (0,)
        )[0]

        mean_region_width_count = (
            sa_session.execute(mean_region_width_statement).one_or_none() or (0,)
        )[0]
        size_greater_than_count = (
            sa_session.execute(size_greater_then_statement).one_or_none() or (0,)
        )[0]
        corrupted_file_count = (
            failed_count - mean_region_width_count - size_greater_than_count
        )

        return {
            "success": success_count,
            "mean_region_width_lower_10": mean_region_width_count,
            "size_greater_20": size_greater_than_count,
            "corrupted_files": corrupted_file_count,
        }

    def bed_files_info(self) -> AllFilesInfo:
        """
        Get information about all bed files in bedbase.

        Returns:
            AllFilesInfo containing total count and list of file info objects.
        """

        all_files_statement = (
            select(
                Bed.id,
                Bed.bed_compliance,
                Bed.data_format,
                BedStats.mean_region_width,
                Files.size,
                BedStats.number_of_regions,
            )
            .join(BedStats, BedStats.id == Bed.id)  # Explicit join condition
            .join(Files, Files.bedfile_id == Bed.id)  # Explicit join condition
            .where(Files.name == "bed_file")
        )

        results = []
        error_list = []
        with Session(self.config.db_engine.engine) as session:
            sql_result = session.execute(all_files_statement).all()

            for single_bed in sql_result:
                try:
                    results.append(
                        FileInfo(
                            id=single_bed[0],
                            bed_compliance=single_bed[1],
                            data_format=single_bed[2],
                            mean_region_width=single_bed[3],
                            file_size=single_bed[4],
                            number_of_regions=single_bed[5],
                        )
                    )
                except Exception:
                    error_list.append(single_bed[0])

        _LOGGER.info(
            f"Number of bed records with unknown regions and region width {len(error_list)}"
        )
        return AllFilesInfo(
            total=len(results),
            files=results,
        )

    def _bin_number_of_regions(self, number_of_regions: list) -> BinValues:
        """
        Create bins for number of regions in bed files.

        Args:
            number_of_regions: List of number of regions in bed files.

        Returns:
            BinValues object containing bins and values.
        """

        max_value_threshold = 400_000  # set a threshold for maximum value to avoid outliers in the histogram

        filtered_number_of_regions = [
            x if x <= max_value_threshold else max_value_threshold + 1
            for x in number_of_regions
        ]

        n_region_counts, n_region_bin_edges = np.histogram(
            filtered_number_of_regions, bins=100
        )
        n_region_counts = n_region_counts.astype(int).tolist()
        n_region_bin_edges = n_region_bin_edges.astype(int).tolist()

        return BinValues(
            bins=n_region_bin_edges,
            counts=n_region_counts,
            mean=round(statistics.mean(number_of_regions), 2)
            if number_of_regions
            else 0,
            median=(
                round(statistics.median(number_of_regions), 2)
                if number_of_regions
                else 0
            ),
        )

    def _bin_mean_region_width(self, mean_region_widths: list) -> BinValues:
        """
        Create bins for number of regions in bed files.

        Args:
            mean_region_widths: List of mean region widths in bed files.

        Returns:
            BinValues object containing bins and values.
        """

        max_value_threshold = 5_000  # set a threshold for maximum value to avoid outliers in the histogram

        filtered_mean_region_widths = [
            x if x <= max_value_threshold else max_value_threshold + 1
            for x in mean_region_widths
        ]

        mean_reg_width_counts, mean_reg_width_bin_edges = np.histogram(
            filtered_mean_region_widths, bins=100
        )
        mean_reg_width_counts = mean_reg_width_counts.tolist()
        mean_reg_width_bin_edges = mean_reg_width_bin_edges.tolist()

        return BinValues(
            bins=mean_reg_width_bin_edges,
            counts=mean_reg_width_counts,
            mean=(
                round(statistics.mean(mean_region_widths), 2)
                if mean_region_widths
                else 0
            ),
            median=(
                round(statistics.median(mean_region_widths), 2)
                if mean_region_widths
                else 0
            ),
        )

    def _bin_file_size(self, list_file_size: list) -> BinValues:
        """
        Create bins for number of regions in bed files.

        Args:
            list_file_size: List of bed file sizes in bytes.

        Returns:
            BinValues object containing bins and values.
        """

        max_value_threshold = 10 * 1024 * 1024

        filtered_list_file_size = [
            x for x in list_file_size if x <= max_value_threshold
        ]

        filtered_list_file_size = [x / (1024 * 1024) for x in filtered_list_file_size]

        file_size_counts, file_size_bin_edges = np.histogram(
            filtered_list_file_size, bins=100
        )
        file_size_counts = file_size_counts.astype(int).tolist()
        file_size_bin_edges = file_size_bin_edges.astype(float).tolist()

        return BinValues(
            bins=file_size_bin_edges,
            counts=file_size_counts,
            mean=(
                round(statistics.mean(filtered_list_file_size), 2)
                if filtered_list_file_size
                else 0
            ),
            median=(
                round(statistics.median(filtered_list_file_size), 2)
                if filtered_list_file_size
                else 0
            ),
        )

    def _get_geo_stats(self, sa_session: Session) -> GEOStatistics:
        """
        Get GEO statistics for the bedbase platform.

        Returns:
            GEOStatistics.
        """

        _LOGGER.info("Getting GEO statistics.")

        statement = select(
            GeoGsmStatus.bed_id,
            GeoGsmStatus.source_submission_date,
            GeoGsmStatus.file_size,
        ).distinct(GeoGsmStatus.sample_name)

        results = sa_session.execute(statement).all()

        years = []
        file_sizes = []

        for result in results:
            if result[1]:
                years.append(result[1].year)
            if result[2]:
                file_sizes.append(result[2])

        years_array = np.array([y for y in years if y is not None])
        unique_years, counts = np.unique(years_array, return_counts=True)

        cumulative_counts = np.cumsum(counts)
        unique_years = unique_years.astype(str).tolist()

        years_cumulative = dict(zip(unique_years, cumulative_counts))
        years_numbers = dict(zip(unique_years, counts))

        MAX_FILE_SIZE = 50 * 1024 * 1024  # 50 MB
        file_size_filter = [
            x if x <= MAX_FILE_SIZE else MAX_FILE_SIZE + 1 for x in file_sizes
        ]

        file_size_filter = [x / (1024 * 1024) for x in file_size_filter]
        file_size_counts, file_size_bin_edges = np.histogram(file_size_filter, bins=100)

        return GEOStatistics(
            number_of_files=years_numbers,
            cumulative_number_of_files=years_cumulative,
            file_sizes=BinValues(
                bins=list(file_size_bin_edges),
                counts=file_size_counts.astype(int).tolist(),
                mean=round(statistics.mean(file_sizes), 2) if file_sizes else 0,
                median=round(statistics.median(file_sizes), 2) if file_sizes else 0,
            ),
        )

    def get_reference_genomes(self) -> dict[str, str]:
        """
        Get mapping of genome aliases to reference genome names.

        Returns:
            Dict mapping genome_alias to reference_genome_name.
        """

        genomes = {}

        with Session(self.config.db_engine.engine) as session:
            results: ScalarResult[ReferenceGenome] = session.scalars(
                select(ReferenceGenome)
            )

            for genome in results:
                genomes[genome.digest] = genome.alias

        return genomes
