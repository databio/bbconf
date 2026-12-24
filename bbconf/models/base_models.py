import datetime

from pydantic import BaseModel, ConfigDict, Field

from .drs_models import AccessMethod


class FileModel(BaseModel):
    name: str
    title: str | None = None
    path: str
    file_digest: str | None = None
    path_thumbnail: str | None = Field(None, alias="thumbnail_path")
    description: str | None = None
    size: int | None = None
    object_id: str | None = None
    access_methods: list[AccessMethod] | None = None

    model_config = ConfigDict(populate_by_name=True, extra="ignore")


class Notice(BaseModel):
    """A short message to the caller, and the address it points to."""

    message: str
    url: str


class StatsReturn(BaseModel):
    bedfiles_number: int = 0
    bedsets_number: int = 0
    genomes_number: int = 0


class UsageStats(BaseModel):
    # file_downloads: Dict[str, int]   # Placeholder for tracking file download statistics in the future.
    bed_metadata: dict[str, int]
    bedset_metadata: dict[str, int]
    bed_search_terms: dict[str, int]
    bedset_search_terms: dict[str, int]
    bed_downloads: dict[str, int]


class UsageModel(BaseModel):
    """
    Usage model. Used to track usage of the bedbase.
    """

    bed_meta: dict[str, int] | None = None
    bedset_meta: dict[str, int] | None = None

    bed_search: dict[str, int] | None = None
    bedset_search: dict[str, int] | None = None
    files: dict[str, int] | None = None

    date_from: datetime.datetime
    date_to: datetime.datetime | None = None


class UsageItem(BaseModel):
    """
    A single per-key usage count.
    """

    key: str
    count: int


class UsageResponse(BaseModel):
    """
    Per-key usage counts for a single event type, optionally restricted to a
    date range. Returned by BedBaseAgent.get_usage.
    """

    event_type: str
    date_from: datetime.datetime | None = None
    date_to: datetime.datetime | None = None
    limit: int | None = None
    offset: int = 0
    count: int
    results: list[UsageItem]


class FileInfo(BaseModel):
    """
    Main information about a file used for BEDbase verse statistics.
    """

    id: str
    bed_compliance: str
    data_format: str
    mean_region_width: float
    file_size: int
    number_of_regions: int


class AllFilesInfo(BaseModel):
    """
    Information about all files. e.g. file sizes, mean region width, etc.

    """

    total: int
    files: list[FileInfo]


class BinValues(BaseModel):
    bins: list[int | float | str]
    counts: list[int]
    mean: float
    median: float


class GEOStatistics(BaseModel):
    """
    GEO statistics for files.
    """

    number_of_files: dict[str, int]
    cumulative_number_of_files: dict[str, int]
    file_sizes: BinValues


class FileStats(BaseModel):
    bed_compliance: dict[str, int]
    data_format: dict[str, int]
    file_genome: dict[str, int]
    file_organism: dict[str, int]
    file_assay: dict[str, int]
    cell_line: dict[str, int]
    geo_status: dict[str, int]
    bed_comments: dict[str, int]
    mean_region_width: BinValues
    file_size: BinValues
    number_of_regions: BinValues
    geo: GEOStatistics


class BedSnapshotArtifact(BaseModel):
    """A built snapshot file to publish (upload to S3 + record in the database)."""

    path: str  # local file path to upload
    file_type: str
    record_count: int | None = None
    file_size: int | None = None
    checksum: str | None = None
    schema_version: int | None = None


class BedSnapshotResult(BaseModel):
    """One published bulk-export artifact."""

    file_path: str
    file_type: str
    creation_date: datetime.datetime
    record_count: int | None = None
    file_size: int | None = None
    checksum: str | None = None
    schema_version: int | None = None


class BedSnapshotListResult(BaseModel):
    count: int
    results: list[BedSnapshotResult]


class AnalysisFileArtifact(BaseModel):
    """A standalone analysis file to publish (upload to S3 + record in the database)."""

    path: str  # local file path to upload
    name: str
    file_type: str | None = None
    genome: str | None = None
    description: str | None = None
    tags: list[str] | None = None
    file_size: int | None = None
    checksum: str | None = None


class AnalysisFileResult(BaseModel):
    """One registered standalone analysis file."""

    id: int | None = None
    name: str
    file_path: str
    file_type: str | None = None
    genome: str | None = None
    description: str | None = None
    tags: list[str] | None = None
    file_size: int | None = None
    checksum: str | None = None
    creation_date: datetime.datetime


class AnalysisFileListResult(BaseModel):
    count: int
    results: list[AnalysisFileResult]
