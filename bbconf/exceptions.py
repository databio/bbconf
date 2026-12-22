import abc


class BedBaseConfError(Exception):
    """
    Base exception type for this package"""

    __metaclass__ = abc.ABCMeta


class BedbaseS3ConnectionError(BedBaseConfError):
    """connection error to s3"""

    pass


class BadAccessMethodError(BedBaseConfError):
    """
    Access ID is not well defined"""

    pass


class BedBaseConnectionError(BedBaseConfError):
    """
    Error type for DB connection problems"""

    pass


class MissingThumbnailError(BedBaseConfError):
    """
    Error type for missing thumbnail"""

    pass


class BedFIleExistsError(BedBaseConfError):
    """
    Error where files exists, and should not be overwritten"""

    pass


class MissingObjectError(BedBaseConfError):
    """
    Error type for missing object"""

    pass


class BEDFileNotFoundError(BedBaseConfError):
    """
    Error type for missing bedfile"""

    pass


class BedSetNotFoundError(BedBaseConfError):
    """
    Error type for missing bedset"""

    pass


class BedSetExistsError(BedBaseConfError):
    """
    Error type for existing bedset"""

    pass


class SnapshotNotFoundError(BedBaseConfError):
    """
    Error type for missing snapshot"""

    pass


class AnalysisFileNotFoundError(BedBaseConfError):
    """
    Error type for missing analysis file"""

    pass


class UniverseNotFoundError(BedBaseConfError):
    """
    Error type for missing universe"""

    pass


class TokenizeFileExistsError(BedBaseConfError):
    """
    Error type for existing tokenize file"""

    pass


class TokenizeFileNotExistError(BedBaseConfError):
    """
    Error type for missing tokenize file"""

    pass


class QdrantInstanceNotInitializedError(BedBaseConfError):
    """
    Error type for missing qdrant instance"""

    pass


class BedSetTrackHubLimitError(BedBaseConfError):
    """
    Limit for visualizing trackhub exceeded"""

    pass


class EmbeddingServerError(BedBaseConfError):
    """
    Error type for embedding server problems (unreachable, busy, error response,
    wrong model); a refused input is EmbeddingInputError"""

    pass


class EmbeddingInputError(BedBaseConfError):
    """
    An embedding server refused an input (400, 413 or 422), for example a BED file
    with a region too wide for the model. Sending it again will not help.

    `status` is the server's HTTP status (None when the input was refused before
    it was sent, for example an empty BED file). `reason` is safe to show users:
    the server's own explanation, or a short one, never a server address or a
    file path.
    """

    def __init__(self, reason: str, status: int | None = None):
        super().__init__(reason)
        self.reason = reason
        self.status = status
