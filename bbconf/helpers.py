import logging
import os
import re
from typing import NamedTuple

from yacman import select_config

from bbconf.exceptions import BedBaseConnectionError

_LOGGER = logging.getLogger(__name__)


CFG_ENV_VARS = ["BEDBASE"]


def get_bedbase_cfg(cfg: str = None) -> str:
    """
    Determine path to the bedbase configuration file.

    The path can be either explicitly provided
    or read from a $BEDBASE environment variable.

    Args:
        cfg: Path to the config file.
            Optional, the $BEDBASE config env var will be used if not provided.

    Returns:
        Absolute configuration file path.
    """

    _LOGGER.info(f"Loading configuration file: {cfg}")
    try:
        selected_cfg = select_config(
            config_filepath=cfg,
            config_env_vars=CFG_ENV_VARS,
        )
    except OSError:
        selected_cfg = None

    if not selected_cfg:
        raise BedBaseConnectionError(
            f"You must provide a config file or set the "
            f"{'or '.join(CFG_ENV_VARS)} environment variable"
        )
    return selected_cfg


def get_absolute_path(path: str, base_path: str) -> str:
    """
    Get absolute path to the file.

    Args:
        path: Path to the file (abs or relative).
        base_path: Base path to the file (will be added to the relative path).

    Returns:
        Absolute path to the file.
    """
    if not os.path.isabs(path) or not os.path.exists(path):
        return os.path.join(base_path, path)
    return path


def trackdb_value(text: str, limit: int) -> str:
    """Make free text safe as one UCSC trackDb value.

    Name and description come from submitters. A newline would inject trackDb
    settings, a blank line would end the stanza, and a trailing backslash would
    continue the line. UCSC caps shortLabel at 17 chars and longLabel at 76.
    """
    clean = " ".join(str(text).split())[:limit]
    return clean.rstrip("\\ ").lstrip()


class Accession(NamedTuple):
    """A GEO or ENCODE accession, spelled as ``bed_metadata`` stores it."""

    stored: str
    is_experiment: bool


def parse_accession(query: str) -> Accession | None:
    """
    Recognize a GEO or ENCODE accession, with or without its source prefix.

    GEO accessions are stored in lower case ("geo:gse192947"), ENCODE ones in
    upper case ("encode:ENCSR970ACM").

    Args:
        query: Text typed by a user.

    Returns:
        The accession, or None if the query is anything else.
    """
    text = re.sub("^(geo|encode):", "", "".join(query.split()), flags=re.IGNORECASE)
    if re.fullmatch(r"gs[em]\d+", text, re.IGNORECASE):
        return Accession(f"geo:{text.lower()}", text[2] in "eE")
    if re.fullmatch(r"enc(sr|ff)[0-9a-z]{6}", text, re.IGNORECASE):
        return Accession(f"encode:{text.upper()}", text[3] in "sS")
    return None
