import os

import pytest

from bbconf import bulk
from bbconf.bbagent import BedBaseAgent
from bbconf.config_parser.bedbaseconfig import BedBaseConfig

from .utils import BED_TEST_ID, refuse_real_database

# The database of tests/README.md. config_test.yaml reads these two.
os.environ.setdefault("BBCONF_TEST_DB_PORT", "55432")
os.environ.setdefault("BBCONF_TEST_DB_NAME", "bedbase_test")

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))

CONFIG_PATH = os.path.join(
    TESTS_DIR,
    "config_test.yaml",
)
DATA_PATH = os.path.join(
    TESTS_DIR,
    "data",
)

# try:
#     BedBaseAgent(config=CONFIG_PATH)
#     SERVICE_UNAVAILABLE = False
# except Exception as _:
#     SERVICE_UNAVAILABLE = True
SERVICE_UNAVAILABLE = False


if not SERVICE_UNAVAILABLE:
    refuse_real_database(BedBaseConfig._read_config_file(CONFIG_PATH).database)
    agent = BedBaseAgent(config=CONFIG_PATH)


def get_bbagent():
    return agent


@pytest.fixture(scope="function")
def bbagent_obj():
    yield agent


@pytest.fixture(autouse=True)
def forget_cached_answers():
    """Each test builds its own database, so nothing may be kept from the last one."""
    yield
    agent._counts_cache.clear()
    agent.bed._matches.clear()


@pytest.fixture(autouse=True)
def calm_api(monkeypatch):
    """Bulk jobs ask bedbase.org how it is doing. The tests must not."""
    monkeypatch.setattr(bulk, "strain", lambda: None)


@pytest.fixture()
def example_bedset_plot():
    return {
        "name": "chrombins",
        "description": "Regions distribution over chromosomes",
        "title": "Regions distribution over chromosomes",
        "path": "data/plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.pdf",
        "path_thumbnail": "data/plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.png",
        "bedset_id": BED_TEST_ID,
    }


@pytest.fixture()
def example_dict():
    plots = {
        "chrombins": {
            "name": "Regions distribution over chromosomes",
            "path": "plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.pdf",
            "path_thumbnail": "plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.png",
        }
    }
    files = {
        "bedfile": {
            "name": "Bed file",
            "path": os.path.join(
                DATA_PATH, "files/bbad85f21962bb8d972444f7f9a3a932.bed.gz"
            ),
            "description": "Bed file with regions",
        }
    }
    classification = {
        "data_format": "encode_narrowpeak",
        "bed_compliance": "bed6+4",
        "genome_alias": "hg38",
        "genome_digest": "2230c535660fb4774114bfa966a62f823fdb6d21acf138d4",
        "name": "bbad85f21962bb8d972444f7f9a3a932",
    }

    return dict(
        identifier="bbad85f21962bb8d972444f7f9a3a932",
        stats={
            "number_of_regions": 1,
            "median_tss_dist": 2,
            "mean_region_width": 3,
            "exon_frequency": 4,
            "exon_percentage": 5,
            "intron_frequency": 6,
            "intron_percentage": 7,
            "intergenic_percentage": 8,
            "intergenic_frequency": 9,
            "promotercore_frequency": 10,
            "promotercore_percentage": 11,
            "fiveutr_frequency": 12,
            "fiveutr_percentage": 13,
            "threeutr_frequency": 14,
            "threeutr_percentage": 15,
            "promoterprox_frequency": 16,
            "promoterprox_percentage": 17,
        },
        metadata={
            "sample_name": "sample_name_1",
            "species_name": "species_name",
            "species_id": "123",
        },
        plots=plots,
        files=files,
        classification=classification,
        upload_qdrant=False,
        upload_s3=True,
        local_path=DATA_PATH,
        overwrite=False,
        nofail=False,
    )


@pytest.fixture
def load_test_data():
    get_bbagent().config.db_engine()
