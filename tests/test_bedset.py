import os

import pytest
from sqlalchemy.orm import Session
from sqlalchemy.sql import select, update

from bbconf.db_utils import Bed, BedSets, BedStats
from bbconf.exceptions import BedbaseS3ConnectionError, BedSetNotFoundError
from bbconf.models.bed_models import BedStatsModel

from .conftest import DATA_PATH, SERVICE_UNAVAILABLE
from .utils import BED_TEST_ID, BEDSET_TEST_ID, ContextManagerDBTesting


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
class TestBedset:
    def test_calculate_stats(self, bbagent_obj):
        with ContextManagerDBTesting(config=bbagent_obj.config, add_data=True):
            results = bbagent_obj.bedset._calculate_statistics([BED_TEST_ID])

            assert results is not None
            assert results.sd is not None
            assert results.mean is not None

    def test_crate_bedset_all(self, bbagent_obj, mocker):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=False
        ):
            mocker.patch(
                "bbconf.config_parser.bedbaseconfig.BedBaseConfig.upload_s3",
                return_value=True,
            )
            bbagent_obj.bedset.create(
                "testinoo",
                "test_name",
                description="this is test description",
                bedid_list=[
                    BED_TEST_ID,
                ],
                plots={
                    "region_commonality": {
                        "name": "region_commonality",
                        "description": "Regions distribution over chromosomes",
                        "title": "Regions distribution over chromosomes",
                        "path": os.path.join(
                            DATA_PATH,
                            "plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.pdf",
                        ),
                        "path_thumbnail": os.path.join(
                            DATA_PATH,
                            "/plots/bbad85f21962bb8d972444f7f9a3a932_chrombins.png",
                        ),
                    },
                },
                statistics=True,
                upload_s3=True,
                no_fail=True,
            )
            with Session(bbagent_obj.config.db_engine.engine) as session:
                result = session.scalar(select(BedSets).where(BedSets.id == "testinoo"))
                assert result is not None
                assert result.name == "test_name"
                assert len([k for k in result.files]) == 1
                assert result.bedfile_count == 1

    def test_get_metadata_full(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get(BEDSET_TEST_ID, full=True)

            assert result.id == BEDSET_TEST_ID
            assert result.md5sum == "bbad0000000000000000000000000000"
            assert result.statistics.sd is not None
            assert result.statistics.mean is not None
            assert result.plots is not None
            assert result.bedfile_count == 1

    @pytest.mark.parametrize("missing", ["bedset_means", "bedset_standard_deviation"])
    def test_get_bedset_without_statistics(self, bbagent_obj, missing):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            with Session(bbagent_obj.config.db_engine.engine) as session:
                session.execute(update(BedSets).values({missing: None}))
                session.commit()

            page = bbagent_obj.bedset.get(BEDSET_TEST_ID, full=True).statistics
            route = bbagent_obj.bedset.get_statistics(BEDSET_TEST_ID)

        for stats in (page, route):
            empty, kept = stats.mean, stats.sd
            if missing != "bedset_means":
                empty, kept = kept, empty
            assert empty == BedStatsModel()
            assert kept.number_of_regions == 1

    def test_get_metadata_not_full(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get(BEDSET_TEST_ID, full=False)

            assert result.id == BEDSET_TEST_ID
            assert result.md5sum == "bbad0000000000000000000000000000"
            assert result.statistics is None
            assert result.plots is None
            assert result.bedfile_count == 1

    def test_get_not_found(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            with pytest.raises(BedSetNotFoundError):
                bbagent_obj.bedset.get("not_uid", full=True)

    def test_get_object(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_objects(BEDSET_TEST_ID)

            assert len(result) == 1

    def test_get_plots(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_plots(BEDSET_TEST_ID)

            assert result is not None

    def test_get_stats(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_statistics(BEDSET_TEST_ID)

            assert result.sd is not None
            assert result.mean is not None

    def test_get_bedset_list(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_ids_list(limit=100, offset=0)

            assert result.count == 1
            assert result.limit == 100
            assert result.offset == 0
            assert len(result.results) == 1
            assert result.results[0].id == BEDSET_TEST_ID
            # bed_ids is intentionally left unpopulated in list results to
            # avoid lazy-loading full bedfile membership for every row
            assert result.results[0].bed_ids is None
            assert result.results[0].bedfile_count == 1

    def test_get_bedset_list_offset(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_ids_list(limit=100, offset=1)

            # assert result.count == 1
            assert result.limit == 100
            assert result.offset == 1
            assert len(result.results) == 0

    def test_get_bedset_list_stable_order(self, bbagent_obj):
        extra_ids = [f"bedset_{i}" for i in range(9, 0, -1)]
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            with Session(bbagent_obj.config.db_engine.engine) as session:
                for bedset_id in extra_ids:
                    session.add(
                        BedSets(
                            id=bedset_id,
                            name=bedset_id,
                            description="random desc",
                            md5sum="bbad0000000000000000000000000000",
                            processed=False,
                            bedfile_count=0,
                        )
                    )
                session.commit()

            first = [r.id for r in bbagent_obj.bedset.get_ids_list(limit=100).results]
            second = [r.id for r in bbagent_obj.bedset.get_ids_list(limit=100).results]

            # paged walk must cover every id exactly once
            paged = []
            for offset in range(0, 10, 4):
                page = bbagent_obj.bedset.get_ids_list(limit=4, offset=offset)
                paged.extend(r.id for r in page.results)

        assert first == second
        assert first == sorted(extra_ids + [BEDSET_TEST_ID])
        assert paged == first

    def test_get_idset_list_query_found(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_ids_list(query="rando", limit=100, offset=0)

            assert result.count == 1
            assert result.limit == 100
            assert result.offset == 0
            assert len(result.results) == 1

    def test_get_idset_list_query_fail(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_ids_list(
                query="rando1", limit=100, offset=0
            )

            assert result.count == 0
            assert result.limit == 100
            assert result.offset == 0
            assert len(result.results) == 0

    def test_get_get_bedset_bedfiles(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_bedset_bedfiles(BEDSET_TEST_ID)

            assert result.count == 1
            assert len(result.results) == 1

    def test_delete(self, bbagent_obj, mocker):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            mocker.patch(
                "bbconf.config_parser.bedbaseconfig.BedBaseConfig.delete_s3",
                return_value=True,
            )
            bbagent_obj.bedset.delete(BEDSET_TEST_ID)

            assert not bbagent_obj.bedset.exists(BEDSET_TEST_ID)

    def test_delete_none(self, bbagent_obj, mocker):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            mocker.patch(
                "bbconf.config_parser.bedbaseconfig.BedBaseConfig.delete_s3",
                return_value=True,
            )
            bbagent_obj.bedset.delete(BEDSET_TEST_ID)

            with pytest.raises(BedSetNotFoundError):
                bbagent_obj.bedset.delete(BEDSET_TEST_ID)

    def test_delete_s3_error(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            with pytest.raises(BedbaseS3ConnectionError):
                bbagent_obj.bedset.delete(BEDSET_TEST_ID)

    def test_retrieve_unprocessed(self, bbagent_obj):
        with ContextManagerDBTesting(
            config=bbagent_obj.config, add_data=True, bedset=True
        ):
            result = bbagent_obj.bedset.get_unprocessed()
            assert result.count == 1

    def test_create_aggregates_distributions(self, bbagent_obj):
        # Three beds: two with distributions, one with a JSON-null
        # region_distribution (what bedboss stores for an empty file).
        beds = {
            "aggtest_a": dict(
                number_of_regions=10,
                mean_region_width=100,
                exon_percentage=0.2,
                distributions={
                    "region_distribution": {"chr1": [1, 2, 3], "chr2": [4]},
                    "tss_distances": {
                        "counts": [1, 3],
                        "x_min": -100000,
                        "x_max": 100000,
                        "bins": 2,
                    },
                },
            ),
            "aggtest_b": dict(
                number_of_regions=30,
                mean_region_width=300,
                exon_percentage=0.4,
                distributions={
                    "region_distribution": {"chr1": [3, 2, 1]},
                    "tss_distances": {
                        "counts": [3, 1],
                        "x_min": -100000,
                        "x_max": 100000,
                        "bins": 2,
                    },
                },
            ),
            "aggtest_c": dict(
                number_of_regions=20,
                distributions={"region_distribution": None, "tss_distances": None},
            ),
        }
        with ContextManagerDBTesting(config=bbagent_obj.config):
            with Session(bbagent_obj.config.db_engine.engine) as session:
                for bed_id, values in beds.items():
                    dists = values.pop("distributions")
                    session.add(Bed(id=bed_id, name=bed_id, genome_alias="hg38"))
                    session.add(
                        BedStats(
                            id=bed_id, distributions={"distributions": dists}, **values
                        )
                    )
                session.commit()

            bbagent_obj.bedset.create(
                "aggtest_set", "aggtest_set", bedid_list=list(beds), statistics=True
            )
            dist = bbagent_obj.bedset.get_distributions("aggtest_set")

            assert dist.n_files == 3
            assert dist.composition["genome_alias"] == {"hg38": 3}

            regions = dist.scalar_summaries["number_of_regions"]
            assert (regions["mean"], regions["sd"], regions["n"]) == (20.0, 10.0, 3)
            assert sum(regions["histogram"]["counts"]) == 3
            assert dist.scalar_summaries["mean_region_width"]["n"] == 2

            assert dist.partitions["exon"]["mean"] == 0.3
            assert dist.partitions["exon"]["sd"] == 0.141

            chr1 = dist.region_distribution["chr1"]
            assert chr1 == {"mean": [2.0, 2.0, 2.0], "sd": [1.414, 0.0, 1.414], "n": 2}
            assert dist.region_distribution["chr2"]["n"] == 1

            assert dist.tss_histogram["mean"] == [2.0, 2.0]
            assert dist.tss_histogram["n"] == 2
            assert dist.tss_histogram["bins"] == 2
