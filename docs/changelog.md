# Changelog

This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) and [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) format.


## [0.20.0] - 2026-12-24
### Added:
- `bed.sql_search()` finds the files of a GEO or ENCODE accession (GSE, GSM, ENCSR, ENCFF), with or without the `geo:` or `encode:` prefix, and files with the accession in their name or description.
- `agent.count_beds(genome, bed_compliance)`: the number of files, up to an hour old.
- `helpers.parse_accession()` recognizes a GEO or ENCODE accession and spells it as the database stores it.
- Indexes for search and paging: `ix_bed_genome_id`, `ix_bed_metadata_assay_id`, `ix_bed_search` and `ix_bed_metadata_search`. **Requires a DB migration** (`e5b1d7a40c92`). It builds them itself only on a database of up to 10,000 files. On a bigger one, build them by hand first with `CREATE INDEX CONCURRENTLY`; until then the migration stops and lists them. It also stops if it cannot lock a table within 5 seconds, because every read of that table waits behind it. Nothing has changed then: run it again.
- `bbconf.bulk`, for jobs that read or write a large part of the database. `gentle_batches()` splits the work into small batches with pauses, `wait_until_calm()` waits while bedbase.org is slow and stops the job (`DatabaseBusy`) after ten slow minutes, and `limit_statements()` gives each statement of a job 60 seconds, unless `PGOPTIONS` asks for more.
- `database.statement_timeout_seconds` in the config: Postgres cancels any query of this agent that runs longer. For web servers only. Without it there is no limit, as before, and migrations never have one.
- `agent.genomes_are_cached()`, `agent.assays_are_cached()`, `agent.stats_are_cached()` and `bed.search_is_cached()` say whether an answer needs a new scan. They never wait, so a web server can ask before it queues a request.
- `bedset.create(summary_seconds=...)`: a time limit for each query of the summary, for a web server whose own limit is too short for a large BED set.
- `BedListResult`, `BedListSearchResult` and `BedSetListResult` have an optional `notice` (`message` and `url`). bbconf leaves it empty; bedhost uses it to point a caller to a better way, such as a download.

### Changed:
- `bed.get_ids_list()` reads far less from the database, and a page costs the same at any depth when you page with `after`. It picks the ids of the page first, then loads those rows by key.
- `bed.sql_search()` reads far less from the database. It runs the search once and keeps the matching ids for ten minutes, so later pages load only their own rows. A file added in that time can be missing from a search somebody just made.
- **Breaking:** `bed.sql_search()` returns results in id order, and its `count` stops at 10,000 (`MAX_SEARCH_MATCHES`): no more files than that can be paged through. Text of one or two characters must equal the whole value. Part of a BED id finds nothing, only the full id does. `%` and `_` are plain characters.
- The `count` of `bed.get_ids_list()`, `agent.get_list_genomes()` and `agent.get_list_assays()` can be up to an hour old. One caller counts again; meanwhile, and if that count fails, the others get the old one.
- `agent.get_stats()` uses the same count, so it no longer reads the whole `bed` table twice more.
- **Breaking:** `bedset.create()` raises the database's error when a query of the summary is stopped, and saves nothing. Before, it saved the BED set without its summary and reported success.
- A JSON value of more than 1,000,000 characters is refused with a `ValueError` before it is sent to the database. Postgres needs about 30 times its size in memory, and a 66 MB value stopped the server.
- `bed.reindex_qdrant()` and `bed.reindex_hybrid_search()` read and write the database a batch at a time, also for `purge`, and wait while bedbase.org is slow.

### Fixed:
- `bed.reindex_qdrant()` marks the files of the last, incomplete batch as indexed. It uploaded them, but never saved the mark.
- `bed.get(full=True)` works for a file that has no statistics. The statistics are then empty. Before, it raised an `AttributeError`.
- `bedset.get(full=True)` and `bedset.get_statistics()` work for a BED set whose means or standard deviations were never saved. Before, they raised a `TypeError`.

### Removed:
- **Breaking:** `bed.search_external_file()`. Use `bed.sql_search()` with the accession.
- The indexes `genome_alias_index`, `ix_bed_id` and `ix_bed_metadata_id`. The first is replaced by `ix_bed_genome_id`; the other two were copies of the primary keys.

## [0.19.0] - 2026-12-22
### Added:
- `embedding_server.text_max_input_length`: the token limit the text server must report, for a `path.text2vec` model whose limit is not all-MiniLM-L6-v2's 256.

### Changed:
- A missing model (404) or rejected key (401, 403) from an embedding server is remembered for a minute instead of until restart, so a server that answered that way for a moment (for example during a redeploy) works again without restarting bbconf.
- The in-process region model is called through the vendored client like the servers are, and keeps region vectors in one numpy array. Its vectors are unchanged.
- The vendored embedding client is embedclient 1.4.0 (was 1.3.0).
- `bed.reindex_hybrid_search()` embeds each batch of files with one call per model instead of one call per file, so a reindex through embedding servers sends one request per 64 files (or the server's batch limit) instead of one per file. The points it writes are the same. With the in-process sparse model, a value can differ in the sixth decimal place, because texts in one batch are padded to the same length.
- **Breaking:** `TextEmbeddingServer.embed_sparse()` takes a text or a list of texts and returns a list of `(indices, values)` pairs, like `embed()`. The new `forward_sparse()` embeds one search query, like `forward()`.
- **Breaking:** bi-vector text search is off unless `qdrant.text_collection` is set. That setting now defaults to unset (it was `bed_text`), so bbconf no longer opens the `bed_text` collection at startup, and `bed.text_to_bed_search()` raises `BedBaseConfError` until it is set. geniml's bi-vector classes are imported only then. BEDbase's text search is `bed.hybrid_search()`.
- **Breaking:** UMAP models need the new `umap` extra (`pip install "bbconf[umap]"`); `umap-learn` and `pynndescent` are no longer core dependencies. Setting `path.umap_model` without the extra stops startup with a message that names it. Without `path.umap_model`, UMAP stays off and umap is never imported, as before.
- `tqdm` is now a declared dependency. It used to come with `umap-learn`.
- The `umap` extra needs umap-learn 0.6.1 and pynndescent 0.8.1 or newer, and so Python 3.11 or newer. The old pin to pynndescent 0.6 could not load the UMAP model for the current bedbase.org map (`hg38_umap_model_all_3_13.joblib`); 0.8.1 is the first recent release that can.
- A UMAP model at a URL is downloaded to a temporary file before loading, which halves the memory it needs at startup, and the download now times out instead of waiting forever.

## [0.18.2] - 2026-12-22
### Changed:
- A RegionSet read from a file is sent to the embedding server as that file instead of being rewritten first, which saves about 3 seconds per million regions on BED search, UMAP placement and BED embedding. The server parses and sorts the file the same way, so the vectors do not change. A RegionSet built in memory is still written out in its own order.

## [0.18.1] - 2026-12-22
### Added:
- `EmbeddingInputError`: an embedding server refused an input (400, 413 or 422), for example a BED file with a region too wide for the model, or the BED file was empty or unreadable. It carries the server's `status` (None when bbconf refused the input before sending it) and a `reason` that is safe to show users: the server's own explanation, never its address or a file path. Sending the input again will not help, so it is no longer an `EmbeddingServerError`.

### Changed:
- Search queries (text search, hybrid search) give each embedding server about 5 seconds, retries and the server's first check included, instead of 60, so a down or busy server fails a search within a few seconds. A BED file (BED search, UMAP placement, indexing) gives a server that has not answered since startup about 5 seconds to answer before its embedding gets the usual 60 seconds, so requests no longer queue one behind another while that server is down. Text indexing keeps 60 seconds.
- The vendored embedding client is embedclient 1.3.0 (was 1.2.0).

### Fixed:
- README: the region server section now points to the Region embedding API v1 spec. It said gzipped BED is sent as `application/gzip`; bbconf sends `application/octet-stream` and servers detect gzip by its first bytes.
- Region embedding API v1 spec: the client section now says that a refused input becomes `EmbeddingInputError` and how a server that was down at startup is checked.

## [0.18.0] - 2026-12-21
### Added:
- The region embedding API v1 spec, `docs/region-embedding-api-v1.md`: the contract a region embedding server implements for `embedding_server.region_url`.

### Changed:
- Text and region embeddings, from a server or from the in-process models, now go through one vendored client (`bbconf/_vendor/embedclient`). Requests that get 429 or 503, or can't connect, are retried within a time budget, and a text server must serve float32 vectors and truncate at 256 tokens (the sparse server is not checked for either). The in-process models and their vectors are unchanged.
- An embedding server's missing model (404) or rejected key (401, 403) is remembered: restart bbconf after fixing it.
- umap is imported only when `path.umap_model` is set, which saves about 160 MB in a server without a UMAP model.

### Fixed:
- With Qdrant off, `bed.get_neighbours()` and `bed.get_embedding()` raise `QdrantInstanceNotInitializedError` instead of `AttributeError`, and the config sets every search attribute to None.
- Bedset track hubs: `trackDb.txt` values taken from submitted names and descriptions are now valid for UCSC.

## [0.17.0] - 2026-11-20
### Added:
- Optional `embedding_server` config block: get text (dense and sparse) embeddings from TEI servers and region embeddings from a region embedding server, instead of loading the models in-process. Startup checks each server's model against `path`.
- Bedset distribution stats: `bedset.create(statistics=True)` now also aggregates member files' gtars distributions (composition, scalar summaries with histograms, TSS histogram, partitions, per-chromosome region distribution) into the `bedset_stats` column. Read them with `bedset.get_distributions()` or `bedset.get(full=True).distributions`. A failed aggregation is logged and the bedset is still created.
- `bed.aggregate_distributions(ids)` computes the same stats for any list of bed ids, and `bed.get_batch(ids)` fetches up to 1000 bed records at once.

### Changed:
- `bed.get_stats()` now leaves out the per-file distributions blob unless called with `distributions=True`.
- `BedSetDistributions` dropped its unused `widths_histogram`, `neighbor_distances`, `gc_content`, and `chromosome_summaries` fields.
- torch, fastembed, and sentence-transformers are imported only when a model is loaded locally. They moved to the new `local` extra (`pip install "bbconf[local]"`); bbconf now needs `geniml >= 0.9.0`.

### Fixed:
- Pinned `pynndescent < 0.7`, so saved UMAP models load again (0.7 renamed an internal attribute they use).
- Installing bbconf now brings psycopg's binary build (`psycopg[binary] >= 3.3.9`), so it no longer needs a system libpq.

## [0.16.0] - 2026-10-16
### Added:
- `BedBaseAgent.get_usage()`: per-key usage counts for one event type, with an optional date range and paging (default limit 100). Returns the new `UsageResponse` model.
- Keyset paging for `bed.get_ids_list()` via `after=<last id>`.

### Changed:
- **Breaking:** `BedListResult.count` is now `None` on every page except the first (offset 0, no `after`), to skip a full COUNT on deep pages. With `after`, the returned `offset` is 0.
- **Breaking:** vector search results (`QdrantSearchResult.id`) now return plain 32-character BED ids instead of dashed Qdrant UUIDs.
- **Breaking:** the default region2vec model is now `databio/r2v-encode-hg38`; the old default was removed from Hugging Face. Deployments using another model must set `path.region2vec` in their config.
- Bedset list is ordered by id, so paging is stable.

### Fixed:
- Database engine survives host restarts: `pool_pre_ping`, a 30-minute recycle, TCP keepalives, and a 5 s connect timeout.
- Alembic migrations turn off `statement_timeout`, so long migrations are not killed by the app role's limit.
- A config with no `access_methods` no longer crashes.

## [0.14.13] - 2026-07-13
### Fixed:
- Cache `get_stats()` with a TTL to avoid running uncached COUNT queries on the bed table on every request to hot API paths (stats, neighbours, list, search)
- Eliminated an N+1 query in `get_neighbours()` by fetching all neighbour metadata in a single batched query (with annotations eager-loaded) instead of one query per neighbour; stale Qdrant points are now skipped rather than raising
- Eliminated an N+1 in `BedAgentBedSet.get_ids_list()`: it was refetching each bedset by id and lazy-loading its full bedfile membership just to build the list page. Now builds results directly from the paginated query; `bed_ids` is left unpopulated on list results (use `get(identifier)` for a single bedset's member ids)
- `get_detailed_stats()` no longer reuses a `Session` after its `with` block has closed (was forcing 3 extra connection checkouts for `_stats_comments`/`_stats_geo_status`/`_get_geo_stats`); all queries now share one session/transaction
- Replaced the `bed_files_info()` call inside `get_detailed_stats()` with a targeted 3-column query, avoiding a full-table `FileInfo` Pydantic construction (with per-row try/except) for every bed record just to extract `number_of_regions`/`mean_region_width`/`file_size` for histogram binning
- `BedAgentBedFile.get_ids_list()` (backs `/bed/list`) had no `order_by()` on its paginated query, so row order across pages was undefined -- rows could be duplicated or skipped between requests. Now orders by `Bed.id`.
- `get_detailed_stats()` crashed with a pydantic `ValidationError` whenever `bed_compliance`, `data_format`, `genome_alias`, `species_name`, `assay`, or `cell_line` had NULL rows: the `GROUP BY` queries included the NULL group, producing a `None` dict key, which `FileStats`'s `dict[str, int]` fields reject. All six queries now filter out NULLs before grouping.


### Added:
- Added a denormalized `bedfile_count` column to `bedsets`, exposed as `BedSetMetadata.bedfile_count`. Set once at bedset creation time (membership is write-once; `add_bedfile`/`delete_bedfile` are unimplemented), so reads never need to touch `bedfile_bedset_relation` to know a bedset's size. Requires a DB migration -- see `scripts/migrations/2026_07_31_add_bedset_bedfile_count.sql`

## [0.15.0] - 2026-08-17
### Added:
- Alembic migration support, including `alembic.ini`, migration script templates, and configuration files in `bbconf/alembic/`, with clear instructions in the `README.md` for generating and applying migrations. 
- TTL-based cache (with locking) for the `get_stats()` method in `bbconf/bbagent.py` to avoid repeated expensive COUNT queries on hot API paths. 
- jsonb columns for genomic distribution data storage in bedfiles and bedsets
- missing imports and properties for snapshot support in `bbconf/bbagent.py`

### Updated:
- Updated binning functions to handle empty input lists gracefully, preventing errors when there is no data. 
- Refactored `get_detailed_stats()` to gather numeric statistics in a single optimized query, filter out null values, and avoid loading unnecessary objects, increasing efficiency and accuracy.
- Minor workflow YAML formatting fix.
- Updated database indexes, making data query faster
- Updated bedhost endpoints, making them more efficient
- Updated the pull request template to require confirmation of completed migration steps when schema changes are made.


## [0.14.12] - 2026-04-22
### Changed:
- Updated yacman version to 2.0.0


## [0.14.11] - 2026-04-15
### Fixed:
- External id search


## [0.14.10] - 2026-04-05
### Fixed:
- version info bug

## [0.14.9] - 2026-02-26
### Changed:
- Modernized docstrings
- Type annotation for python 3.10+
- Updated requirements
- Updated package installation way to use pyproject.toml and hatchling

## [0.14.8] - 2026-02-17
### Changed:
- Updated versions of dependencies

## [0.14.7] - 2026-02-16
### Changed:
- Updated requirements

## [0.14.6] - 2026-02-06
### Fixed:
- Fixed qdrant upload exception catching

## [0.14.5] - 2026-02-05
### Changed:
- Updated reindexing script

## [0.14.4] - 2026-02-04
### Changed:
- Updated reindexing of bed files to use only verified genome digests

### [0.14.3] - 2026-01-31
### Added:
- Cell line to detailed bedbase statistics

### Fixed:
- Saving of big file size (changed to bigint db column type)

## [0.14.2] - 2026-01-21
### Added:
- Added method that fetches available reference genomes

## [0.14.1] - 2025-12-22
### Fixed:
- Fixed hybrid search reindexing
- Updated limits in reindexing

## [0.14.0] - 2025-12-18
### Fixed:
- Insertion of tokenized files

### Changed:
- Updated qdrant and encoder model initialization. (One connection for qdrant and one initialized object per model)

### Added:
- Hybrid semantic search: dense + sparse search

### Added:
- Added hybrid semantic search.(dense + sparse search)

## [0.13.0] - 2025-11-24
### Added:
- Conversion of bedfile to umap from predefined model

## [0.12.0] - 2025-09-11
### Added:
- New qdrant semantic search
- Added more plots to bedbase summary page
- New reference genome compatibility that supports new refgenie
- Genomes table, with ability of automatic updates from refgenie
- Added filter in search (Assay and genome)

### Changed:
- Improved reindexing methods

### Fixed:
- Issues in bedfile update method

## [0.11.4] - 2025-06-01
### Fixed:
- SQL search


## [0.11.3] - 2025-05-27
### Fixed:
- Usage tracker
- Order of comprehensive stats

### Added:
- Platform usage stats method
- Concise option in stats method


## [0.11.2] - 2025-06-22
### Added:
- Statistics about bed files grouped by organism

## [0.11.1] - 2025-05-22
### Fixed:
- Bedbuncher bug


## [0.11.0] - 2025-04-21
###  Added: 
- Added usage tracking and statistics
- Added platform comprehensive statistics
- Updated database to a new database schema
- Added new items for bed compliance
- Added head of bed file as a new column in bed table
- Added file digest column to the file table 
- Changed global sample and project source to be an array instead of string


## [0.10.4] - 2025-01-21

### Fixed:
- Changes boto3 [#78](https://github.com/databio/bbconf/issues/78)


## [0.10.3] - 2025-01-16

### Added:
- Added config analyzer
- Added new methods `get_missing_stats` and `get_missing_files` to retrieve lists of bed files that are missing statistics and files, respectively.

### Fixed:
- Fixed bugs in updating bed files


## [0.10.2] - 2025-01-09

### Changed:
- Updated version of zarr


## [0.10.1] - 2025-01-07

### Changed:
- Updated `geo_gsm_status` and `geo_gse_status` tables to include additional information.


## [0.10.0] - 2025-01-03

### Added:

* Added a new method `get_neighbours` in `bbconf/modules/bedfiles.py` to retrieve the nearest neighbors of a bed file from Qdrant.
* Added a new method `sql_search` in `bbconf/modules/bedfiles.py` for performing SQL exact searches on bed files.
* Added a new method `get_track_hub_file` in `bbconf/modules/bedsets.py` to generate track hub files for bedsets.
* Added `processed` for uploading bed files and bedsets
* Added `update` bedfile method

### Changed:
* Updated exception handling in the `create` method of `bbconf/modules/bedsets.py` to provide more specific error messages.

## [0.9.0] - 2024-11-07

### Changed
- Fixed bug with uploading tss dist plot

### Added
- Added annotations to bedsets (author, source)
- get_genome_list method to bedfiles, that lists all available genomes
- Added method that lists all missing plots for bedfiles (get_missing_plots)


## [0.8.0] - 2024-10-23
## Added:
- New text2vec search (bivec search)
- Added get_pep to bedset methods

## [0.7.1] - 2024-10-15

### Added:
- Added table with standardized bed annotation
- Added table with bed reference genome prediction values.

### Changed:
- Updated requirements

## [0.7.0] - 2024-09-20
### Added 
- Table and methods for reference genome validator
- Table with standard metadata schema
- Bed file opening improvements

## [0.6.1] - 2024-08-21
### Added 

- DB tables for GEO uploader status

## [0.6.0] - 2024-05-01
### Added

- Added tokenized files and universes.
- Added bed embedding get endpoint to the API #50
- Fixed test speed #48
- Added license for the bed files #51
- Added payloads to qdrant 
- Fixed search, and query results info
- Many other small bug fixes


## [0.5.1] - 2024-04-09
### Changed

- updated qdrant uploader
- bedset bedfile list query improvement
- other minor fixes in uploading

## [0.5.0] - 2024-04-08
### Changed

- Rebuild bbconf
- Introduced new DB schema
- Added bbagent that will be used to interact with the database
- Updated config schema
- Added new functionality to the bbagent
- New tests


## [0.4.2] - 2024-03-12
### Change
- Updated logger
- Updated requirements
- Added `upload_status` column to the `bedfile` table


## [0.4.1] - 2024-01-01
### Fix
- Requirements


## [0.4.0] - 2023-12-18
### Change
- bbconf to use pipestat v0.6.0 and SQLModel
- Fixed tests

### Added
- `qdrant` search, insert and update functionality
- functions that return results in the DRS format for both bed and bedhost. [DRS](https://ga4gh.github.io/data-repository-service-schemas/preview/release/drs-1.2.0/docs/)

## [0.3.0] - 2022-08-18
### Change
- update select_bedfiles_for_distance
- update database table schema

## [0.2.1] - 2021-11-11
### Fix
- attempt to fix database connection error

## [0.2.0] - 2021-10-25
**This release introduces backwards incompatible changes** 
### Changed
- switched to object-relational mapping approach (ORM) for database interface


## [0.1.1] - 2021-04-15
### Added
- added new fields in the bedfiles and bedsets schema

## [0.1.0] - 2021-02-22
**This release introduces backwards incompatible changes**
### Changed
- `BedBaseConf` backend (database) to [PostgreSQL](https://www.postgresql.org/)
- complete `BedBaseConf` class redesign

## [0.0.2] - 2020-05-28
### Added
- index deleting methods:
	- `delete_bedsets_index`
	- `delete_bedfiles_index`
- multiple new keys constants

### Changed
- make `search_bedfiles` and `search_bedsets` methods return all hits by default instead of just 10. Parametrize it.
- added more arguments to `insert_bedfiles_data` and `insert_bedsets_data` method interfaces: `doc_id` and `force_update`
- Elasticsearch documents are inserted into the indices more securily, `insert_*` methods prevent documents duplication


## [0.0.1] - 2020-02-05
### Added
- initial project release