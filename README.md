<h1 align="center">bbconf</h1>

![Run pytests](https://github.com/databio/bbconf/workflows/Run%20pytests/badge.svg)
[![pypi-badge](https://img.shields.io/pypi/v/bbconf?color=%2334D058)](https://pypi.org/project/bbconf/)
[![pypi-version](https://img.shields.io/pypi/pyversions/bbconf.svg?color=%2334D058)](https://pypi.org/project/bbconf)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![Github badge](https://img.shields.io/badge/source-github-354a75?logo=github)](https://github.com/databio/bbconf)
[![coverage](https://coverage-badge.samuelcolvin.workers.dev/databio/bbconf.svg)](https://coverage-badge.samuelcolvin.workers.dev/redirect/databio/bbconf)


*BEDBASE* project configuration package (agent)

## What is this?

`bbconf` is a configuration and data management library for the [BEDbase](https://bedbase.org) platform. It serves as the central backbone for all BEDbase tools and pipelines by:

- Reading and validating YAML configuration files
- Setting up and managing connections to PostgreSQL, Qdrant, S3, and PEPHub
- Loading ML models (Region2Vec, text embedders, sparse encoders, and optionally UMAP) used for BED file search
- Providing high-level Python interfaces for querying and managing BED files and BED sets
- Exposing a unified `BedBaseAgent` object that all downstream tools use to interact with the platform

---

**Documentation**: <a href="https://docs.bedbase.org/bedboss" target="_blank">https://docs.bedbase.org/bedboss</a>

**Source Code**: <a href="https://github.com/databio/bbconf" target="_blank">https://github.com/databio/bbconf</a>

---

## Installation

To install `bbclient` use this command: 
```
pip install bbconf
```
or install the latest version from the GitHub repository:
```
pip install git+https://github.com/databio/bbconf.git
```

`pip install bbconf` does not include the search models. Add the `local` extra to load them in-process (`pip install "bbconf[local]"`), or use embedding servers (below).

Two research features are off unless the config turns them on:

- Bi-vector text search (`bed.text_to_bed_search()`): set `qdrant.text_collection` to the Qdrant collection of text vectors.
- UMAP projection (`bed._get_umap_file()`): set `path.umap_model` to a model's path or URL, and install the `umap` extra (`pip install "bbconf[umap]"`).


## Quick start

```python
from bbconf import BedBaseAgent

agent = BedBaseAgent(config="config.yaml")

# Access submodules
agent.bed  # BED file operations
agent.bedset  # BED set operations
agent.objects  # Generic object/file operations

# Get platform statistics
stats = agent.get_stats()
print(stats.bedfiles_number, stats.bedsets_number)
```

## Embedding servers

By default bbconf loads the text, sparse, and region2vec models named in `path` into memory. To get embeddings from HTTP servers instead, add an `embedding_server` block. Each URL that is set moves that one model to a server; the others stay local. A blank value or an unset `$VAR` counts as unset.

```yaml
embedding_server:
  text_url: http://localhost:8080     # dense text model (path.text2vec)
  sparse_url: http://localhost:8081   # sparse model (path.sparse_model)
  region_url: http://localhost:8082   # region model (path.region2vec)
  api_key: $EMBEDDING_API_KEY         # sent as a Bearer token
  text_max_input_length: 512          # optional; see below
```

The text servers speak the [Hugging Face Text Embeddings Inference (TEI)](https://huggingface.co/docs/text-embeddings-inference) API (`POST /embed`, `POST /embed_sparse`, `GET /info`). The region server speaks bbconf's [Region embedding API v1](https://github.com/databio/bbconf/blob/master/docs/region-embedding-api-v1.md) (`GET /info`, `POST /embed_bed` with the BED file as the body); that page is the full contract for anyone writing a server.

At startup bbconf calls each server's `/info` and stops if the server's model is not the one named in `path`, or if its vector size differs from the Qdrant collection's. Any other problem with a server (it can't be reached, has no such model, or rejects the key) logs a warning, and bbconf starts anyway; calls to that server fail until it is fixed. A missing model (404) or a rejected key (401, 403) is remembered for a minute, so calls in that minute fail at once; after it bbconf asks the server again, and no restart is needed. The text server must serve float32 vectors and truncate at the same length as the in-process model, so its vectors match the ones already stored: 256 tokens for the default all-MiniLM-L6-v2, or `text_max_input_length` when `path.text2vec` names a model with another limit. A request that gets 429 or 503, or can't connect, is retried within its time budget, after the server's `Retry-After`. A text search query gives each server about 5 seconds, retries included, and that includes checking a server that has not answered since startup. A BED file (BED search, UMAP placement, indexing) gives such a server about 5 seconds to answer that check, then up to 60 seconds for the embedding; text indexing waits up to 60 seconds per batch. Requests never queue one behind another while a server is down. When a server refuses an input (400, 413 or 422), or a BED file is empty or unreadable, bbconf raises `EmbeddingInputError`, with the server's `status` (None when bbconf refused the input itself) and a `reason` that is safe to show users (never a server address or a file path). Any other server problem raises `EmbeddingServerError`.

Both the servers and the in-process models are reached through one client, vendored in `bbconf/_vendor/embedclient`. Do not edit that folder.

## Database migrations

`bbconf` uses [Alembic](https://alembic.sqlalchemy.org/) to version the database
schema. The migration scripts live in `bbconf/alembic`, and `alembic.ini` (repo
root) is used for local CLI work. The first (baseline) revision is
`8b0b706d0827`; it reproduces exactly the schema that `Base.metadata.create_all()`
builds, including the `pg_trgm` extension and the trigram / partial / expression
indexes.

To update schema for desirable database, use different database url in `alembic.ini`, 
otherwise run test database (see `tests/README.md`)

### Creating a new revision

After changing the models in `bbconf/db_utils.py`:

```bash
alembic revision --autogenerate -m "Describe your change"
```

Review the generated file. Alembic cannot autogenerate a few constructs used by
bbconf — the `pg_trgm` extension and expression-based indexes may need a manual
`op.execute(...)` — so always check the diff before committing.

### Applying migrations

```bash
alembic upgrade head      # upgrade to the latest revision
alembic downgrade -1      # roll back one revision
alembic current           # show the DB's current revision
```

### Running migrations automatically

To upgrade the database to `head` automatically when `bbconf` starts, set
`run_migrations: true` under the `database` section of the config file:

```yaml
database:
  host: localhost
  port: 5432
  user: postgres
  password: docker
  database: bedbase
  run_migrations: true
```

> **Note:** enable this only after the database has been stamped/upgraded to a
> known revision. Turning it on against an un-stamped existing database will fail
> on startup, because the baseline revision creates tables that already exist.

## Time limit on queries

By default a query may run as long as it needs. A web server should set a limit,
so that a query whose caller has left does not keep the database busy:

```yaml
database:
  statement_timeout_seconds: 20
```

Postgres then cancels any statement of this `BedBaseAgent` that runs longer, and
SQLAlchemy raises an `OperationalError` (SQLSTATE `57014`). Leave the setting out of
the config of a loader or an export. The statements of a migration have no such limit.
