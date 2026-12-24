"""Search indexes on bed and bed_metadata

Revision ID: e5b1d7a40c92
Revises: c7f3a9e1b204
Create Date: 2026-12-24 12:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e5b1d7a40c92"
down_revision: Union[str, None] = "c7f3a9e1b204"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# On a database with data, build these by hand before you run this revision, one
# at a time, with CREATE INDEX CONCURRENTLY.
INDEXES = {
    "ix_bed_genome_id": "ON bed (genome_alias, id) INCLUDE (bed_compliance)",
    "ix_bed_metadata_assay_id": "ON bed_metadata (assay, id)",
    "ix_bed_search": "ON bed USING gin (name gin_trgm_ops, description gin_trgm_ops)",
    "ix_bed_metadata_search": (
        "ON bed_metadata USING gin (global_experiment_id, global_sample_id, "
        "cell_line gin_trgm_ops, cell_type gin_trgm_ops, tissue gin_trgm_ops)"
    ),
}

# ix_bed_genome_id takes over from genome_alias_index. The other two are copies of
# the primary key indexes.
REPLACED = {
    "genome_alias_index": "ON bed (genome_alias)",
    "ix_bed_id": "ON bed (id)",
    "ix_bed_metadata_id": "ON bed_metadata (id)",
}


# DROP INDEX has to wait for every open read of its table, and new reads wait behind
# it. So give up after a few seconds: nothing has changed then, and it can run again.
LOCK_LIMIT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    """Upgrade schema."""
    op.execute(LOCK_LIMIT)
    bind = op.get_bind()
    ready = set(
        bind.scalars(
            sa.text(
                "SELECT c.relname FROM pg_index i JOIN pg_class c "
                "ON c.oid = i.indexrelid WHERE i.indisvalid"
            )
        )
    )
    missing = [name for name in INDEXES if name not in ready]
    big = bind.scalar(sa.text("SELECT count(*) FROM (SELECT FROM bed LIMIT 10001) b"))
    if missing and big > 10000:
        raise RuntimeError(
            "Build these indexes by hand first (CREATE INDEX CONCURRENTLY, one at a "
            "time); building them here would block every write: "
            + "; ".join(f"{name} {INDEXES[name]}" for name in missing)
        )
    for name in missing:
        op.execute(f"CREATE INDEX {name} {INDEXES[name]}")
    for name in REPLACED:
        op.execute(f"DROP INDEX IF EXISTS {name}")


def downgrade() -> None:
    """Downgrade schema."""
    op.execute(LOCK_LIMIT)
    for name, target in REPLACED.items():
        op.execute(f"CREATE INDEX {name} {target}")
    for name in INDEXES:
        op.execute(f"DROP INDEX {name}")
