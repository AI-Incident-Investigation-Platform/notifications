"""project_cleanup_tombstones"""
from alembic import op
import sqlalchemy as sa

revision = 'd47addd42308'
down_revision = '0001_initial'
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The initial revision uses current metadata on fresh databases.
    op.create_table(
        "project_tombstones",
        sa.Column("project_id", sa.Uuid(), primary_key=True),
        sa.Column("lifecycle_version", sa.Integer(), nullable=False),
        if_not_exists=True,
    )


def downgrade() -> None:
    raise NotImplementedError("Removing tombstones would discard project deletion history")
