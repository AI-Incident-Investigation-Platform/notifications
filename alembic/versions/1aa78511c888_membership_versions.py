"""membership_versions"""
from alembic import op
import sqlalchemy as sa

revision = '1aa78511c888'
down_revision = 'd47addd42308'
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 0001_initial creates current metadata on fresh databases.
    op.create_table(
        "membership_versions",
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("user_id", sa.Uuid(), nullable=False),
        sa.Column("acl_version", sa.BigInteger(), nullable=False),
        sa.PrimaryKeyConstraint("project_id", "user_id"),
        if_not_exists=True,
    )


def downgrade() -> None:
    raise NotImplementedError("Removing membership versions would lose revocation history")
