"""notify_delivery_schedule"""
from alembic import op

revision = '46536fc7eea2'
down_revision = '1aa78511c888'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION notify_delivery_schedule() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_notify('deliveries', '');
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER notify_delivery_schedule
        AFTER INSERT OR UPDATE OF next_attempt_at ON deliveries
        FOR EACH ROW
        WHEN (NEW.webhook_id IS NOT NULL AND NEW.status IN ('pending', 'failed')
              AND NEW.next_attempt_at IS NOT NULL)
        EXECUTE FUNCTION notify_delivery_schedule()
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER notify_delivery_schedule ON deliveries")
    op.execute("DROP FUNCTION notify_delivery_schedule()")
