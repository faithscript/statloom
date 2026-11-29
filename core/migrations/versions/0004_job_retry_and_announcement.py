"""Component 6: retry due time and announcement bookkeeping. Additive only.

Navigation:
  job.available_at            earliest claim time (a retry's backoff); default now()
  ix_job_queued_available     partial index for the dispatcher's pick
  ix_job_running_lease        partial index for find_expired
  job_announcement            when a queued job's id was last announced (own table: queued -> queued is illegal)
  job_available_at_guard      NEW trigger function on job: never start a job early; available_at moves only on requeue
  job_announcement_guard      NEW trigger function: announced_at never decreases

No existing function, constraint, trigger, pinned column, or transition rule is modified: the new rules
are separate triggers, so job_transition_guard, job_insert_guard and forbid_column_change are byte-for-byte
what 0003 created (a test compares their definitions). Written by hand (autogenerate does not see triggers).
"""
import sqlalchemy as sa
from alembic import op

from core.db.base import attach_timestamp_triggers

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

MAX_RETRY_DELAY = "interval '1 hour'"


def upgrade() -> None:
    op.add_column("job", sa.Column("available_at", sa.DateTime(timezone=True), server_default=sa.text("now()"),
                                   nullable=False))
    op.create_index("ix_job_queued_available", "job", ["available_at", "id"],
                    postgresql_where=sa.text("status = 'queued'"))
    op.create_index("ix_job_running_lease", "job", ["lease_expires_at", "id"],
                    postgresql_where=sa.text("status = 'running'"))

    op.create_table(
        "job_announcement",
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("announced_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("announce_count", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("job_id", name="pk_job_announcement"),
        sa.ForeignKeyConstraint(["job_id"], ["job.id"], name="fk_job_announcement_job_id_job", ondelete="RESTRICT"),
        sa.CheckConstraint("announce_count BETWEEN 1 AND 1000", name="announce_count_range"),
    )
    op.create_index("ix_job_announcement_announced_at", "job_announcement", ["announced_at"])

    op.execute(f"""
        CREATE FUNCTION job_available_at_guard() RETURNS trigger AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.available_at > now() THEN
                    RAISE EXCEPTION 'a new job must be available immediately';
                END IF;
                RETURN NEW;
            END IF;
            IF OLD.status = 'queued' AND NEW.status = 'running' AND OLD.available_at > now() THEN
                RAISE EXCEPTION 'job is not available until %', OLD.available_at;
            END IF;
            IF OLD.status = 'failed' AND NEW.status = 'queued' THEN
                -- unchanged = no delay (the pre-0004 behaviour); a changed value must be a sane retry time
                IF NEW.available_at IS DISTINCT FROM OLD.available_at
                   AND (NEW.available_at < now() OR NEW.available_at > now() + {MAX_RETRY_DELAY}) THEN
                    RAISE EXCEPTION 'a retry may be scheduled at most one hour ahead, and not in the past';
                END IF;
            ELSIF NEW.available_at IS DISTINCT FROM OLD.available_at THEN
                RAISE EXCEPTION 'available_at changes only when a failed job is requeued';
            END IF;
            RETURN NEW;
        END $$ LANGUAGE plpgsql
    """)
    op.execute("CREATE TRIGGER job_available_at_guard BEFORE INSERT OR UPDATE ON job "
               "FOR EACH ROW EXECUTE FUNCTION job_available_at_guard()")

    op.execute("""
        CREATE FUNCTION job_announcement_guard() RETURNS trigger AS $$
        BEGIN
            IF NEW.announced_at < OLD.announced_at THEN
                RAISE EXCEPTION 'announced_at never decreases';
            END IF;
            RETURN NEW;
        END $$ LANGUAGE plpgsql
    """)
    op.execute("CREATE TRIGGER job_announcement_guard BEFORE UPDATE ON job_announcement "
               "FOR EACH ROW EXECUTE FUNCTION job_announcement_guard()")
    op.execute("CREATE TRIGGER job_announcement_forbid_job_change BEFORE UPDATE ON job_announcement "
               "FOR EACH ROW EXECUTE FUNCTION forbid_column_change('job_id')")
    for ddl in attach_timestamp_triggers("job_announcement"):
        op.execute(ddl)


def downgrade() -> None:
    op.execute("DROP TRIGGER job_available_at_guard ON job")
    op.drop_table("job_announcement")
    op.execute("DROP FUNCTION job_announcement_guard()")
    op.execute("DROP FUNCTION job_available_at_guard()")
    op.drop_index("ix_job_running_lease", table_name="job")
    op.drop_index("ix_job_queued_available", table_name="job")
    op.drop_column("job", "available_at")
