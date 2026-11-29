"""core/models/job_announcement.py: when a queued job's id was last announced on Kafka (Component 6).

Navigation:
  JobAnnouncement   job_id (primary key), announced_at, announce_count

Why a separate table: `queued -> queued` is not a legal job transition, so announcement bookkeeping
cannot be a column updated on a queued job. Rows are written only by services/announcement.py,
with a compare-and-set, so two dispatchers cannot both announce the same job in one round.
Enforced by the database (migration 0004): announce_count is between 1 and 1000; announced_at never
decreases; job_id never changes; the job cannot be deleted while a row references it.
"""
import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base, TimestampMixin


class JobAnnouncement(TimestampMixin, Base):
    __tablename__ = "job_announcement"
    __table_args__ = (
        CheckConstraint("announce_count BETWEEN 1 AND 1000", name="announce_count_range"),
        Index("ix_job_announcement_announced_at", "announced_at"),
    )

    job_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("job.id", ondelete="RESTRICT", name="fk_job_announcement_job_id_job"), primary_key=True)
    announced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    announce_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
