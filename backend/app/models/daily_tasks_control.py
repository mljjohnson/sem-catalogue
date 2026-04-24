"""Single-row table for daily tasks orchestrator (ECS/cron) kill switch."""

from datetime import datetime

from sqlalchemy import Boolean, Column, DateTime, Integer, Text

from app.models.tables import Base


class DailyTasksControl(Base):
    """
    One row: ``id=1``. Set ``stop_requested`` (e.g. via SQL) while the job is running;
    the runner checks between tasks and between URLs in SEM + content batch, then clears the flag
    when acting on a stop.
    """

    __tablename__ = "daily_tasks_control"

    id = Column(Integer, primary_key=True)
    stop_requested = Column(Boolean, nullable=False, default=False)
    updated_at = Column(DateTime, nullable=True)
    note = Column(Text, nullable=True)  # optional: who / why (not used by the runner)
