"""Shared SQLAlchemy schema for the risk pipeline.

All writes are tenant-scoped and all facts carry their source event id so that a redelivered
Kafka message cannot insert duplicate facts at a different offset.
"""
import os
import threading
from datetime import datetime, timezone

from sqlalchemy import (
    Boolean, DateTime, Float, Index, Integer, JSON, String, UniqueConstraint, create_engine, text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg2://pipeline:pipeline@pipelinedb:5432/pipelinedb"
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class EngineHolder:
    _lock = threading.Lock()
    _engine = None
    _factory = None

    @classmethod
    def engine(cls):
        if cls._engine is None:
            with cls._lock:
                if cls._engine is None:
                    cls._engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=8)
        return cls._engine

    @classmethod
    def session(cls):
        if cls._factory is None:
            with cls._lock:
                if cls._factory is None:
                    cls._factory = sessionmaker(bind=cls.engine(), expire_on_commit=False)
        return cls._factory()

    @classmethod
    def migrate(cls):
        """Additive columns introduced after the initial schema. Safe to run on every start."""
        guard = cls.engine().connect()
        guard.execute(text("SELECT pg_advisory_lock(hashtext('pipeline-schema-migration'))"))
        try:
            Base.metadata.create_all(cls.engine())
            return cls._migrate_locked()
        finally:
            guard.execute(text("SELECT pg_advisory_unlock(hashtext('pipeline-schema-migration'))"))
            guard.close()

    @classmethod
    def _migrate_locked(cls):
        with cls.engine().begin() as connection:
            connection.execute(text(
                "ALTER TABLE \"processed_events\" ADD COLUMN IF NOT EXISTS \"consumer\" VARCHAR(100) DEFAULT ''"
            ))
            connection.execute(text(
                'ALTER TABLE "processed_events" DROP CONSTRAINT IF EXISTS "processed_events_pkey"'
            ))
            connection.execute(text("""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'processed_events_pkey') THEN
                    ALTER TABLE "processed_events" ADD PRIMARY KEY ("topic", "partition", "offset", "consumer");
                  END IF;
                END $$;
            """))
            for table, column, definition in (
                ("mark_facts", "batch_id", "VARCHAR(64)"),
                ("attendance_facts", "source_event_id", "VARCHAR(80)"),
                ("fee_facts", "source_event_id", "VARCHAR(80)"),
                ("fee_facts", "invoice_id", "VARCHAR(64)"),
                ("mark_facts", "source_event_id", "VARCHAR(80)"),
            ):
                connection.execute(text(
                    f'ALTER TABLE "{table}" ADD COLUMN IF NOT EXISTS "{column}" {definition}'
                ))
            connection.execute(text(
                'CREATE UNIQUE INDEX IF NOT EXISTS "uq_attendance_event" '
                'ON "attendance_facts" ("source_event_id") WHERE "source_event_id" IS NOT NULL'
            ))
            connection.execute(text(
                'CREATE UNIQUE INDEX IF NOT EXISTS "uq_fee_event" '
                'ON "fee_facts" ("source_event_id") WHERE "source_event_id" IS NOT NULL'
            ))
            connection.execute(text(
                'CREATE UNIQUE INDEX IF NOT EXISTS "uq_mark_event" '
                'ON "mark_facts" ("source_event_id") WHERE "source_event_id" IS NOT NULL'
            ))
            connection.execute(text(
                'CREATE INDEX IF NOT EXISTS "ix_attendance_lookup" '
                'ON "attendance_facts" ("tenant_id", "student_id", "occurred_at")'
            ))
            connection.execute(text(
                'CREATE INDEX IF NOT EXISTS "ix_fee_lookup" '
                'ON "fee_facts" ("tenant_id", "student_id", "occurred_at")'
            ))
            connection.execute(text(
                'CREATE INDEX IF NOT EXISTS "ix_mark_lookup" '
                'ON "mark_facts" ("tenant_id", "student_id", "occurred_at")'
            ))
            connection.execute(text('ALTER TABLE "student_features" ALTER COLUMN "tenant_id" SET NOT NULL'))
            connection.execute(text('ALTER TABLE "student_features" DROP CONSTRAINT IF EXISTS "student_features_pkey"'))
            connection.execute(text("""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'student_features_pkey') THEN
                    ALTER TABLE "student_features" ADD PRIMARY KEY ("tenant_id", "student_id");
                  END IF;
                END $$;
            """))
            connection.execute(text("""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_feature_student') THEN
                    ALTER TABLE "student_features" ADD CONSTRAINT "uq_feature_student"
                      UNIQUE ("tenant_id", "student_id");
                  END IF;
                END $$;
            """))


class ProcessedEventId(Base):
    """Business-level dedupe: stable producer event id, not Kafka coordinates."""
    __tablename__ = "processed_event_ids"
    __table_args__ = (UniqueConstraint("consumer", "event_id", name="uq_consumer_event"),)
    consumer: Mapped[str] = mapped_column(String(100), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(120), primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class StudentFeature(Base):
    __tablename__ = "student_features"
    __table_args__ = (UniqueConstraint("tenant_id", "student_id", name="uq_feature_student"),)
    student_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True, index=True)
    attendance_pct: Mapped[float] = mapped_column(Float, default=0.0)
    attendance_sessions: Mapped[int] = mapped_column(Integer, default=0)
    fee_delinquency_days: Mapped[float] = mapped_column(Float, default=0.0)
    mark_trend_vs_batch: Mapped[float] = mapped_column(Float, default=0.0)
    # 1.0 = top of the batch, 1/n = last. Lower means higher risk.
    batch_rank: Mapped[float] = mapped_column(Float, default=0.0)
    avg_score: Mapped[float] = mapped_column(Float, default=0.0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"
    __table_args__ = (UniqueConstraint("topic", "partition", "offset", "consumer",
                                       name="uq_processed_event"),)
    topic: Mapped[str] = mapped_column(String(100), primary_key=True)
    partition: Mapped[int] = mapped_column(Integer, primary_key=True)
    offset: Mapped[int] = mapped_column(Integer, primary_key=True)
    consumer: Mapped[str] = mapped_column(String(100), primary_key=True, default="")
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class AttendanceFact(Base):
    __tablename__ = "attendance_facts"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    batch_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    present: Mapped[bool] = mapped_column(Boolean)
    source_event_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class FeeFact(Base):
    __tablename__ = "fee_facts"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    kind: Mapped[str] = mapped_column(String(20))  # overdue | paid
    amount: Mapped[float] = mapped_column(Float, default=0.0)
    invoice_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_event_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class MarkFact(Base):
    __tablename__ = "mark_facts"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    exam_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    batch_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    score: Mapped[float] = mapped_column(Float)
    source_event_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class OutboxEvent(Base):
    """Downstream Kafka events committed atomically with the consumer's database effect."""
    __tablename__ = "outbox_events"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    topic: Mapped[str] = mapped_column(String(100), index=True)
    key: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict] = mapped_column(JSON)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class RiskScore(Base):
    __tablename__ = "risk_scores"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    score: Mapped[float] = mapped_column(Float)
    level: Mapped[str] = mapped_column(String(20))
    factors: Mapped[dict] = mapped_column(JSON, default=dict)
    model_version: Mapped[str] = mapped_column(String(40))
    scored_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class Digest(Base):
    __tablename__ = "digests"
    __table_args__ = (UniqueConstraint("tenant_id", "period", name="uq_digest_period"),)
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    period: Mapped[str] = mapped_column(String(20))
    student_ids: Mapped[list] = mapped_column(JSON, default=list)
    details: Mapped[list] = mapped_column(JSON, default=list)
    message: Mapped[str] = mapped_column(String(2000))
    sent: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Intervention(Base):
    __tablename__ = "interventions"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    teacher_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    kind: Mapped[str] = mapped_column(String(40))
    note: Mapped[str] = mapped_column(String(2000))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Outcome(Base):
    __tablename__ = "outcomes"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    student_id: Mapped[str] = mapped_column(String(64), index=True)
    exam_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    passed: Mapped[bool] = mapped_column(Boolean)
    dropped: Mapped[bool] = mapped_column(Boolean, default=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


def migrate() -> None:
    """Call EngineHolder.migrate() from a module-level function for simple imports."""
    EngineHolder.migrate()
