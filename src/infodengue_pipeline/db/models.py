"""SQLAlchemy mappings for pipeline owned state."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
)

from infodengue_pipeline.models import (
    AnalysisJobStatus,
    BulletinJobStatus,
    BulletinKind,
    Coverage,
    Disease,
    WorkflowStatus,
)


class Base(DeclarativeBase):
    """Declarative base for pipeline owned tables."""

    metadata = MetaData()


class OutboxStatus(StrEnum):
    """Durable publication state."""

    PENDING = 'pending'
    PUBLISHED = 'published'


class AnalysisPublicationStatus(StrEnum):
    """Durable state of a scientific artifact publication."""

    QUEUED = 'queued'
    RUNNING = 'running'
    FAILED = 'failed'
    RECONCILIATION_REQUIRED = 'reconciliation_required'
    SUCCEEDED = 'succeeded'


class AnalysisPublicationStage(StrEnum):
    """Ordered stages of the local publication contract."""

    VALIDATE = 'validate'
    LOAD_SQL = 'load_sql'
    ARCHIVE = 'archive'
    GENERATE_MAPS = 'generate_maps'
    PUBLISH_MAPS = 'publish_maps'
    REFRESH_RUNTIME = 'refresh_runtime'
    CONFIRM = 'confirm'


def enum_values(enum_type: type[StrEnum]) -> list[str]:
    """Persist enum values rather than Python member names."""
    return [member.value for member in enum_type]


class WorkflowRow(Base):
    """Per epiweek readiness and analysis scheduling state."""

    __tablename__ = 'workflow'
    __table_args__ = (
        UniqueConstraint(
            'coverage', 'epiweek', name='uq_workflow_coverage_epiweek'
        ),
        {'schema': 'pipeline'},
    )

    workflow_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid4
    )
    coverage: Mapped[Coverage] = mapped_column(
        Enum(
            Coverage, values_callable=enum_values, native_enum=False, length=2
        ),
        nullable=False,
    )
    epiweek: Mapped[int] = mapped_column(Integer, nullable=False)
    inputs: Mapped[list[WorkflowInputRow]] = relationship(
        back_populates='workflow',
        cascade='all, delete-orphan',
        lazy='selectin',
    )
    status: Mapped[WorkflowStatus] = mapped_column(
        Enum(
            WorkflowStatus,
            values_callable=enum_values,
            native_enum=False,
            length=16,
        ),
        nullable=False,
        default=WorkflowStatus.WAITING,
    )
    queued_fingerprint: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class WorkflowInputRow(Base):
    """One persisted ingestion identity for a workflow disease."""

    __tablename__ = 'workflow_input'
    __table_args__ = (
        UniqueConstraint(
            'workflow_id', 'disease', name='uq_workflow_input_disease'
        ),
        {'schema': 'pipeline'},
    )

    workflow_input_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid4
    )
    workflow_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey('pipeline.workflow.workflow_id', ondelete='CASCADE'),
        nullable=False,
    )
    disease: Mapped[Disease] = mapped_column(
        Enum(
            Disease,
            values_callable=enum_values,
            native_enum=False,
            length=8,
        ),
        nullable=False,
    )
    run_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    fingerprint: Mapped[str] = mapped_column(String(128), nullable=False)
    completed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    workflow: Mapped[WorkflowRow] = relationship(back_populates='inputs')


class OutboxEventRow(Base):
    """Domain event persisted in the ingestion transaction."""

    __tablename__ = 'outbox_event'
    __table_args__ = (
        Index('ix_pipeline_outbox_status_created', 'status', 'created_at'),
        {'schema': 'pipeline'},
    )

    event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True
    )
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(
        JSON().with_variant(JSONB, 'postgresql'), nullable=False
    )
    status: Mapped[OutboxStatus] = mapped_column(
        Enum(
            OutboxStatus,
            values_callable=enum_values,
            native_enum=False,
            length=16,
        ),
        nullable=False,
        default=OutboxStatus.PENDING,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )


class IngressStatus(StrEnum):
    """Minimal durable materialization lifecycle."""

    DISCOVERED = 'discovered'
    MATERIALIZED = 'materialized'
    INGESTED = 'ingested'
    FAILED = 'failed'
    SKIPPED = 'skipped'


class IngressObjectRow(Base):
    """One immutable MinIO object identity and local materialization."""

    __tablename__ = 'ingress_object'
    __table_args__ = (
        UniqueConstraint('object_identity', name='uq_ingress_object_identity'),
        Index('ix_pipeline_ingress_status_created', 'status', 'created_at'),
        {'schema': 'pipeline'},
    )

    object_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True
    )
    bucket: Mapped[str] = mapped_column(String(128), nullable=False)
    object_key: Mapped[str] = mapped_column(String(1024), nullable=False)
    object_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    etag: Mapped[str] = mapped_column(String(128), nullable=False)
    version_id: Mapped[str | None] = mapped_column(String(256))
    size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str | None] = mapped_column(String(64))
    destination: Mapped[str] = mapped_column(String(2048), nullable=False)
    status: Mapped[IngressStatus] = mapped_column(
        Enum(
            IngressStatus,
            values_callable=enum_values,
            native_enum=False,
            length=16,
        ),
        nullable=False,
    )
    run_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
    materialized_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    last_error: Mapped[str | None] = mapped_column(String(512))


class AnalysisJobRow(Base):
    """Pipeline-owned durable state for an analysis execution."""

    __tablename__ = 'analysis_job'
    __table_args__ = (
        UniqueConstraint(
            'workflow_id',
            'input_fingerprint',
            name='uq_analysis_job_workflow_fingerprint',
        ),
        Index(
            'ix_pipeline_analysis_job_status_created', 'status', 'created_at'
        ),
        {'schema': 'pipeline'},
    )

    job_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    workflow_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey('pipeline.workflow.workflow_id'),
        nullable=False,
    )
    input_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[AnalysisJobStatus] = mapped_column(
        Enum(
            AnalysisJobStatus,
            values_callable=enum_values,
            native_enum=False,
            length=16,
        ),
        nullable=False,
    )
    image: Mapped[str] = mapped_column(String(512), nullable=False)
    cores: Mapped[int] = mapped_column(Integer, nullable=False)
    load: Mapped[bool] = mapped_column(Boolean, nullable=False)
    output_dir: Mapped[str] = mapped_column(String(2048), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    dispatched_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    exit_code: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(String(512))
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    published_dengue_sha256: Mapped[str | None] = mapped_column(String(64))
    published_chik_sha256: Mapped[str | None] = mapped_column(String(64))


class AnalysisPublicationJobRow(Base):
    """Independent, recoverable publication state for one analysis job."""

    __tablename__ = 'analysis_publication_job'
    __table_args__ = (
        UniqueConstraint(
            'analysis_job_id', name='uq_analysis_publication_analysis_job'
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'failed', "
            "'reconciliation_required', 'succeeded')",
            name='ck_analysis_publication_status',
        ),
        CheckConstraint(
            'attempts >= 0', name='ck_analysis_publication_attempts'
        ),
        Index(
            'ix_pipeline_analysis_publication_status_created',
            'status',
            'created_at',
        ),
        {'schema': 'pipeline'},
    )

    publication_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid4
    )
    analysis_job_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey('pipeline.analysis_job.job_id'),
        nullable=False,
    )
    input_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    epiweek: Mapped[int] = mapped_column(Integer, nullable=False)
    analysis_attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[AnalysisPublicationStatus] = mapped_column(
        Enum(
            AnalysisPublicationStatus,
            values_callable=enum_values,
            native_enum=False,
            length=32,
        ),
        nullable=False,
        default=AnalysisPublicationStatus.QUEUED,
        server_default=AnalysisPublicationStatus.QUEUED.value,
    )
    current_stage: Mapped[AnalysisPublicationStage] = mapped_column(
        Enum(
            AnalysisPublicationStage,
            values_callable=enum_values,
            native_enum=False,
            length=24,
        ),
        nullable=False,
        default=AnalysisPublicationStage.VALIDATE,
        server_default=AnalysisPublicationStage.VALIDATE.value,
    )
    completed_stages: Mapped[list[str]] = mapped_column(
        JSON().with_variant(JSONB, 'postgresql'),
        nullable=False,
        default=list,
        server_default='[]',
    )
    evidence: Mapped[dict[str, object]] = mapped_column(
        JSON().with_variant(JSONB, 'postgresql'),
        nullable=False,
        default=dict,
        server_default='{}',
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default='0'
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    last_error: Mapped[str | None] = mapped_column(String(512))


class BulletinJobRow(Base):
    """One Recife bulletin attempt identity and its durable lifecycle."""

    __tablename__ = 'bulletin_job'
    __table_args__ = (
        UniqueConstraint(
            'kind',
            'municipality_geocode',
            'analysis_job_id',
            'renderer_revision',
            name='uq_bulletin_job_identity',
        ),
        CheckConstraint(
            'municipality_geocode = 2611606',
            name='ck_bulletin_job_recife_geocode',
        ),
        CheckConstraint(
            "kind = 'recife_intramunicipal'",
            name='ck_bulletin_job_kind',
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'succeeded', 'failed')",
            name='ck_bulletin_job_status',
        ),
        CheckConstraint('attempts >= 0', name='ck_bulletin_job_attempts'),
        Index(
            'ix_pipeline_bulletin_job_status_created', 'status', 'created_at'
        ),
        {'schema': 'pipeline'},
    )

    job_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    kind: Mapped[BulletinKind] = mapped_column(
        Enum(
            BulletinKind,
            values_callable=enum_values,
            native_enum=False,
            length=32,
        ),
        nullable=False,
    )
    municipality_geocode: Mapped[int] = mapped_column(Integer, nullable=False)
    analysis_job_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey('pipeline.analysis_job.job_id'),
        nullable=False,
    )
    renderer_revision: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[BulletinJobStatus] = mapped_column(
        Enum(
            BulletinJobStatus,
            values_callable=enum_values,
            native_enum=False,
            length=16,
        ),
        nullable=False,
        default=BulletinJobStatus.QUEUED,
        server_default=BulletinJobStatus.QUEUED.value,
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default='0'
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    artifact_path: Mapped[str | None] = mapped_column(String(2048))
    dispatched_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    exit_code: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(String(512))
