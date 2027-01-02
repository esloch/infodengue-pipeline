"""Durable claims and recovery state for automatic analysis publication."""

import re

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
    WorkflowRow,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    AnalysisJobStatus,
    Coverage,
    Epiweek,
    WorkflowStatus,
)
from infodengue_pipeline.production.confirm_publication import (
    source_artifact_hashes,
)

STAGE_ORDER = tuple(AnalysisPublicationStage)


class AnalysisPublicationJobs:
    """Claim and advance one authorized contiguous publication at a time.

    This service owns only durable database state. External publication
    commands must run after its transactions commit.
    """

    def __init__(
        self,
        sessions: sessionmaker[Session],
        *,
        initial_week: Epiweek,
        max_week: Epiweek | None,
        enabled: bool = False,
        expected_image: str | None = None,
        runtime_available: bool = False,
        output_root: Path | None = None,
    ) -> None:
        self._sessions = sessions
        self._initial_week = initial_week
        self._max_week = max_week
        self._enabled = enabled
        self._expected_image = expected_image
        self._runtime_available = runtime_available
        self._output_root = output_root

    def claim_next(self) -> UUID | None:
        """Persist and start the next eligible national load=false job."""
        if (
            not self._enabled
            or self._max_week is None
            or not self._expected_image
            or not self._runtime_available
            or self._output_root is None
        ):
            return None
        with self._sessions.begin() as session:
            workflows = SqlWorkflowRepository(session)
            cursor = workflows.last_persisted_analysis_week(
                Coverage.BR, self._initial_week
            )
            week = cursor.next() if cursor is not None else self._initial_week
            if week > self._max_week:
                return None
            snapshot = workflows.get_for_update(Coverage.BR, week)
            if (
                snapshot is None
                or snapshot.status is not WorkflowStatus.SUCCEEDED
                or not snapshot.readiness.ready
                or snapshot.readiness.input_fingerprint is None
                or snapshot.queued_fingerprint
                != snapshot.readiness.input_fingerprint
            ):
                return None
            workflow = session.get(WorkflowRow, snapshot.workflow_id)
            if workflow is None:
                return None
            analysis = session.scalar(
                select(AnalysisJobRow)
                .where(
                    AnalysisJobRow.workflow_id == workflow.workflow_id,
                    AnalysisJobRow.input_fingerprint
                    == snapshot.readiness.input_fingerprint,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                analysis is None
                or analysis.status is not AnalysisJobStatus.SUCCEEDED
                or analysis.load
                or analysis.published_at is not None
                or analysis.attempts < 1
                or analysis.image != self._expected_image
            ):
                return None
            try:
                source_hashes = source_artifact_hashes(
                    Path(analysis.output_dir),
                    self._output_root,
                    week,
                )
            except (OSError, ValueError):
                return None
            publication = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.analysis_job_id
                    == analysis.job_id
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if publication is not None:
                return None
            publication_id = uuid4()
            session.add(
                AnalysisPublicationJobRow(
                    publication_id=publication_id,
                    analysis_job_id=analysis.job_id,
                    input_fingerprint=analysis.input_fingerprint,
                    epiweek=int(week),
                    analysis_attempt=analysis.attempts,
                    status=AnalysisPublicationStatus.RUNNING,
                    current_stage=AnalysisPublicationStage.VALIDATE,
                    attempts=1,
                    started_at=datetime.now(timezone.utc),
                    evidence={'preflight_source_sha256': source_hashes},
                )
            )
            session.flush()
            return publication_id

    def complete_stage(
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        stage: AnalysisPublicationStage,
        evidence: dict[str, object],
    ) -> bool:
        """Record verified evidence and advance exactly one stage."""
        if (
            stage not in STAGE_ORDER
            or stage is AnalysisPublicationStage.CONFIRM
        ):
            return False
        with self._sessions.begin() as session:
            hint = session.get(AnalysisPublicationJobRow, publication_id)
            analysis_hint = (
                session.get(AnalysisJobRow, hint.analysis_job_id)
                if hint is not None
                else None
            )
            workflow_hint = (
                session.get(WorkflowRow, analysis_hint.workflow_id)
                if analysis_hint is not None
                else None
            )
            if hint is None or analysis_hint is None or workflow_hint is None:
                return False
            repository = SqlWorkflowRepository(session)
            cursor = repository.last_persisted_analysis_week(
                workflow_hint.coverage, self._initial_week
            )
            next_week = (
                cursor.next() if cursor is not None else self._initial_week
            )
            snapshot = repository.get_for_update(
                workflow_hint.coverage, Epiweek.parse(hint.epiweek)
            )
            analysis = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == hint.analysis_job_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            row = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                row is None
                or row.status is not AnalysisPublicationStatus.RUNNING
                or row.attempts != expected_attempt
                or row.current_stage is not stage
            ):
                return False
            workflow = (
                session.get(WorkflowRow, analysis.workflow_id)
                if analysis
                else None
            )
            if (
                analysis is None
                or workflow is None
                or snapshot is None
                or snapshot.workflow_id != workflow.workflow_id
                or next_week != Epiweek.parse(row.epiweek)
                or analysis.status is not AnalysisJobStatus.SUCCEEDED
                or analysis.load
                or analysis.attempts != row.analysis_attempt
                or analysis.input_fingerprint != row.input_fingerprint
                or workflow.status is not WorkflowStatus.SUCCEEDED
                or workflow.queued_fingerprint != row.input_fingerprint
                or snapshot.readiness.input_fingerprint
                != row.input_fingerprint
            ):
                row.status = AnalysisPublicationStatus.RECONCILIATION_REQUIRED
                row.last_error = 'analysis identity changed during publication'
                row.finished_at = datetime.now(timezone.utc)
                return False
            if stage.value in row.completed_stages:
                return False
            if stage is AnalysisPublicationStage.VALIDATE and (
                row.evidence.get('preflight_source_sha256') != evidence
            ):
                row.status = AnalysisPublicationStatus.RECONCILIATION_REQUIRED
                row.last_error = 'source artifacts changed after claim'
                row.finished_at = datetime.now(timezone.utc)
                return False
            if stage is AnalysisPublicationStage.LOAD_SQL:
                source_hashes = row.evidence.get('preflight_source_sha256')
                if (
                    not isinstance(source_hashes, dict)
                    or evidence.get('dengue') != source_hashes.get('dengue')
                    or evidence.get('chikungunya')
                    != source_hashes.get('chikungunya')
                ):
                    row.status = (
                        AnalysisPublicationStatus.RECONCILIATION_REQUIRED
                    )
                    row.last_error = 'SQL loader evidence did not match inputs'
                    row.finished_at = datetime.now(timezone.utc)
                    return False
            if stage is AnalysisPublicationStage.REFRESH_RUNTIME and (
                evidence.get('exit_code') != 0
                or evidence.get('week') != row.epiweek
                or not isinstance(evidence.get('target'), str)
                or not evidence.get('target')
            ):
                return False
            completed = [*row.completed_stages, stage.value]
            row.completed_stages = completed
            row.evidence = {**row.evidence, stage.value: evidence}
            next_index = STAGE_ORDER.index(stage) + 1
            if next_index == len(STAGE_ORDER):
                row.status = AnalysisPublicationStatus.SUCCEEDED
                row.finished_at = datetime.now(timezone.utc)
            else:
                row.current_stage = STAGE_ORDER[next_index]
            return True

    def fail(
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        error: str,
        uncertain_external_effect: bool,
    ) -> bool:
        """Persist failure and require reconciliation for uncertain effects."""
        safe_error = ' '.join(error.split())
        safe_error = re.sub(
            r'(?i)(password|passwd|secret|token|credential)=([^\s,;]+)',
            r'\1=[redacted]',
            safe_error,
        )
        safe_error = re.sub(
            r'(?i)((?:postgres(?:ql)?(?:\+\w+)?|amqps?)://)[^/@\s]+@',
            r'\1[redacted]@',
            safe_error,
        )
        safe_error = safe_error[:512] or 'publication failed'
        with self._sessions.begin() as session:
            row = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
            )
            if (
                row is None
                or row.status is not AnalysisPublicationStatus.RUNNING
                or row.attempts != expected_attempt
            ):
                return False
            row.status = (
                AnalysisPublicationStatus.RECONCILIATION_REQUIRED
                if uncertain_external_effect
                else AnalysisPublicationStatus.FAILED
            )
            row.last_error = safe_error
            row.finished_at = datetime.now(timezone.utc)
            return True

    def retry(
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        reconciliation_confirmed: bool = False,
    ) -> bool:
        """Explicitly resume without clearing verified stage evidence."""
        with self._sessions.begin() as session:
            row = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
            )
            if (
                row is None
                or row.attempts != expected_attempt
                or row.status
                not in (
                    AnalysisPublicationStatus.FAILED,
                    AnalysisPublicationStatus.RECONCILIATION_REQUIRED,
                )
                or (
                    row.status
                    is AnalysisPublicationStatus.RECONCILIATION_REQUIRED
                    and not reconciliation_confirmed
                )
            ):
                return False
            row.status = AnalysisPublicationStatus.RUNNING
            row.attempts += 1
            row.started_at = datetime.now(timezone.utc)
            row.finished_at = None
            row.last_error = None
            return True

    def reconcile_interrupted(
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        execution_confirmed_stopped: bool,
    ) -> bool:
        """Fence an interrupted RUNNING attempt after operator verification."""
        if not execution_confirmed_stopped:
            return False
        with self._sessions.begin() as session:
            row = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
            )
            if (
                row is None
                or row.status is not AnalysisPublicationStatus.RUNNING
                or row.attempts != expected_attempt
            ):
                return False
            row.status = AnalysisPublicationStatus.RECONCILIATION_REQUIRED
            row.last_error = (
                'operator confirmed prior publication process stopped'
            )
            row.finished_at = datetime.now(timezone.utc)
            return True

    def bind_destinations(
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        destinations: Mapping[str, object],
    ) -> bool:
        """Pin destination identity on first execution and across retries."""
        with self._sessions.begin() as session:
            row = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
            )
            if (
                row is None
                or row.status is not AnalysisPublicationStatus.RUNNING
                or row.attempts != expected_attempt
            ):
                return False
            recorded = row.evidence.get('destinations')
            if recorded is not None:
                return recorded == destinations
            row.evidence = {
                **row.evidence,
                'destinations': dict(destinations),
            }
            return True
