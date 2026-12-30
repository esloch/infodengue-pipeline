"""Transactional claim and finite execution of analysis jobs."""

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import structlog

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    WorkflowRow,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    AnalysisJobRequest,
    AnalysisJobResult,
    AnalysisJobStatus,
    Coverage,
    Epiweek,
    WorkflowSnapshot,
    WorkflowStatus,
)
from infodengue_pipeline.protocols import AnalysisRunner

logger = structlog.get_logger(__name__)


def _job_matches_current_workflow(
    workflow: WorkflowRow,
    snapshot: WorkflowSnapshot | None,
    fingerprint: str,
) -> bool:
    """Return whether a job still owns the workflow's current inputs."""
    return (
        snapshot is not None
        and snapshot.readiness.input_fingerprint == fingerprint
        and workflow.queued_fingerprint == fingerprint
    )


class AnalysisJobService:
    """Create, explicitly retry, and execute persisted analysis jobs."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        *,
        worker_image: str,
        cores: int,
        load: bool,
        output_root: Path,
        initial_analysis_week: Epiweek | None = None,
    ) -> None:
        self._sessions = sessions
        self._worker_image = worker_image
        self._cores = cores
        self._load = load
        self._output_root = output_root.resolve()
        self._initial_analysis_week = initial_analysis_week

    def _candidate_week(
        self, session: Session, coverage: Coverage
    ) -> Epiweek | None:
        """Return the next unpersisted week from explicit initialization."""
        if self._initial_analysis_week is None:
            return None
        last = SqlWorkflowRepository(session).last_persisted_analysis_week(
            coverage, self._initial_analysis_week
        )
        return last.next() if last is not None else self._initial_analysis_week

    def claim_ready(self, coverage: Coverage, epiweek: Epiweek) -> UUID | None:
        """Create or reuse one job for the current ready fingerprint."""
        with self._sessions.begin() as session:
            if self._candidate_week(session, coverage) != epiweek:
                return None
            snapshot = SqlWorkflowRepository(session).get_for_update(
                coverage, epiweek
            )
            if (
                snapshot is None
                or snapshot.status is not WorkflowStatus.READY
                or not snapshot.readiness.ready
            ):
                return None
            workflow = session.get(WorkflowRow, snapshot.workflow_id)
            if workflow is None:
                return None
            fingerprint = snapshot.readiness.input_fingerprint
            if fingerprint is None:
                return None
            existing = session.scalar(
                select(AnalysisJobRow)
                .where(
                    AnalysisJobRow.workflow_id == workflow.workflow_id,
                    AnalysisJobRow.input_fingerprint == fingerprint,
                )
                .with_for_update()
            )
            if existing is not None:
                return existing.job_id
            job_id = uuid4()
            job = AnalysisJobRow(
                job_id=job_id,
                workflow_id=workflow.workflow_id,
                input_fingerprint=fingerprint,
                status=AnalysisJobStatus.QUEUED,
                image=self._worker_image,
                cores=self._cores,
                load=self._load,
                output_dir=str(self._output_root / str(job_id)),
            )
            session.add(job)
            workflow.status = WorkflowStatus.QUEUED
            workflow.queued_fingerprint = fingerprint
            return job_id

    def retry(
        self,
        job_id: UUID,
        *,
        expected_attempt: int | None = None,
        load_effects_reconciled: bool = False,
    ) -> bool:
        """Explicitly return only a FAILED job to QUEUED."""
        with self._sessions.begin() as session:
            job_hint = session.get(AnalysisJobRow, job_id)
            if (
                job_hint is None
                or job_hint.status is not AnalysisJobStatus.FAILED
            ):
                return False
            workflow_hint = session.get(WorkflowRow, job_hint.workflow_id)
            if workflow_hint is None:
                return False
            if self._candidate_week(
                session, workflow_hint.coverage
            ) != Epiweek.parse(workflow_hint.epiweek):
                return False
            snapshot = SqlWorkflowRepository(session).get_for_update(
                workflow_hint.coverage,
                Epiweek.parse(workflow_hint.epiweek),
            )
            workflow = session.get(WorkflowRow, job_hint.workflow_id)
            if workflow is None:
                return False
            job = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == job_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if job is None or job.status is not AnalysisJobStatus.FAILED:
                return False
            if job.load and (
                not load_effects_reconciled
                or expected_attempt != job.attempts
            ):
                return False
            if not _job_matches_current_workflow(
                workflow, snapshot, job.input_fingerprint
            ):
                return False
            job.cores = self._cores
            job.status = AnalysisJobStatus.QUEUED
            job.started_at = None
            job.finished_at = None
            job.exit_code = None
            job.last_error = None
            job.dispatched_at = None
            job.output_dir = str(
                self._output_root / str(job_id) / f'attempt-{job.attempts + 1}'
            )
            workflow.status = WorkflowStatus.QUEUED
            workflow.queued_fingerprint = job.input_fingerprint
            return True

    def recover_interrupted(
        self,
        job_id: UUID,
        *,
        expected_attempt: int,
        execution_confirmed_stopped: bool,
        load_effects_reconciled: bool = False,
    ) -> bool:
        """Record an operator-confirmed stopped RUNNING job as FAILED."""
        if not execution_confirmed_stopped:
            return False
        with self._sessions.begin() as session:
            job_hint = session.get(AnalysisJobRow, job_id)
            if job_hint is None:
                return False
            workflow_hint = session.get(WorkflowRow, job_hint.workflow_id)
            if workflow_hint is None:
                return False
            snapshot = SqlWorkflowRepository(session).get_for_update(
                workflow_hint.coverage,
                Epiweek.parse(workflow_hint.epiweek),
            )
            workflow = session.get(WorkflowRow, job_hint.workflow_id)
            job = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == job_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                job is None
                or job.status is not AnalysisJobStatus.RUNNING
                or job.attempts != expected_attempt
                or workflow is None
            ):
                return False
            if job.load and not load_effects_reconciled:
                return False
            if not _job_matches_current_workflow(
                workflow, snapshot, job.input_fingerprint
            ):
                return False
            job.status = AnalysisJobStatus.FAILED
            job.finished_at = datetime.now(timezone.utc)
            job.exit_code = 143
            job.last_error = 'operator confirmed interrupted execution stopped'
            workflow.status = WorkflowStatus.FAILED
            logger.warning(
                'analysis_job_interruption_recovered',
                job_id=str(job.job_id),
                workflow_id=str(job.workflow_id),
                input_fingerprint=job.input_fingerprint,
                attempts=job.attempts,
                output_dir=job.output_dir,
            )
            return True

    def execute(self, job_id: UUID, runner: AnalysisRunner) -> bool:
        """Claim a queued job, run it, and persist its terminal state."""
        with self._sessions.begin() as session:
            job_hint = session.get(AnalysisJobRow, job_id)
            if (
                job_hint is None
                or job_hint.status is not AnalysisJobStatus.QUEUED
            ):
                return False
            workflow_hint = session.get(WorkflowRow, job_hint.workflow_id)
            if workflow_hint is None:
                return False
            coverage = workflow_hint.coverage
            epiweek = Epiweek.parse(workflow_hint.epiweek)
            if self._candidate_week(session, coverage) != epiweek:
                return False
            snapshot = SqlWorkflowRepository(session).get_for_update(
                coverage, epiweek
            )
            workflow_row = session.get(WorkflowRow, job_hint.workflow_id)
            if workflow_row is None:
                return False
            job = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == job_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                job is None
                or job.status is not AnalysisJobStatus.QUEUED
                or job.workflow_id != workflow_row.workflow_id
            ):
                return False
            if not _job_matches_current_workflow(
                workflow_row, snapshot, job.input_fingerprint
            ):
                job.status = AnalysisJobStatus.FAILED
                job.finished_at = datetime.now(timezone.utc)
                job.exit_code = 1
                job.last_error = 'analysis job input fingerprint is stale'
                return False
            job.status = AnalysisJobStatus.RUNNING
            job.started_at = datetime.now(timezone.utc)
            job.attempts += 1
            attempt_number = job.attempts
            request = AnalysisJobRequest(
                job_id=job.job_id,
                coverage=workflow_row.coverage,
                epiweek=Epiweek.parse(workflow_row.epiweek),
                input_fingerprint=job.input_fingerprint,
                cores=job.cores,
                load=job.load,
                output_dir=Path(job.output_dir),
                image=job.image,
                workflow_id=job.workflow_id,
                attempt=attempt_number,
            )
            workflow_row_id = workflow_row.workflow_id
            fingerprint = job.input_fingerprint
            workflow_row.status = WorkflowStatus.RUNNING
            logger.info(
                'analysis_job_claimed',
                job_id=str(job.job_id),
                workflow_id=str(workflow_row_id),
                input_fingerprint=fingerprint,
                coverage=coverage.value,
                epiweek=str(epiweek),
                job_status=AnalysisJobStatus.RUNNING.value,
                attempt=attempt_number,
                output_dir=job.output_dir,
                image=job.image,
            )

        result: AnalysisJobResult | None = None
        failure = ''
        try:
            result = runner.run(request)
            if not result.succeeded:
                failure = result.error or 'analysis runner reported failure'
        except Exception as exc:
            failure = f'{type(exc).__name__} during scientific execution'

        succeeded = result is not None and result.succeeded and not failure
        with self._sessions.begin() as session:
            if self._initial_analysis_week is not None:
                SqlWorkflowRepository(session).last_persisted_analysis_week(
                    coverage, self._initial_analysis_week
                )
            snapshot = SqlWorkflowRepository(session).get_for_update(
                coverage, epiweek
            )
            job = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == job_id)
                .with_for_update()
            )
            if (
                job is None
                or job.status is not AnalysisJobStatus.RUNNING
                or job.attempts != attempt_number
            ):
                return False
            job.status = (
                AnalysisJobStatus.SUCCEEDED
                if succeeded
                else AnalysisJobStatus.FAILED
            )
            job.finished_at = datetime.now(timezone.utc)
            job.exit_code = (
                result.exit_code
                if result is not None and result.exit_code is not None
                else (0 if succeeded else 1)
            )
            job.last_error = None if succeeded else failure[:512]
            workflow = session.get(WorkflowRow, workflow_row_id)
            if workflow is not None:
                if _job_matches_current_workflow(
                    workflow, snapshot, fingerprint
                ):
                    workflow.status = (
                        WorkflowStatus.SUCCEEDED
                        if succeeded
                        else WorkflowStatus.FAILED
                    )
            logger.info(
                'analysis_job_finished',
                job_id=str(job.job_id),
                workflow_id=str(job.workflow_id),
                input_fingerprint=job.input_fingerprint,
                job_status=job.status.value,
                exit_code=job.exit_code,
                attempt=job.attempts,
                output_dir=job.output_dir,
                coverage=coverage.value,
                epiweek=str(epiweek),
                image=job.image,
                failure_reason=job.last_error,
            )
        return succeeded
