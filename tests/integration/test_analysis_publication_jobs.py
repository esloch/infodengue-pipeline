"""Durable publication claims and stage recovery contracts."""

from datetime import datetime, timezone

import pytest

from infodengue_pipeline.db.jobs import AnalysisJobService
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
    WorkflowRow,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    AnalysisJobResult,
    AnalysisJobStatus,
    Coverage,
    Disease,
    Epiweek,
)
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from infodengue_pipeline.services import CoordinateEpiweek


class SuccessfulRunner:
    """Return a successful analysis result without external execution."""

    def run(self, request):
        """Mirror the runner's finite success response."""
        return AnalysisJobResult(request.job_id, request.output_dir, True)


def build_success(
    sessions, work_factory, completed_event, tmp_path, *, load=False
):
    """Create a current successful BR analysis job for publication tests."""
    week = Epiweek.parse(202645)
    coordinator = CoordinateEpiweek(work_factory, initial_analysis_week=week)
    coordinator.record(completed_event(Disease.DENGUE, week=int(week)))
    coordinator.record(completed_event(Disease.CHIKUNGUNYA, week=int(week)))
    service = AnalysisJobService(
        sessions,
        worker_image='analysis:test',
        cores=1,
        load=load,
        output_root=tmp_path,
        initial_analysis_week=week,
    )
    job_id = service.claim_ready(Coverage.BR, week)
    assert job_id is not None
    assert service.execute(job_id, SuccessfulRunner())
    output = tmp_path / str(job_id)
    week_dir = output / 'alertas' / str(week)
    week_dir.mkdir(parents=True)
    for state in Coverage:
        if state is not Coverage.BR:
            (week_dir / f'ale-{state.value}-{week}.RData').write_bytes(
                state.value.encode()
            )
    national_dir = output / 'alertas' / 'BR'
    national_dir.mkdir(parents=True)
    (national_dir / f'ale-BR-{week}.RData').write_bytes(b'national')
    sql_dir = output / 'sql'
    sql_dir.mkdir()
    (sql_dir / 'output_dengue.sql').write_bytes(b'dengue sql')
    (sql_dir / 'output_chik.sql').write_bytes(b'chik sql')
    return job_id


def publication_service(
    sessions, *, output_root, enabled=True, max_week=202645
):
    """Build a service with explicit disposable runtime authorization."""
    return AnalysisPublicationJobs(
        sessions,
        initial_week=Epiweek.parse(202645),
        max_week=Epiweek.parse(max_week) if max_week is not None else None,
        enabled=enabled,
        expected_image='analysis:test',
        runtime_available=True,
        output_root=output_root,
    )


def preflight_hashes(sessions, publication_id):
    """Return source hashes persisted when this publication was claimed."""
    with sessions() as session:
        row = session.get(AnalysisPublicationJobRow, publication_id)
        assert row is not None
        return row.evidence['preflight_source_sha256']


def test_disabled_and_unauthorized_claims_are_noops(
    sessions, work_factory, completed_event, tmp_path
):
    """Opt-in and a finite week ceiling are required before claim."""
    build_success(sessions, work_factory, completed_event, tmp_path)
    assert (
        publication_service(
            sessions, output_root=tmp_path, enabled=False
        ).claim_next()
        is None
    )
    assert (
        publication_service(
            sessions, output_root=tmp_path, max_week=202644
        ).claim_next()
        is None
    )


def test_claim_is_unique_and_tracks_exact_analysis_identity(
    sessions, work_factory, completed_event, tmp_path
):
    """Only one durable publication row is created for the selected job."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    service = publication_service(sessions, output_root=tmp_path)
    publication_id = service.claim_next()
    assert publication_id is not None
    assert service.claim_next() is None
    with sessions() as session:
        row = session.get(AnalysisPublicationJobRow, publication_id)
        assert row is not None
        assert row.analysis_job_id == analysis_id
        assert row.epiweek == 202645
        assert row.status is AnalysisPublicationStatus.RUNNING
        assert row.current_stage is AnalysisPublicationStage.VALIDATE
        assert row.attempts == 1
        assert len(row.evidence['preflight_source_sha256']) == 30


@pytest.mark.parametrize(
    'status', [AnalysisJobStatus.FAILED, AnalysisJobStatus.RUNNING]
)
def test_non_successful_analysis_jobs_are_ineligible(
    sessions, work_factory, completed_event, tmp_path, status
):
    """Failed and running analysis attempts never become publications."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    with sessions.begin() as session:
        analysis = session.get(AnalysisJobRow, analysis_id)
        assert analysis is not None
        analysis.status = status
    assert (
        publication_service(sessions, output_root=tmp_path).claim_next()
        is None
    )


def test_load_true_job_is_never_republished(
    sessions, work_factory, completed_event, tmp_path
):
    """The original load=true behavior does not enter auto publication."""
    build_success(sessions, work_factory, completed_event, tmp_path, load=True)
    assert (
        publication_service(sessions, output_root=tmp_path).claim_next()
        is None
    )


def test_stale_fingerprint_and_unavailable_runtime_are_ineligible(
    sessions, work_factory, completed_event, tmp_path
):
    """Current input identity and the selected image must still be usable."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    with sessions.begin() as session:
        analysis = session.get(AnalysisJobRow, analysis_id)
        assert analysis is not None
        workflow = session.get(WorkflowRow, analysis.workflow_id)
        assert workflow is not None
        workflow.queued_fingerprint = 'new-input-fingerprint'
    assert (
        publication_service(sessions, output_root=tmp_path).claim_next()
        is None
    )
    service = AnalysisPublicationJobs(
        sessions,
        initial_week=Epiweek.parse(202645),
        max_week=Epiweek.parse(202645),
        enabled=True,
        expected_image='analysis:test',
        runtime_available=False,
        output_root=tmp_path,
    )
    assert service.claim_next() is None


def test_failed_stage_retry_preserves_verified_stage_evidence(
    sessions, work_factory, completed_event, tmp_path
):
    """A normal retry resumes at its first incomplete stage."""
    build_success(sessions, work_factory, completed_event, tmp_path)
    service = publication_service(sessions, output_root=tmp_path)
    publication_id = service.claim_next()
    assert publication_id is not None
    source_hashes = preflight_hashes(sessions, publication_id)
    assert service.complete_stage(
        publication_id,
        expected_attempt=1,
        stage=AnalysisPublicationStage.VALIDATE,
        evidence=source_hashes,
    )
    assert service.fail(
        publication_id,
        expected_attempt=1,
        error='sql command failed password=private-secret\nwith detail',
        uncertain_external_effect=False,
    )
    with sessions() as session:
        failed = session.get(AnalysisPublicationJobRow, publication_id)
        assert failed is not None
        assert failed.last_error is not None
        assert 'private-secret' not in failed.last_error
        assert '[redacted]' in failed.last_error
    assert service.retry(publication_id, expected_attempt=1)
    assert not service.complete_stage(
        publication_id,
        expected_attempt=1,
        stage=AnalysisPublicationStage.LOAD_SQL,
        evidence={},
    )
    with sessions() as session:
        row = session.get(AnalysisPublicationJobRow, publication_id)
        assert row is not None
        assert row.attempts == 2
        assert row.current_stage is AnalysisPublicationStage.LOAD_SQL
        assert row.completed_stages == ['validate']
        assert row.evidence['validate'] == source_hashes
        assert 'preflight_source_sha256' in row.evidence


def test_interrupted_publication_requires_operator_stopped_confirmation(
    sessions, work_factory, completed_event, tmp_path
):
    """RUNNING work is fenced only after an operator confirms shutdown."""
    build_success(sessions, work_factory, completed_event, tmp_path)
    service = publication_service(sessions, output_root=tmp_path)
    publication_id = service.claim_next()
    assert publication_id is not None
    assert not service.reconcile_interrupted(
        publication_id,
        expected_attempt=1,
        execution_confirmed_stopped=False,
    )
    assert service.reconcile_interrupted(
        publication_id,
        expected_attempt=1,
        execution_confirmed_stopped=True,
    )
    assert service.retry(
        publication_id,
        expected_attempt=1,
        reconciliation_confirmed=True,
    )


def test_uncertain_sql_effect_requires_exact_attempt_reconciliation(
    sessions, work_factory, completed_event, tmp_path
):
    """An uncertain external SQL outcome cannot be blindly replayed."""
    build_success(sessions, work_factory, completed_event, tmp_path)
    service = publication_service(sessions, output_root=tmp_path)
    publication_id = service.claim_next()
    assert publication_id is not None
    source_hashes = preflight_hashes(sessions, publication_id)
    assert service.complete_stage(
        publication_id,
        expected_attempt=1,
        stage=AnalysisPublicationStage.VALIDATE,
        evidence=source_hashes,
    )
    assert service.fail(
        publication_id,
        expected_attempt=1,
        error='connection ended after commit',
        uncertain_external_effect=True,
    )
    with sessions() as session:
        assert (
            SqlWorkflowRepository(session).last_persisted_analysis_week(
                Coverage.BR, Epiweek.parse(202645)
            )
            is None
        )
    assert not service.retry(publication_id, expected_attempt=1)
    assert not service.retry(
        publication_id,
        expected_attempt=2,
        reconciliation_confirmed=True,
    )
    assert service.retry(
        publication_id,
        expected_attempt=1,
        reconciliation_confirmed=True,
    )


def test_stale_analysis_cannot_complete_publication_stage(
    sessions, work_factory, completed_event, tmp_path
):
    """Fingerprint changes require reconciliation and never mark a stage."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    service = publication_service(sessions, output_root=tmp_path)
    publication_id = service.claim_next()
    assert publication_id is not None
    with sessions.begin() as session:
        analysis = session.get(AnalysisJobRow, analysis_id)
        assert analysis is not None
        workflow = session.get(WorkflowRow, analysis.workflow_id)
        assert workflow is not None
        workflow.queued_fingerprint = 'new-workflow-fingerprint'
    assert not service.complete_stage(
        publication_id,
        expected_attempt=1,
        stage=AnalysisPublicationStage.VALIDATE,
        evidence={'sha256': 'validated'},
    )
    with sessions() as session:
        row = session.get(AnalysisPublicationJobRow, publication_id)
        assert row is not None
        assert row.status is AnalysisPublicationStatus.RECONCILIATION_REQUIRED
        assert row.completed_stages == []


def test_existing_manual_publication_is_not_claimed(
    sessions, work_factory, completed_event, tmp_path
):
    """Existing publication confirmation remains the cursor authority."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    with sessions.begin() as session:
        analysis = session.get(AnalysisJobRow, analysis_id)
        assert analysis is not None
        analysis.published_at = datetime.now(timezone.utc)
        analysis.published_dengue_sha256 = 'a' * 64
        analysis.published_chik_sha256 = 'b' * 64
    assert (
        publication_service(sessions, output_root=tmp_path).claim_next()
        is None
    )
