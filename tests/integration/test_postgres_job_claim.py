"""PostgreSQL row-lock test for atomic READY-to-QUEUED analysis claims.

Set ``INFODENGUE_PIPELINE_TEST_POSTGRES_URL`` to a disposable database that
has had ``alembic upgrade head`` applied to run this integration test.
"""

import os

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier, Event
from uuid import uuid4

import pytest

from infodengue_pipeline.db.jobs import AnalysisJobService
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    WorkflowInputRow,
    WorkflowRow,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    AnalysisJobResult,
    AnalysisJobStatus,
    Coverage,
    Disease,
    Epiweek,
    WorkflowStatus,
)
from sqlalchemy import create_engine, delete, func, select
from sqlalchemy.orm import sessionmaker


def test_postgres_claim_creates_one_job_under_concurrent_calls(
    tmp_path,
) -> None:
    """PostgreSQL locking and unique fingerprint allow one claimant."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not database_url:
        pytest.skip('dedicated disposable PostgreSQL URL is not configured')
    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    coverage = Coverage.MG
    epiweek = Epiweek.parse(209901)
    workflow_id = uuid4()
    run_id = uuid4()
    with sessions.begin() as session:
        session.add(
            WorkflowRow(
                workflow_id=workflow_id,
                coverage=coverage,
                epiweek=int(epiweek),
                status=WorkflowStatus.READY,
            )
        )
        session.add(
            WorkflowInputRow(
                workflow_input_id=uuid4(),
                workflow_id=workflow_id,
                disease=Disease.DENGUE,
                run_id=run_id,
                fingerprint='postgres-lock-test',
                completed_at=datetime.now(timezone.utc),
            )
        )
    service = AnalysisJobService(
        sessions,
        worker_image='test-image',
        cores=1,
        load=False,
        output_root=tmp_path,
        initial_analysis_week=epiweek,
    )
    barrier = Barrier(2)

    def claim():
        barrier.wait(timeout=5)
        return service.claim_ready(coverage, epiweek)

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda _index: claim(), range(2)))
        assert sum(result is not None for result in results) == 1
        with sessions() as session:
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(AnalysisJobRow)
                    .where(AnalysisJobRow.workflow_id == workflow_id)
                )
                == 1
            )
            workflow = session.get(WorkflowRow, workflow_id)
            assert workflow is not None
            assert workflow.status is WorkflowStatus.QUEUED
    finally:
        with sessions.begin() as session:
            session.execute(
                delete(AnalysisJobRow).where(
                    AnalysisJobRow.workflow_id == workflow_id
                )
            )
            session.execute(
                delete(WorkflowInputRow).where(
                    WorkflowInputRow.workflow_id == workflow_id
                )
            )
            session.execute(
                delete(WorkflowRow).where(
                    WorkflowRow.workflow_id == workflow_id
                )
            )
        engine.dispose()


def test_postgres_duplicate_execution_delivery_starts_one_runner(
    tmp_path,
) -> None:
    """A second delivery sees RUNNING while the first runner is held."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not database_url:
        pytest.skip('dedicated disposable PostgreSQL URL is not configured')
    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    coverage = Coverage.MG
    epiweek = Epiweek.parse(209902)
    workflow_id = uuid4()
    job_id = uuid4()
    with sessions.begin() as session:
        session.add(
            WorkflowRow(
                workflow_id=workflow_id,
                coverage=coverage,
                epiweek=int(epiweek),
                status=WorkflowStatus.QUEUED,
                queued_fingerprint=None,
            )
        )
        session.add(
            WorkflowInputRow(
                workflow_input_id=uuid4(),
                workflow_id=workflow_id,
                disease=Disease.DENGUE,
                run_id=uuid4(),
                fingerprint='execution-claim-test-input',
                completed_at=datetime.now(timezone.utc),
            )
        )
        session.flush()
        snapshot = SqlWorkflowRepository(session).get_for_update(
            coverage, epiweek
        )
        assert snapshot is not None and snapshot.readiness.input_fingerprint
        job_fingerprint = snapshot.readiness.input_fingerprint
        workflow = session.get(WorkflowRow, workflow_id)
        assert workflow is not None
        workflow.queued_fingerprint = job_fingerprint
        session.add(
            AnalysisJobRow(
                job_id=job_id,
                workflow_id=workflow_id,
                input_fingerprint=job_fingerprint,
                status=AnalysisJobStatus.QUEUED,
                image='test-image',
                cores=1,
                load=False,
                output_dir=str(tmp_path / str(job_id)),
            )
        )
    service = AnalysisJobService(
        sessions,
        worker_image='test-image',
        cores=1,
        load=False,
        output_root=tmp_path,
        initial_analysis_week=epiweek,
    )
    started = Event()
    release = Event()

    class BlockingRunner:
        calls = 0

        def run(self, request):
            self.calls += 1
            started.set()
            assert release.wait(timeout=10)
            return AnalysisJobResult(request.job_id, request.output_dir, True)

    runner = BlockingRunner()
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            first = executor.submit(service.execute, job_id, runner)
            assert started.wait(timeout=10)
            assert not service.execute(job_id, runner)
            release.set()
            assert first.result(timeout=10)
        assert runner.calls == 1
        with sessions() as session:
            job = session.get(AnalysisJobRow, job_id)
            assert job is not None
            assert job.status is AnalysisJobStatus.SUCCEEDED
            assert job.attempts == 1
    finally:
        release.set()
        with sessions.begin() as session:
            session.execute(
                delete(AnalysisJobRow).where(AnalysisJobRow.job_id == job_id)
            )
            session.execute(
                delete(WorkflowInputRow).where(
                    WorkflowInputRow.workflow_id == workflow_id
                )
            )
            session.execute(
                delete(WorkflowRow).where(
                    WorkflowRow.workflow_id == workflow_id
                )
            )
        engine.dispose()
