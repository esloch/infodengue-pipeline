"""Real RabbitMQ delivery for duplicate analysis task messages."""

import os

from datetime import datetime, timezone
from threading import Event, Lock
from uuid import uuid4

import pytest

from celery import Celery
from celery.contrib.testing.worker import start_worker
from infodengue_pipeline.config import Settings
from infodengue_pipeline.db.jobs import AnalysisJobService
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    WorkflowInputRow,
    WorkflowRow,
)
from infodengue_pipeline.models import (
    Coverage,
    Disease,
    Epiweek,
    WorkflowStatus,
)
from infodengue_pipeline.workers import tasks
from kombu import Exchange, Queue
from sqlalchemy import create_engine, delete, select
from sqlalchemy.orm import sessionmaker


def test_real_celery_duplicate_delivery_claims_one_execution(
    monkeypatch, tmp_path, request
) -> None:
    """Two broker deliveries race through the PostgreSQL job service."""
    broker_url = os.environ.get('INFODENGUE_PIPELINE_TEST_RABBITMQ_URL')
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not broker_url or not database_url:
        pytest.skip('disposable RabbitMQ and PostgreSQL URLs are required')

    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    coverage = Coverage.MG
    with sessions() as session:
        used_weeks = set(
            session.scalars(
                select(WorkflowRow.epiweek).where(
                    WorkflowRow.coverage == coverage
                )
            ).all()
        )
    epiweek = next(
        candidate
        for week in range(209901, 209953)
        if week not in used_weeks
        for candidate in (Epiweek.parse(week),)
    )
    workflow_id = uuid4()

    def cleanup_test_records() -> None:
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

    request.addfinalizer(cleanup_test_records)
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
                run_id=uuid4(),
                fingerprint='celery-delivery-test-input',
                completed_at=datetime.now(timezone.utc),
            )
        )
    service = AnalysisJobService(
        sessions,
        worker_image='analysis:test',
        cores=1,
        load=False,
        output_root=tmp_path,
        initial_analysis_week=epiweek,
    )
    job_id = service.claim_ready(coverage, epiweek)
    assert job_id is not None
    runner = _BlockingRunner()
    settings = Settings(
        _env_file=None, environment='dev', analysis_image='analysis:test'
    )
    monkeypatch.setattr(tasks, 'get_settings', lambda: settings)
    monkeypatch.setattr(tasks, '_job_week_allowed', lambda *_args: True)
    monkeypatch.setattr(tasks, '_analysis_jobs', lambda _settings: service)
    monkeypatch.setattr(
        tasks, 'InContainerAnalysisRunner', lambda _settings: runner
    )

    app = Celery('analysis-delivery-test', broker=broker_url)
    queue_name = f'pipeline.analysis.test.{uuid4().hex}'
    test_queue = Queue(
        queue_name,
        Exchange('', type='direct', durable=False),
        routing_key=queue_name,
        durable=False,
        auto_delete=True,
    )
    app.conf.update(
        task_acks_late=True,
        worker_prefetch_multiplier=1,
        task_ignore_result=True,
        task_queues=(test_queue,),
        task_default_exchange='',
        task_default_exchange_type='direct',
        task_default_routing_key=queue_name,
        task_default_queue=queue_name,
        broker_connection_retry_on_startup=True,
    )

    deliveries = 0
    delivery_lock = Lock()
    second_delivery = Event()
    second_finished = Event()

    def run_analysis_task(delivered_job_id: str) -> bool:
        nonlocal deliveries
        with delivery_lock:
            deliveries += 1
            delivery_number = deliveries
            if delivery_number == 2:
                second_delivery.set()
        try:
            return tasks.run_analysis.run(delivered_job_id)
        finally:
            if delivery_number == 2:
                second_finished.set()

    app.task(name='pipeline.analysis.test.run')(run_analysis_task)

    with start_worker(
        app,
        pool='threads',
        concurrency=2,
        queues=[queue_name],
        perform_ping_check=False,
        shutdown_timeout=30,
    ):
        app.send_task(
            'pipeline.analysis.test.run',
            args=[str(job_id)],
            queue=queue_name,
            routing_key=queue_name,
        )
        assert runner.started.wait(timeout=10)
        app.send_task(
            'pipeline.analysis.test.run',
            args=[str(job_id)],
            queue=queue_name,
            routing_key=queue_name,
        )
        assert second_delivery.wait(timeout=10)
        assert second_finished.wait(timeout=10)
        runner.release.set()
        assert runner.finished.wait(timeout=10)

    assert deliveries == 2
    assert runner.calls == 1
    with sessions() as session:
        persisted = session.get(AnalysisJobRow, job_id)
        assert persisted is not None
        assert persisted.status.value == 'succeeded'
        assert persisted.attempts == 1


class _BlockingRunner:
    """Hold the first scientific execution while the duplicate is delivered."""

    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()
        self.finished = Event()
        self.calls = 0

    def run(self, request):
        from infodengue_pipeline.models import AnalysisJobResult

        self.calls += 1
        self.started.set()
        assert self.release.wait(timeout=15)
        self.finished.set()
        return AnalysisJobResult(
            job_id=request.job_id,
            output_dir=request.output_dir,
            succeeded=True,
            exit_code=0,
        )
