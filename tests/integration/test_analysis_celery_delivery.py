"""Real RabbitMQ delivery for duplicate analysis task messages."""

import os

from threading import Event
from uuid import uuid4

import pytest

from celery import Celery
from celery.contrib.testing.worker import start_worker
from infodengue_pipeline.config import Settings
from infodengue_pipeline.messaging.celery import celery_app
from infodengue_pipeline.workers import tasks


def test_real_celery_duplicate_delivery_claims_one_execution(
    monkeypatch,
) -> None:
    """Two delivered messages reach the DB service but authorize once."""
    broker_url = os.environ.get('INFODENGUE_PIPELINE_TEST_RABBITMQ_URL')
    if not broker_url:
        pytest.skip('disposable RabbitMQ URL is not configured')

    service = _ClaimOnceService()
    settings = Settings(_env_file=None, environment='dev')
    monkeypatch.setattr(tasks, 'get_settings', lambda: settings)
    monkeypatch.setattr(tasks, '_job_week_allowed', lambda *_args: True)
    monkeypatch.setattr(tasks, '_analysis_jobs', lambda *_args: service)

    app = Celery('analysis-delivery-test', broker=broker_url)
    app.conf.update(
        task_acks_late=True,
        worker_prefetch_multiplier=1,
        task_ignore_result=True,
        task_queues=celery_app.conf.task_queues,
        task_routes=celery_app.conf.task_routes,
        broker_connection_retry_on_startup=True,
    )
    app.task(name='pipeline.analysis.run')(tasks.run_analysis.run)

    job_id = uuid4()
    with start_worker(
        app,
        pool='solo',
        concurrency=1,
        queues=['pipeline.analysis'],
        perform_ping_check=False,
        shutdown_timeout=10,
    ):
        app.send_task(
            'pipeline.analysis.run',
            args=[str(job_id)],
            queue='pipeline.analysis',
            routing_key='pipeline.analysis',
        )
        app.send_task(
            'pipeline.analysis.run',
            args=[str(job_id)],
            queue='pipeline.analysis',
            routing_key='pipeline.analysis',
        )
        assert service.deliveries.wait(timeout=10)

    assert service.delivery_count == 2
    assert service.execution_count == 1


class _ClaimOnceService:
    """Test service models the persisted queued-to-running claim boundary."""

    def __init__(self) -> None:
        self._claimed: set[str] = set()
        self.delivery_count = 0
        self.execution_count = 0
        self.deliveries = Event()

    def execute(self, job_id, _runner) -> bool:
        key = str(job_id)
        self.delivery_count += 1
        if key not in self._claimed:
            self._claimed.add(key)
            self.execution_count += 1
        if self.delivery_count == 2:
            self.deliveries.set()
        return key in self._claimed and self.delivery_count == 1
