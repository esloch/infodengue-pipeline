"""Real RabbitMQ delivery for duplicate analysis task messages."""

import os

from threading import Event
from uuid import uuid4

import pytest

from celery import Celery
from celery.contrib.testing.worker import start_worker
from kombu import Exchange, Queue


def test_real_celery_duplicate_delivery_claims_one_execution() -> None:
    """Two real broker messages reach a test claim gate once."""
    broker_url = os.environ.get('INFODENGUE_PIPELINE_TEST_RABBITMQ_URL')
    if not broker_url:
        pytest.skip('disposable RabbitMQ URL is not configured')

    service = _ClaimOnceService()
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
        worker_prefetch_multiplier=2,
        task_ignore_result=True,
        task_queues=(test_queue,),
        task_default_exchange='',
        task_default_exchange_type='direct',
        task_default_routing_key=queue_name,
        task_default_queue=queue_name,
        broker_connection_retry_on_startup=True,
    )

    def run_analysis_task(job_id: str) -> bool:
        return service.execute(job_id, None)

    app.task(name='pipeline.analysis.test.run')(run_analysis_task)

    job_id = uuid4()
    with start_worker(
        app,
        pool='solo',
        concurrency=1,
        queues=[queue_name],
        perform_ping_check=False,
        shutdown_timeout=20,
    ):
        app.send_task(
            'pipeline.analysis.test.run',
            args=[str(job_id)],
            queue=queue_name,
            routing_key=queue_name,
        )
        assert service.first_delivery.wait(timeout=10)
        app.send_task(
            'pipeline.analysis.test.run',
            args=[str(job_id)],
            queue=queue_name,
            routing_key=queue_name,
        )
        assert service.deliveries.wait(timeout=10), service.delivery_count

    assert service.delivery_count == 2
    assert service.execution_count == 1


class _ClaimOnceService:
    """Test service models the persisted queued-to-running claim boundary."""

    def __init__(self) -> None:
        self._claimed: set[str] = set()
        self.delivery_count = 0
        self.execution_count = 0
        self.first_delivery = Event()
        self.deliveries = Event()

    def execute(self, job_id, _runner) -> bool:
        key = str(job_id)
        self.delivery_count += 1
        if key not in self._claimed:
            self._claimed.add(key)
            self.execution_count += 1
        if self.delivery_count == 1:
            self.first_delivery.set()
        if self.delivery_count == 2:
            self.deliveries.set()
        return key in self._claimed and self.delivery_count == 1
