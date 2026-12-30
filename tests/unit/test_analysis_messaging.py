"""Broker deadline and Celery acknowledgement safety settings."""

from pathlib import Path

from infodengue_pipeline.messaging.celery import celery_app


def test_ack_deadline_is_configured_without_queue_arguments() -> None:
    """Use a broker-level deadline without changing durable queue arguments."""
    root = Path(__file__).parents[2]
    rabbitmq_config = (root / 'containers' / 'rabbitmq.conf').read_text()
    analysis_queue = next(
        queue
        for queue in celery_app.conf.task_queues
        if queue.name == 'pipeline.analysis'
    )

    assert (
        'consumer_timeout = $(INFODENGUE_PIPELINE_ANALYSIS_ACK_TIMEOUT_MS)'
        in (rabbitmq_config)
    )
    assert analysis_queue.durable
    assert not analysis_queue.queue_arguments
    assert celery_app.conf.task_acks_late is True
    assert celery_app.conf.worker_prefetch_multiplier == 1
    assert celery_app.conf.broker_connection_retry_on_startup is True
    assert (
        celery_app.conf.worker_cancel_long_running_tasks_on_connection_loss
        is False
    )
    assert celery_app.conf.task_reject_on_worker_lost is False
