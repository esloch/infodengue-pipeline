"""Standalone Celery app and explicit RabbitMQ queues."""

from celery import Celery
from kombu import Exchange, Queue

from infodengue_pipeline.bulletin.authorization import bulletin_authorized
from infodengue_pipeline.config import get_settings


def create_celery_app() -> Celery:
    """Build a Django-free Celery application."""
    settings = get_settings()
    app = Celery(
        'infodengue_pipeline',
        broker=settings.rabbitmq_url.get_secret_value(),
        include=['infodengue_pipeline.workers.tasks'],
    )
    exchange = Exchange('pipeline', type='direct', durable=True)
    queues = (
        'pipeline.ingestion',
        'pipeline.events',
        'pipeline.orchestration',
        'pipeline.analysis',
        'pipeline.bulletin',
    )
    app.conf.update(
        task_queues=tuple(
            Queue(name, exchange, routing_key=name, durable=True)
            for name in queues
        ),
        task_default_queue='pipeline.orchestration',
        task_default_exchange='pipeline',
        task_default_exchange_type='direct',
        task_default_routing_key='pipeline.orchestration',
        task_routes={
            'pipeline.ingestion.scan': {
                'queue': 'pipeline.ingestion',
                'routing_key': 'pipeline.ingestion',
            },
            'pipeline.events.ingestion_completed': {
                'queue': 'pipeline.events',
                'routing_key': 'pipeline.events',
            },
            'pipeline.events.publish_pending': {
                'queue': 'pipeline.events',
                'routing_key': 'pipeline.events',
            },
            'pipeline.events.bridge_completed': {
                'queue': 'pipeline.events',
                'routing_key': 'pipeline.events',
            },
            'pipeline.health.ping': {
                'queue': 'pipeline.orchestration',
                'routing_key': 'pipeline.orchestration',
            },
            'pipeline.analysis.dispatch_ready': {
                'queue': 'pipeline.orchestration',
                'routing_key': 'pipeline.orchestration',
            },
            'pipeline.analysis.run': {
                'queue': 'pipeline.analysis',
                'routing_key': 'pipeline.analysis',
            },
            'pipeline.analysis.retry': {
                'queue': 'pipeline.analysis',
                'routing_key': 'pipeline.analysis',
            },
            'pipeline.bulletin.dispatch_ready': {
                'queue': 'pipeline.bulletin',
                'routing_key': 'pipeline.bulletin',
            },
            'pipeline.bulletin.run': {
                'queue': 'pipeline.bulletin',
                'routing_key': 'pipeline.bulletin',
            },
            'pipeline.bulletin.retry': {
                'queue': 'pipeline.bulletin',
                'routing_key': 'pipeline.bulletin',
            },
        },
        beat_schedule={
            'scan-minio-ingress': {
                'task': 'pipeline.ingestion.scan',
                'schedule': settings.minio_poll_seconds,
            },
            'bridge-completed-ingestion': {
                'task': 'pipeline.events.bridge_completed',
                'schedule': settings.bridge_poll_seconds,
            },
            'publish-pending-outbox': {
                'task': 'pipeline.events.publish_pending',
                'schedule': settings.outbox_poll_seconds,
            },
            'dispatch-ready-analysis': {
                'task': 'pipeline.analysis.dispatch_ready',
                'schedule': settings.analysis_poll_seconds,
            },
            **(
                {
                    'dispatch-ready-bulletins': {
                        'task': 'pipeline.bulletin.dispatch_ready',
                        'schedule': settings.bulletin_poll_seconds,
                    }
                }
                if bulletin_authorized(settings)
                else {}
            ),
        },
        task_serializer='json',
        accept_content=['json'],
        result_backend=None,
        task_ignore_result=True,
        task_acks_late=True,
        # PostgreSQL claims prevent duplicate scientific execution if an
        # unacknowledged message is delivered again after broker loss.
        task_reject_on_worker_lost=False,
        worker_cancel_long_running_tasks_on_connection_loss=False,
        worker_prefetch_multiplier=1,
        broker_connection_retry_on_startup=True,
        broker_transport_options={'confirm_publish': True},
        task_create_missing_queues=False,
    )
    return app


celery_app = create_celery_app()
