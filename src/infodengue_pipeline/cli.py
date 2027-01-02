"""Human-facing local operator commands."""

from uuid import UUID

import click

from minio import Minio
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from infodengue_pipeline.config import get_settings
from infodengue_pipeline.db.jobs import AnalysisJobService
from infodengue_pipeline.models import Epiweek
from infodengue_pipeline.storage.minio import (
    configure_development_lifecycle,
)


@click.group()
@click.version_option(package_name='infodengue-pipeline')
def app() -> None:
    """Operate the development pipeline foundation."""


@app.command('bootstrap-minio')
def bootstrap_minio() -> None:
    """Create the development ingress bucket and its seven-day lifecycle."""
    settings = get_settings()
    if settings.environment != 'dev':
        raise click.ClickException(
            'MinIO bootstrap is restricted to the development environment'
        )
    if settings.minio_bucket != 'sinan-infodengue-dev':
        raise click.ClickException(
            'MinIO bootstrap is restricted to sinan-infodengue-dev'
        )
    client = Minio(
        settings.minio_endpoint,
        access_key=settings.minio_access_key.get_secret_value(),
        secret_key=settings.minio_secret_key.get_secret_value(),
        secure=settings.minio_secure,
    )
    if not client.bucket_exists(settings.minio_bucket):
        client.make_bucket(settings.minio_bucket)
    configure_development_lifecycle(
        client,
        bucket=settings.minio_bucket,
        environment=settings.environment,
    )
    click.echo(f'Development ingress ready: {settings.minio_bucket}')


@app.command('recover-analysis-job')
@click.argument('job_id')
@click.option('--attempt', type=click.IntRange(min=1), required=True)
@click.option(
    '--execution-confirmed-stopped',
    is_flag=True,
    help='Confirm the scientific process tree has been verified stopped.',
)
@click.option(
    '--load-effects-reconciled',
    is_flag=True,
    help='Confirm possible load=true database side effects were reconciled.',
)
def recover_analysis_job(
    job_id: str,
    attempt: int,
    execution_confirmed_stopped: bool,
    load_effects_reconciled: bool,
) -> None:
    """Mark one operator-verified interrupted RUNNING job as FAILED."""
    from uuid import UUID

    settings = get_settings()
    if not execution_confirmed_stopped:
        raise click.ClickException(
            'recovery requires --execution-confirmed-stopped'
        )
    engine = create_engine(
        settings.database_url.get_secret_value(), pool_pre_ping=True
    )
    service = AnalysisJobService(
        sessionmaker(engine),
        worker_image=settings.analysis_image or 'unconfigured',
        cores=settings.analysis_cores,
        load=settings.analysis_load,
        output_root=settings.analysis_output_root,
        initial_analysis_week=(
            Epiweek.parse(settings.analysis_initial_epiweek)
            if settings.analysis_initial_epiweek is not None
            else None
        ),
    )
    try:
        recovered = service.recover_interrupted(
            UUID(job_id),
            expected_attempt=attempt,
            execution_confirmed_stopped=True,
            load_effects_reconciled=load_effects_reconciled,
        )
    except ValueError:
        raise click.ClickException('job_id must be a UUID') from None
    finally:
        engine.dispose()
    if not recovered:
        raise click.ClickException(
            'job was not recovered; verify RUNNING status, current inputs, '
            'and load side-effect reconciliation'
        )
    click.echo(
        f'Analysis job {job_id} marked FAILED; explicit retry is separate.'
    )


@app.command('publish-analysis-once')
def publish_analysis_once() -> None:
    """Publish at most one eligible analysis when explicitly enabled."""
    from infodengue_pipeline.production.publication_coordinator import (
        PublicationCoordinator,
    )

    settings = get_settings()
    if not settings.analysis_publication_enabled:
        raise click.ClickException(
            'automatic analysis publication is disabled'
        )
    engine = create_engine(
        settings.database_url.get_secret_value(), pool_pre_ping=True
    )
    try:
        publication_id = PublicationCoordinator(
            sessionmaker(engine, expire_on_commit=False), settings
        ).run_one()
    except (OSError, RuntimeError, ValueError) as exc:
        raise click.ClickException(str(exc)) from None
    finally:
        engine.dispose()
    click.echo(
        f'Published {publication_id}'
        if publication_id
        else 'No eligible publication'
    )


@app.command('retry-analysis-publication')
@click.option('--publication-id', type=click.UUID, required=True)
@click.option('--expected-attempt', type=click.IntRange(min=1), required=True)
@click.option(
    '--reconciled',
    is_flag=True,
    help=(
        'Attest that uncertain external effects for this exact attempt '
        'were reconciled.'
    ),
)
@click.option(
    '--execution-confirmed-stopped',
    is_flag=True,
    help=(
        'Confirm the previous coordinator process and its children have '
        'stopped.'
    ),
)
def retry_analysis_publication(
    publication_id: UUID,
    expected_attempt: int,
    reconciled: bool,
    execution_confirmed_stopped: bool,
) -> None:
    """Guardedly resume one failed or reconciled publication attempt."""
    from infodengue_pipeline.production.publication_coordinator import (
        PublicationCoordinator,
    )

    settings = get_settings()
    if not settings.analysis_publication_enabled:
        raise click.ClickException(
            'automatic analysis publication is disabled'
        )
    engine = create_engine(
        settings.database_url.get_secret_value(), pool_pre_ping=True
    )
    try:
        result = PublicationCoordinator(
            sessionmaker(engine, expire_on_commit=False), settings
        ).run_one(
            retry_id=publication_id,
            expected_attempt=expected_attempt,
            reconciled=reconciled,
            execution_confirmed_stopped=execution_confirmed_stopped,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        raise click.ClickException(str(exc)) from None
    finally:
        engine.dispose()
    click.echo(f'Publication resumed: {result}')
