"""Confirm a manually published analysis without rerunning its science."""

from __future__ import annotations

import hashlib

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

import click

from sqlalchemy import Engine, create_engine, select, text
from sqlalchemy.orm import Session, sessionmaker

from infodengue_pipeline.config import Settings, get_settings
from infodengue_pipeline.db.engine import session_factory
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


def sha256_file(path: Path) -> str:
    """Hash a file in bounded memory."""
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def artifact_hashes(
    output_dir: Path,
    output_root: Path,
    week: Epiweek,
    *,
    map_directory: Path | None = None,
) -> dict[str, str]:
    """Validate immutable inputs and generated map outputs."""
    root = output_dir.resolve(strict=True)
    if not root.is_relative_to(output_root.resolve(strict=True)):
        raise ValueError('analysis output is outside configured output root')
    if len(list((root / 'alertas' / str(week)).glob('ale-??-*.RData'))) != 27:
        raise ValueError('expected 27 state RData files')
    br = root / 'alertas' / 'BR' / f'ale-BR-{week}.RData'
    if not br.is_file() or br.stat().st_size == 0:
        raise ValueError('national RData is missing or empty')
    maps = map_directory or root / 'incidence_maps'
    country = maps / 'country'
    for disease in ('dengue', 'chikungunya'):
        png = country / f'incidence_Nacional_{disease}.png'
        if not png.is_file() or png.stat().st_size == 0:
            raise ValueError(f'missing national map for {disease}')
    state_maps = list((maps / 'state').glob('*.png'))
    if len(state_maps) != 54 or any(p.stat().st_size == 0 for p in state_maps):
        raise ValueError('expected 54 nonempty state maps')
    files = {
        'dengue': root / 'sql' / 'output_dengue.sql',
        'chikungunya': root / 'sql' / 'output_chik.sql',
    }
    if any(not p.is_file() or p.stat().st_size == 0 for p in files.values()):
        raise ValueError('required scientific SQL files missing or empty')
    return {disease: sha256_file(path) for disease, path in files.items()}


def expected_map_names() -> set[str]:
    """Return the two national and 54 state dengue map paths."""
    states = {
        coverage.value for coverage in Coverage if coverage is not Coverage.BR
    }
    return {
        f'country/incidence_Nacional_{disease}.png'
        for disease in ('dengue', 'chikungunya')
    } | {
        f'state/incidence_{state}_{disease}.png'
        for state in states
        for disease in ('dengue', 'chikungunya')
    }


def map_artifact_hashes(
    map_directory: Path, *, expected_names: set[str] | None = None
) -> dict[str, str]:
    """Validate the complete generated or published dengue map set."""
    expected = expected_map_names()
    found: dict[str, Path] = {}
    for path in map_directory.rglob('*.png'):
        relative = path.relative_to(map_directory).as_posix()
        cursor = map_directory
        has_symlink = cursor.is_symlink()
        for part in Path(relative).parts:
            cursor = cursor / part
            has_symlink = has_symlink or cursor.is_symlink()
        if has_symlink or not path.is_file() or path.stat().st_size == 0:
            raise ValueError('map output contains an unsafe or empty file')
        found[relative] = path
    if expected_names is None and set(found) != expected:
        raise ValueError('expected exactly 2 national and 54 state maps')
    names = expected if expected_names is None else expected_names
    if not names.issubset(found):
        raise ValueError('expected map files are missing')
    return {name: sha256_file(found[name]) for name in sorted(names)}


def automatic_map_directories(
    output_dir: Path, publication: AnalysisPublicationJobRow
) -> tuple[Path, Path, dict[str, str]]:
    """Resolve map paths only from the publication's recorded evidence."""
    generated = publication.evidence.get(
        AnalysisPublicationStage.GENERATE_MAPS.value
    )
    published = publication.evidence.get(
        AnalysisPublicationStage.PUBLISH_MAPS.value
    )
    destinations = publication.evidence.get('destinations')
    if not isinstance(generated, dict) or not isinstance(published, dict):
        raise ValueError('automatic map evidence is missing')
    if not isinstance(destinations, dict):
        raise ValueError('automatic publication destinations are missing')
    attempt = generated.get('attempt')
    generated_hashes = generated.get('sha256')
    published_hashes = published.get('sha256')
    runtime_root = destinations.get('runtime_root')
    if (
        not isinstance(attempt, int)
        or attempt < 1
        or not isinstance(generated_hashes, dict)
        or not isinstance(published_hashes, dict)
        or generated_hashes != published_hashes
        or not isinstance(runtime_root, str)
    ):
        raise ValueError('automatic map evidence is invalid')
    generated_dir = generated_map_directory(
        output_dir, publication.publication_id, attempt
    )
    published_dir = runtime_map_directory(Path(runtime_root))
    return generated_dir, published_dir, generated_hashes


def generated_map_directory(
    output_dir: Path, publication_id: UUID, attempt: int
) -> Path:
    """Resolve isolated maps for one recorded publication attempt."""
    return (
        output_dir
        / 'publication'
        / str(publication_id)
        / f'attempt-{attempt}'
        / 'incidence_maps'
    )


def runtime_map_directory(runtime_root: Path) -> Path:
    """Resolve the static source consumed by AlertaDengue runtime refresh."""
    return runtime_root / 'AlertaDengue' / 'static' / 'img' / 'incidence_maps'


def source_artifact_hashes(
    output_dir: Path, output_root: Path, week: Epiweek
) -> dict[str, str]:
    """Validate and hash only a load=false job's immutable source files."""
    configured_root = output_root.absolute()
    requested_root = output_dir.absolute()
    if output_root.is_symlink() or output_dir.is_symlink():
        raise ValueError('analysis output path must not use a symlink')
    if not requested_root.is_relative_to(configured_root):
        raise ValueError('analysis output is outside configured output root')
    path_cursor = configured_root
    for part in requested_root.relative_to(configured_root).parts:
        if path_cursor.is_symlink():
            raise ValueError('analysis output path contains a symlink')
        path_cursor = path_cursor / part
    if path_cursor.is_symlink():
        raise ValueError('analysis output path must not use a symlink')
    root = output_dir.resolve(strict=True)
    authorized_root = output_root.resolve(strict=True)
    if not root.is_relative_to(authorized_root):
        raise ValueError('analysis output is outside configured output root')
    state_dir = root / 'alertas' / str(week)
    if (
        (root / 'alertas').is_symlink()
        or state_dir.is_symlink()
        or not state_dir.is_dir()
    ):
        raise ValueError('expected exactly 27 current-week state RData files')
    expected_states = {
        coverage.value for coverage in Coverage if coverage is not Coverage.BR
    }
    actual_states: set[str] = set()
    for path in state_dir.iterdir():
        if path.name.startswith('ale-') and path.name.endswith(
            f'-{week}.RData'
        ):
            parts = path.name.split('-')
            if len(parts) == 3:
                actual_states.add(parts[1])
    if actual_states != expected_states:
        raise ValueError('expected exactly 27 current-week state RData files')
    paths = {
        f'state:{state}': state_dir / f'ale-{state}-{week}.RData'
        for state in expected_states
    }
    paths['national'] = root / 'alertas' / 'BR' / f'ale-BR-{week}.RData'
    paths['dengue'] = root / 'sql' / 'output_dengue.sql'
    paths['chikungunya'] = root / 'sql' / 'output_chik.sql'
    hashes: dict[str, str] = {}
    for label, path in paths.items():
        current = root
        for part in path.relative_to(root).parts:
            current = current / part
            if current.is_symlink():
                raise ValueError(f'artifact path contains a symlink: {label}')
        if not path.is_file() or path.stat().st_size == 0:
            raise ValueError(f'missing or empty source artifact: {label}')
        hashes[label] = sha256_file(path)
    return hashes


def validate_persisted_week(engine: Engine, week: Epiweek) -> None:
    """Confirm both complete national datasets exist in scientific DB."""
    tables = {
        'Historico_alerta': text(
            'SELECT count(*) AS rows, '
            'count(DISTINCT municipio_geocodigo) AS municipalities '
            'FROM "Municipio"."Historico_alerta" WHERE "SE" = :week'
        ),
        'Historico_alerta_chik': text(
            'SELECT count(*) AS rows, '
            'count(DISTINCT municipio_geocodigo) AS municipalities '
            'FROM "Municipio"."Historico_alerta_chik" WHERE "SE" = :week'
        ),
    }
    with engine.connect() as connection:
        for table, statement in tables.items():
            result = connection.execute(statement, {'week': int(week)}).one()
            if tuple(result) != (5570, 5570):
                raise ValueError(
                    f'incomplete persisted {table} for week {week}: '
                    f'{tuple(result)}'
                )


def confirm(
    sessions: sessionmaker[Session],
    settings: Settings,
    job_id: UUID,
    week: Epiweek,
    history_engine: Engine,
    *,
    publication_id: UUID | None = None,
    expected_attempt: int | None = None,
) -> bool:
    """Record external publication once, preserving original job identity.

    SQL and map files must already have been published, and the runtime
    refresh must have succeeded; the operator explicitly attests to that.
    """
    with sessions() as session:
        job_hint = session.get(AnalysisJobRow, job_id)
    if job_hint is None:
        raise ValueError('analysis job does not exist')
    with sessions() as session:
        workflow_hint = session.get(WorkflowRow, job_hint.workflow_id)
    if workflow_hint is None or workflow_hint.epiweek != int(week):
        raise ValueError('job does not match requested epiweek')
    validated_identity = (
        job_hint.job_id,
        job_hint.attempts,
        job_hint.workflow_id,
        job_hint.input_fingerprint,
        workflow_hint.queued_fingerprint,
        workflow_hint.epiweek,
        job_hint.output_dir,
    )
    automatic_maps: tuple[Path, Path, dict[str, str]] | None = None
    map_directory: Path | None = None
    if publication_id is not None:
        with sessions() as session:
            publication_hint = session.get(
                AnalysisPublicationJobRow, publication_id
            )
        if publication_hint is None:
            raise ValueError('automatic publication does not exist')
        automatic_maps = automatic_map_directories(
            Path(job_hint.output_dir), publication_hint
        )
        map_directory, published_directory, expected_map_hashes = (
            automatic_maps
        )
        if map_artifact_hashes(map_directory) != expected_map_hashes:
            raise ValueError('generated map hashes do not match evidence')
        if (
            map_artifact_hashes(
                published_directory, expected_names=set(expected_map_hashes)
            )
            != expected_map_hashes
        ):
            raise ValueError('published map hashes do not match evidence')
    hashes = artifact_hashes(
        Path(job_hint.output_dir),
        settings.analysis_output_root,
        week,
        map_directory=map_directory,
    )
    source_hashes = (
        source_artifact_hashes(
            Path(job_hint.output_dir), settings.analysis_output_root, week
        )
        if publication_id is not None
        else None
    )
    validate_persisted_week(history_engine, week)
    with sessions.begin() as session:
        job_hint = session.get(AnalysisJobRow, job_id)
        if job_hint is None:
            raise ValueError('analysis job does not exist')
        workflow_hint = session.get(WorkflowRow, job_hint.workflow_id)
        if workflow_hint is None or workflow_hint.epiweek != int(week):
            raise ValueError('job does not match requested epiweek')
        repository = SqlWorkflowRepository(session)
        initial = (
            Epiweek.parse(settings.analysis_initial_epiweek)
            if settings.analysis_initial_epiweek is not None
            else None
        )
        if initial is None:
            raise ValueError('analysis initial week must be configured')
        last = repository.last_persisted_analysis_week(
            workflow_hint.coverage, initial
        )
        snapshot = repository.get_for_update(workflow_hint.coverage, week)
        if (
            snapshot is None
            or snapshot.workflow_id != workflow_hint.workflow_id
        ):
            raise ValueError('job workflow no longer exists')
        job = session.scalar(
            select(AnalysisJobRow)
            .where(AnalysisJobRow.job_id == job_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if job is None:
            raise ValueError('analysis job does not exist')
        next_week = last.next() if last is not None else initial
        if job.published_at is None and next_week != week:
            raise ValueError(
                f'cannot skip contiguous publication cursor: {next_week}'
            )
        if job.output_dir != job_hint.output_dir:
            raise ValueError(
                'analysis output directory changed during confirm'
            )
        workflow = session.scalar(
            select(WorkflowRow)
            .where(WorkflowRow.workflow_id == job.workflow_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if workflow is None or workflow.epiweek != int(week):
            raise ValueError('job does not match requested epiweek')
        if job.status is not AnalysisJobStatus.SUCCEEDED or job.load:
            raise ValueError('requires successful original load=false job')
        if workflow.status is not WorkflowStatus.SUCCEEDED:
            raise ValueError('workflow is not succeeded')
        if (
            snapshot is None
            or not snapshot.readiness.ready
            or snapshot.readiness.input_fingerprint != job.input_fingerprint
            or workflow.queued_fingerprint != job.input_fingerprint
        ):
            raise ValueError('job input fingerprint is no longer current')
        current_identity = (
            job.job_id,
            job.attempts,
            job.workflow_id,
            job.input_fingerprint,
            workflow.queued_fingerprint,
            workflow.epiweek,
            job.output_dir,
        )
        if current_identity != validated_identity:
            raise ValueError('analysis identity changed during confirm')
        already_published = job.published_at is not None
        if already_published:
            if (
                job.published_dengue_sha256 != hashes['dengue']
                or job.published_chik_sha256 != hashes['chikungunya']
            ):
                raise ValueError(
                    'publication hashes changed since confirmation'
                )
        if publication_id is not None:
            publication_job = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            load_evidence = (
                publication_job.evidence.get('load_sql')
                if publication_job is not None
                else None
            )
            runtime_evidence = (
                publication_job.evidence.get('refresh_runtime')
                if publication_job is not None
                else None
            )
            generated_evidence = (
                publication_job.evidence.get(
                    AnalysisPublicationStage.GENERATE_MAPS.value
                )
                if publication_job is not None
                else None
            )
            published_evidence = (
                publication_job.evidence.get(
                    AnalysisPublicationStage.PUBLISH_MAPS.value
                )
                if publication_job is not None
                else None
            )
            preflight_hashes = (
                publication_job.evidence.get('preflight_source_sha256')
                if publication_job is not None
                else None
            )
            validated_hashes = (
                publication_job.evidence.get('validate')
                if publication_job is not None
                else None
            )
            required_stages = {
                AnalysisPublicationStage.VALIDATE.value,
                AnalysisPublicationStage.LOAD_SQL.value,
                AnalysisPublicationStage.ARCHIVE.value,
                AnalysisPublicationStage.GENERATE_MAPS.value,
                AnalysisPublicationStage.PUBLISH_MAPS.value,
                AnalysisPublicationStage.REFRESH_RUNTIME.value,
            }
            if (
                publication_job is None
                or publication_job.analysis_job_id != job.job_id
                or publication_job.input_fingerprint != job.input_fingerprint
                or publication_job.epiweek != int(week)
                or publication_job.attempts < 1
                or expected_attempt is None
                or publication_job.attempts != expected_attempt
                or publication_job.analysis_attempt != job.attempts
                or publication_job.status
                is not AnalysisPublicationStatus.RUNNING
                or publication_job.current_stage
                is not AnalysisPublicationStage.CONFIRM
                or AnalysisPublicationStage.REFRESH_RUNTIME.value
                not in publication_job.completed_stages
                or not required_stages.issubset(
                    set(publication_job.completed_stages)
                )
                or not isinstance(load_evidence, dict)
                or not isinstance(runtime_evidence, dict)
                or not isinstance(generated_evidence, dict)
                or not isinstance(published_evidence, dict)
                or automatic_maps is None
                or generated_evidence.get('sha256') != automatic_maps[2]
                or published_evidence.get('sha256') != automatic_maps[2]
                or map_artifact_hashes(automatic_maps[0]) != automatic_maps[2]
                or map_artifact_hashes(
                    automatic_maps[1],
                    expected_names=set(automatic_maps[2]),
                )
                != automatic_maps[2]
                or source_hashes is None
                or preflight_hashes != source_hashes
                or validated_hashes != source_hashes
                or runtime_evidence.get('exit_code') != 0
                or runtime_evidence.get('week') != int(week)
                or not isinstance(runtime_evidence.get('target'), str)
                or not runtime_evidence.get('target')
                or hashes['dengue'] != load_evidence.get('dengue')
                or hashes['chikungunya'] != load_evidence.get('chikungunya')
            ):
                raise ValueError(
                    'automatic publication has no matching completed evidence'
                )
            if publication_job is None:
                raise ValueError(
                    'automatic publication has no matching completed evidence'
                )
            if (
                source_artifact_hashes(
                    Path(job.output_dir), settings.analysis_output_root, week
                )
                != source_hashes
            ):
                raise ValueError('source artifacts changed during confirm')
            publication_job.completed_stages = [
                *publication_job.completed_stages,
                AnalysisPublicationStage.CONFIRM.value,
            ]
            publication_job.evidence = {
                **publication_job.evidence,
                AnalysisPublicationStage.CONFIRM.value: {
                    'published_dengue_sha256': hashes['dengue'],
                    'published_chik_sha256': hashes['chikungunya'],
                    'published_at': job.published_at.isoformat()
                    if job.published_at is not None
                    else datetime.now(timezone.utc).isoformat(),
                },
            }
            publication_job.status = AnalysisPublicationStatus.SUCCEEDED
            publication_job.finished_at = datetime.now(timezone.utc)
        if not already_published:
            job.published_at = datetime.now(timezone.utc)
            job.published_dengue_sha256 = hashes['dengue']
            job.published_chik_sha256 = hashes['chikungunya']
        if already_published:
            return False
        session.flush()
        return True


def confirm_automatic(
    sessions: sessionmaker[Session],
    settings: Settings,
    publication_id: UUID,
    job_id: UUID,
    week: Epiweek,
    history_engine: Engine,
    *,
    expected_attempt: int,
) -> bool:
    """Finalize only a fully staged publication with recorded runtime proof."""
    return confirm(
        sessions,
        settings,
        job_id,
        week,
        history_engine,
        publication_id=publication_id,
        expected_attempt=expected_attempt,
    )


@click.command()
@click.option('--job-id', type=click.UUID, required=True)
@click.option('--week', type=int, required=True)
@click.option(
    '--confirm-runtime-refreshed',
    is_flag=True,
    required=True,
    help='Attest successful map publication and prod runtime refresh.',
)
def main(job_id: UUID, week: int, confirm_runtime_refreshed: bool) -> None:
    """Acknowledge an independently completed publication."""
    if not confirm_runtime_refreshed:
        raise click.ClickException('runtime confirmation is required')
    settings = get_settings()
    if settings.environment != 'prod':
        raise click.ClickException('this command requires prod environment')
    if settings.analysis_database_url is None:
        raise click.ClickException('read-only scientific DB URL is required')
    history_engine = create_engine(
        settings.analysis_database_url.get_secret_value(),
        pool_pre_ping=True,
        connect_args={'options': '-c default_transaction_read_only=on'},
        hide_parameters=True,
    )
    try:
        changed = confirm(
            session_factory(),
            settings,
            job_id,
            Epiweek.parse(week),
            history_engine,
        )
        click.echo(
            'Publication confirmed'
            if changed
            else 'Publication already confirmed'
        )
    except (ValueError, OSError) as exc:
        raise click.ClickException(str(exc)) from None
    finally:
        history_engine.dispose()


if __name__ == '__main__':
    main()
