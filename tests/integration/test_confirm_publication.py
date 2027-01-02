"""Confirm published SQL without re-running scientific analysis."""

from uuid import uuid4

import click
import pytest

from infodengue_pipeline.config import Settings
from infodengue_pipeline.db.jobs import AnalysisJobService
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    AnalysisJobResult,
    Coverage,
    Disease,
    Epiweek,
)
from infodengue_pipeline.production import confirm_publication as publication
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from infodengue_pipeline.services import CoordinateEpiweek
from sqlalchemy import create_engine, text


def build_source_artifacts(root, week=202645):
    """Write a lightweight current-week source artifact set."""
    states = root / 'alertas' / str(week)
    states.mkdir(parents=True)
    for coverage in Coverage:
        if coverage is not Coverage.BR:
            (states / f'ale-{coverage.value}-{week}.RData').write_bytes(
                coverage.value.encode()
            )
    national = root / 'alertas' / 'BR'
    national.mkdir(parents=True)
    (national / f'ale-BR-{week}.RData').write_bytes(b'national')
    sql = root / 'sql'
    sql.mkdir()
    (sql / 'output_dengue.sql').write_bytes(b'dengue sql')
    (sql / 'output_chik.sql').write_bytes(b'chik sql')


class SuccessfulRunner:
    """Simulate a successful, read-only scientific execution."""

    def run(self, request):
        """Return a finite scientific job success."""
        return AnalysisJobResult(request.job_id, request.output_dir, True)


def build_job(sessions, work_factory, completed_event, tmp_path):
    """Persist one BR read-only success and create required artifacts."""
    week = Epiweek.parse(202645)
    coordinator = CoordinateEpiweek(work_factory, initial_analysis_week=week)
    coordinator.record(completed_event(Disease.DENGUE, week=202645))
    coordinator.record(completed_event(Disease.CHIKUNGUNYA, week=202645))
    service = AnalysisJobService(
        sessions,
        worker_image='analysis:test',
        cores=8,
        load=False,
        output_root=tmp_path,
        initial_analysis_week=week,
    )
    job_id = service.claim_ready(Coverage.BR, week)
    assert job_id is not None
    assert service.execute(job_id, SuccessfulRunner())

    root = tmp_path / str(job_id) / 'attempt-3'
    with sessions.begin() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None
        job.output_dir = str(root)

    for state in Coverage:
        if state is Coverage.BR:
            continue
        path = root / 'alertas' / '202645' / f'ale-{state.value}-202645.RData'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'state')
    br = root / 'alertas' / 'BR' / 'ale-BR-202645.RData'
    br.parent.mkdir(parents=True)
    br.write_bytes(b'national')

    sql = root / 'sql'
    sql.mkdir()
    (sql / 'output_dengue.sql').write_bytes(b'dengue')
    (sql / 'output_chik.sql').write_bytes(b'chik')

    for disease in ('dengue', 'chikungunya'):
        path = (
            root
            / 'incidence_maps'
            / 'country'
            / (f'incidence_Nacional_{disease}.png')
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'country')
    state_dir = root / 'incidence_maps' / 'state'
    state_dir.mkdir()
    for index in range(54):
        (state_dir / f'{index:02d}.png').write_bytes(b'state')

    settings = Settings(
        _env_file=None,
        environment='prod',
        analysis_initial_epiweek=202645,
        analysis_output_root=tmp_path,
    )
    return settings, job_id, root


def test_confirm_advances_cursor_once(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """A published load=false job becomes a contiguous persisted week."""
    settings, job_id, _root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    week = Epiweek.parse(202645)
    assert publication.confirm(sessions, settings, job_id, week, object())
    assert not publication.confirm(sessions, settings, job_id, week, object())
    with sessions() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None
        assert job.load is False
        assert job.published_at is not None
        assert job.published_dengue_sha256 is not None
        assert job.published_chik_sha256 is not None
        assert (
            SqlWorkflowRepository(session).last_persisted_analysis_week(
                Coverage.BR, week
            )
            == week
        )


def test_automatic_finalization_atomically_records_both_publication_rows(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """Recorded runtime proof and SQL evidence finalize one job atomically."""
    settings, job_id, root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    week = Epiweek.parse(202645)
    manager = AnalysisPublicationJobs(
        sessions,
        initial_week=week,
        max_week=week,
        enabled=True,
        expected_image='analysis:test',
        runtime_available=True,
        output_root=tmp_path,
    )
    publication_id = manager.claim_next()
    assert publication_id is not None
    sql_hashes = publication.artifact_hashes(root, tmp_path, week)
    with sessions.begin() as session:
        publication_row = session.get(
            AnalysisPublicationJobRow, publication_id
        )
        assert publication_row is not None
        source_hashes = publication_row.evidence['preflight_source_sha256']
        publication_row.evidence = {
            **publication_row.evidence,
            'destinations': {'runtime_root': str(tmp_path / 'runtime')},
        }
    generated_maps = (
        root
        / 'publication'
        / str(publication_id)
        / 'attempt-1'
        / 'incidence_maps'
    )
    for disease in ('dengue', 'chikungunya'):
        path = generated_maps / 'country' / f'incidence_Nacional_{disease}.png'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(f'national-{disease}'.encode())
        published = (
            tmp_path
            / 'runtime'
            / 'AlertaDengue'
            / 'static'
            / 'img'
            / 'incidence_maps'
            / 'country'
            / path.name
        )
        published.parent.mkdir(parents=True, exist_ok=True)
        published.write_bytes(path.read_bytes())
    for coverage in Coverage:
        if coverage is Coverage.BR:
            continue
        for disease in ('dengue', 'chikungunya'):
            name = f'incidence_{coverage.value}_{disease}.png'
            path = generated_maps / 'state' / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f'{coverage.value}-{disease}'.encode())
            published = (
                tmp_path
                / 'runtime'
                / 'AlertaDengue'
                / 'static'
                / 'img'
                / 'incidence_maps'
                / 'state'
                / name
            )
            published.parent.mkdir(parents=True, exist_ok=True)
            published.write_bytes(path.read_bytes())
    generated_hashes = publication.map_artifact_hashes(generated_maps)
    for stage in (
        AnalysisPublicationStage.VALIDATE,
        AnalysisPublicationStage.LOAD_SQL,
        AnalysisPublicationStage.ARCHIVE,
        AnalysisPublicationStage.GENERATE_MAPS,
        AnalysisPublicationStage.PUBLISH_MAPS,
        AnalysisPublicationStage.REFRESH_RUNTIME,
    ):
        evidence = (
            source_hashes
            if stage is AnalysisPublicationStage.VALIDATE
            else {'ok': True}
        )
        if stage is AnalysisPublicationStage.LOAD_SQL:
            evidence = sql_hashes
        if stage is AnalysisPublicationStage.REFRESH_RUNTIME:
            evidence = {'exit_code': 0, 'target': 'staging', 'week': 202645}
        if stage is AnalysisPublicationStage.GENERATE_MAPS:
            evidence = {'attempt': 1, 'count': 56, 'sha256': generated_hashes}
        if stage is AnalysisPublicationStage.PUBLISH_MAPS:
            evidence = {'count': 56, 'sha256': generated_hashes}
        assert manager.complete_stage(
            publication_id,
            expected_attempt=1,
            stage=stage,
            evidence=evidence,
        )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    with pytest.raises(ValueError, match='matching completed evidence'):
        publication.confirm_automatic(
            sessions,
            settings,
            publication_id,
            job_id,
            week,
            object(),
            expected_attempt=2,
        )
    with sessions() as session:
        unchanged_job = session.get(AnalysisJobRow, job_id)
        unchanged_publication = session.get(
            AnalysisPublicationJobRow, publication_id
        )
        assert unchanged_job is not None
        assert unchanged_publication is not None
        assert unchanged_job.published_at is None
        assert (
            unchanged_publication.status is AnalysisPublicationStatus.RUNNING
        )
    dengue_sql = root / 'sql' / 'output_dengue.sql'
    dengue_sql.write_bytes(b'changed after validation')
    with pytest.raises(ValueError, match='matching completed evidence'):
        publication.confirm_automatic(
            sessions,
            settings,
            publication_id,
            job_id,
            week,
            object(),
            expected_attempt=1,
        )
    dengue_sql.write_bytes(b'dengue')
    assert publication.confirm_automatic(
        sessions,
        settings,
        publication_id,
        job_id,
        week,
        object(),
        expected_attempt=1,
    )
    with sessions() as session:
        row = session.get(AnalysisPublicationJobRow, publication_id)
        job = session.get(AnalysisJobRow, job_id)
        assert row is not None
        assert job is not None
        assert row.status is AnalysisPublicationStatus.SUCCEEDED
        assert row.completed_stages[-1] == 'confirm'
        assert job.published_at is not None
        assert row.evidence['confirm']['published_dengue_sha256']


def test_source_artifact_validation_hashes_only_exact_current_week_files(
    tmp_path,
):
    """Stage A validates all expected state, BR and SQL files."""
    root = tmp_path / 'job'
    root.mkdir()
    build_source_artifacts(root)
    hashes = publication.source_artifact_hashes(
        root, tmp_path, Epiweek.parse(202645)
    )
    assert len(hashes) == 30
    assert hashes['national'] == publication.sha256_file(
        root / 'alertas' / 'BR' / 'ale-BR-202645.RData'
    )
    assert hashes['dengue'] == publication.sha256_file(
        root / 'sql' / 'output_dengue.sql'
    )


def test_source_artifacts_reject_missing_states_and_stale_week(tmp_path):
    """A partial set or a file from another week cannot satisfy validation."""
    root = tmp_path / 'job'
    root.mkdir()
    build_source_artifacts(root)
    (root / 'alertas' / '202645' / 'ale-AC-202645.RData').unlink()
    with pytest.raises(ValueError, match='exactly 27'):
        publication.source_artifact_hashes(
            root, tmp_path, Epiweek.parse(202645)
        )
    with pytest.raises(ValueError, match='exactly 27'):
        publication.source_artifact_hashes(
            root, tmp_path, Epiweek.parse(202646)
        )


def test_source_artifacts_reject_symlink_and_outside_root(tmp_path):
    """Symlinks and output directories outside the configured root fail."""
    root = tmp_path / 'job'
    root.mkdir()
    build_source_artifacts(root)
    artifact = root / 'sql' / 'output_dengue.sql'
    target = tmp_path / 'outside.sql'
    target.write_bytes(b'dengue sql')
    artifact.unlink()
    artifact.symlink_to(target)
    with pytest.raises(ValueError, match='symlink'):
        publication.source_artifact_hashes(
            root, tmp_path, Epiweek.parse(202645)
        )
    authorized = tmp_path / 'authorized'
    authorized.mkdir()
    with pytest.raises(ValueError, match='outside configured'):
        publication.source_artifact_hashes(
            root, authorized, Epiweek.parse(202645)
        )


def test_missing_map_rejects_confirmation(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """Missing publication artifacts must not advance the cursor."""
    settings, job_id, root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    missing = (
        root / 'incidence_maps' / 'country' / 'incidence_Nacional_dengue.png'
    )
    missing.unlink()
    with pytest.raises(ValueError, match='missing national map'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202645), object()
        )
    with sessions() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None and job.published_at is None


def test_publication_requires_correct_week(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """Do not allow a successful job to publish another epiweek."""
    settings, job_id, _root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    with pytest.raises(ValueError, match='requested epiweek'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202644), object()
        )


def test_confirm_rejects_output_directory_changed_after_validation(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """The locked identity must still name the hashed output directory."""
    settings, job_id, _root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    original_hash = publication.artifact_hashes

    def hash_then_change_identity(
        output_dir, output_root, week, *, map_directory=None
    ):
        hashes = original_hash(
            output_dir, output_root, week, map_directory=map_directory
        )
        with sessions.begin() as session:
            job = session.get(AnalysisJobRow, job_id)
            assert job is not None
            job.output_dir = str(tmp_path / 'replacement-output')
        return hashes

    monkeypatch.setattr(
        publication, 'artifact_hashes', hash_then_change_identity
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    with pytest.raises(ValueError, match='identity changed'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202645), object()
        )
    with sessions() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None
        assert job.published_at is None


def test_confirm_still_rejects_noncontiguous_unpublished_job(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """Locking the analysis row does not authorize skipping a week."""
    settings, job_id, _root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    settings.analysis_initial_epiweek = 202644
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    with pytest.raises(ValueError, match='cannot skip contiguous'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202645), object()
        )
    with sessions() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None
        assert job.published_at is None


def test_confirm_requires_current_input_fingerprint(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """A superseded ingestion fingerprint cannot publish."""
    settings, job_id, _root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    with sessions.begin() as session:
        job = session.get(AnalysisJobRow, job_id)
        assert job is not None
        job.input_fingerprint = 'stale'
    with pytest.raises(ValueError, match='fingerprint'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202645), object()
        )


def test_published_sql_must_not_change(
    sessions, work_factory, completed_event, tmp_path, monkeypatch
):
    """A repeated confirmation refuses artifact drift."""
    settings, job_id, root = build_job(
        sessions, work_factory, completed_event, tmp_path
    )
    monkeypatch.setattr(
        publication, 'validate_persisted_week', lambda *_: None
    )
    assert publication.confirm(
        sessions, settings, job_id, Epiweek.parse(202645), object()
    )
    (root / 'sql' / 'output_dengue.sql').write_bytes(b'drift')
    with pytest.raises(ValueError, match='hashes changed'):
        publication.confirm(
            sessions, settings, job_id, Epiweek.parse(202645), object()
        )


def test_history_validation_checks_both_diseases() -> None:
    """Require the full national municipality set in both histories."""
    engine = create_engine('sqlite+pysqlite:///:memory:')
    try:
        with engine.begin() as connection:
            connection.execute(
                text('ATTACH DATABASE :name AS "Municipio"'),
                {'name': ':memory:'},
            )
            for table in ('Historico_alerta', 'Historico_alerta_chik'):
                connection.execute(
                    text(
                        f'CREATE TABLE "Municipio"."{table}" '
                        '("SE" integer, municipio_geocodigo integer)'
                    )
                )
                connection.execute(
                    text(
                        f'INSERT INTO "Municipio"."{table}" '
                        '("SE", municipio_geocodigo) '
                        'VALUES (:week, :municipality)'
                    ),
                    [
                        {'week': 202645, 'municipality': code}
                        for code in range(5570)
                    ],
                )

        publication.validate_persisted_week(engine, Epiweek.parse(202645))

        with engine.begin() as connection:
            connection.execute(
                text(
                    'DELETE FROM "Municipio"."Historico_alerta_chik" '
                    'WHERE municipio_geocodigo = 0'
                )
            )
        with pytest.raises(ValueError, match='Historico_alerta_chik'):
            publication.validate_persisted_week(engine, Epiweek.parse(202645))
    finally:
        engine.dispose()


def test_artifacts_must_be_inside_configured_output_root(tmp_path) -> None:
    """Reject a missing or unrelated job output directory."""
    with pytest.raises(FileNotFoundError):
        publication.artifact_hashes(
            tmp_path / 'missing',
            tmp_path,
            Epiweek.parse(202645),
        )


def test_publication_cli_records_attested_confirmation(
    monkeypatch, capsys
) -> None:
    """Use the configured databases but never rerun the scientific job."""
    settings = Settings(
        _env_file=None,
        environment='prod',
        analysis_database_url='postgresql+psycopg://unused',
    )
    disposed = []

    class FakeEngine:
        """Track cleanup without opening a PostgreSQL connection."""

        def dispose(self) -> None:
            """Record engine cleanup."""
            disposed.append(True)

    monkeypatch.setattr(publication, 'get_settings', lambda: settings)
    monkeypatch.setattr(
        publication, 'create_engine', lambda *a, **k: FakeEngine()
    )
    monkeypatch.setattr(publication, 'session_factory', lambda: object())
    monkeypatch.setattr(publication, 'confirm', lambda *a: True)

    publication.main.callback(uuid4(), 202645, True)
    assert 'Publication confirmed' in capsys.readouterr().out
    assert disposed == [True]

    monkeypatch.setattr(publication, 'confirm', lambda *a: False)
    publication.main.callback(uuid4(), 202645, True)
    assert 'Publication already confirmed' in capsys.readouterr().out
    assert disposed == [True, True]


def test_publication_cli_rejects_unattested_invocations() -> None:
    """Never acknowledge publication without explicit operator evidence."""
    with pytest.raises(click.ClickException, match='confirmation is required'):
        publication.main.callback(uuid4(), 202645, False)
