"""PostgreSQL locking and uniqueness for automatic publication claims."""

import json
import os
import subprocess

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from threading import Barrier, Event, current_thread
from time import monotonic
from uuid import uuid4

import pytest

from infodengue_pipeline.config import Settings
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisJobStatus,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
    WorkflowInputRow,
    WorkflowRow,
)
from infodengue_pipeline.db.repositories import SqlWorkflowRepository
from infodengue_pipeline.models import (
    Coverage,
    Disease,
    Epiweek,
    IngestionInput,
    Readiness,
    WorkflowStatus,
)
from infodengue_pipeline.production import (
    confirm_publication,
    publication_coordinator,
)
from infodengue_pipeline.production.confirm_publication import (
    artifact_hashes,
    map_artifact_hashes,
    source_artifact_hashes,
)
from infodengue_pipeline.production.publication_artifacts import (
    archive_rdata,
    map_files,
    publish_maps,
)
from infodengue_pipeline.production.publication_coordinator import (
    PublicationCoordinator,
)
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from sqlalchemy import create_engine, delete, event, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker


def create_municipio_schema(engine) -> bool:
    """Create the disposable historical schema and return after commit."""
    with engine.begin() as connection:
        if connection.scalar(
            text('SELECT to_regnamespace(\'"Municipio"\') IS NOT NULL')
        ):
            raise ValueError('test database already has Municipio schema')
        connection.execute(text('CREATE SCHEMA "Municipio"'))
        for table, constraint in (
            ('Historico_alerta', 'alertas_unicos'),
            ('Historico_alerta_chik', 'alertas_unicos_chik'),
        ):
            connection.execute(
                text(
                    f'CREATE TABLE "Municipio"."{table}" ('
                    '"SE" integer NOT NULL, "data_iniSE" date NOT NULL, '
                    '"x1" integer NOT NULL, "x2" integer NOT NULL, '
                    '"x3" integer NOT NULL, "x4" integer NOT NULL, '
                    '"x5" integer NOT NULL, '
                    'municipio_geocodigo integer NOT NULL, '
                    f'CONSTRAINT {constraint} UNIQUE '
                    '("SE", municipio_geocodigo))'
                )
            )
    # Reaching here proves the schema and tables committed successfully.
    return True


def test_publication_schema_setup_preserves_preexisting_schema():
    """Reject an existing historical schema without changing its contents."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not database_url:
        pytest.skip('disposable PostgreSQL URL is not configured')
    database = make_url(database_url).database
    if not database or 'test' not in database:
        pytest.fail('schema preservation test requires a disposable test DB')
    engine = create_engine(database_url, pool_pre_ping=True)
    owns_schema = False
    try:
        with engine.begin() as connection:
            if connection.scalar(
                text('SELECT to_regnamespace(\'"Municipio"\') IS NOT NULL')
            ):
                pytest.fail('schema preservation test requires a clean schema')
            connection.execute(text('CREATE SCHEMA "Municipio"'))
            connection.execute(
                text(
                    'CREATE TABLE "Municipio".schema_safety_probe '
                    '(marker text PRIMARY KEY)'
                )
            )
            connection.execute(
                text(
                    'INSERT INTO "Municipio".schema_safety_probe '
                    "VALUES ('leave-this-row-alone')"
                )
            )
        owns_schema = True

        with pytest.raises(ValueError, match='already has Municipio schema'):
            create_municipio_schema(engine)

        with engine.connect() as connection:
            assert (
                connection.scalar(
                    text('SELECT marker FROM "Municipio".schema_safety_probe')
                )
                == 'leave-this-row-alone'
            )
    finally:
        if owns_schema:
            with engine.begin() as connection:
                connection.execute(text('DROP SCHEMA "Municipio" CASCADE'))
        engine.dispose()


def test_postgres_concurrent_confirmations_are_idempotent(
    tmp_path, monkeypatch
) -> None:
    """A waiter must recheck publication state after acquiring the cursor."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not database_url:
        pytest.skip('disposable PostgreSQL URL is not configured')
    database = make_url(database_url).database
    if not database or 'test' not in database:
        pytest.fail('publication locking test requires a disposable test DB')
    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    with engine.connect() as connection:
        revision = connection.scalar(
            text('SELECT version_num FROM alembic_version')
        )
        used_weeks = set(
            connection.scalars(
                select(WorkflowRow.epiweek).where(
                    WorkflowRow.coverage == Coverage.BR
                )
            ).all()
        )
    if revision != '0006_analysis_publication_jobs':
        engine.dispose()
        pytest.fail('test database must be migrated to current head')
    week = next(
        Epiweek.parse(value)
        for value in range(209901, 209953)
        if value not in used_weeks
    )
    workflow_id = uuid4()
    analysis_id = uuid4()
    run_ids = {disease: uuid4() for disease in Disease}
    completed_at = datetime.now(timezone.utc)
    inputs = {
        disease: IngestionInput(
            run_ids[disease], f'confirm-pg-{disease.value}', completed_at
        )
        for disease in (Disease.DENGUE, Disease.CHIKUNGUNYA)
    }
    fingerprint = Readiness(Coverage.BR, week, inputs).input_fingerprint
    assert fingerprint is not None
    output = tmp_path / str(analysis_id)
    try:
        with sessions.begin() as session:
            session.add(
                WorkflowRow(
                    workflow_id=workflow_id,
                    coverage=Coverage.BR,
                    epiweek=int(week),
                    status=WorkflowStatus.SUCCEEDED,
                    queued_fingerprint=fingerprint,
                )
            )
            for disease, incoming in inputs.items():
                session.add(
                    WorkflowInputRow(
                        workflow_input_id=uuid4(),
                        workflow_id=workflow_id,
                        disease=disease,
                        run_id=incoming.run_id,
                        fingerprint=incoming.fingerprint,
                        completed_at=incoming.completed_at,
                    )
                )
            session.flush()
            session.add(
                AnalysisJobRow(
                    job_id=analysis_id,
                    workflow_id=workflow_id,
                    input_fingerprint=fingerprint,
                    status=AnalysisJobStatus.SUCCEEDED,
                    image='analysis:publication-test',
                    cores=1,
                    load=False,
                    output_dir=str(output),
                    attempts=1,
                    exit_code=0,
                )
            )
        state_dir = output / 'alertas' / str(week)
        state_dir.mkdir(parents=True)
        for state in Coverage:
            if state is not Coverage.BR:
                (state_dir / f'ale-{state.value}-{week}.RData').write_bytes(
                    state.value.encode()
                )
        national_dir = output / 'alertas' / 'BR'
        national_dir.mkdir(parents=True)
        (national_dir / f'ale-BR-{week}.RData').write_bytes(b'national')
        sql_dir = output / 'sql'
        sql_dir.mkdir()
        dengue_sql = sql_dir / 'output_dengue.sql'
        chik_sql = sql_dir / 'output_chik.sql'
        dengue_sql.write_bytes(b'dengue sql')
        chik_sql.write_bytes(b'chik sql')
        country_maps = output / 'incidence_maps' / 'country'
        country_maps.mkdir(parents=True)
        for disease in ('dengue', 'chikungunya'):
            (country_maps / f'incidence_Nacional_{disease}.png').write_bytes(
                b'country map'
            )
        state_maps = output / 'incidence_maps' / 'state'
        state_maps.mkdir()
        for index in range(54):
            (state_maps / f'{index:02d}.png').write_bytes(b'state map')

        settings = Settings(
            _env_file=None,
            environment='prod',
            analysis_initial_epiweek=int(week),
            analysis_output_root=tmp_path,
        )
        monkeypatch.setattr(
            confirm_publication, 'validate_persisted_week', lambda *_: None
        )

        original_cursor = SqlWorkflowRepository.last_persisted_analysis_week
        first_has_cursor = Event()
        second_entered_cursor = Event()
        release_first = Event()
        second_backend_pid: list[int] = []

        def coordinated_cursor(self, coverage, initial_week):
            if current_thread().name.endswith('_0'):
                result = original_cursor(self, coverage, initial_week)
                first_has_cursor.set()
                if not release_first.wait(timeout=15):
                    raise TimeoutError('first confirmation was not released')
                return result
            second_backend_pid.append(
                self._session.scalar(text('SELECT pg_backend_pid()'))
            )
            second_entered_cursor.set()
            return original_cursor(self, coverage, initial_week)

        monkeypatch.setattr(
            SqlWorkflowRepository,
            'last_persisted_analysis_week',
            coordinated_cursor,
        )

        def confirm_once() -> bool:
            return confirm_publication.confirm(
                sessions,
                settings,
                analysis_id,
                week,
                engine,
            )

        with ThreadPoolExecutor(
            max_workers=2, thread_name_prefix='confirm'
        ) as executor:
            first = executor.submit(confirm_once)
            assert first_has_cursor.wait(timeout=10)
            second = executor.submit(confirm_once)
            try:
                assert second_entered_cursor.wait(timeout=10)
                assert len(second_backend_pid) == 1
                deadline = monotonic() + 10
                waiting = False
                while monotonic() < deadline:
                    with engine.connect() as connection:
                        waiting = bool(
                            connection.scalar(
                                text(
                                    'SELECT EXISTS (SELECT 1 FROM pg_locks '
                                    'WHERE pid = :pid AND locktype = '
                                    "'advisory' "
                                    'AND granted = false)'
                                ),
                                {'pid': second_backend_pid[0]},
                            )
                        )
                    if waiting:
                        break
                    Event().wait(0.01)
                assert waiting, (
                    'second confirmation did not wait on cursor lock'
                )
            finally:
                release_first.set()
            results = [first.result(timeout=15), second.result(timeout=15)]

        assert sorted(results) == [False, True]
        expected_dengue = sha256(dengue_sql.read_bytes()).hexdigest()
        expected_chik = sha256(chik_sql.read_bytes()).hexdigest()
        with sessions() as session:
            job = session.get(AnalysisJobRow, analysis_id)
            assert job is not None
            assert job.published_at is not None
            assert job.published_dengue_sha256 == expected_dengue
            assert job.published_chik_sha256 == expected_chik
            assert (
                SqlWorkflowRepository(session).last_persisted_analysis_week(
                    Coverage.BR, week
                )
                == week
            )
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(AnalysisJobRow)
                    .where(
                        AnalysisJobRow.job_id == analysis_id,
                        AnalysisJobRow.published_at.is_not(None),
                    )
                )
                == 1
            )
    finally:
        with sessions.begin() as session:
            session.execute(
                delete(AnalysisPublicationJobRow).where(
                    AnalysisPublicationJobRow.analysis_job_id == analysis_id
                )
            )
            session.execute(
                delete(AnalysisJobRow).where(
                    AnalysisJobRow.job_id == analysis_id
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


def test_postgres_concurrent_claims_persist_one_publication_row(
    tmp_path,
) -> None:
    """The actual advisory and row locks serialize concurrent dispatchers."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    if not database_url:
        pytest.skip('disposable PostgreSQL URL is not configured')
    database = make_url(database_url).database
    if not database or 'test' not in database:
        pytest.fail('publication locking test requires a disposable test DB')
    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    with engine.connect() as connection:
        used_weeks = set(
            connection.scalars(
                select(WorkflowRow.epiweek).where(
                    WorkflowRow.coverage == Coverage.BR
                )
            ).all()
        )
    week = next(
        Epiweek.parse(value)
        for value in range(209901, 209953)
        if value not in used_weeks
    )
    workflow_id = uuid4()
    analysis_id = uuid4()
    run_ids = {disease: uuid4() for disease in Disease}
    completed_at = datetime.now(timezone.utc)
    inputs = {
        disease: IngestionInput(
            run_ids[disease], f'pg-{disease.value}', completed_at
        )
        for disease in (Disease.DENGUE, Disease.CHIKUNGUNYA)
    }
    fingerprint = Readiness(Coverage.BR, week, inputs).input_fingerprint
    assert fingerprint is not None
    try:
        with engine.connect() as connection:
            revision = connection.scalar(
                text('SELECT version_num FROM alembic_version')
            )
        if revision != '0006_analysis_publication_jobs':
            pytest.fail('test database must be migrated to current head')
        with sessions.begin() as session:
            session.add(
                WorkflowRow(
                    workflow_id=workflow_id,
                    coverage=Coverage.BR,
                    epiweek=int(week),
                    status=WorkflowStatus.SUCCEEDED,
                    queued_fingerprint=fingerprint,
                )
            )
            for disease, incoming in inputs.items():
                session.add(
                    WorkflowInputRow(
                        workflow_input_id=uuid4(),
                        workflow_id=workflow_id,
                        disease=disease,
                        run_id=incoming.run_id,
                        fingerprint=incoming.fingerprint,
                        completed_at=incoming.completed_at,
                    )
                )
            session.flush()
            session.add(
                AnalysisJobRow(
                    job_id=analysis_id,
                    workflow_id=workflow_id,
                    input_fingerprint=fingerprint,
                    status=AnalysisJobStatus.SUCCEEDED,
                    image='analysis:publication-test',
                    cores=1,
                    load=False,
                    output_dir=str(tmp_path / str(analysis_id)),
                    attempts=1,
                    exit_code=0,
                )
            )
        output = tmp_path / str(analysis_id)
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
        service = AnalysisPublicationJobs(
            sessions,
            initial_week=week,
            max_week=week,
            enabled=True,
            expected_image='analysis:publication-test',
            runtime_available=True,
            output_root=tmp_path,
        )
        barrier = Barrier(2)

        def claim() -> object:
            barrier.wait(timeout=10)
            return service.claim_next()

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda _index: claim(), range(2)))
        claimed = [result for result in results if result is not None]
        assert len(claimed) == 1
        with sessions() as session:
            rows = session.scalars(
                select(AnalysisPublicationJobRow).where(
                    AnalysisPublicationJobRow.analysis_job_id == analysis_id
                )
            ).all()
            assert len(rows) == 1
            assert rows[0].publication_id == claimed[0]
            assert rows[0].status is AnalysisPublicationStatus.RUNNING
            assert rows[0].current_stage is AnalysisPublicationStage.VALIDATE
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(AnalysisPublicationJobRow)
                    .where(
                        AnalysisPublicationJobRow.analysis_job_id
                        == analysis_id
                    )
                )
                == 1
            )
        duplicate = AnalysisPublicationJobRow(
            publication_id=uuid4(),
            analysis_job_id=analysis_id,
            input_fingerprint=fingerprint,
            epiweek=int(week),
            analysis_attempt=1,
            status=AnalysisPublicationStatus.QUEUED,
            current_stage=AnalysisPublicationStage.VALIDATE,
        )
        with sessions.begin() as session:
            with pytest.raises(IntegrityError):
                with session.begin_nested():
                    session.add(duplicate)
                    session.flush()
    finally:
        with sessions.begin() as session:
            session.execute(
                delete(AnalysisPublicationJobRow).where(
                    AnalysisPublicationJobRow.analysis_job_id == analysis_id
                )
            )
            session.execute(
                delete(AnalysisJobRow).where(
                    AnalysisJobRow.job_id == analysis_id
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


def test_database_identity_preflight_probes_real_writer_and_reader(
    tmp_path, monkeypatch
):
    """Use real PG connections while substituting only Compose execution."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    pinned_root = os.environ.get('INFODENGUE_PIPELINE_PINNED_ANALYSIS_ROOT')
    if not database_url or not pinned_root:
        pytest.skip('disposable PostgreSQL and pinned checkout are required')
    database = make_url(database_url).database
    if not database or 'test' not in database:
        pytest.fail('identity preflight requires a disposable test DB')

    runtime = tmp_path / 'runtime'
    (runtime / 'scripts').mkdir(parents=True)
    (runtime / 'scripts' / 'refresh_runtime.sh').write_text('#!/bin/sh\n')
    (runtime / '.envs').mkdir()
    (runtime / '.envs' / '.env').write_text('ENV=dev\n')
    (runtime / '.makim.yaml').write_text('groups: {}\n')
    (runtime / 'AlertaDengue' / 'static' / 'img').mkdir(parents=True)
    output = tmp_path / 'output'
    output.mkdir()
    settings = Settings(
        _env_file=None,
        environment='prod',
        database_url=database_url,
        analysis_publication_enabled=True,
        analysis_publication_runtime='alertadengueanalise',
        analysis_publication_conda_executable=Path('/usr/bin/true'),
        analysis_publication_database_url=database_url,
        analysis_database_url=database_url,
        analysis_publication_archive_root=tmp_path / 'archive',
        analysis_publication_runtime_root=runtime,
        analysis_publication_science_root=Path(pinned_root).resolve(),
        analysis_publication_target='staging',
        analysis_image=f'analysis:test@sha256:{"b" * 64}',
        analysis_initial_epiweek=202645,
        analysis_max_epiweek=202645,
        analysis_output_root=output,
    )

    engine = create_engine(database_url)
    try:
        with engine.connect() as connection:
            identity = list(
                connection.execute(
                    text(
                        'SELECT inet_server_addr()::text, '
                        'inet_server_port()::text, current_database(), '
                        '(SELECT oid::text FROM pg_database '
                        'WHERE datname=current_database()), '
                        'extract(epoch from '
                        'pg_postmaster_start_time())::text'
                    )
                ).one()
            )
    finally:
        engine.dispose()

    compose_commands = []

    def fake_run(command, **_kwargs):
        if 'rev-parse' in command:
            stdout = '78114fbd497e3b447c942590361a860ea5fa241f\n'
        elif 'compose' in command:
            compose_commands.append(command)
            stdout = json.dumps(identity) + '\n'
        else:
            stdout = '/env/alertadengueanalise\n'
        return subprocess.CompletedProcess(
            args=command, returncode=0, stdout=stdout, stderr=''
        )

    monkeypatch.setattr(publication_coordinator.subprocess, 'run', fake_run)
    coordinator = PublicationCoordinator(None, settings)  # type: ignore[arg-type]
    _, _, _, target = coordinator._configuration()
    assert target == 'staging'
    assert [
        command[command.index('exec') + 2] for command in compose_commands
    ] == [
        'web',
        'postgres',
    ]
    for command in compose_commands:
        assert 'infodengue-staging' in command
        assert 'containers/compose-staging.yaml' in command


def test_postgres_coordinator_lock_order_and_end_to_end_publication(tmp_path):
    """Real PostgreSQL stages, loader, artifacts, and confirmation compose."""
    database_url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    pinned_root = os.environ.get('INFODENGUE_PIPELINE_PINNED_ANALYSIS_ROOT')
    if not database_url:
        pytest.skip('disposable PostgreSQL URL is not configured')
    if not pinned_root:
        pytest.skip('pinned SQL loader checkout is not configured')
    from tests.integration.test_pinned_sql_loader import run_loader, write_sql

    pinned_analysis = Path(pinned_root).resolve()
    if not (pinned_analysis / 'scripts' / 'load_alertas.py').is_file():
        pytest.fail('pinned SQL loader checkout is unavailable')
    database = make_url(database_url).database
    if not database or 'test' not in database:
        pytest.fail('publication locking test requires a disposable test DB')
    engine = create_engine(database_url, pool_pre_ping=True)
    sessions = sessionmaker(engine, expire_on_commit=False)
    with engine.connect() as connection:
        revision = connection.scalar(
            text('SELECT version_num FROM alembic_version')
        )
        used = set(
            connection.scalars(
                select(WorkflowRow.epiweek).where(
                    WorkflowRow.coverage == Coverage.BR
                )
            ).all()
        )
    if revision != '0006_analysis_publication_jobs':
        engine.dispose()
        pytest.fail('test database must be migrated to current head')
    week = next(
        Epiweek.parse(value)
        for value in range(209901, 209953)
        if value not in used
    )
    workflow_id, analysis_id = uuid4(), uuid4()
    municipio_schema_created = False
    completed_at = datetime.now(timezone.utc)
    inputs = {
        disease: IngestionInput(uuid4(), f'lock-{disease.value}', completed_at)
        for disease in (Disease.DENGUE, Disease.CHIKUNGUNYA)
    }
    fingerprint = Readiness(Coverage.BR, week, inputs).input_fingerprint
    assert fingerprint is not None
    output = tmp_path / 'analysis'
    state_dir = output / 'alertas' / str(week)
    state_dir.mkdir(parents=True)
    for coverage in Coverage:
        if coverage is not Coverage.BR:
            (state_dir / f'ale-{coverage.value}-{week}.RData').write_bytes(
                coverage.value.encode()
            )
    national = output / 'alertas' / 'BR'
    national.mkdir(parents=True)
    (national / f'ale-BR-{week}.RData').write_bytes(b'national')
    sql = output / 'sql'
    sql.mkdir()
    write_sql(
        sql / 'output_dengue.sql',
        'Historico_alerta',
        'alertas_unicos',
        5,
        str(week),
    )
    write_sql(
        sql / 'output_chik.sql',
        'Historico_alerta_chik',
        'alertas_unicos_chik',
        5,
        str(week),
    )
    try:
        with sessions.begin() as session:
            session.add(
                WorkflowRow(
                    workflow_id=workflow_id,
                    coverage=Coverage.BR,
                    epiweek=int(week),
                    status=WorkflowStatus.SUCCEEDED,
                    queued_fingerprint=fingerprint,
                )
            )
            for disease, item in inputs.items():
                session.add(
                    WorkflowInputRow(
                        workflow_input_id=uuid4(),
                        workflow_id=workflow_id,
                        disease=disease,
                        run_id=item.run_id,
                        fingerprint=item.fingerprint,
                        completed_at=item.completed_at,
                    )
                )
            session.flush()
            session.add(
                AnalysisJobRow(
                    job_id=analysis_id,
                    workflow_id=workflow_id,
                    input_fingerprint=fingerprint,
                    status=AnalysisJobStatus.SUCCEEDED,
                    image='analysis:publication-test',
                    cores=1,
                    load=False,
                    output_dir=str(output),
                    attempts=1,
                    exit_code=0,
                )
            )
        jobs = AnalysisPublicationJobs(
            sessions,
            initial_week=week,
            max_week=week,
            enabled=True,
            expected_image='analysis:publication-test',
            runtime_available=True,
            output_root=tmp_path,
        )
        publication_id = jobs.claim_next()
        assert publication_id is not None
        coordinator = PublicationCoordinator(
            sessions,
            Settings(
                _env_file=None,
                analysis_initial_epiweek=int(week),
                analysis_max_epiweek=int(week),
                analysis_image='analysis:publication-test',
                analysis_output_root=tmp_path,
            ),
        )
        statements = []

        def capture(_conn, _cursor, statement, _params, _context, _many):
            statements.append(statement.lower())

        event.listen(engine, 'before_cursor_execute', capture)
        publication, analysis, actual_output, _ = coordinator._identity(
            publication_id,
            expected_attempt=1,
            expected_stage=AnalysisPublicationStage.VALIDATE,
        )
        assert (
            publication.analysis_job_id == analysis_id
            and analysis.job_id == analysis_id
            and actual_output == output
        )
        locks = [
            statement
            for statement in statements
            if 'pg_advisory_xact_lock' in statement
            or 'for update' in statement
        ]
        workflow_lock = next(
            i
            for i, sql_statement in enumerate(locks)
            if 'workflow' in sql_statement and 'for update' in sql_statement
        )
        analysis_lock = next(
            i
            for i, sql_statement in enumerate(locks)
            if 'analysis_job' in sql_statement
            and 'for update' in sql_statement
        )
        publication_lock = next(
            i
            for i, sql_statement in enumerate(locks)
            if 'analysis_publication_job' in sql_statement
            and 'for update' in sql_statement
        )
        assert locks[0].find('pg_advisory_xact_lock') >= 0
        assert (
            locks.index(
                next(item for item in locks if 'pg_advisory_xact_lock' in item)
            )
            < workflow_lock
            < analysis_lock
            < publication_lock
        )
        with pytest.raises(ValueError, match='identity or authorization'):
            coordinator._identity(
                publication_id,
                expected_attempt=2,
                expected_stage=AnalysisPublicationStage.VALIDATE,
            )
        event.remove(engine, 'before_cursor_execute', capture)

        runtime = tmp_path / 'runtime'
        generated = (
            output
            / 'publication'
            / str(publication_id)
            / 'attempt-1'
            / 'incidence_maps'
        )
        published = (
            runtime / 'AlertaDengue' / 'static' / 'img' / 'incidence_maps'
        )
        for disease in ('dengue', 'chikungunya'):
            source = (
                generated / 'country' / f'incidence_Nacional_{disease}.png'
            )
            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_bytes(f'national-{disease}'.encode())
        for coverage in Coverage:
            if coverage is Coverage.BR:
                continue
            for disease in ('dengue', 'chikungunya'):
                name = f'incidence_{coverage.value}_{disease}.png'
                source = generated / 'state' / name
                source.parent.mkdir(parents=True, exist_ok=True)
                source.write_bytes(f'{coverage.value}-{disease}'.encode())
        generated_hashes = map_artifact_hashes(generated)
        source_hashes = source_artifact_hashes(output, tmp_path, week)
        sql_hashes = artifact_hashes(
            output, tmp_path, week, map_directory=generated
        )
        archive_root = tmp_path / 'archives'
        archive_root.mkdir()
        municipio_schema_created = create_municipio_schema(engine)
        with sessions.begin() as session:
            row = session.get(AnalysisPublicationJobRow, publication_id)
            assert row is not None
            row.evidence = {
                **row.evidence,
                'destinations': {'runtime_root': str(runtime)},
            }
        for stage in (
            AnalysisPublicationStage.VALIDATE,
            AnalysisPublicationStage.LOAD_SQL,
            AnalysisPublicationStage.ARCHIVE,
            AnalysisPublicationStage.GENERATE_MAPS,
            AnalysisPublicationStage.PUBLISH_MAPS,
            AnalysisPublicationStage.REFRESH_RUNTIME,
        ):
            evidence = {'ok': True}
            if stage is AnalysisPublicationStage.VALIDATE:
                evidence = source_hashes
            elif stage is AnalysisPublicationStage.LOAD_SQL:
                result = run_loader(
                    pinned_analysis, sql, database_url, str(week)
                )
                assert result.returncode == 0, result.stdout + result.stderr
                assert '[II] validated dengue and chik SQL' in result.stdout
                with engine.begin() as connection:
                    for table in ('Historico_alerta', 'Historico_alerta_chik'):
                        connection.execute(
                            text(
                                f'INSERT INTO "Municipio"."{table}" '
                                '("SE", "data_iniSE", "x1", "x2", "x3", '
                                '"x4", "x5", municipio_geocodigo) '
                                "SELECT :week, DATE '2026-10-01', 1, 2, 3, 4, "
                                '5, 1000000 + n FROM '
                                'generate_series(1, 5569) n'
                            ),
                            {'week': int(week)},
                        )
                evidence = sql_hashes
            elif stage is AnalysisPublicationStage.ARCHIVE:
                evidence = archive_rdata(output, archive_root, str(week))
            elif stage is AnalysisPublicationStage.GENERATE_MAPS:
                evidence = {
                    'attempt': 1,
                    'count': 56,
                    'sha256': generated_hashes,
                }
            elif stage is AnalysisPublicationStage.PUBLISH_MAPS:
                published_hashes = publish_maps(
                    map_files(generated), published
                )
                evidence = {'count': 56, 'sha256': published_hashes}
            elif stage is AnalysisPublicationStage.REFRESH_RUNTIME:
                evidence = {
                    'exit_code': 0,
                    'target': 'staging',
                    'week': int(week),
                }
            assert jobs.complete_stage(
                publication_id,
                expected_attempt=1,
                stage=stage,
                evidence=evidence,
            )
        history_engine = create_engine(
            database_url,
            pool_pre_ping=True,
            connect_args={'options': '-c default_transaction_read_only=on'},
        )
        try:
            assert confirm_publication.confirm_automatic(
                sessions,
                Settings(
                    _env_file=None,
                    analysis_initial_epiweek=int(week),
                    analysis_output_root=tmp_path,
                ),
                publication_id,
                analysis_id,
                week,
                history_engine,
                expected_attempt=1,
            )
        finally:
            history_engine.dispose()
        with sessions() as session:
            confirmed_job = session.get(AnalysisJobRow, analysis_id)
            confirmed_publication = session.get(
                AnalysisPublicationJobRow, publication_id
            )
            assert confirmed_job is not None and confirmed_job.published_at
            assert confirmed_publication is not None
            assert (
                confirmed_publication.status
                is AnalysisPublicationStatus.SUCCEEDED
            )
            assert (
                confirmed_publication.evidence['generate_maps']['sha256']
                == (confirmed_publication.evidence['publish_maps']['sha256'])
            )
            assert (
                SqlWorkflowRepository(session).last_persisted_analysis_week(
                    Coverage.BR, week
                )
                == week
            )
    finally:
        with sessions.begin() as session:
            if municipio_schema_created:
                session.execute(text('DROP SCHEMA "Municipio" CASCADE'))
            session.execute(
                delete(AnalysisPublicationJobRow).where(
                    AnalysisPublicationJobRow.analysis_job_id == analysis_id
                )
            )
            session.execute(
                delete(AnalysisJobRow).where(
                    AnalysisJobRow.job_id == analysis_id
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
