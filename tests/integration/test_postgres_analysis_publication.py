"""PostgreSQL locking and uniqueness for automatic publication claims."""

import os

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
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
from infodengue_pipeline.production import confirm_publication
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from sqlalchemy import create_engine, delete, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker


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
