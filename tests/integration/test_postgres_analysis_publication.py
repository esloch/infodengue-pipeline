"""PostgreSQL locking and uniqueness for automatic publication claims."""

import os

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier
from uuid import uuid4

import pytest

from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisJobStatus,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
    WorkflowInputRow,
    WorkflowRow,
)
from infodengue_pipeline.models import (
    Coverage,
    Disease,
    Epiweek,
    IngestionInput,
    Readiness,
    WorkflowStatus,
)
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from sqlalchemy import create_engine, delete, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker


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
