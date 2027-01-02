"""Checks for the bootstrap command line entrypoint."""

from uuid import uuid4

from click.testing import CliRunner
from infodengue_pipeline import cli
from infodengue_pipeline.cli import app
from infodengue_pipeline.config import Settings


def test_version() -> None:
    """The CLI exposes the package version."""
    result = CliRunner().invoke(app, ['--version'])
    assert result.exit_code == 0
    assert '0.1.0' in result.output


def test_bootstrap_minio_reuses_existing_bucket(monkeypatch) -> None:
    """The dev bootstrap applies policy to an existing bucket."""
    settings = Settings(_env_file=None, environment='dev')
    calls = []

    class FakeMinio:
        def __init__(self, *args, **kwargs) -> None:
            calls.append((args, kwargs))

        def bucket_exists(self, bucket: str) -> bool:
            calls.append(bucket)
            return True

    monkeypatch.setattr(cli, 'get_settings', lambda: settings)
    monkeypatch.setattr(cli, 'Minio', FakeMinio)
    monkeypatch.setattr(
        cli,
        'configure_development_lifecycle',
        lambda client, **kwargs: calls.append((client, kwargs)),
    )
    result = CliRunner().invoke(app, ['bootstrap-minio'])
    assert result.exit_code == 0
    assert 'Development ingress ready: sinan-infodengue-dev' in result.output
    assert len(calls) == 3


def test_recover_analysis_job_requires_stopped_confirmation(
    monkeypatch,
) -> None:
    """The recovery command fails closed before opening a database session."""
    monkeypatch.setattr(cli, 'get_settings', lambda: Settings(_env_file=None))
    monkeypatch.setattr(
        cli,
        'create_engine',
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError('database should not be opened')
        ),
    )
    result = CliRunner().invoke(
        app, ['recover-analysis-job', str(uuid4()), '--attempt', '1']
    )
    assert result.exit_code != 0
    assert 'execution-confirmed-stopped' in result.output


def test_analysis_publication_commands_are_disabled_by_default(
    monkeypatch,
) -> None:
    """Neither publication entrypoint opens the database when disabled."""
    monkeypatch.setattr(cli, 'get_settings', lambda: Settings(_env_file=None))
    monkeypatch.setattr(
        cli,
        'create_engine',
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError('disabled command must not connect')
        ),
    )
    commands = (
        ['publish-analysis-once'],
        [
            'retry-analysis-publication',
            '--publication-id',
            str(uuid4()),
            '--expected-attempt',
            '1',
        ],
    )
    for command in commands:
        result = CliRunner().invoke(app, command)
        assert result.exit_code != 0
        assert 'automatic analysis publication is disabled' in result.output


def test_recover_analysis_job_marks_only_reviewed_job_failed(
    monkeypatch,
) -> None:
    """The CLI passes explicit execution and side-effect confirmations."""
    settings = Settings(_env_file=None, analysis_load=True)
    engine = _FakeEngine()
    received = {}
    monkeypatch.setattr(cli, 'get_settings', lambda: settings)
    monkeypatch.setattr(cli, 'create_engine', lambda *_args, **_kwargs: engine)
    monkeypatch.setattr(cli, 'sessionmaker', lambda _engine: object())

    class FakeService:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def recover_interrupted(self, job_id, **kwargs):
            received['job_id'] = job_id
            received.update(kwargs)
            return True

    monkeypatch.setattr(cli, 'AnalysisJobService', FakeService)
    job_id = uuid4()
    result = CliRunner().invoke(
        app,
        [
            'recover-analysis-job',
            str(job_id),
            '--attempt',
            '1',
            '--execution-confirmed-stopped',
            '--load-effects-reconciled',
        ],
    )
    assert result.exit_code == 0
    assert received == {
        'job_id': job_id,
        'expected_attempt': 1,
        'execution_confirmed_stopped': True,
        'load_effects_reconciled': True,
    }
    assert engine.disposed


def test_recover_analysis_job_reports_rejected_recovery(
    monkeypatch,
) -> None:
    """The command reports when persisted state rejects recovery."""
    settings = Settings(_env_file=None)
    engine = _FakeEngine()
    monkeypatch.setattr(cli, 'get_settings', lambda: settings)
    monkeypatch.setattr(cli, 'create_engine', lambda *_args, **_kwargs: engine)
    monkeypatch.setattr(cli, 'sessionmaker', lambda _engine: object())

    class RejectingService:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def recover_interrupted(self, _job_id, **_kwargs) -> bool:
            return False

    monkeypatch.setattr(cli, 'AnalysisJobService', RejectingService)
    result = CliRunner().invoke(
        app,
        [
            'recover-analysis-job',
            str(uuid4()),
            '--attempt',
            '1',
            '--execution-confirmed-stopped',
        ],
    )
    assert result.exit_code != 0
    assert 'job was not recovered' in result.output
    assert engine.disposed


def test_recover_analysis_job_rejects_malformed_uuid(monkeypatch) -> None:
    """Malformed identifiers produce a guarded CLI error and close engine."""
    settings = Settings(_env_file=None)
    engine = _FakeEngine()
    monkeypatch.setattr(cli, 'get_settings', lambda: settings)
    monkeypatch.setattr(cli, 'create_engine', lambda *_args, **_kwargs: engine)
    monkeypatch.setattr(cli, 'sessionmaker', lambda _engine: object())

    class FakeService:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def recover_interrupted(self, *_args, **_kwargs) -> bool:
            raise AssertionError('malformed UUID should not reach service')

    monkeypatch.setattr(cli, 'AnalysisJobService', FakeService)
    result = CliRunner().invoke(
        app,
        [
            'recover-analysis-job',
            'not-a-uuid',
            '--attempt',
            '1',
            '--execution-confirmed-stopped',
        ],
    )
    assert result.exit_code != 0
    assert 'job_id must be a UUID' in result.output
    assert engine.disposed


class _FakeEngine:
    """Record disposal from the operator command."""

    disposed = False

    def dispose(self) -> None:
        self.disposed = True
