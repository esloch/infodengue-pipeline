"""Filesystem and configuration contracts for the publication coordinator."""

import fcntl
import json
import stat
import subprocess
import sys
import tarfile

from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from uuid import uuid4

import pytest

from infodengue_pipeline.config import Settings
from infodengue_pipeline.db.models import (
    AnalysisJobRow,
    AnalysisPublicationJobRow,
    AnalysisPublicationStage,
    AnalysisPublicationStatus,
)
from infodengue_pipeline.production import publication_coordinator
from infodengue_pipeline.production.publication_coordinator import (
    PublicationCoordinator,
    run_command,
)

from tests.integration.test_analysis_publication_jobs import build_success

STATES = (
    'AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO '
    'RR SC SP SE TO'
).split()


def test_incomplete_or_disabled_configuration_has_no_side_effects(tmp_path):
    """Default-disabled publication returns before creating destinations."""
    archive = tmp_path / 'archive'
    runtime = tmp_path / 'runtime'
    settings = Settings(
        _env_file=None, analysis_publication_archive_root=archive
    )
    coordinator = PublicationCoordinator(None, settings)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match='disabled'):
        coordinator.run_one()
    enabled_settings = Settings(
        _env_file=None,
        analysis_publication_enabled=True,
        analysis_publication_archive_root=archive,
    )
    with pytest.raises(ValueError, match='incomplete'):
        PublicationCoordinator(None, enabled_settings).run_one()  # type: ignore[arg-type]
    assert not archive.exists()
    assert not runtime.exists()


def configured_settings(tmp_path, **overrides):
    """Prepare disposable explicit paths for coordinator preflight tests."""
    runtime = tmp_path / 'runtime'
    (runtime / 'scripts').mkdir(parents=True)
    (runtime / 'scripts' / 'refresh_runtime.sh').write_text('#!/bin/sh\n')
    (runtime / '.envs').mkdir()
    (runtime / '.envs' / '.env').write_text('ENV=dev\n')
    (runtime / '.makim.yaml').write_text('groups: {}\n')
    (runtime / 'AlertaDengue' / 'static' / 'img').mkdir(parents=True)
    science = tmp_path / 'science'
    (science / 'scripts').mkdir(parents=True)
    (science / 'scripts' / 'load_alertas.py').write_text('')
    values = {
        'environment': 'dev',
        'database_url': (
            'postgresql+psycopg://pipeline:pipeline@pipeline.test:5432/pipeline_test'
        ),
        'analysis_publication_enabled': True,
        'analysis_publication_runtime': 'alertadengueanalise',
        'analysis_publication_conda_executable': Path('/usr/bin/true'),
        'analysis_publication_database_url': (
            'postgresql+psycopg://publisher:secret@scientific.test:5432/science_test'
        ),
        'analysis_database_url': (
            'postgresql+psycopg://reader:secret@scientific.test:5432/science_test'
        ),
        'analysis_publication_archive_root': tmp_path / 'archive',
        'analysis_publication_runtime_root': runtime,
        'analysis_publication_science_root': science,
        'analysis_publication_target': 'dev',
        'analysis_image': f'analysis:test@sha256:{"a" * 64}',
        'analysis_initial_epiweek': 202645,
        'analysis_max_epiweek': 202645,
        'analysis_output_root': tmp_path / 'output',
    }
    values.update(overrides)
    if 'analysis_output_root' not in overrides:
        Path(values['analysis_output_root']).mkdir(parents=True, exist_ok=True)
    return Settings(_env_file=None, **values)


@pytest.mark.parametrize(
    ('overrides', 'message'),
    [
        ({'analysis_image': 'latest'}, 'pinned by digest'),
        (
            {'analysis_output_root': Path('/missing/publication-output')},
            'output root',
        ),
        (
            {'analysis_publication_runtime_root': Path('/missing/runtime')},
            'runtime checkout',
        ),
        (
            {'analysis_publication_science_root': Path('/missing/science')},
            'scientific checkout',
        ),
        (
            {'analysis_publication_conda_executable': Path('/missing/conda')},
            'Conda executable',
        ),
        (
            {
                'analysis_publication_database_url': 'postgresql://publisher@db/science_test'
            },
            'credentials',
        ),
        (
            {
                'analysis_database_url': 'postgresql://reader:secret@other.test/science_test'
            },
            'identity',
        ),
    ],
)
def test_invalid_publication_configuration_fails_closed(
    tmp_path, monkeypatch, overrides, message
):
    """Invalid image, target, root, or database settings stop preflight."""
    monkeypatch.setattr(
        publication_coordinator.subprocess,
        'run',
        lambda *_args, **_kwargs: CompletedProcess(
            args=['git'],
            returncode=0,
            stdout='78114fbd497e3b447c942590361a860ea5fa241f\n',
        ),
    )
    coordinator = PublicationCoordinator(
        None,
        configured_settings(tmp_path, **overrides),  # type: ignore[arg-type]
    )
    with pytest.raises(ValueError, match=message):
        coordinator._configuration()


@pytest.mark.parametrize(
    'bad_path', ['runtime-link', 'archive-link', 'map-link', 'env']
)
def test_runtime_destination_paths_are_checked_before_database_probe(
    tmp_path, monkeypatch, bad_path
):
    """Symlinked destinations and missing runtime env files are rejected."""
    settings = configured_settings(tmp_path)
    runtime = settings.analysis_publication_runtime_root
    archive = settings.analysis_publication_archive_root
    assert runtime is not None and archive is not None
    if bad_path == 'runtime-link':
        link = tmp_path / 'runtime-link'
        link.symlink_to(runtime, target_is_directory=True)
        settings.analysis_publication_runtime_root = link
        expected = 'destinations must not be symlinks'
    elif bad_path == 'archive-link':
        link = tmp_path / 'archive-link'
        archive.mkdir()
        link.symlink_to(archive, target_is_directory=True)
        settings.analysis_publication_archive_root = link
        expected = 'destinations must not be symlinks'
    elif bad_path == 'map-link':
        linked = tmp_path / 'external-maps'
        linked.mkdir()
        (
            runtime / 'AlertaDengue' / 'static' / 'img' / 'incidence_maps'
        ).symlink_to(linked, target_is_directory=True)
        expected = 'map destination must not use symlinks'
    else:
        (runtime / '.envs' / '.env').unlink()
        expected = 'lacks explicit Makim environment'
    monkeypatch.setattr(
        publication_coordinator.subprocess,
        'run',
        lambda *_args, **_kwargs: CompletedProcess(
            args=['git'],
            returncode=0,
            stdout='78114fbd497e3b447c942590361a860ea5fa241f\n',
        ),
    )
    with pytest.raises(ValueError, match=expected):
        PublicationCoordinator(None, settings)._configuration()  # type: ignore[arg-type]


@pytest.mark.parametrize('runtime_failure', ['command', 'empty'])
def test_missing_conda_runtime_fails_before_database_probe(
    tmp_path, monkeypatch, runtime_failure
):
    """The configured scientific Conda environment is checked at preflight."""
    settings = configured_settings(tmp_path)
    calls = 0

    def fake_run(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            output = '78114fbd497e3b447c942590361a860ea5fa241f\n'
        elif runtime_failure == 'command':
            raise subprocess.CalledProcessError(1, ['conda', 'run'])
        else:
            output = ''
        return CompletedProcess(
            args=['preflight'], returncode=0, stdout=output
        )

    monkeypatch.setattr(publication_coordinator.subprocess, 'run', fake_run)
    with pytest.raises(ValueError, match='scientific runtime is unavailable'):
        PublicationCoordinator(None, settings)._configuration()  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('runtime_result', 'bad_service'),
    [
        ('matching', None),
        ('matching-socket', None),
        ('reader-different', None),
        ('missing', None),
        ('different', 'web'),
        ('different', 'postgres'),
        ('unavailable', 'web'),
        ('unavailable', 'postgres'),
        ('invalid', 'web'),
    ],
)
def test_runtime_database_identity_must_match_writer(
    tmp_path, monkeypatch, runtime_result, bad_service
):
    """All configured and runtime paths must identify one PG database."""
    settings = configured_settings(
        tmp_path,
        environment='prod',
        analysis_publication_target='staging',
    )
    identity = (
        '10.1.0.4',
        '5432',
        'science_test',
        '17000',
        '1798848000.0',
    )

    class Probe:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, *_args):
            return self

        def one(self):
            current = list(identity)
            if runtime_result == 'matching-socket':
                current[:2] = [None, None]
            if (
                runtime_result == 'reader-different'
                and self.username == 'reader'
            ):
                current[3] = '17001'
            if runtime_result == 'missing' and self.username == 'reader':
                current[3] = None
            return (*current, self.username)

        def __init__(self, username):
            self.username = username

    class Engine:
        def __init__(self, url):
            self.username = url.username

        def connect(self):
            return Probe(self.username)

        def dispose(self):
            pass

    monkeypatch.setattr(
        publication_coordinator,
        'create_engine',
        lambda url, **_kwargs: Engine(publication_coordinator.make_url(url)),
    )
    seen_commands = []

    def fake_run(command, **_kwargs):
        seen_commands.append(command)
        if 'rev-parse' in command:
            stdout = '78114fbd497e3b447c942590361a860ea5fa241f\n'
        elif 'compose' in command:
            service = command[command.index('exec') + 2]
            if runtime_result == 'unavailable' and service == bad_service:
                raise subprocess.CalledProcessError(1, command)
            if runtime_result == 'invalid' and service == bad_service:
                stdout = '["science_test"]\n'
                return CompletedProcess(
                    args=command, returncode=0, stdout=stdout, stderr=''
                )
            runtime_identity = list(identity)
            if runtime_result == 'matching-socket':
                runtime_identity[:2] = [None, None]
            elif runtime_result == 'matching':
                runtime_identity[:2] = ['10.1.0.99', '5433']
            if runtime_result == 'different' and service == bad_service:
                runtime_identity[3] = '17001'
            stdout = json.dumps(runtime_identity) + '\n'
        else:
            stdout = '/env/alertadengueanalise\n'
        return CompletedProcess(
            args=command, returncode=0, stdout=stdout, stderr=''
        )

    monkeypatch.setattr(publication_coordinator.subprocess, 'run', fake_run)
    coordinator = PublicationCoordinator(None, settings)  # type: ignore[arg-type]
    if runtime_result in ('matching', 'matching-socket'):
        _, _, _, target = coordinator._configuration()
        assert target == 'staging'
    else:
        expected_error = {
            'different': 'does not use',
            'reader-different': 'read-only connection',
            'missing': 'identity is incomplete',
            'unavailable': 'unavailable',
            'invalid': 'identity is invalid',
        }[runtime_result]
        session_calls = []
        runner_calls = []

        def unexpected_session():
            session_calls.append(True)
            raise AssertionError('preflight must reject before DB session use')

        coordinator = PublicationCoordinator(
            unexpected_session,  # type: ignore[arg-type]
            settings,
            runner=lambda *_args: runner_calls.append(True),
        )
        with pytest.raises(ValueError, match=expected_error) as error:
            coordinator.run_one()
        assert 'secret' not in str(error.value)
        assert not session_calls
        assert not runner_calls
    compose_commands = [
        command for command in seen_commands if 'compose' in command
    ]
    if runtime_result not in ('reader-different', 'missing'):
        compose = next(
            command for command in compose_commands if 'web' in command
        )
        assert '--project-name' in compose
        assert 'infodengue-staging' in compose
        assert 'containers/compose-staging.yaml' in compose
        assert '--env-file' in compose and '.envs/.env' in compose
        assert len(compose_commands) >= 1


def test_publication_requires_explicit_pipeline_database_url(tmp_path):
    """The default development database cannot authorize publication."""
    settings = configured_settings(tmp_path)
    settings.__pydantic_fields_set__.discard('database_url')
    with pytest.raises(ValueError, match='pipeline database URL'):
        PublicationCoordinator(None, settings)._configuration()  # type: ignore[arg-type]


def test_unpinned_scientific_revision_fails_closed(tmp_path, monkeypatch):
    """The coordinator rejects an upstream checkout at another revision."""
    settings = configured_settings(tmp_path)
    monkeypatch.setattr(
        publication_coordinator.subprocess,
        'run',
        lambda *_args, **_kwargs: CompletedProcess(
            args=['git'], returncode=0, stdout='not-the-pinned-revision\n'
        ),
    )
    with pytest.raises(ValueError, match='not the pinned revision'):
        PublicationCoordinator(None, settings)._configuration()  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('stage', 'evidence', 'message'),
    [
        (
            'archive',
            {'path': '/missing/archive.tar.gz', 'sha256': 'wrong'},
            'archive evidence changed',
        ),
        ('generate_maps', {'count': 56}, 'generation attempt is missing'),
        (
            'generate_maps',
            {'attempt': 1, 'sha256': {}},
            'generated map files changed',
        ),
        (
            'publish_maps',
            {'sha256': {'country/incidence_Nacional_dengue.png': 'bad'}},
            'published map names differ from generated map evidence',
        ),
    ],
)
def test_changed_completed_stage_evidence_requires_reconciliation(
    tmp_path, stage, evidence, message
):
    """Retries stop when archive or map evidence no longer verifies."""
    settings = configured_settings(tmp_path)
    runtime = settings.analysis_publication_runtime_root
    archive = settings.analysis_publication_archive_root
    assert runtime is not None and archive is not None
    archive.mkdir()
    publication = SimpleNamespace(
        publication_id=uuid4(),
        epiweek=202645,
        completed_stages=[stage],
        evidence={stage: evidence},
    )
    with pytest.raises(
        publication_coordinator.PublicationReconciliationRequired,
        match=message,
    ):
        PublicationCoordinator(None, settings)._verify_completed_stages(
            publication,
            tmp_path / 'output',
            archive,
            runtime,
            'postgresql+psycopg://reader@scientific.test/science_test',
        )  # type: ignore[arg-type]


def test_interrupted_command_stops_its_process_group(tmp_path, monkeypatch):
    """Interruption cleanup also reaps commands before propagating signals."""
    calls = 0

    class Process:
        pid = 123456
        returncode = None

        def communicate(self, timeout=None):
            nonlocal calls
            calls += 1
            if timeout is not None:
                raise KeyboardInterrupt
            return b'', None

    monkeypatch.setattr(
        publication_coordinator.subprocess,
        'Popen',
        lambda *_args, **_kwargs: Process(),
    )
    monkeypatch.setattr(
        publication_coordinator.os,
        'killpg',
        lambda *_args: (_ for _ in ()).throw(ProcessLookupError()),
    )
    with pytest.raises(KeyboardInterrupt):
        run_command(['fake'], tmp_path, {}, 2)
    assert calls == 2


@pytest.mark.parametrize(
    'evidence',
    [
        {'exit_code': 1, 'week': 202645, 'target': 'dev'},
        {'exit_code': 0, 'week': 202645, 'target': 'prod'},
    ],
)
def test_completed_runtime_evidence_is_fenced_on_retry(tmp_path, evidence):
    """A retry cannot trust runtime evidence for a different week or target."""
    settings = configured_settings(tmp_path)
    runtime = settings.analysis_publication_runtime_root
    archive = settings.analysis_publication_archive_root
    assert runtime is not None and archive is not None
    archive.mkdir()
    publication = SimpleNamespace(
        publication_id=uuid4(),
        epiweek=202645,
        completed_stages=['refresh_runtime'],
        evidence={'refresh_runtime': evidence},
    )
    with pytest.raises(
        publication_coordinator.PublicationReconciliationRequired,
        match='runtime evidence does not match',
    ):
        PublicationCoordinator(None, settings)._verify_completed_stages(
            publication,
            tmp_path / 'output',
            archive,
            runtime,
            'postgresql+psycopg://reader@scientific.test/science_test',
        )  # type: ignore[arg-type]


def test_bounded_process_runner_success_failure_and_timeout(tmp_path):
    """The command helper reports failures and kills timed out jobs."""
    run_command([sys.executable, '-c', 'print("ok")'], tmp_path, {}, 2)
    with pytest.raises(RuntimeError, match='exited 3'):
        run_command(
            [sys.executable, '-c', 'raise SystemExit(3)'], tmp_path, {}, 2
        )
    with pytest.raises(RuntimeError, match='timed out'):
        run_command(
            [sys.executable, '-c', 'import time; time.sleep(2)'],
            tmp_path,
            {},
            0.1,
        )  # type: ignore[arg-type]


def test_archive_is_real_validated_and_idempotently_reused(tmp_path):
    """Archive members preserve the historical YYYYWW directory layout."""
    output = tmp_path / 'output'
    week_dir = output / 'alertas' / '202645'
    week_dir.mkdir(parents=True)
    for state in STATES:
        (week_dir / f'ale-{state}-202645.RData').write_bytes(state.encode())
    archive_root = tmp_path / 'archive'
    archive_root.mkdir()
    coordinator = PublicationCoordinator(None, Settings(_env_file=None))  # type: ignore[arg-type]

    first = coordinator._archive(output, archive_root, '202645')
    assert (
        stat.S_IMODE((archive_root / 'alertas_202645.tar.gz').stat().st_mode)
        == 0o640
    )
    with tarfile.open(
        archive_root / 'alertas_202645.tar.gz', 'r:gz'
    ) as archive:
        assert len(archive.getmembers()) == 28
        assert any(
            member.isdir() and member.name in ('202645', '202645/')
            for member in archive.getmembers()
        )
        assert {
            Path(member.name).name
            for member in archive.getmembers()
            if member.isfile()
        } == {f'ale-{state}-202645.RData' for state in STATES}
    second = coordinator._archive(output, archive_root, '202645')
    assert first['sha256'] == second['sha256']
    assert second['reused'] is True


def test_conflicting_archive_is_rejected_without_replacement(tmp_path):
    """Existing historical archive content is never overwritten."""
    output = tmp_path / 'output'
    week_dir = output / 'alertas' / '202645'
    week_dir.mkdir(parents=True)
    for state in STATES:
        (week_dir / f'ale-{state}-202645.RData').write_bytes(state.encode())
    archive_root = tmp_path / 'archive'
    archive_root.mkdir()
    target = archive_root / 'alertas_202645.tar.gz'
    target.write_bytes(b'pre-existing historical content')
    before = target.read_bytes()
    coordinator = PublicationCoordinator(None, Settings(_env_file=None))  # type: ignore[arg-type]
    with pytest.raises((tarfile.ReadError, ValueError)):
        coordinator._archive(output, archive_root, '202645')
    assert target.read_bytes() == before


def test_concurrent_archive_creation_cannot_replace_conflicting_target(
    tmp_path, monkeypatch
):
    """The atomic no-overwrite publication rejects a racing archive."""
    output = tmp_path / 'output'
    state_dir = output / 'alertas' / '202645'
    state_dir.mkdir(parents=True)
    for state in STATES:
        (state_dir / f'ale-{state}-202645.RData').write_bytes(state.encode())
    archive_root = tmp_path / 'archive'
    archive_root.mkdir()
    target = archive_root / 'alertas_202645.tar.gz'

    def race(_source, destination):
        destination.write_bytes(b'concurrent conflicting archive')
        raise FileExistsError(destination)

    monkeypatch.setattr(publication_coordinator.os, 'link', race)
    with pytest.raises(tarfile.ReadError):
        PublicationCoordinator(None, Settings(_env_file=None))._archive(
            output, archive_root, '202645'
        )  # type: ignore[arg-type]
    assert target.read_bytes() == b'concurrent conflicting archive'


def test_map_validation_checks_expected_names_contents_and_hashes(tmp_path):
    """Map generation validation checks two national and 54 state PNGs."""
    root = tmp_path / 'maps'
    for disease in ('dengue', 'chikungunya'):
        path = root / 'country' / f'incidence_Nacional_{disease}.png'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'png payload')
        for state in STATES:
            path = root / 'state' / f'incidence_{state}_{disease}.png'
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f'{state}-{disease}'.encode())
    maps = PublicationCoordinator(None, Settings(_env_file=None))._map_files(
        root
    )  # type: ignore[arg-type]
    assert len(maps) == 56
    assert all(path.stat().st_size for path in maps.values())
    (root / 'state' / 'incidence_AC_dengue.png').write_bytes(b'')
    with pytest.raises(ValueError, match='unsafe or empty'):
        PublicationCoordinator(None, Settings(_env_file=None))._map_files(root)  # type: ignore[arg-type]


def test_map_publication_layout_keeps_unrelated_files(tmp_path):
    """Coordinator destination naming maps source hashes one to one."""
    root = tmp_path / 'maps'
    for disease in ('dengue', 'chikungunya'):
        path = root / 'country' / f'incidence_Nacional_{disease}.png'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'national')
        for state in STATES:
            path = root / 'state' / f'incidence_{state}_{disease}.png'
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f'{state}-{disease}'.encode())
    destination = (
        tmp_path / 'AlertaDengue' / 'static' / 'img' / 'incidence_maps'
    )
    unrelated = destination / 'incidence_AC_zika.png'
    unrelated.parent.mkdir(parents=True)
    unrelated.write_bytes(b'keep')
    before = unrelated.read_bytes()
    files = PublicationCoordinator(None, Settings(_env_file=None))._map_files(
        root
    )  # type: ignore[arg-type]
    hashes = PublicationCoordinator(
        None, Settings(_env_file=None)
    )._publish_maps(files, destination)  # type: ignore[arg-type]
    assert len(hashes) == 56
    assert unrelated.read_bytes() == before
    assert (
        destination / 'country' / 'incidence_Nacional_dengue.png'
    ).read_bytes() == b'national'
    assert (
        stat.S_IMODE(
            (destination / 'country' / 'incidence_Nacional_dengue.png')
            .stat()
            .st_mode
        )
        == 0o644
    )


@pytest.mark.parametrize(
    'failure', [None, 'sql', 'maps', 'publish_maps', 'refresh']
)
def test_coordinator_runs_bounded_stages_and_blocks_confirmation_on_failure(
    sessions,
    work_factory,
    completed_event,
    tmp_path,
    monkeypatch,
    failure,
):
    """One host invocation runs one job and confirms only after all stages."""
    analysis_id = build_success(
        sessions, work_factory, completed_event, tmp_path
    )
    runtime = tmp_path / 'runtime'
    (runtime / 'scripts').mkdir(parents=True)
    (runtime / 'scripts' / 'refresh_runtime.sh').write_text('#!/bin/sh\n')
    (runtime / '.envs').mkdir()
    (runtime / '.envs' / '.env').write_text('ENV=dev\n')
    (runtime / '.makim.yaml').write_text('groups: {}\n')
    (runtime / 'AlertaDengue' / 'static' / 'img').mkdir(parents=True)
    science = tmp_path / 'science'
    (science / 'scripts').mkdir(parents=True)
    (science / 'scripts' / 'load_alertas.py').write_text('')
    settings = Settings(
        _env_file=None,
        environment='dev',
        database_url=(
            'postgresql+psycopg://pipeline:pipeline@pipeline.test:5432/pipeline_test'
        ),
        analysis_publication_enabled=True,
        analysis_publication_runtime='alertadengueanalise',
        analysis_publication_conda_executable=Path('/usr/bin/true'),
        analysis_publication_database_url=(
            'postgresql+psycopg://publisher:secret@scientific.test:5432/science_test'
        ),
        analysis_database_url=(
            'postgresql+psycopg://reader:secret@scientific.test:5432/science_test'
        ),
        analysis_publication_archive_root=tmp_path / 'archive',
        analysis_publication_runtime_root=runtime,
        analysis_publication_science_root=science,
        analysis_publication_target='dev',
        analysis_image=f'analysis:test@sha256:{"a" * 64}',
        analysis_initial_epiweek=202645,
        analysis_max_epiweek=202645,
        analysis_output_root=tmp_path,
    )
    with sessions.begin() as session:
        analysis = session.get(AnalysisJobRow, analysis_id)
        assert analysis is not None
        analysis.image = settings.analysis_image

    class Probe:
        def __init__(self, username):
            self.username = username

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, *_args):
            return self

        def one(self):
            return (
                '10.1.0.4',
                '5432',
                'science_test',
                '17000',
                '1798848000.0',
                self.username,
            )

    class Engine:
        def __init__(self, url):
            self.username = url.username

        def connect(self):
            return Probe(self.username)

        def dispose(self):
            pass

    monkeypatch.setattr(
        publication_coordinator,
        'create_engine',
        lambda url, **_kwargs: Engine(publication_coordinator.make_url(url)),
    )

    def fake_subprocess_run(command, **_kwargs):
        if 'rev-parse' in command:
            stdout = '78114fbd497e3b447c942590361a860ea5fa241f\n'
        elif 'compose' in command:
            stdout = (
                json.dumps(
                    [
                        '10.1.0.4',
                        '5432',
                        'science_test',
                        '17000',
                        '1798848000.0',
                    ]
                )
                + '\n'
            )
        else:
            stdout = '/env/alertadengueanalise\n'
        return CompletedProcess(
            args=command, returncode=0, stdout=stdout, stderr=''
        )

    monkeypatch.setattr(
        publication_coordinator.subprocess, 'run', fake_subprocess_run
    )
    confirmed = []
    monkeypatch.setattr(
        publication_coordinator,
        'confirm_automatic',
        lambda *args, **kwargs: confirmed.append((args, kwargs)) or True,
    )
    monkeypatch.setattr(
        publication_coordinator, 'validate_persisted_week', lambda *_args: None
    )
    calls = []

    failure_injected = False

    def runner(command, _cwd, env, _timeout):
        nonlocal failure_injected
        calls.append(command)
        if command[1].startswith('pipeline.'):
            assert env['ALERTA_DB_HOST'] == 'scientific.test'
            assert env['ALERTA_DB_USER'] == 'publisher'
            assert env['CONDA_EXE'] == '/usr/bin/true'
            assert 'DB_HOST' not in env
            assert 'PGHOST' not in env
        if (
            command[1] == 'pipeline.load-alertas'
            and failure == 'sql'
            and not failure_injected
        ):
            failure_injected = True
            raise RuntimeError('SQL load failed')
        if (
            command[1] == 'pipeline.maps-state'
            and failure == 'maps'
            and not failure_injected
        ):
            failure_injected = True
            raise RuntimeError('map command failed')
        if (
            command[1] == 'deployment.refresh-runtime'
            and failure == 'refresh'
            and not failure_injected
        ):
            failure_injected = True
            raise RuntimeError('runtime refresh failed')
        if command[1] in ('pipeline.maps-br', 'pipeline.maps-state'):
            destination = Path(command[command.index('--output-dir') + 1])
            destination.mkdir(parents=True, exist_ok=True)
            if command[1] == 'pipeline.maps-br':
                for disease in ('dengue', 'chikungunya'):
                    (
                        destination / f'incidence_Nacional_{disease}.png'
                    ).write_bytes(b'national')
            else:
                for state in STATES:
                    for disease in ('dengue', 'chikungunya'):
                        (
                            destination / f'incidence_{state}_{disease}.png'
                        ).write_bytes(b'state')

    coordinator = PublicationCoordinator(sessions, settings, runner=runner)
    publish_calls = 0
    original_publish = coordinator._publish_maps

    def publish_once_then_resume(files, destination):
        nonlocal publish_calls
        publish_calls += 1
        if failure == 'publish_maps' and publish_calls == 1:
            raise RuntimeError('map publication failed')
        return original_publish(files, destination)

    monkeypatch.setattr(coordinator, '_publish_maps', publish_once_then_resume)
    if failure:
        expected_error = {
            'sql': 'SQL load failed',
            'maps': 'map command failed',
            'publish_maps': 'map publication failed',
            'refresh': 'runtime refresh failed',
        }[failure]
        with pytest.raises(RuntimeError, match=expected_error):
            coordinator.run_one()
    else:
        publication_id = coordinator.run_one()
        assert publication_id is not None
        assert len(confirmed) == 1
        assert len(calls) == 4
        with sessions() as session:
            publication = session.get(
                AnalysisPublicationJobRow, publication_id
            )
            assert publication is not None
            assert publication.analysis_job_id == analysis_id
            assert (
                publication.current_stage is AnalysisPublicationStage.CONFIRM
            )
            assert publication.completed_stages == [
                AnalysisPublicationStage.VALIDATE.value,
                AnalysisPublicationStage.LOAD_SQL.value,
                AnalysisPublicationStage.ARCHIVE.value,
                AnalysisPublicationStage.GENERATE_MAPS.value,
                AnalysisPublicationStage.PUBLISH_MAPS.value,
                AnalysisPublicationStage.REFRESH_RUNTIME.value,
            ]
            assert publication.evidence['destinations']['archive_root'] == str(
                settings.analysis_publication_archive_root.resolve()
            )
    if failure:
        assert not confirmed
        with sessions() as session:
            rows = session.query(AnalysisPublicationJobRow).all()
            assert len(rows) == 1
            expected_status = (
                AnalysisPublicationStatus.FAILED
                if failure == 'maps'
                else AnalysisPublicationStatus.RECONCILIATION_REQUIRED
            )
            assert rows[0].status is expected_status
            publication_id = rows[0].publication_id
        if failure == 'sql':
            with pytest.raises(ValueError, match='guarded publication retry'):
                coordinator.run_one(
                    retry_id=publication_id, expected_attempt=1
                )
        retry_options = (
            {'reconciled': True, 'execution_confirmed_stopped': True}
            if failure in ('publish_maps', 'refresh')
            else {'reconciled': True}
            if failure == 'sql'
            else {}
        )
        assert (
            coordinator.run_one(
                retry_id=publication_id,
                expected_attempt=1,
                **retry_options,
            )
            == publication_id
        )
        assert len(confirmed) == 1
        with sessions() as session:
            row = session.get(AnalysisPublicationJobRow, publication_id)
            assert row is not None
            assert row.attempts == 2
            assert row.current_stage is AnalysisPublicationStage.CONFIRM
            if failure in ('publish_maps', 'refresh'):
                assert row.evidence['generate_maps']['attempt'] == 1
        assert sum(
            command[1] == 'pipeline.load-alertas' for command in calls
        ) == (2 if failure == 'sql' else 1)
    else:
        lock_path = runtime / '.analysis-publication.lock'
        with lock_path.open('a') as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert coordinator.run_one() is None
