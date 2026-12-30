"""In-container command, secret environment and artifact contract tests."""

import signal
import subprocess
import threading

from contextlib import contextmanager
from pathlib import Path
from subprocess import TimeoutExpired
from uuid import uuid4

import pytest

from infodengue_pipeline.analysis.runner import (
    AnalysisInterrupted,
    AnalysisLoadLockTimeout,
    InContainerAnalysisRunner,
    _analysis_load_lock,
    _database_lock_key,
    _stop_process_group,
    analysis_argv,
    run_scientific_process,
    validate_outputs,
)
from infodengue_pipeline.config import Settings
from infodengue_pipeline.models import AnalysisJobRequest, Coverage, Epiweek


def request(
    coverage: Coverage = Coverage.MG, load: bool = False
) -> AnalysisJobRequest:
    """Build one valid state or national runner request."""
    return AnalysisJobRequest(
        uuid4(), coverage, Epiweek.parse(202639), 'fingerprint', 3, load
    )


def write_contract_outputs(root: Path, week: str = '202639') -> None:
    """Create non-empty current-run artifacts required by the contract."""
    state = root / 'alertas' / week
    br = root / 'alertas' / 'BR'
    sql = root / 'sql'
    state.mkdir(parents=True)
    br.mkdir(parents=True)
    sql.mkdir(parents=True)
    (state / 'ale-MG-202639.RData').write_bytes(b'state')
    (br / 'ale-BR-202639.RData').write_bytes(b'br')
    (sql / 'output_dengue.sql').write_bytes(b'sql')
    (sql / 'output_chik.sql').write_bytes(b'sql')


def test_argv_maps_br_and_state_scope_without_shell() -> None:
    """Direct args use the finite public entrypoint and safe defaults."""
    state_args = analysis_argv(request())
    national_args = analysis_argv(request(Coverage.BR))
    assert 'MG' in state_args
    assert 'ALL' in national_args
    assert state_args[-10:] == [
        'makim',
        'pipeline.refresh-alertas-job',
        '--week',
        '202639',
        '--states',
        'MG',
        '--cores',
        '3',
        '--load',
        'false',
    ]
    assert state_args[-2:] == ['--load', 'false']
    assert 'sh' not in state_args
    assert 'docker' not in state_args
    assert analysis_argv(request(load=True))[-2:] == ['--load', 'true']


def test_output_validation_requires_contract_artifacts_and_load_maps(
    tmp_path: Path,
) -> None:
    """Empty or missing current-run outputs fail; maps depend on load."""
    no_load = request()
    write_contract_outputs(tmp_path)
    validate_outputs(tmp_path, no_load)
    loaded = request(load=True)
    with pytest.raises(ValueError, match='incidence map'):
        validate_outputs(tmp_path, loaded)
    map_path = tmp_path / 'incidence_maps' / 'map.png'
    map_path.parent.mkdir()
    map_path.write_bytes(b'png')
    validate_outputs(tmp_path, loaded)


def test_output_validation_requires_selected_state_artifact(
    tmp_path: Path,
) -> None:
    """An unrelated state's RData cannot satisfy a state job."""
    write_contract_outputs(tmp_path)
    (tmp_path / 'alertas' / '202639' / 'ale-MG-202639.RData').unlink()
    (tmp_path / 'alertas' / '202639' / 'ale-RJ-202639.RData').write_bytes(
        b'state'
    )
    with pytest.raises(ValueError, match='state RData'):
        validate_outputs(tmp_path, request())


@pytest.mark.parametrize(
    ('filename', 'contents'),
    [
        ('output_dengue.sql', None),
        ('output_chik.sql', None),
        ('output_chik.sql', b''),
    ],
    ids=['missing-dengue', 'missing-chik', 'empty-chik'],
)
def test_output_validation_requires_nonempty_dengue_and_chik_sql(
    tmp_path: Path, filename: str, contents: bytes | None
) -> None:
    """Both required SQL outputs must exist and contain data."""
    write_contract_outputs(tmp_path)
    sql_path = tmp_path / 'sql' / filename
    if contents is None:
        sql_path.unlink()
    else:
        sql_path.write_bytes(contents)
    with pytest.raises(ValueError, match=filename):
        validate_outputs(tmp_path, request())


def test_output_validation_does_not_require_zika_sql(tmp_path: Path) -> None:
    """The public finite-job contract requires dengue and chik only."""
    write_contract_outputs(tmp_path)
    assert not (tmp_path / 'sql' / 'output_zika.sql').exists()
    validate_outputs(tmp_path, request())


def test_zika_sql_alone_does_not_satisfy_required_sql_outputs(
    tmp_path: Path,
) -> None:
    """Optional Zika SQL cannot replace the mandatory pair."""
    write_contract_outputs(tmp_path)
    (tmp_path / 'sql' / 'output_dengue.sql').unlink()
    (tmp_path / 'sql' / 'output_chik.sql').unlink()
    (tmp_path / 'sql' / 'output_zika.sql').write_bytes(b'sql')
    with pytest.raises(
        ValueError, match=r'output_dengue.sql.*output_chik.sql'
    ):
        validate_outputs(tmp_path, request())


def test_runner_passes_secrets_only_in_environment_and_checks_outputs(
    monkeypatch, tmp_path: Path, caplog
) -> None:
    """Password never appears in argv and successful exit validates outputs."""
    settings = Settings(
        _env_file=None,
        analysis_image='analysis:test',
        analysis_output_root=tmp_path / 'outputs',
        analysis_database_url=(
            'postgresql+psycopg://user:secret%40pass@db.example:5433/alerta'
        ),
    )
    seen = {}

    def fake_run(args, env, _log_path, _timeout):
        seen['args'] = args
        seen['env'] = env
        write_contract_outputs(settings.analysis_output_root / str(job.job_id))
        return 0

    job = request()
    job = job.__class__(
        job.job_id,
        job.coverage,
        job.epiweek,
        job.input_fingerprint,
        job.cores,
        job.load,
        image='analysis:pinned',
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', fake_run
    )
    result = InContainerAnalysisRunner(settings).run(job)
    assert result.succeeded
    assert 'secret@pass' not in ' '.join(seen['args'])
    assert 'ALERTA_DB_PASSWORD' not in seen['args']
    assert seen['env']['ALERTA_DB_PASSWORD'] == 'secret@pass'
    assert seen['env']['ALERTA_DB_HOST'] == 'db.example'
    assert 'analysis:pinned' not in seen['args']
    assert seen['env']['ALERTA_OUT_DIR'] == str(result.output_dir)
    assert seen['env']['ALERTA_JOB_ID'] == str(job.job_id)
    assert seen['env']['ALERTA_INPUT_FINGERPRINT'] == 'fingerprint'
    assert 'secret@pass' not in caplog.text
    runner_log = result.output_dir / 'pipeline-runner.log'
    assert (
        not runner_log.exists() or 'secret@pass' not in runner_log.read_text()
    )


def test_runner_does_not_decode_database_password_twice(
    monkeypatch, tmp_path: Path
) -> None:
    """A literal percent escape in a decoded password remains unchanged."""
    settings = Settings(
        _env_file=None,
        analysis_image='analysis:test',
        analysis_output_root=tmp_path / 'outputs',
        analysis_database_url=(
            'postgresql+psycopg://user:abc%2540def@db.example/alerta'
        ),
    )
    seen: dict[str, object] = {}

    def fake_run(_args, env, _log_path, _timeout):
        seen['env'] = env
        write_contract_outputs(settings.analysis_output_root / str(job.job_id))
        return 0

    job = request()
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', fake_run
    )
    assert InContainerAnalysisRunner(settings).run(job).succeeded
    assert seen['env']['ALERTA_DB_PASSWORD'] == 'abc%40def'


def test_runner_contains_output_path_and_handles_nonzero_or_timeout(
    monkeypatch, tmp_path: Path
) -> None:
    """Output paths stay below root and process failure is authoritative."""
    root = tmp_path / 'out'
    settings = Settings(
        _env_file=None,
        analysis_image='analysis:test',
        analysis_output_root=root,
        analysis_database_url='postgresql://u:p@localhost/db',
    )
    job = request()
    outside = job.__class__(
        job.job_id,
        job.coverage,
        job.epiweek,
        job.input_fingerprint,
        job.cores,
        job.load,
        tmp_path / '..' / 'outside',
    )

    def unexpected(_args, _env, _log_path, _timeout):
        raise AssertionError('runner invoked outside output root')

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process',
        unexpected,
    )
    with pytest.raises(ValueError, match='escapes configured root'):
        InContainerAnalysisRunner(settings).run(outside)

    def fail(_args, _env, _log_path, _timeout):
        return 7

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', fail
    )
    result = InContainerAnalysisRunner(settings).run(job)
    assert not result.succeeded
    assert result.exit_code == 7

    def timeout(_args, _env, _log_path, _timeout):
        raise TimeoutExpired('makim', 1)

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process',
        timeout,
    )
    result = InContainerAnalysisRunner(settings).run(job)
    assert not result.succeeded
    assert result.exit_code == 124


def test_timeout_kills_scientific_process_group(
    monkeypatch, tmp_path: Path
) -> None:
    """A timed out Makim launcher cannot leave R descendants running."""
    seen: list[object] = []

    class FakeProcess:
        pid = 321
        done = False

        def poll(self):
            return -9 if self.done else None

        def wait(self, timeout=None):
            seen.append(timeout)
            if timeout is not None:
                raise TimeoutExpired('makim', timeout)
            self.done = True
            return -9

    def fake_popen(_args, **kwargs):
        assert kwargs['start_new_session'] is True
        return FakeProcess()

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.subprocess.Popen', fake_popen
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.os.killpg',
        lambda pid, sig: seen.append((pid, sig)),
    )
    clock_values = iter([0, 0, 0, 11])
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.time.monotonic',
        lambda: next(clock_values),
    )
    group_checks = iter([True])
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner._process_group_exists',
        lambda _pid: next(group_checks),
    )
    with pytest.raises(TimeoutExpired):
        run_scientific_process(
            analysis_argv(request()), {}, tmp_path / 'log', 5
        )
    assert seen == [
        5,
        (321, signal.SIGTERM),
        0.1,
        (321, signal.SIGKILL),
        None,
    ]


def test_cleanup_signals_survivor_group_after_leader_exits(
    monkeypatch,
) -> None:
    """An exited launcher does not hide surviving descendants in its group."""
    seen: list[tuple[int, int]] = []

    class ExitedLeader:
        pid = 654

        def poll(self):
            return 0

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.os.killpg',
        lambda pid, sig: seen.append((pid, sig)),
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner._process_group_exists',
        lambda _pid: False,
    )
    _stop_process_group(ExitedLeader())
    assert seen == [(654, signal.SIGTERM)]


def test_repeated_sigterm_cannot_leave_live_scientific_descendant(
    tmp_path: Path,
) -> None:
    """Cleanup survives repeated signals and kills a TERM-ignoring child."""
    import os
    import sys
    import time

    ready_path = tmp_path / 'descendant-ready'
    cleanup_path = tmp_path / 'cleanup-started'
    log_path = tmp_path / 'scientific.log'
    child_code = (
        'import os, signal, sys, time; '
        'signal.signal(signal.SIGTERM, signal.SIG_IGN); '
        'open(sys.argv[1], "w").write(str(os.getpid())); '
        'time.sleep(120)'
    )
    leader_code = """
import os
import subprocess
import sys
import time

subprocess.Popen([sys.executable, '-c', sys.argv[1], sys.argv[2]])
deadline = time.monotonic() + 5
while not os.path.exists(sys.argv[2]) and time.monotonic() < deadline:
    time.sleep(0.01)
"""
    supervisor_code = """
import pathlib
import subprocess
import sys

from infodengue_pipeline.analysis import runner

cleanup_path, ready_path, log_path, child_code, leader_code = sys.argv[1:]
stop = runner._stop_process_group

def observed_stop(process):
    pathlib.Path(cleanup_path).touch()
    stop(process)

runner._stop_process_group = observed_stop
runner.run_scientific_process(
    [sys.executable, '-c', leader_code, child_code, ready_path],
    {},
    pathlib.Path(log_path),
    30,
)
"""
    supervisor = subprocess.Popen(
        [
            sys.executable,
            '-c',
            supervisor_code,
            str(cleanup_path),
            str(ready_path),
            str(log_path),
            child_code,
            leader_code,
        ],
        start_new_session=True,
    )
    descendant_pid = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if cleanup_path.exists() and ready_path.exists():
                descendant_pid = int(ready_path.read_text(encoding='utf-8'))
                break
            time.sleep(0.01)
        assert descendant_pid is not None, 'scientific cleanup did not start'

        for _ in range(2):
            try:
                os.kill(supervisor.pid, signal.SIGTERM)
            except ProcessLookupError:
                break
            time.sleep(0.05)

        assert supervisor.wait(timeout=15) == 0
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                with open(
                    f'/proc/{descendant_pid}/stat', encoding='utf-8'
                ) as process_stat:
                    if process_stat.read().split()[2] == 'Z':
                        break
            except FileNotFoundError:
                break
            time.sleep(0.02)
        else:
            pytest.fail(
                'SIGTERM-ignoring scientific descendant remained alive'
            )
    finally:
        if supervisor.poll() is None:
            supervisor.kill()
            supervisor.wait(timeout=5)
        if descendant_pid is not None:
            try:
                os.kill(descendant_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_scientific_process_normal_completion(tmp_path: Path) -> None:
    """A normally completed process is reaped and leaves its log file."""
    import sys

    log_path = tmp_path / 'normal.log'
    exit_code = run_scientific_process(
        [sys.executable, '-c', "print('done')"],
        {},
        log_path,
        5,
    )
    assert exit_code == 0
    assert 'done' in log_path.read_text(encoding='utf-8')


def test_termination_signal_cleans_up_process_group(
    tmp_path: Path,
) -> None:
    """SIGTERM interrupts the task only after its child tree is reaped."""
    import os
    import sys

    timer = threading.Timer(0.2, lambda: os.kill(os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        with pytest.raises(AnalysisInterrupted):
            run_scientific_process(
                [sys.executable, '-c', 'import time; time.sleep(60)'],
                os.environ.copy(),
                tmp_path / 'interrupted.log',
                60,
            )
    finally:
        timer.cancel()
        timer.join(timeout=2)
    assert (tmp_path / 'interrupted.log').is_file()


def test_analysis_runner_does_not_fall_back_to_source_database(
    monkeypatch, tmp_path: Path
) -> None:
    """Source-only settings cannot start the scientific process."""
    settings = Settings(
        _env_file=None,
        alerta_source_database_url='postgresql://readonly:secret@db/source',
        analysis_output_root=tmp_path / 'outputs',
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process',
        lambda *_args: pytest.fail('scientific process started'),
    )
    with pytest.raises(ValueError, match='analysis database URL'):
        InContainerAnalysisRunner(settings).run(request())


def test_analysis_runner_rejects_incomplete_target_database(
    monkeypatch, tmp_path: Path
) -> None:
    """Analysis requires a host, database name, and user in its URL."""
    settings = Settings(
        _env_file=None,
        analysis_database_url='postgresql:///alerta',
        analysis_output_root=tmp_path / 'outputs',
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process',
        lambda *_args: pytest.fail('incomplete DB URL started analysis'),
    )
    with pytest.raises(
        ValueError, match='analysis database URL is incomplete'
    ):
        InContainerAnalysisRunner(settings).run(request())


def test_load_false_skips_advisory_lock(monkeypatch, tmp_path: Path) -> None:
    """Read-only scientific jobs do not serialize on the target database."""
    settings = Settings(
        _env_file=None,
        analysis_database_url='postgresql://user:pass@db/alerta',
        analysis_output_root=tmp_path / 'outputs',
    )
    job = request()
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner._analysis_load_lock',
        lambda *_args: pytest.fail('load=false acquired advisory lock'),
    )

    def success(_args, _env, _log, _timeout):
        write_contract_outputs(settings.analysis_output_root / str(job.job_id))
        return 0

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', success
    )
    assert InContainerAnalysisRunner(settings).run(job).succeeded


@pytest.mark.parametrize('outcome', ['success', 'failure', 'timeout'])
def test_load_lock_is_held_and_released_for_complete_execution(
    monkeypatch, tmp_path: Path, outcome: str
) -> None:
    """The load lock spans R, output validation, failure, and timeout."""
    settings = Settings(
        _env_file=None,
        environment='prod',
        analysis_load=True,
        analysis_database_url='postgresql://user:pass@db/alerta',
        analysis_output_root=tmp_path / 'outputs',
    )
    job = request(load=True)
    lifecycle: list[str] = []

    @contextmanager
    def fake_lock(_url, _timeout):
        lifecycle.append('acquired')
        try:
            yield
        finally:
            lifecycle.append('released')

    def process(_args, _env, _log, _timeout):
        assert lifecycle == ['acquired']
        if outcome == 'timeout':
            raise TimeoutExpired('makim', 1)
        if outcome == 'failure':
            return 7
        output = settings.analysis_output_root / str(job.job_id)
        write_contract_outputs(output)
        maps = output / 'incidence_maps'
        maps.mkdir()
        (maps / 'map.png').write_bytes(b'png')
        return 0

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner._analysis_load_lock', fake_lock
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', process
    )
    result = InContainerAnalysisRunner(settings).run(job)
    assert lifecycle == ['acquired', 'released']
    assert result.succeeded is (outcome == 'success')


def test_database_lock_uses_hash_and_unlocks_after_success_or_exception(
    monkeypatch,
) -> None:
    """The target name alone supplies a stable key and session unlock."""
    import infodengue_pipeline.analysis.runner as runner

    assert _database_lock_key('alerta') == _database_lock_key('alerta')
    assert _database_lock_key('alerta') != _database_lock_key('other')
    assert -(1 << 63) <= _database_lock_key('alerta') < (1 << 63)

    class Result:
        def scalar_one(self):
            return True

    class Connection:
        def __init__(self):
            self.statements = []

        def execute(self, statement, params):
            self.statements.append((str(statement), params))
            return Result()

        def commit(self):
            pass

        def close(self):
            pass

    class Engine:
        def __init__(self):
            self.connection = Connection()
            self.disposed = False

        def connect(self):
            return self.connection

        def dispose(self):
            self.disposed = True

    engine = Engine()
    monkeypatch.setattr(runner, 'create_engine', lambda *_a, **_k: engine)
    with _analysis_load_lock('postgresql://u:secret@host/alerta', 1):
        assert len(engine.connection.statements) == 1
        assert 'pg_try_advisory_lock' in engine.connection.statements[0][0]
    assert 'pg_advisory_unlock' in engine.connection.statements[-1][0]
    assert engine.disposed


def test_database_lock_unlocks_when_scientific_body_raises(
    monkeypatch,
) -> None:
    """The PostgreSQL session lock is explicitly released on process errors."""
    import infodengue_pipeline.analysis.runner as runner

    class Result:
        def scalar_one(self):
            return True

    class Connection:
        def __init__(self):
            self.statements: list[str] = []

        def execute(self, statement, _params):
            self.statements.append(str(statement))
            return Result()

        def commit(self):
            pass

        def close(self):
            pass

    class Engine:
        def __init__(self):
            self.connection = Connection()

        def connect(self):
            return self.connection

        def dispose(self):
            pass

    engine = Engine()
    monkeypatch.setattr(runner, 'create_engine', lambda *_a, **_k: engine)
    with pytest.raises(RuntimeError, match='scientific process failed'):
        with _analysis_load_lock('postgresql://u:p@host/alerta', 1):
            raise RuntimeError('scientific process failed')
    assert 'pg_advisory_unlock' in engine.connection.statements[-1]


def test_database_lock_times_out_after_bounded_wait(monkeypatch) -> None:
    """A busy database lock exits after its configured deadline."""
    import infodengue_pipeline.analysis.runner as runner

    state = {'closed': False, 'disposed': False}

    class Result:
        def scalar_one(self):
            return False

    class Connection:
        def execute(self, *_args):
            return Result()

        def commit(self):
            pass

        def close(self):
            state['closed'] = True

    class Engine:
        def connect(self):
            return Connection()

        def dispose(self):
            state['disposed'] = True

    ticks = iter((0.0, 2.0))
    monkeypatch.setattr(runner, 'create_engine', lambda *_a, **_k: Engine())
    monkeypatch.setattr(runner.time, 'monotonic', lambda: next(ticks))
    monkeypatch.setattr(runner.time, 'sleep', lambda _seconds: None)
    with pytest.raises(AnalysisLoadLockTimeout):
        with _analysis_load_lock('postgresql://u:p@host/alerta', 1):
            pytest.fail('busy lock should not be acquired')
    assert state == {'closed': True, 'disposed': True}


def test_database_lock_retries_after_brief_contention(monkeypatch) -> None:
    """A brief lock holder does not fail the job before its deadline."""
    import infodengue_pipeline.analysis.runner as runner

    outcomes = iter((False, True, True))

    class Result:
        def scalar_one(self):
            return next(outcomes)

    class Connection:
        def execute(self, *_args):
            return Result()

        def commit(self):
            pass

        def close(self):
            pass

    class Engine:
        def connect(self):
            return Connection()

        def dispose(self):
            pass

    sleeps: list[float] = []
    monkeypatch.setattr(runner, 'create_engine', lambda *_a, **_k: Engine())
    monkeypatch.setattr(runner.time, 'sleep', sleeps.append)
    with _analysis_load_lock('postgresql://u:p@host/alerta', 2):
        assert sleeps


def test_load_lock_timeout_fails_before_process(
    monkeypatch, tmp_path: Path
) -> None:
    """A busy mutating target fails cleanly without invoking R."""
    settings = Settings(
        _env_file=None,
        analysis_database_url='postgresql://user:pass@db/alerta',
        analysis_output_root=tmp_path / 'outputs',
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner._analysis_load_lock',
        lambda *_args: (_ for _ in ()).throw(AnalysisLoadLockTimeout()),
    )
    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process',
        lambda *_args: pytest.fail('R must not start after lock timeout'),
    )
    result = InContainerAnalysisRunner(settings).run(request(load=True))
    assert not result.succeeded
    assert result.exit_code == 75
    assert result.error == 'analysis database load lock timed out'


@pytest.mark.parametrize(
    ('failure', 'expected_error'),
    [
        (
            OSError('password=must-not-leak'),
            'OSError during analysis execution',
        ),
        (
            RuntimeError('password=must-not-leak'),
            'RuntimeError during analysis execution',
        ),
    ],
)
def test_runner_sanitizes_execution_errors(
    monkeypatch, tmp_path: Path, failure: Exception, expected_error: str
) -> None:
    """Execution exception text cannot leak into job state or the log."""
    settings = Settings(
        _env_file=None,
        analysis_database_url='postgresql://user:password@db/alerta',
        analysis_output_root=tmp_path / 'outputs',
    )

    def fail(*_args):
        raise failure

    monkeypatch.setattr(
        'infodengue_pipeline.analysis.runner.run_scientific_process', fail
    )
    result = InContainerAnalysisRunner(settings).run(request())
    assert result.error == expected_error
    assert 'must-not-leak' not in (result.error or '')
    runner_log = result.output_dir / 'pipeline-runner.log'
    assert (
        not runner_log.exists()
        or 'must-not-leak' not in runner_log.read_text()
    )


def test_load_lock_url_requires_database_name() -> None:
    """The lock cannot silently collapse targets without database names."""
    with pytest.raises(ValueError, match='no database name'):
        with _analysis_load_lock('postgresql://user:pass@db', 1):
            pytest.fail('database name is required')
