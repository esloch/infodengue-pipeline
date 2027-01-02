"""Host-side execution of one validated automatic publication at a time."""

from __future__ import annotations

import fcntl
import hashlib
import os
import shutil
import stat
import subprocess  # nosec B404
import tarfile
import tempfile

from collections.abc import Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import Callable
from uuid import UUID

from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from infodengue_pipeline.config import Settings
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
    Epiweek,
    WorkflowStatus,
)
from infodengue_pipeline.production.confirm_publication import (
    confirm_automatic,
    sha256_file,
    source_artifact_hashes,
    validate_persisted_week,
)
from infodengue_pipeline.production.publication_jobs import (
    AnalysisPublicationJobs,
)
from infodengue_pipeline.production.validate import valid_analysis_image

CommandRunner = Callable[[list[str], Path, dict[str, str], int], None]


class PublicationReconciliationRequired(RuntimeError):
    """A previously completed external stage no longer matches its proof."""


def run_command(
    command: list[str], cwd: Path, env: dict[str, str], timeout: int
) -> None:
    """Run a command in a bounded process group and clean up its children."""
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )  # nosec B603

    def stop_group() -> None:
        try:
            os.killpg(process.pid, 9)
        except ProcessLookupError:
            pass
        process.communicate()

    try:
        output, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        stop_group()
        raise RuntimeError(f'command timed out: {command[0]}') from None
    except BaseException:
        stop_group()
        raise
    if process.returncode:
        detail = (output or b'').decode(errors='replace')[-1000:]
        raise RuntimeError(
            f'{command[0]} exited {process.returncode}: {detail}'
        )


class PublicationCoordinator:
    """Validate and perform the ordered host-side publication stages."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        settings: Settings,
        *,
        runner: CommandRunner = run_command,
    ) -> None:
        self.sessions = sessions
        self.settings = settings
        self.runner = runner

    def _configuration(self) -> tuple[Path, Path, Path, str]:
        settings = self.settings
        if not settings.analysis_publication_enabled:
            raise ValueError('automatic analysis publication is disabled')
        if (
            settings.analysis_publication_runtime is None
            or settings.analysis_publication_conda_executable is None
            or settings.analysis_image is None
            or settings.analysis_publication_database_url is None
            or settings.analysis_database_url is None
            or settings.analysis_publication_archive_root is None
            or settings.analysis_publication_runtime_root is None
            or settings.analysis_publication_science_root is None
            or settings.analysis_publication_target is None
            or settings.analysis_initial_epiweek is None
            or settings.analysis_max_epiweek is None
        ):
            raise ValueError(
                'automatic publication configuration is incomplete'
            )
        if not valid_analysis_image(settings.analysis_image):
            raise ValueError('scientific image must be pinned by digest')
        if settings.analysis_publication_target != settings.environment:
            raise ValueError(
                'publication database/runtime environment mismatch'
            )
        root = settings.analysis_output_root
        archive = settings.analysis_publication_archive_root
        runtime = settings.analysis_publication_runtime_root
        science = settings.analysis_publication_science_root
        conda = settings.analysis_publication_conda_executable
        if root.is_symlink() or not root.is_dir():
            raise ValueError('authorized analysis output root is unavailable')
        if archive.is_symlink() or runtime.is_symlink():
            raise ValueError('publication destinations must not be symlinks')
        if (
            not runtime.is_dir()
            or not (runtime / 'scripts' / 'refresh_runtime.sh').is_file()
        ):
            raise ValueError(
                'configured AlertaDengue runtime checkout is invalid'
            )
        if (
            not (runtime / '.makim.yaml').is_file()
            or not (runtime / '.envs' / '.env').is_file()
        ):
            raise ValueError(
                'runtime checkout lacks explicit Makim environment'
            )
        if (
            not science.is_dir()
            or not (science / 'scripts' / 'load_alertas.py').is_file()
        ):
            raise ValueError('configured scientific checkout is invalid')
        if not conda.is_file() or not os.access(conda, os.X_OK):
            raise ValueError('configured Conda executable is unavailable')
        map_destination = runtime / 'static' / 'img' / 'incidence_maps'
        if any(
            path.is_symlink()
            for path in (
                runtime / 'static',
                runtime / 'static' / 'img',
                map_destination,
            )
        ):
            raise ValueError('runtime map destination must not use symlinks')
        git_binary = shutil.which('git')
        if git_binary is None:
            raise ValueError('git executable is unavailable')
        revision_result = subprocess.run(
            [git_binary, 'rev-parse', 'HEAD'],
            cwd=science,
            capture_output=True,
            text=True,
            check=True,
        )  # nosec B603
        revision = revision_result.stdout.strip()
        if revision != '78114fbd497e3b447c942590361a860ea5fa241f':
            raise ValueError(
                'scientific checkout revision is not the pinned revision'
            )
        try:
            environment = subprocess.run(
                [
                    str(conda),
                    'run',
                    '--no-capture-output',
                    '-n',
                    settings.analysis_publication_runtime,
                    'python',
                    '-c',
                    'import sys; print(sys.prefix)',
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=15,
            )  # nosec B603
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError(
                'configured scientific runtime is unavailable'
            ) from exc
        if not environment.stdout.strip():
            raise ValueError('configured scientific runtime is unavailable')
        publication_url = make_url(
            settings.analysis_publication_database_url.get_secret_value()
        )
        read_url = make_url(settings.analysis_database_url.get_secret_value())
        if not all(
            (
                publication_url.host,
                publication_url.database,
                publication_url.username,
                publication_url.password,
            )
        ):
            raise ValueError('publication database credentials are incomplete')
        if (
            publication_url.host != read_url.host
            or (publication_url.port or 5432) != (read_url.port or 5432)
            or publication_url.database != read_url.database
        ):
            raise ValueError(
                'publication and read-only database targets differ'
            )
        probe = create_engine(
            publication_url,
            pool_pre_ping=True,
            connect_args={'options': '-c default_transaction_read_only=on'},
        )
        try:
            with probe.connect() as connection:
                result = connection.execute(
                    text('SELECT current_database(), current_user')
                ).one()
                if (
                    result[0] != publication_url.database
                    or result[1] != publication_url.username
                ):
                    raise ValueError(
                        'publication database identity did not '
                        'match configuration'
                    )
        finally:
            probe.dispose()
        if not archive.exists():
            archive.mkdir(parents=True, mode=0o750)
        if not archive.is_dir():
            raise ValueError('archive destination is not a directory')
        return (
            root.resolve(),
            archive.resolve(),
            runtime.resolve(),
            settings.analysis_publication_target,
        )

    def _identity(
        self, publication_id: UUID
    ) -> tuple[
        AnalysisPublicationJobRow, AnalysisJobRow, Path, dict[str, str]
    ]:
        initial_week = self.settings.analysis_initial_epiweek
        max_week = self.settings.analysis_max_epiweek
        expected_image = self.settings.analysis_image
        if initial_week is None or max_week is None or expected_image is None:
            raise ValueError('publication authorization is incomplete')
        with self.sessions() as session:
            publication = session.get(
                AnalysisPublicationJobRow, publication_id
            )
            if publication is None:
                raise ValueError('publication job does not exist')
            analysis = session.scalar(
                select(AnalysisJobRow).where(
                    AnalysisJobRow.job_id == publication.analysis_job_id
                )
            )
            if analysis is None:
                raise ValueError('analysis job does not exist')
            workflow = session.get(WorkflowRow, analysis.workflow_id)
            if workflow is None:
                raise ValueError('publication workflow does not exist')
            repository = SqlWorkflowRepository(session)
            readiness = repository.get_for_update(
                workflow.coverage, Epiweek.parse(publication.epiweek)
            )
            cursor = repository.last_persisted_analysis_week(
                workflow.coverage,
                Epiweek.parse(initial_week),
            )
            next_week = (
                cursor.next()
                if cursor is not None
                else Epiweek.parse(initial_week)
            )
            if (
                publication.status is not AnalysisPublicationStatus.RUNNING
                or publication.analysis_job_id != analysis.job_id
                or publication.analysis_attempt != analysis.attempts
                or analysis.status is not AnalysisJobStatus.SUCCEEDED
                or analysis.load
                or analysis.input_fingerprint != publication.input_fingerprint
                or workflow.status is not WorkflowStatus.SUCCEEDED
                or workflow.queued_fingerprint != publication.input_fingerprint
                or readiness is None
                or not readiness.readiness.ready
                or readiness.readiness.input_fingerprint
                != publication.input_fingerprint
                or next_week != Epiweek.parse(publication.epiweek)
                or publication.epiweek > max_week
            ):
                raise ValueError(
                    'publication identity or authorization changed'
                )
            snapshot = (publication, analysis)
        root = self.settings.analysis_output_root.resolve(strict=True)
        output = Path(analysis.output_dir)
        hashes = source_artifact_hashes(
            output, root, Epiweek.parse(publication.epiweek)
        )
        if hashes != publication.evidence.get('preflight_source_sha256'):
            raise ValueError(
                'source artifact hashes changed after publication claim'
            )
        if analysis.image != expected_image:
            raise ValueError('analysis job image does not match pinned image')
        return snapshot[0], snapshot[1], output, hashes

    def _complete(
        self,
        jobs: AnalysisPublicationJobs,
        publication_id: UUID,
        attempt: int,
        stage: AnalysisPublicationStage,
        evidence: Mapping[str, object],
    ) -> None:
        if not jobs.complete_stage(
            publication_id,
            expected_attempt=attempt,
            stage=stage,
            evidence=dict(evidence),
        ):
            raise ValueError(f'publication stage was fenced: {stage.value}')

    def _archive(
        self, source: Path, archive_root: Path, week: str
    ) -> dict[str, object]:
        state_dir = source / 'alertas' / week
        expected = {
            f'ale-{state}-{week}.RData'
            for state in (
                'AC',
                'AL',
                'AP',
                'AM',
                'BA',
                'CE',
                'DF',
                'ES',
                'GO',
                'MA',
                'MT',
                'MS',
                'MG',
                'PA',
                'PB',
                'PR',
                'PE',
                'PI',
                'RJ',
                'RN',
                'RS',
                'RO',
                'RR',
                'SC',
                'SP',
                'SE',
                'TO',
            )
        }
        actual = {p.name for p in state_dir.iterdir() if p.is_file()}
        if actual != expected:
            raise ValueError(
                'archive input must contain exactly 27 state RData files'
            )
        target = archive_root / f'alertas_{week}.tar.gz'
        input_hashes = {
            name: sha256_file(state_dir / name) for name in sorted(expected)
        }
        if target.is_symlink():
            raise ValueError(
                'existing historical archive must not be a symlink'
            )
        if target.exists():
            with tarfile.open(target, 'r:gz') as archive:
                members = archive.getmembers()
                if {m.name for m in members} != {
                    f'{week}/{name}' for name in expected
                } or any(not member.isfile() for member in members):
                    raise ValueError(
                        'existing historical archive has conflicting contents'
                    )
                for member in members:
                    stream = archive.extractfile(member)
                    if stream is None:
                        raise ValueError(
                            'existing historical archive is invalid'
                        )
                    digest = hashlib.sha256(stream.read()).hexdigest()
                    if digest != input_hashes[Path(member.name).name]:
                        raise ValueError(
                            'existing historical archive conflicts with '
                            'source artifacts'
                        )
            return {
                'path': str(target),
                'sha256': sha256_file(target),
                'reused': True,
            }
        fd, temporary = tempfile.mkstemp(
            prefix=f'.alertas_{week}.', suffix='.tmp', dir=archive_root
        )
        os.fchmod(fd, 0o640)
        os.close(fd)
        temp_path = Path(temporary)
        try:
            with tarfile.open(temp_path, 'w:gz') as archive:
                for name in sorted(expected):
                    archive.add(
                        state_dir / name,
                        arcname=f'{week}/{name}',
                        recursive=False,
                    )
            with tarfile.open(temp_path, 'r:gz') as archive:
                if {m.name for m in archive.getmembers()} != {
                    f'{week}/{n}' for n in expected
                }:
                    raise ValueError(
                        'created archive failed member validation'
                    )
            os.replace(temp_path, target)
            return {
                'path': str(target),
                'sha256': sha256_file(target),
                'reused': False,
            }
        finally:
            temp_path.unlink(missing_ok=True)

    def _map_files(self, directory: Path) -> dict[str, Path]:
        expected = {
            f'country/incidence_Nacional_{disease}.png'
            for disease in ('dengue', 'chikungunya')
        } | {
            f'state/incidence_{uf}_{disease}.png'
            for uf in (
                'AC',
                'AL',
                'AP',
                'AM',
                'BA',
                'CE',
                'DF',
                'ES',
                'GO',
                'MA',
                'MT',
                'MS',
                'MG',
                'PA',
                'PB',
                'PR',
                'PE',
                'PI',
                'RJ',
                'RN',
                'RS',
                'RO',
                'RR',
                'SC',
                'SP',
                'SE',
                'TO',
            )
            for disease in ('dengue', 'chikungunya')
        }
        found = {
            path.relative_to(directory).as_posix(): path
            for path in directory.rglob('*.png')
        }
        if set(found) != expected or any(
            path.is_symlink() or path.stat().st_size == 0
            for path in found.values()
        ):
            raise ValueError(
                'map output does not contain exactly 2 national '
                'and 54 state maps'
            )
        return found

    def _publish_maps(
        self, files: dict[str, Path], destination: Path
    ) -> dict[str, str]:
        """Atomically replace validated maps and retain unrelated assets."""
        destination.mkdir(parents=True, exist_ok=True)
        expected = {name: sha256_file(path) for name, path in files.items()}
        for name, source in files.items():
            target_path = destination / name
            target_path.parent.mkdir(parents=True, exist_ok=True)
            descriptor, temporary = tempfile.mkstemp(
                prefix=f'.{target_path.name}.',
                suffix='.tmp',
                dir=target_path.parent,
            )
            mode = (
                stat.S_IMODE(target_path.stat().st_mode)
                if target_path.exists()
                else 0o644
            )
            os.fchmod(descriptor, mode)
            os.close(descriptor)
            temp_path = Path(temporary)
            try:
                shutil.copyfile(source, temp_path)
                os.replace(temp_path, target_path)
            finally:
                temp_path.unlink(missing_ok=True)
        actual = {name: sha256_file(destination / name) for name in expected}
        if actual != expected:
            raise ValueError('published map hashes differ from generated maps')
        return actual

    def _scientific_environment(self, output: Path) -> dict[str, str]:
        """Set only the dedicated scientific database and attempt output."""
        setting = self.settings.analysis_publication_database_url
        conda = self.settings.analysis_publication_conda_executable
        if setting is None or conda is None:
            raise ValueError('publication runtime configuration is incomplete')
        url = make_url(setting.get_secret_value())
        if not url.host or not url.database or not url.username:
            raise ValueError('publication database URL is incomplete')
        env = os.environ.copy()
        for key in (
            'DB_HOST',
            'DB_PORT',
            'DB_NAME',
            'DB_USER',
            'DB_PASSWORD',
            'PGHOST',
            'PGDATABASE',
            'PGUSER',
            'PGPASSWORD',
        ):
            env.pop(key, None)
        env.update(
            {
                'CONDA_EXE': str(conda),
                'ALERTA_DB_HOST': url.host,
                'ALERTA_DB_PORT': str(url.port or 5432),
                'ALERTA_DB_NAME': url.database,
                'ALERTA_DB_USER': url.username,
                'ALERTA_DB_PASSWORD': url.password or '',
                'ALERTA_OUT_DIR': str(output),
            }
        )
        return env

    def _verify_completed_stages(
        self,
        publication: AnalysisPublicationJobRow,
        output: Path,
        archive_root: Path,
        runtime: Path,
        read_database_url: str,
    ) -> None:
        """Recheck external evidence before resuming a later stage."""
        completed = set(publication.completed_stages)
        week = str(publication.epiweek)
        if AnalysisPublicationStage.LOAD_SQL.value in completed:
            engine = create_engine(
                read_database_url,
                pool_pre_ping=True,
                connect_args={
                    'options': '-c default_transaction_read_only=on'
                },
            )
            try:
                validate_persisted_week(
                    engine, Epiweek.parse(publication.epiweek)
                )
            except Exception as exc:
                raise PublicationReconciliationRequired(
                    'completed SQL load no longer validates in the '
                    'scientific database'
                ) from exc
            finally:
                engine.dispose()
        if AnalysisPublicationStage.ARCHIVE.value in completed:
            evidence = publication.evidence.get(
                AnalysisPublicationStage.ARCHIVE.value
            )
            target = archive_root / f'alertas_{week}.tar.gz'
            if (
                not isinstance(evidence, dict)
                or target.is_symlink()
                or not target.is_file()
                or evidence.get('path') != str(target)
                or evidence.get('sha256') != sha256_file(target)
            ):
                raise PublicationReconciliationRequired(
                    'completed archive evidence changed'
                )
            try:
                archive_evidence = self._archive(output, archive_root, week)
            except (OSError, tarfile.TarError, ValueError) as exc:
                raise PublicationReconciliationRequired(
                    'completed archive contents no longer match their source'
                ) from exc
            if archive_evidence.get('sha256') != evidence.get('sha256'):
                raise PublicationReconciliationRequired(
                    'completed archive hash changed'
                )
        if AnalysisPublicationStage.GENERATE_MAPS.value in completed:
            evidence = publication.evidence.get(
                AnalysisPublicationStage.GENERATE_MAPS.value
            )
            if not isinstance(evidence, dict):
                raise PublicationReconciliationRequired(
                    'completed map generation evidence is missing'
                )
            generating_attempt = evidence.get('attempt')
            if not isinstance(generating_attempt, int):
                raise PublicationReconciliationRequired(
                    'completed map generation attempt is missing'
                )
            map_root = (
                output
                / 'publication'
                / str(publication.publication_id)
                / f'attempt-{generating_attempt}'
                / 'incidence_maps'
            )
            try:
                maps = self._map_files(map_root)
            except (OSError, ValueError) as exc:
                raise PublicationReconciliationRequired(
                    'completed generated map files changed'
                ) from exc
            actual = {name: sha256_file(path) for name, path in maps.items()}
            if evidence.get('sha256') != actual:
                raise PublicationReconciliationRequired(
                    'completed generated map hashes changed'
                )
        if AnalysisPublicationStage.PUBLISH_MAPS.value in completed:
            evidence = publication.evidence.get(
                AnalysisPublicationStage.PUBLISH_MAPS.value
            )
            expected = (
                evidence.get('sha256') if isinstance(evidence, dict) else None
            )
            if not isinstance(expected, dict):
                raise PublicationReconciliationRequired(
                    'completed published map evidence is missing'
                )
            generated_evidence = publication.evidence.get(
                AnalysisPublicationStage.GENERATE_MAPS.value
            )
            generated_hashes = (
                generated_evidence.get('sha256')
                if isinstance(generated_evidence, dict)
                else None
            )
            if not isinstance(generated_hashes, dict) or set(expected) != set(
                generated_hashes
            ):
                raise PublicationReconciliationRequired(
                    'published map names differ from generated map evidence'
                )
            destination = runtime / 'static' / 'img' / 'incidence_maps'
            try:
                if any((destination / name).is_symlink() for name in expected):
                    raise OSError('published map path is a symlink')
                actual = {
                    name: sha256_file(destination / name) for name in expected
                }
            except OSError as exc:
                raise PublicationReconciliationRequired(
                    'completed published map files are unavailable'
                ) from exc
            if actual != expected:
                raise PublicationReconciliationRequired(
                    'completed published map hashes changed'
                )
        if AnalysisPublicationStage.REFRESH_RUNTIME.value in completed:
            evidence = publication.evidence.get(
                AnalysisPublicationStage.REFRESH_RUNTIME.value
            )
            if (
                not isinstance(evidence, dict)
                or evidence.get('exit_code') != 0
                or evidence.get('week') != publication.epiweek
                or evidence.get('target')
                != self.settings.analysis_publication_target
            ):
                raise PublicationReconciliationRequired(
                    'completed runtime evidence does not match '
                    'this publication'
                )

    def run_one(
        self,
        *,
        retry_id: UUID | None = None,
        expected_attempt: int | None = None,
        reconciled: bool = False,
        execution_confirmed_stopped: bool = False,
    ) -> UUID | None:
        """Run at most one publication under a destination-wide lock."""
        root, archive_root, runtime, target = self._configuration()
        publication_database_url = (
            self.settings.analysis_publication_database_url
        )
        conda_executable = self.settings.analysis_publication_conda_executable
        science_root = self.settings.analysis_publication_science_root
        runtime_name = self.settings.analysis_publication_runtime
        initial_week = self.settings.analysis_initial_epiweek
        max_week = self.settings.analysis_max_epiweek
        image = self.settings.analysis_image
        read_database_url = self.settings.analysis_database_url
        if (
            publication_database_url is None
            or conda_executable is None
            or science_root is None
            or runtime_name is None
            or initial_week is None
            or max_week is None
            or image is None
            or read_database_url is None
        ):
            raise ValueError(
                'automatic publication configuration is incomplete'
            )
        lock_paths = sorted(
            {
                runtime / '.analysis-publication.lock',
                archive_root / '.analysis-publication.lock',
            }
        )
        with ExitStack() as stack:
            try:
                for lock_path in lock_paths:
                    lock = stack.enter_context(lock_path.open('a'))
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return None
            jobs = AnalysisPublicationJobs(
                self.sessions,
                initial_week=Epiweek.parse(initial_week),
                max_week=Epiweek.parse(max_week),
                enabled=True,
                expected_image=image,
                runtime_available=True,
                output_root=root,
            )
            if retry_id is None:
                publication_id = jobs.claim_next()
                if publication_id is None:
                    return None
            else:
                publication_id = retry_id
                if expected_attempt is None:
                    raise ValueError('guarded publication retry was rejected')
                jobs.reconcile_interrupted(
                    publication_id,
                    expected_attempt=expected_attempt,
                    execution_confirmed_stopped=execution_confirmed_stopped,
                )
                if not jobs.retry(
                    publication_id,
                    expected_attempt=expected_attempt,
                    reconciliation_confirmed=reconciled,
                ):
                    raise ValueError('guarded publication retry was rejected')
            with self.sessions() as session:
                publication = session.get(
                    AnalysisPublicationJobRow, publication_id
                )
                if publication is None:
                    raise ValueError('publication job disappeared')
                attempt = publication.attempts
            try:
                publication_url = make_url(
                    publication_database_url.get_secret_value()
                )
                destinations = {
                    'analysis_image': image,
                    'analysis_output_root': str(root),
                    'conda_executable': str(conda_executable.resolve()),
                    'archive_root': str(archive_root),
                    'database': publication_url.database,
                    'database_host': publication_url.host,
                    'database_port': publication_url.port or 5432,
                    'database_user': publication_url.username,
                    'runtime_root': str(runtime),
                    'runtime_target': target,
                    'science_root': str(science_root.resolve()),
                    'science_revision': (
                        '78114fbd497e3b447c942590361a860ea5fa241f'
                    ),
                }
                if not jobs.bind_destinations(
                    publication_id,
                    expected_attempt=attempt,
                    destinations=destinations,
                ):
                    raise ValueError(
                        'publication retry destination differs from original'
                    )
                publication, analysis, output, hashes = self._identity(
                    publication_id
                )
                self._verify_completed_stages(
                    publication,
                    output,
                    archive_root,
                    runtime,
                    read_database_url.get_secret_value(),
                )
                week = str(publication.epiweek)
                if (
                    publication.current_stage
                    is AnalysisPublicationStage.VALIDATE
                ):
                    self._complete(
                        jobs,
                        publication_id,
                        attempt,
                        AnalysisPublicationStage.VALIDATE,
                        hashes,
                    )
                for stage in (
                    AnalysisPublicationStage.LOAD_SQL,
                    AnalysisPublicationStage.ARCHIVE,
                    AnalysisPublicationStage.GENERATE_MAPS,
                    AnalysisPublicationStage.PUBLISH_MAPS,
                    AnalysisPublicationStage.REFRESH_RUNTIME,
                ):
                    with self.sessions() as session:
                        current = session.get(
                            AnalysisPublicationJobRow, publication_id
                        )
                        if (
                            current is None
                            or current.current_stage is not stage
                        ):
                            continue
                    publication, analysis, output, hashes = self._identity(
                        publication_id
                    )
                    if stage is AnalysisPublicationStage.LOAD_SQL:
                        env = self._scientific_environment(output)
                        self.runner(
                            ['makim', 'pipeline.load-alertas', '--week', week],
                            science_root,
                            env,
                            self.settings.analysis_publication_timeout_seconds,
                        )
                        self._complete(
                            jobs,
                            publication_id,
                            attempt,
                            stage,
                            {
                                'dengue': hashes['dengue'],
                                'chikungunya': hashes['chikungunya'],
                            },
                        )
                    elif stage is AnalysisPublicationStage.ARCHIVE:
                        evidence = self._archive(output, archive_root, week)
                        self._complete(
                            jobs, publication_id, attempt, stage, evidence
                        )
                    elif stage is AnalysisPublicationStage.GENERATE_MAPS:
                        map_root = (
                            output
                            / 'publication'
                            / str(publication_id)
                            / f'attempt-{attempt}'
                            / 'incidence_maps'
                        )
                        if map_root.exists():
                            shutil.rmtree(map_root)
                        country = map_root / 'country'
                        state = map_root / 'state'
                        country.mkdir(parents=True, exist_ok=True)
                        state.mkdir(parents=True, exist_ok=True)
                        env = self._scientific_environment(output)
                        self.runner(
                            [
                                'makim',
                                'pipeline.maps-br',
                                '--env',
                                runtime_name,
                                '--week',
                                week,
                                '--diseases',
                                'dengue,chikungunya',
                                '--window-weeks',
                                '4',
                                '--output-dir',
                                str(country),
                            ],
                            science_root,
                            env,
                            self.settings.analysis_publication_timeout_seconds,
                        )
                        self.runner(
                            [
                                'makim',
                                'pipeline.maps-state',
                                '--env',
                                runtime_name,
                                '--week',
                                week,
                                '--states',
                                'ALL',
                                '--diseases',
                                'dengue,chikungunya',
                                '--window-weeks',
                                '4',
                                '--output-dir',
                                str(state),
                            ],
                            science_root,
                            env,
                            self.settings.analysis_publication_timeout_seconds,
                        )
                        files = self._map_files(map_root)
                        evidence = {
                            name: sha256_file(path)
                            for name, path in files.items()
                        }
                        self._complete(
                            jobs,
                            publication_id,
                            attempt,
                            stage,
                            {
                                'attempt': attempt,
                                'count': len(files),
                                'sha256': evidence,
                            },
                        )
                    elif stage is AnalysisPublicationStage.PUBLISH_MAPS:
                        map_root = (
                            output
                            / 'publication'
                            / str(publication_id)
                            / f'attempt-{attempt}'
                            / 'incidence_maps'
                        )
                        files = self._map_files(map_root)
                        destination = (
                            runtime / 'static' / 'img' / 'incidence_maps'
                        )
                        actual = self._publish_maps(files, destination)
                        self._complete(
                            jobs,
                            publication_id,
                            attempt,
                            stage,
                            {'count': len(actual), 'sha256': actual},
                        )
                    else:
                        env = os.environ.copy()
                        env['ENV'] = target
                        self.runner(
                            [
                                'makim',
                                'deployment.refresh-runtime',
                                '--env',
                                target,
                                '--week',
                                week,
                            ],
                            runtime,
                            env,
                            self.settings.analysis_publication_timeout_seconds,
                        )
                        self._complete(
                            jobs,
                            publication_id,
                            attempt,
                            stage,
                            {
                                'exit_code': 0,
                                'week': int(week),
                                'target': target,
                            },
                        )
                publication, analysis, _, _ = self._identity(publication_id)
                history_engine = create_engine(
                    read_database_url.get_secret_value(),
                    pool_pre_ping=True,
                    connect_args={
                        'options': '-c default_transaction_read_only=on'
                    },
                )
                try:
                    confirm_automatic(
                        self.sessions,
                        self.settings,
                        publication_id,
                        analysis.job_id,
                        Epiweek.parse(publication.epiweek),
                        history_engine,
                        expected_attempt=attempt,
                    )
                finally:
                    history_engine.dispose()
                return publication_id
            except Exception as exc:
                uncertain = isinstance(exc, PublicationReconciliationRequired)
                with self.sessions() as session:
                    current = session.get(
                        AnalysisPublicationJobRow, publication_id
                    )
                    if current is not None:
                        uncertain = uncertain or current.current_stage in (
                            AnalysisPublicationStage.LOAD_SQL,
                            AnalysisPublicationStage.PUBLISH_MAPS,
                            AnalysisPublicationStage.REFRESH_RUNTIME,
                        )
                jobs.fail(
                    publication_id,
                    expected_attempt=attempt,
                    error=str(exc),
                    uncertain_external_effect=uncertain,
                )
                raise
