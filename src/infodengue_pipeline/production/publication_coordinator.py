"""Host-side execution of one validated automatic publication at a time."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import subprocess  # nosec B404
import tarfile

from collections.abc import Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import Callable
from uuid import UUID

from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import URL, make_url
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
    Coverage,
    Epiweek,
    WorkflowStatus,
)
from infodengue_pipeline.production.confirm_publication import (
    confirm_automatic,
    expected_map_names,
    generated_map_directory,
    runtime_map_directory,
    sha256_file,
    source_artifact_hashes,
    validate_persisted_week,
)
from infodengue_pipeline.production.publication_artifacts import (
    archive_rdata,
    map_files,
    publish_maps,
    scientific_environment,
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

    @staticmethod
    def _map_root(
        output: Path, publication_id: UUID, generating_attempt: int
    ) -> Path:
        """Resolve isolated maps from their original generation attempt."""
        return generated_map_directory(
            output, publication_id, generating_attempt
        )

    @staticmethod
    def _runtime_database_identity(
        runtime: Path, target: str, service: str = 'web'
    ) -> tuple[str, ...]:
        """Probe PostgreSQL through a selected runtime Compose service."""
        if service not in {'web', 'postgres'}:
            raise ValueError('unsupported runtime database probe service')
        compose_files = [
            'containers/compose-base.yaml',
            f'containers/compose-{target}.yaml',
        ]
        if target != 'dev':
            compose_files.append('containers/compose-minio.yaml')
        compose_files.append('containers/compose-pgbackrest.yaml')
        if target == 'dev':
            compose_files.append('containers/compose-nextjs.yaml')
        command = ['docker', 'compose', '--env-file', '.envs/.env']
        for compose_file in compose_files:
            command.extend(('--file', compose_file))
        command.extend(
            (
                '--project-name',
                f'infodengue-{target}',
                'exec',
                '-T',
                service,
            )
        )
        query = (
            'SELECT json_build_array(inet_server_addr()::text, '
            'inet_server_port()::text, current_database(), '
            '(SELECT oid::text FROM pg_database '
            'WHERE datname=current_database()), '
            'extract(epoch from pg_postmaster_start_time())::text)::text'
        )
        if service == 'web':
            command.extend(
                (
                    'python',
                    '-c',
                    'import json; from django.db import connection; '
                    'c = connection.cursor(); '
                    f'c.execute({query!r}); '
                    'print(c.fetchone()[0])',
                )
            )
        else:
            # Match refresh_runtime.sh's psql convention and Compose env.
            command.extend(
                (
                    'sh',
                    '-c',
                    'exec psql -X -v ON_ERROR_STOP=1 -At '
                    '-U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
                    'sh',
                    query,
                )
            )
        env = os.environ.copy()
        env['ENV'] = target
        try:
            result = subprocess.run(
                command,
                cwd=runtime,
                env=env,
                capture_output=True,
                text=True,
                check=True,
                timeout=20,
            )  # nosec B603
            identity = json.loads(result.stdout.strip().splitlines()[-1])
        except (
            OSError,
            ValueError,
            IndexError,
            subprocess.SubprocessError,
        ) as exc:
            raise ValueError(
                'selected runtime database identity is unavailable'
            ) from exc
        if not isinstance(identity, list) or len(identity) != 5:
            raise ValueError('selected runtime database identity is invalid')
        # inet_server_addr/port are legitimately NULL on Unix sockets.
        if any(identity[index] is None for index in (2, 3, 4)):
            raise ValueError(
                'selected runtime database identity is incomplete'
            )
        return tuple('' if value is None else str(value) for value in identity)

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
        if 'database_url' not in settings.model_fields_set:
            raise ValueError(
                'pipeline database URL must be explicitly configured'
            )
        if not valid_analysis_image(settings.analysis_image):
            raise ValueError('scientific image must be pinned by digest')
        target = settings.analysis_publication_target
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
        map_destination = runtime_map_directory(runtime)
        if any(
            path.is_symlink()
            for path in (
                runtime / 'AlertaDengue',
                runtime / 'AlertaDengue' / 'static',
                runtime / 'AlertaDengue' / 'static' / 'img',
                map_destination,
            )
        ):
            raise ValueError('runtime map destination must not use symlinks')
        if not (runtime / 'AlertaDengue' / 'static' / 'img').is_dir():
            raise ValueError('runtime static map directory is unavailable')
        for name in expected_map_names():
            path = map_destination / name
            if path.is_symlink() or path.parent.is_symlink():
                raise ValueError(
                    'runtime map destination must not use symlinks'
                )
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
        for label, url in (
            ('publication', publication_url),
            ('read-only', read_url),
        ):
            if not all((url.host, url.database, url.username, url.password)):
                raise ValueError(
                    f'{label} database credentials are incomplete'
                )

        def database_identity(url: URL) -> tuple[str, ...]:
            probe = create_engine(
                url,
                pool_pre_ping=True,
                connect_args={
                    'options': '-c default_transaction_read_only=on'
                },
            )
            try:
                with probe.connect() as connection:
                    result = connection.execute(
                        text(
                            'SELECT inet_server_addr()::text, '
                            'inet_server_port()::text, current_database(), '
                            '(SELECT oid::text FROM pg_database '
                            'WHERE datname=current_database()), '
                            'extract(epoch from '
                            'pg_postmaster_start_time())::text, current_user'
                        )
                    ).one()
                if result[2] != url.database or result[5] != url.username:
                    raise ValueError(
                        'database identity did not match configuration'
                    )
                if any(result[index] is None for index in (2, 3, 4)):
                    raise ValueError('database identity is incomplete')
                return tuple(
                    '' if value is None else str(value) for value in result[:5]
                )
            finally:
                probe.dispose()

        try:
            writer_identity = database_identity(publication_url)
            reader_identity = database_identity(read_url)
            # Addresses and ports describe a connection path, not the server
            # itself; a Compose-local socket may legitimately return NULL.
            if reader_identity[2:] != writer_identity[2:]:
                raise ValueError(
                    'read-only connection does not use '
                    'the publication database'
                )
            for service in ('web', 'postgres'):
                runtime_identity = self._runtime_database_identity(
                    runtime, target, service
                )
                if runtime_identity[2:] != writer_identity[2:]:
                    raise ValueError(
                        f'runtime {service} service does not use '
                        'the publication database'
                    )
        except ValueError:
            raise
        except Exception:
            # SQLAlchemy errors can include connection URLs and credentials.
            raise ValueError(
                'publication database identity is unavailable'
            ) from None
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
        self,
        publication_id: UUID,
        *,
        expected_attempt: int,
        expected_stage: AnalysisPublicationStage,
    ) -> tuple[
        AnalysisPublicationJobRow, AnalysisJobRow, Path, dict[str, str]
    ]:
        initial_week = self.settings.analysis_initial_epiweek
        max_week = self.settings.analysis_max_epiweek
        expected_image = self.settings.analysis_image
        if initial_week is None or max_week is None or expected_image is None:
            raise ValueError('publication authorization is incomplete')
        with self.sessions() as session:
            publication_hint = session.get(
                AnalysisPublicationJobRow, publication_id
            )
            if publication_hint is None:
                raise ValueError('publication job does not exist')
            analysis_hint = session.get(
                AnalysisJobRow, publication_hint.analysis_job_id
            )
            if analysis_hint is None:
                raise ValueError('analysis job does not exist')
            workflow_hint = session.get(WorkflowRow, analysis_hint.workflow_id)
            if workflow_hint is None:
                raise ValueError('publication workflow does not exist')
            repository = SqlWorkflowRepository(session)
            cursor = repository.last_persisted_analysis_week(
                workflow_hint.coverage, Epiweek.parse(initial_week)
            )
            workflow_snapshot = repository.get_for_update(
                workflow_hint.coverage,
                Epiweek.parse(publication_hint.epiweek),
            )
            workflow = session.scalar(
                select(WorkflowRow)
                .where(WorkflowRow.workflow_id == analysis_hint.workflow_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            analysis = session.scalar(
                select(AnalysisJobRow)
                .where(AnalysisJobRow.job_id == analysis_hint.job_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            publication = session.scalar(
                select(AnalysisPublicationJobRow)
                .where(
                    AnalysisPublicationJobRow.publication_id == publication_id
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            readiness = (
                workflow_snapshot.readiness
                if workflow_snapshot is not None
                else None
            )
            next_week = (
                cursor.next()
                if cursor is not None
                else Epiweek.parse(initial_week)
            )
            if (
                publication is None
                or analysis is None
                or workflow is None
                or publication.attempts != expected_attempt
                or publication.current_stage is not expected_stage
                or publication.status is not AnalysisPublicationStatus.RUNNING
                or publication.analysis_job_id != analysis.job_id
                or publication.analysis_attempt != analysis.attempts
                or analysis.status is not AnalysisJobStatus.SUCCEEDED
                or analysis.load
                or analysis.input_fingerprint != publication.input_fingerprint
                or workflow.status is not WorkflowStatus.SUCCEEDED
                or workflow.coverage is not Coverage.BR
                or workflow.queued_fingerprint != publication.input_fingerprint
                or workflow_snapshot is None
                or workflow_snapshot.workflow_id != workflow.workflow_id
                or readiness is None
                or not readiness.ready
                or readiness.input_fingerprint != publication.input_fingerprint
                or next_week != Epiweek.parse(publication.epiweek)
                or publication.epiweek > max_week
            ):
                raise ValueError(
                    'publication identity or authorization changed'
                )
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
        return publication, analysis, output, hashes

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
        return archive_rdata(source, archive_root, week)

    def _map_files(self, directory: Path) -> dict[str, Path]:
        return map_files(directory)

    def _publish_maps(
        self, files: dict[str, Path], destination: Path
    ) -> dict[str, str]:
        return publish_maps(files, destination)

    def _scientific_environment(self, output: Path) -> dict[str, str]:
        return scientific_environment(self.settings, output)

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
            map_root = self._map_root(
                output, publication.publication_id, generating_attempt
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
            destination = runtime_map_directory(runtime)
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
                expected_stage = publication.current_stage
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
                    publication_id,
                    expected_attempt=attempt,
                    expected_stage=expected_stage,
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
                        publication_id,
                        expected_attempt=attempt,
                        expected_stage=stage,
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
                        map_root = self._map_root(
                            output, publication_id, attempt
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
                        generation_evidence = publication.evidence.get(
                            AnalysisPublicationStage.GENERATE_MAPS.value
                        )
                        if not isinstance(generation_evidence, dict):
                            raise PublicationReconciliationRequired(
                                'map generation evidence is missing'
                            )
                        generation_attempt = generation_evidence.get('attempt')
                        if not isinstance(generation_attempt, int):
                            raise PublicationReconciliationRequired(
                                'map generation attempt is missing'
                            )
                        map_root = self._map_root(
                            output, publication_id, generation_attempt
                        )
                        files = self._map_files(map_root)
                        generated_hashes = {
                            name: sha256_file(path)
                            for name, path in files.items()
                        }
                        if (
                            generation_evidence.get('sha256')
                            != generated_hashes
                        ):
                            raise PublicationReconciliationRequired(
                                'generated map hashes changed before '
                                'publication'
                            )
                        destination = runtime_map_directory(runtime)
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
                publication, analysis, _, _ = self._identity(
                    publication_id,
                    expected_attempt=attempt,
                    expected_stage=AnalysisPublicationStage.CONFIRM,
                )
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
