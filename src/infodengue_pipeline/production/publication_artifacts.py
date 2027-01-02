"""Filesystem validation and publication for automatic analysis artifacts."""

import hashlib
import os
import shutil
import stat
import tarfile
import tempfile

from pathlib import Path

from sqlalchemy.engine import make_url

from infodengue_pipeline.config import Settings
from infodengue_pipeline.models import Coverage
from infodengue_pipeline.production.confirm_publication import (
    map_artifact_hashes,
    sha256_file,
)


def archive_rdata(
    source: Path, archive_root: Path, week: str
) -> dict[str, object]:
    """Validate and atomically publish the upstream YYYYWW archive layout."""
    state_dir = source / 'alertas' / week
    expected = {
        f'ale-{coverage.value}-{week}.RData'
        for coverage in Coverage
        if coverage is not Coverage.BR
    }
    actual = {path.name for path in state_dir.iterdir() if path.is_file()}
    if actual != expected:
        raise ValueError(
            'archive input must contain exactly 27 state RData files'
        )
    target = archive_root / f'alertas_{week}.tar.gz'
    input_hashes = {
        name: sha256_file(state_dir / name) for name in sorted(expected)
    }

    def verify(path: Path) -> None:
        with tarfile.open(path, 'r:gz') as archive:
            members = archive.getmembers()
            directories = [member for member in members if member.isdir()]
            files = [member for member in members if member.isfile()]
            if (
                len(directories) > 1
                or any(
                    member.name not in (week, week + '/')
                    for member in directories
                )
                or {member.name for member in files}
                != {f'{week}/{name}' for name in expected}
                or len(files) != len(expected)
                or len(directories) + len(files) != len(members)
            ):
                raise ValueError(
                    'historical archive has conflicting or unsafe members'
                )
            for member in files:
                stream = archive.extractfile(member)
                if stream is None:
                    raise ValueError('historical archive is invalid')
                digest = hashlib.sha256()
                for block in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(block)
                if digest.hexdigest() != input_hashes[Path(member.name).name]:
                    raise ValueError(
                        'historical archive conflicts with source artifacts'
                    )

    def reused() -> dict[str, object]:
        verify(target)
        return {
            'path': str(target),
            'sha256': sha256_file(target),
            'reused': True,
        }

    if target.is_symlink():
        raise ValueError('existing historical archive must not be a symlink')
    if target.exists():
        return reused()
    descriptor, temporary = tempfile.mkstemp(
        prefix=f'.alertas_{week}.', suffix='.tmp', dir=archive_root
    )
    os.fchmod(descriptor, 0o640)
    os.close(descriptor)
    temp_path = Path(temporary)
    try:
        with tarfile.open(temp_path, 'w:gz') as archive:
            archive.add(state_dir, arcname=week, recursive=False)
            for name in sorted(expected):
                archive.add(
                    state_dir / name,
                    arcname=f'{week}/{name}',
                    recursive=False,
                )
        verify(temp_path)
        try:
            os.link(temp_path, target)
        except FileExistsError:
            if target.is_symlink():
                raise ValueError(
                    'concurrent historical archive must not be a symlink'
                )
            return reused()
        return {
            'path': str(target),
            'sha256': sha256_file(target),
            'reused': False,
        }
    finally:
        temp_path.unlink(missing_ok=True)


def map_files(directory: Path) -> dict[str, Path]:
    """Validate the exact generated map set and return its files."""
    map_artifact_hashes(directory)
    return {
        path.relative_to(directory).as_posix(): path
        for path in directory.rglob('*.png')
    }


def publish_maps(files: dict[str, Path], destination: Path) -> dict[str, str]:
    """Atomically replace validated maps and retain unrelated assets."""
    if any(
        path.is_symlink()
        for path in (
            destination,
            destination.parent,
            destination.parent.parent,
            destination.parent.parent.parent,
            destination.parent.parent.parent.parent,
        )
    ):
        raise ValueError('runtime map destination must not use symlinks')
    destination.mkdir(parents=True, exist_ok=True)
    for folder in ('country', 'state'):
        if (destination / folder).is_symlink():
            raise ValueError('runtime map destination must not use symlinks')
        (destination / folder).mkdir(exist_ok=True)
    expected = {name: sha256_file(path) for name, path in files.items()}
    for name, source in files.items():
        target_path = destination / name
        target_path.parent.mkdir(parents=True, exist_ok=True)
        if target_path.is_symlink():
            raise ValueError('published map file must not be a symlink')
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


def scientific_environment(settings: Settings, output: Path) -> dict[str, str]:
    """Set only dedicated loader credentials and the selected output path."""
    setting = settings.analysis_publication_database_url
    conda = settings.analysis_publication_conda_executable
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
