"""Exercise the pinned upstream two disease loader against disposable PG."""

import os
import subprocess
import sys

from pathlib import Path

import pytest

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

WEEK = '202645'
TABLES = ('Historico_alerta', 'Historico_alerta_chik')
CONSTRAINTS = ('alertas_unicos', 'alertas_unicos_chik')
COLUMN_NAMES = (
    '"SE"',
    '"data_iniSE"',
    '"x1"',
    '"x2"',
    '"x3"',
    '"x4"',
    '"x5"',
    'municipio_geocodigo',
)
COLUMNS = ','.join(COLUMN_NAMES)
ASSIGNMENTS = ','.join(f'{name}=excluded.{name}' for name in COLUMN_NAMES)


def write_sql(
    path: Path, table: str, constraint: str, x5: int, week: str = WEEK
) -> None:
    """Write the smallest input accepted by the pinned loader validator."""
    path.write_text(
        f'INSERT INTO "Municipio"."{table}" ({COLUMNS}) VALUES '
        f"({week},'2026-10-01',1,2,3,4,{x5},3550308)\n"
        f'ON CONFLICT ON CONSTRAINT {constraint}\n'
        f'DO UPDATE SET {ASSIGNMENTS};\n',
        encoding='utf-8',
    )


def run_loader(
    root: Path, sql_dir: Path, url: str, week: str = WEEK
) -> subprocess.CompletedProcess:
    """Run the actual checked out upstream Python loader and psql client."""
    root = root.resolve()
    sql_dir = sql_dir.resolve()
    loader = root / 'scripts' / 'load_alertas.py'
    if not loader.is_file():
        raise FileNotFoundError(f'pinned SQL loader not found: {loader}')
    parsed = make_url(url)
    env = os.environ.copy()
    env.update(
        {
            'ALERTA_DB_HOST': parsed.host or '',
            'ALERTA_DB_PORT': str(parsed.port or 5432),
            'ALERTA_DB_NAME': parsed.database or '',
            'ALERTA_DB_USER': parsed.username or '',
            'ALERTA_DB_PASSWORD': parsed.password or '',
        }
    )
    return subprocess.run(
        [
            sys.executable,
            str(loader),
            '--week',
            week,
            '--sql-dir',
            str(sql_dir),
        ],
        cwd=root,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.fixture
def scientific_database():
    """Create and remove isolated historical tables in a test-only database."""
    url = os.environ.get('INFODENGUE_PIPELINE_TEST_POSTGRES_URL')
    root = os.environ.get('INFODENGUE_PIPELINE_PINNED_ANALYSIS_ROOT')
    if not url or not root:
        pytest.skip('pinned loader PostgreSQL integration is not configured')
    parsed = make_url(url)
    if not parsed.database or 'test' not in parsed.database:
        pytest.fail('pinned loader requires a disposable test database')
    engine = create_engine(url)
    with engine.begin() as connection:
        if connection.scalar(
            text("SELECT to_regnamespace('Municipio') IS NOT NULL")
        ):
            pytest.fail('disposable test DB already has Municipio schema')
        connection.execute(text('CREATE SCHEMA "Municipio"'))
        for table, constraint in zip(TABLES, CONSTRAINTS, strict=True):
            connection.execute(
                text(
                    f'CREATE TABLE "Municipio"."{table}" ('
                    '"SE" integer NOT NULL, "data_iniSE" date NOT NULL, '
                    '"x1" integer NOT NULL, "x2" integer NOT NULL, '
                    '"x3" integer NOT NULL, "x4" integer NOT NULL, '
                    '"x5" integer NOT NULL CONSTRAINT '
                    'test_x5_nonnegative CHECK ("x5" >= 0), '
                    '"municipio_geocodigo" integer NOT NULL, '
                    f'CONSTRAINT {constraint} UNIQUE '
                    '("SE", "municipio_geocodigo"))'
                )
            )
    try:
        yield engine, Path(root), url
    finally:
        with engine.begin() as connection:
            connection.execute(text('DROP SCHEMA "Municipio" CASCADE'))
        engine.dispose()


def test_pinned_loader_commits_both_diseases(scientific_database, tmp_path):
    """The actual upstream loader inserts both target disease datasets."""
    engine, root, url = scientific_database
    write_sql(tmp_path / 'output_dengue.sql', TABLES[0], CONSTRAINTS[0], 5)
    write_sql(tmp_path / 'output_chik.sql', TABLES[1], CONSTRAINTS[1], 5)
    result = run_loader(root, tmp_path, url)
    assert result.returncode == 0, result.stdout + result.stderr
    assert '[II] validated dengue and chik SQL' in result.stdout
    assert result.stdout.count('INSERT 0 1') == 2
    result = run_loader(root, tmp_path, url)
    assert result.returncode == 0, result.stdout + result.stderr
    with engine.connect() as connection:
        for table in TABLES:
            assert (
                connection.scalar(
                    text(
                        f'SELECT count(*) FROM "Municipio"."{table}" '
                        'WHERE "SE"=:week'
                    ),
                    {'week': int(WEEK)},
                )
                == 1
            )


def test_pinned_loader_rolls_back_first_disease_when_second_fails(
    scientific_database, tmp_path
):
    """The upstream --single-transaction loader rolls both diseases back."""
    engine, root, url = scientific_database
    write_sql(tmp_path / 'output_dengue.sql', TABLES[0], CONSTRAINTS[0], 5)
    write_sql(tmp_path / 'output_chik.sql', TABLES[1], CONSTRAINTS[1], -1)
    result = run_loader(root, tmp_path, url)
    assert result.returncode != 0
    assert '[II] validated dengue and chik SQL' in result.stdout
    assert 'INSERT 0 1' in result.stdout
    assert 'output_chik.sql:3: ERROR' in result.stderr
    assert 'test_x5_nonnegative' in result.stderr
    assert 'violates check constraint' in result.stderr
    assert result.returncode == 3
    with engine.connect() as connection:
        for table in TABLES:
            assert (
                connection.scalar(
                    text(
                        f'SELECT count(*) FROM "Municipio"."{table}" '
                        'WHERE "SE"=:week'
                    ),
                    {'week': int(WEEK)},
                )
                == 0
            )
