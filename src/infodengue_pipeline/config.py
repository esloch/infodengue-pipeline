"""Central validated application configuration."""

from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from infodengue_pipeline.models import (
    DEFAULT_BR_REQUIRED_DISEASES,
    DEFAULT_UF_REQUIRED_DISEASES,
    Disease,
    Epiweek,
    disease_from_cid10,
)


class Settings(BaseSettings):
    """Environment sourced settings for one pipeline process."""

    model_config = SettingsConfigDict(
        env_prefix='INFODENGUE_PIPELINE_',
        extra='forbid',
    )

    environment: Literal['dev', 'staging', 'prod'] = 'dev'
    log_level: str = 'INFO'
    database_url: SecretStr = SecretStr(
        'postgresql+psycopg://pipeline_dev:pipeline_dev_only@localhost:5434/'
        'pipeline_dev'
    )
    rabbitmq_url: SecretStr = SecretStr(
        'amqp://pipeline_dev:pipeline_dev_only@localhost:5673//'
    )
    minio_endpoint: str = 'localhost:9002'
    minio_access_key: SecretStr = SecretStr('pipeline_dev')
    minio_secret_key: SecretStr = SecretStr('pipeline_dev_only')
    minio_secure: bool = False
    minio_bucket: str = 'sinan-infodengue-dev'
    minio_prefix: str = ''
    incoming_root: Path = Path('.local/incoming')
    alerta_source_database_url: SecretStr | None = None
    analysis_database_url: SecretStr | None = None
    analysis_publication_enabled: bool = False
    analysis_publication_runtime: str | None = None
    analysis_publication_conda_executable: Path | None = None
    analysis_publication_database_url: SecretStr | None = None
    analysis_publication_archive_root: Path | None = None
    analysis_publication_runtime_root: Path | None = None
    analysis_publication_science_root: Path | None = None
    analysis_publication_target: Literal['dev', 'staging', 'prod'] | None = (
        None
    )
    analysis_publication_timeout_seconds: int = Field(default=3600, ge=1)
    bulletin_history_database_url: SecretStr | None = None
    analysis_image: str | None = None  # Executing worker image provenance.
    analysis_output_root: Path = Path('.local/analysis-output')
    analysis_cores: int = Field(default=1, ge=1, le=64)
    analysis_load: bool = False
    analysis_initial_epiweek: int | None = None
    analysis_max_epiweek: int | None = None
    analysis_timeout_seconds: int = Field(default=21600, ge=1)
    analysis_load_lock_timeout_seconds: int = Field(default=900, ge=1)
    analysis_ack_timeout_ms: int = Field(default=25_800_000, ge=1)
    minio_poll_seconds: int = Field(default=60, ge=1)
    bridge_poll_seconds: int = Field(default=30, ge=1)
    analysis_poll_seconds: int = Field(default=10, ge=1)
    analysis_dispatch_retry_seconds: int = Field(default=60, ge=1)
    bulletin_enabled: bool = False
    bulletin_authorization_file: Path | None = None
    bulletin_image: str | None = None
    bulletin_reference_sha256: str | None = None
    bulletin_renderer_revision: str = (
        'fe82d1d5f6caf0a91aca585f0385cf1abea2e953+quarto-1.11.9'
    )
    bulletin_reference: Path = Path('/reference/recife_bairros.rds')
    bulletin_config: Path = Path(
        '/opt/alertadengueanalise/configs/bulletin/recife.json'
    )
    bulletin_output_root: Path = Path('/var/lib/pipeline/bulletins')
    bulletin_poll_seconds: int = Field(default=60, ge=1)
    bulletin_dispatch_retry_seconds: int = Field(default=300, ge=1)
    bulletin_execution_timeout_seconds: int = Field(default=7200, ge=3900)
    outbox_poll_seconds: int = Field(default=15, ge=1)
    br_required_diseases: Annotated[frozenset[Disease], NoDecode] = (
        DEFAULT_BR_REQUIRED_DISEASES
    )
    uf_required_diseases: Annotated[frozenset[Disease], NoDecode] = (
        DEFAULT_UF_REQUIRED_DISEASES
    )

    @model_validator(mode='after')
    def validate_analysis_ack_timeout(self) -> 'Settings':
        """Keep broker acknowledgement deadline beyond the bounded job."""
        minimum_ms = (
            self.analysis_timeout_seconds
            + self.analysis_load_lock_timeout_seconds
            + 300
        ) * 1000
        if self.analysis_ack_timeout_ms < minimum_ms:
            raise ValueError(
                'analysis_ack_timeout_ms must exceed analysis and load-lock '
                'timeouts by at least 300 seconds'
            )
        return self

    @field_validator(
        'br_required_diseases', 'uf_required_diseases', mode='before'
    )
    @classmethod
    def parse_required_diseases(_cls, value: object) -> frozenset[Disease]:
        """Parse a comma-separated list of canonical CID-10 codes."""
        if isinstance(value, str) and not value.strip():
            raise ValueError('required_diseases must not be empty')
        values = value.split(',') if isinstance(value, str) else value
        if not isinstance(values, (list, tuple, set, frozenset)):
            raise ValueError(
                'required_diseases must be a comma-separated list of codes'
            )
        if not values:
            raise ValueError('required_diseases must not be empty')
        diseases: list[Disease] = []
        for item in values:
            if not isinstance(item, (str, Disease)):
                raise ValueError(f'invalid required disease code: {item!r}')
            code = item.strip().upper()
            if not code:
                raise ValueError(
                    'required_diseases must not contain empty codes'
                )
            diseases.append(disease_from_cid10(code))
        if len(set(diseases)) != len(diseases):
            raise ValueError('required_diseases contains duplicate codes')
        return frozenset(diseases)

    @field_validator('minio_bucket')
    @classmethod
    def validate_bucket(_cls, value: str) -> str:
        """Reject empty or path-shaped bucket identifiers."""
        if not value or '/' in value or '..' in value:
            raise ValueError('minio_bucket must be a simple bucket name')
        return value

    @field_validator('analysis_initial_epiweek', 'analysis_max_epiweek')
    @classmethod
    def validate_analysis_initial_epiweek(
        cls, value: int | None
    ) -> int | None:
        """Validate the explicit first scientific week for a new cursor."""
        if value is not None:
            return int(Epiweek.parse(value))
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load one validated settings object per process."""
    return Settings()
