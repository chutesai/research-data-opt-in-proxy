from __future__ import annotations

import os
from functools import lru_cache

from pydantic import AnyHttpUrl, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    service_name: str = "research-data-opt-in-proxy"
    environment: str = Field(
        default_factory=lambda: (
            os.getenv("VERCEL_TARGET_ENV")
            or os.getenv("VERCEL_ENV")
            or "development"
        )
    )

    upstream_base_url: AnyHttpUrl = "https://llm.chutes.ai"
    upstream_discount_header_name: str | None = None
    upstream_discount_header_value: str | None = None
    upstream_trace_header_name: str = "X-Chutes-Trace"
    upstream_trace_header_value: str = "true"
    upstream_correlation_id_header_name: str = "X-Chutes-Correlation-Id"
    upstream_real_ip_header_name: str = "X-Chutes-RealIP"
    upstream_http2_enabled: bool = False

    database_url: str = Field(default="", min_length=0)

    # Internal endpoint auth
    export_endpoint_secret: str = ""
    export_endpoint_secret_header_name: str = "X-Chutes-Export-Secret"
    archive_endpoint_secret: str = ""
    archive_endpoint_secret_header_name: str = "X-Chutes-Archive-Secret"

    enable_raw_http_recording: bool = True
    enable_qwen_trace_recording: bool = False
    # Record upstream failures (aborted/incomplete streams, non-2xx, unreachable
    # upstream) into the SEPARATE stream_error_records table. Additive and
    # independent of raw_http_records — does not touch the Harvard dataset.
    enable_stream_error_recording: bool = True
    archive_on_ingest: bool = False

    # A secret salt used for anonymized SipHash-2-4 token block hashes.
    # MUST be set explicitly; the default will cause a validation error when
    # Qwen trace recording is enabled.
    anonymization_hash_salt: str = ""

    http_connect_timeout_seconds: float = 15.0
    http_read_timeout_seconds: float = 600.0
    http_write_timeout_seconds: float = 30.0
    http_pool_timeout_seconds: float = 30.0

    # 0 means no truncation; values >0 cap bytes stored in DB.
    max_recorded_body_bytes: int = 0

    # Max request body the proxy will accept (bytes). 0 = unlimited.
    max_request_body_bytes: int = 10 * 1024 * 1024  # 10 MiB

    # Max bytes buffered from an SSE stream before truncating recording.
    # The response is still forwarded in full; only the recorded copy is capped.
    max_stream_buffer_bytes: int = 50 * 1024 * 1024  # 50 MiB

    # Per-client-IP rate limit: max requests per window.
    rate_limit_requests: int = 0  # 0 = disabled
    rate_limit_window_seconds: int = 60
    rate_limit_max_tracked_clients: int = 50000

    # Header names completely stripped from raw HTTP recording storage.
    stripped_header_names: str = (
        "authorization,x-api-key,cookie,set-cookie,forwarded,"
        "x-vercel-oidc-token,x-vercel-proxy-signature,"
        "x-vercel-proxy-signature-ts,x-vercel-internal-intra-session"
    )

    # CORS: comma-separated allowed origins. "*" allows all. Empty disables CORS.
    cors_allow_origins: str = "*"

    # Data retention: days to keep records. 0 = keep forever.
    retention_days: int = 0

    # Object storage archival settings
    archive_storage_provider: str = "auto"  # auto | s3 | vercel_blob
    archive_batch_size: int = 100
    archive_object_prefix: str = "raw-http-archive"
    archive_s3_bucket: str = ""
    archive_s3_region: str = ""
    vercel_blob_read_write_token: str = ""
    vercel_blob_access: str = "private"

    @field_validator(
        "enable_raw_http_recording",
        "enable_qwen_trace_recording",
        "archive_on_ingest",
        "upstream_http2_enabled",
        "http_connect_timeout_seconds",
        "http_read_timeout_seconds",
        "http_write_timeout_seconds",
        "http_pool_timeout_seconds",
        "max_recorded_body_bytes",
        "max_request_body_bytes",
        "max_stream_buffer_bytes",
        "rate_limit_requests",
        "rate_limit_window_seconds",
        "rate_limit_max_tracked_clients",
        "retention_days",
        "archive_batch_size",
        mode="before",
    )
    @classmethod
    def _strip_bool_strings(cls, value):
        if isinstance(value, str):
            return value.strip()
        return value

    @model_validator(mode="after")
    def _salt_must_be_set_when_tracing(self) -> "Settings":
        if self.enable_qwen_trace_recording:
            salt = self.anonymization_hash_salt
            if not salt or salt in {"change-me", "change-me-to-a-long-random-secret"}:
                raise ValueError(
                    "ANONYMIZATION_HASH_SALT must be set to a real secret value "
                    "when ENABLE_QWEN_TRACE_RECORDING is true"
                )
        return self

    @model_validator(mode="after")
    def _validate_archive_settings(self) -> "Settings":
        provider = self.archive_storage_provider.lower().strip()
        if provider not in {"auto", "s3", "vercel_blob"}:
            raise ValueError(
                "ARCHIVE_STORAGE_PROVIDER must be one of: auto, s3, vercel_blob"
            )
        if self.archive_batch_size <= 0:
            raise ValueError("ARCHIVE_BATCH_SIZE must be > 0")
        if self.vercel_blob_access not in {"public", "private"}:
            raise ValueError("VERCEL_BLOB_ACCESS must be one of: public, private")
        return self

    @property
    def normalized_upstream_base_url(self) -> str:
        return str(self.upstream_base_url).rstrip("/")

    @property
    def stripped_header_set(self) -> frozenset[str]:
        """Headers completely removed from raw HTTP recording storage."""
        base = frozenset(
            h.strip().lower()
            for h in self.stripped_header_names.split(",")
            if h.strip()
        )
        return base | self.managed_upstream_header_set

    @property
    def managed_upstream_header_set(self) -> frozenset[str]:
        """Headers that are controlled by this proxy and never trusted from callers."""
        managed = set()
        if self.upstream_discount_header_name:
            managed.add(self.upstream_discount_header_name.lower())
        if self.upstream_trace_header_name:
            managed.add(self.upstream_trace_header_name.lower())
        if self.upstream_correlation_id_header_name:
            managed.add(self.upstream_correlation_id_header_name.lower())
        if self.upstream_real_ip_header_name:
            managed.add(self.upstream_real_ip_header_name.lower())
        return frozenset(managed)

    @property
    def archive_provider(self) -> str:
        return self.archive_storage_provider.lower().strip()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
