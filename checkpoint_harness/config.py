from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class WorkerSettings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore", env_prefix="CH_")

    worker_bind_host: str = "127.0.0.1"
    worker_port: int = 8670
    worker_shared_secret: str = ""
    worker_data_dir: str = str(Path.home() / ".local/state/checkpoint-harness")
    worker_codex_executable: str = "/usr/local/bin/codex"
    worker_codex_version: str = "unknown"
    worker_codex_model: str = ""
    worker_codex_provider: str = ""
    worker_codex_base_url: str = ""
    worker_codex_wire_api: str = "responses"
    worker_reasoning_effort: str = "medium"
    worker_bundle_max_bytes: int = Field(default=268_435_456, ge=1_048_576)
    worker_patch_max_bytes: int = Field(default=5_242_880, ge=65_536)
    worker_review_output_max_bytes: int = Field(default=524_288, ge=16_384, le=10_485_760)
    worker_max_timeout_seconds: int = Field(default=3600, ge=60, le=7200)
    worker_storage_scan_max_files: int = Field(default=200_000, ge=100, le=2_000_000)
    worker_storage_scan_timeout_seconds: float = Field(default=15.0, ge=0.1, le=300.0)
    worker_storage_large_file_bytes: int = Field(default=104_857_600, ge=1_048_576)
    worker_task_size_warning_bytes: int = Field(default=10_737_418_240, ge=1_048_576)
    worker_task_size_hard_bytes: int = Field(default=21_474_836_480, ge=1_048_576)
    worker_archive_confirmation_ttl_seconds: int = Field(default=300, ge=30, le=3600)
    worker_timeout_scale: float = Field(default=1.0, ge=0.001, le=1.0)
    agent_scheduler_capacity: int = Field(default=1, ge=1, le=3)
    checkpoint_agent_port_base: int = Field(default=12000, ge=1024, le=64000)
    checkpoint_agent_port_end: int = Field(default=12999, ge=1024, le=65535)
    worker_environment_dir: str = str(Path.home() / ".config/checkpoint-harness")
    worker_codex_env_allowlist: str = (
        "OPENAI_API_KEY,OPENAI_BASE_URL,OPENAI_ORG_ID,OPENAI_PROJECT_ID,"
        "HTTPS_PROXY,HTTP_PROXY,NO_PROXY,SSL_CERT_FILE,SSL_CERT_DIR"
    )

    @property
    def data_dir(self) -> Path:
        return Path(self.worker_data_dir)

    @property
    def task_root(self) -> Path:
        return self.data_dir / "tasks"

    @property
    def lock_root(self) -> Path:
        return self.data_dir / "locks"

    @property
    def review_root(self) -> Path:
        return self.data_dir / "reviews"

    @property
    def purge_root(self) -> Path:
        return self.data_dir / "purge-pending"

    @property
    def home_dir(self) -> Path:
        return self.data_dir / "home"

    @property
    def tmp_dir(self) -> Path:
        return self.data_dir / "tmp"

    @property
    def environment_dir(self) -> Path:
        return Path(self.worker_environment_dir)

    @property
    def codex_environment_names(self) -> set[str]:
        return {value.strip() for value in self.worker_codex_env_allowlist.split(",") if value.strip()}

    def validate_runtime(self) -> None:
        if self.worker_bind_host != "127.0.0.1":
            raise RuntimeError("Worker must bind to 127.0.0.1")
        if len(self.worker_shared_secret) < 32:
            raise RuntimeError("WORKER_SHARED_SECRET must contain at least 32 characters")
        executable = Path(self.worker_codex_executable)
        if executable.name != "codex" or not executable.is_file():
            raise RuntimeError("WORKER_CODEX_EXECUTABLE must be a fixed Codex binary")
        if self.worker_codex_provider and not self.worker_codex_provider.replace("_", "").isalnum():
            raise RuntimeError("WORKER_CODEX_PROVIDER must contain only letters, digits, and underscores")
        if self.worker_codex_provider and not self.worker_codex_base_url.startswith("https://"):
            raise RuntimeError("custom Codex provider requires an HTTPS base URL")
        if self.worker_codex_wire_api not in {"responses", "chat"}:
            raise RuntimeError("unsupported Codex provider wire API")
        reserved = {8000, 8666, 8670}
        if (
            self.checkpoint_agent_port_end
            < self.checkpoint_agent_port_base + self.agent_scheduler_capacity * 8 - 1
        ):
            raise RuntimeError("CheckpointHarness port range is too small for scheduler capacity")
        if any(
            self.checkpoint_agent_port_base <= value <= self.checkpoint_agent_port_end
            for value in reserved
        ):
            raise RuntimeError("CheckpointHarness port range overlaps a reserved service port")


@lru_cache
def get_worker_settings() -> WorkerSettings:
    return WorkerSettings()


@dataclass
class ClientSettings:
    projects_root: str
    patch_review_store_path: str
    patch_project_lock_path: str
    projects_git_executable: str = "/usr/bin/git"
    agent_bundle_max_bytes: int = 268435456
    agent_worker_url: str = "http://127.0.0.1:8670"
    agent_worker_token: str = ""
