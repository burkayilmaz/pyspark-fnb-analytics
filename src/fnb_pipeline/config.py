"""Pipeline configuration with sensible local defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from pathlib import Path

STORAGE_FORMATS = ("parquet", "delta")
DEFAULT_STORAGE_FORMAT = "parquet"


@dataclass(frozen=True)
class PipelineConfig:
    """Filesystem layout and table format of the local data lake."""

    data_dir: Path
    storage_format: str = DEFAULT_STORAGE_FORMAT

    def __post_init__(self) -> None:
        normalized = self.storage_format.strip().lower()
        if normalized not in STORAGE_FORMATS:
            raise ValueError(
                f"Unsupported storage_format {self.storage_format!r}; "
                f"expected one of {STORAGE_FORMATS}"
            )
        object.__setattr__(self, "storage_format", normalized)

    @property
    def is_delta(self) -> bool:
        return self.storage_format == "delta"

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"

    @classmethod
    def from_env(cls) -> PipelineConfig:
        return cls(
            data_dir=Path(os.getenv("FNB_DATA_DIR", "./data")).expanduser().resolve(),
            storage_format=os.getenv("FNB_STORAGE_FORMAT", DEFAULT_STORAGE_FORMAT),
        )

    def with_data_dir(self, data_dir: str | Path) -> PipelineConfig:
        return replace(self, data_dir=Path(data_dir).expanduser().resolve())

    def with_format(self, storage_format: str) -> PipelineConfig:
        return replace(self, storage_format=storage_format)


def get_config() -> PipelineConfig:
    """Return pipeline config from environment variables."""
    return PipelineConfig.from_env()
