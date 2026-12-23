"""Pipeline configuration with sensible local defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    """Filesystem layout of the local data lake."""

    data_dir: Path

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
        return cls(data_dir=Path(os.getenv("FNB_DATA_DIR", "./data")).expanduser().resolve())

    def with_data_dir(self, data_dir: str | Path) -> PipelineConfig:
        return replace(self, data_dir=Path(data_dir).expanduser().resolve())


def get_config() -> PipelineConfig:
    """Return pipeline config from environment variables."""
    return PipelineConfig.from_env()
