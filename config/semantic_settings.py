"""混合向量检索配置：多语言模型、稠密/稀疏权重与缓存版本。"""
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parents[1]


class SemanticSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT / ".env",
        env_prefix="SEMANTIC_",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )
    model_path: str = str(ROOT / ".state/bge-m3/model_quantized.onnx")
    tokenizer_path: str = str(ROOT / ".state/bge-m3/tokenizer.json")
    model_version: str = "bge-m3-int8-v1"
    dense_weight: float = Field(default=0.6, gt=0, le=1)
    sparse_weight: float = Field(default=0.4, gt=0, le=1)
    # 混合评分的默认阈值（新任务校准值；请求/主题中的阈值仍优先）。
    # 按 BGE-M3 中英文/跨语言样本重新校准：无关约 0.37-0.42，跨语言约 0.51-0.54。
    default_threshold: float = Field(default=0.48, ge=0, le=1)
    vector_cache_ttl: int = Field(default=86400, ge=60, le=604800)
    onnx_threads: int = Field(default=1, ge=1, le=8)
    inference_concurrency: int = Field(default=1, ge=1, le=4)

    @model_validator(mode="after")
    def weights_enabled(self):
        if self.dense_weight + self.sparse_weight <= 0:
            raise ValueError("稠密和稀疏权重不能同时为 0")
        return self


def snapshot():
    config = SemanticSettings()
    hybrid = Path(config.model_path).is_file() and Path(config.tokenizer_path).is_file()
    return {
        "protocol": "hybrid_m3_v1" if hybrid else "hybrid_legacy_fallback_v1",
        "model_version": config.model_version if hybrid else "bge-small-zh-v1.5-q8-v2",
        "dense_weight": config.dense_weight,
        "sparse_weight": config.sparse_weight,
        "default_threshold": config.default_threshold,
    }
