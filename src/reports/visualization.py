"""可扩展的声明式组件协议；数值只能来自服务端统计结果。"""
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


COMPONENTS = {
    "metric": {"label": "样本总数", "min_rows": 1, "max_rows": 1, "group_by": ("total",)},
    "bar": {"label": "分类对比", "min_rows": 2, "max_rows": 20, "group_by": ("source", "channel")},
    "line": {"label": "按日分布", "min_rows": 2, "max_rows": 31, "group_by": ("published_day",)},
    "table": {"label": "数据表", "min_rows": 1, "max_rows": 31,
              "group_by": ("total", "source", "channel", "published_day")},
}


class Visualization(BaseModel):
    model_config = ConfigDict(extra="forbid")
    component: Literal["metric", "bar", "line", "table"]
    dataset_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    title: str = Field(min_length=1, max_length=80)
    finding_indices: list[int] = Field(default_factory=list, max_length=10,
        description="关联最终 findings 的下标，从 0 开始；详细分析按需展开。")
