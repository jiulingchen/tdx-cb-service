"""
本模块是对上级仓库 `tdx-common-infra/app/core/config.py` 的轻量代理。

目的：
- 让当前服务中的导入 `from app.core.config import get_settings` 能通过静态检查；
- 运行时仍然使用共享仓库中的统一实现，避免代码重复。
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType


def _load_shared_config_module() -> ModuleType:
    """
    从上级目录的 `tdx-common-infra/app/core/config.py` 动态加载模块。

    目录假设：
    - 当前文件：  .../tdx-cb-service/app/core/config.py
    - 共享模块：  .../tdx-common-infra/app/core/config.py
    """
    shared_path = (
        Path(__file__).resolve()
        .parents[3]  # .../workspace
        / "tdx-common-infra"
        / "app"
        / "core"
        / "config.py"
    )

    if not shared_path.exists():
        raise ImportError(
            f"找不到共享配置模块文件: {shared_path}，"
            "请确认 `tdx-common-infra` 仓库与本服务同级且目录结构未被修改。"
        )

    spec = importlib.util.spec_from_file_location(
        "tdx_common_infra.app.core.config", shared_path
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"无法为共享配置模块创建导入 spec: {shared_path}")

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # type: ignore[call-arg]
    return module


_shared_config = _load_shared_config_module()

# 暴露与共享模块一致的 API
Settings = _shared_config.Settings  # type: ignore[attr-defined]
get_settings = _shared_config.get_settings  # type: ignore[attr-defined]

__all__ = ["Settings", "get_settings"]

