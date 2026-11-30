"""告警档案的磁盘持久化（数据卷）。

档案以单个 JSON 文件保存在 DATA_DIR 下，写入采用“临时文件 + os.replace”
原子替换，避免容器重启时读到写了一半的文件。

本模块只做文件读写与 JSON 序列化，不持有业务状态；所有调用方都在
app.py 的同一把锁内访问，进程内不存在并发写。
"""

from __future__ import annotations

import json
import os
import tempfile

DOSSIER_FILENAME = "dossiers.json"


def dossier_path(data_dir: str) -> str:
    return os.path.join(data_dir, DOSSIER_FILENAME)


def load_dossiers(data_dir: str) -> tuple[list[dict], str | None]:
    """读取全部档案。

    返回 (档案列表, 错误信息)。文件不存在视为空档案；文件损坏时把原文件
    改名留存（*.corrupt-时间戳），并返回错误信息，调用方应在网页上展示，
    而不是让整个演练台起不来。
    """
    path = dossier_path(data_dir)
    if not os.path.exists(path):
        return [], None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, list):
            raise ValueError("档案根节点不是数组")
        return data, None
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        # 保留损坏现场，便于事后排查
        backup = f"{path}.corrupt"
        try:
            os.replace(path, backup)
        except OSError:
            backup = path
        return [], f"告警档案读取失败（已保留现场 {os.path.basename(backup)}）：{exc}"


def save_dossiers(data_dir: str, dossiers: list[dict]) -> None:
    """原子写入全部档案。失败时抛异常，由调用方捕获并展示存档错误。"""
    os.makedirs(data_dir, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".dossiers.", suffix=".tmp", dir=data_dir
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(dossiers, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, dossier_path(data_dir))
    except BaseException:
        # 替换前出错则清理临时文件；替换后文件已就位
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
