"""路径与常量配置。

所有持久化数据都放在 ARTIFACT_DATA_DIR 下：

- current -> releases/r-000X 的符号链接，指向“当前现库”（原子切换单位）
- releases/                每次提交生成一个完整现库版本（registry.db + blobs/）
- takedowns.db             下架记录，独立库，恢复流程永不触碰
- control.db               恢复状态机
- snapshots/               预置冷备快照（含一个坏快照用于演示）
- staging/                 prepare 阶段的暂存目录
- batches/<batch-id>/      取包批次：meta.json + 该批保留的 blobs/
- .initialized             首启哨兵文件
"""

import os
from pathlib import Path

DATA_DIR = Path(os.environ.get("ARTIFACT_DATA_DIR", "/data")).resolve()

RELEASES_DIR = DATA_DIR / "releases"
CURRENT_LINK = DATA_DIR / "current"
TAKEDOWN_DB = DATA_DIR / "takedowns.db"
CONTROL_DB = DATA_DIR / "control.db"
SNAPSHOTS_DIR = DATA_DIR / "snapshots"
STAGING_DIR = DATA_DIR / "staging"
# 取包批次的保留区：每个批次一个目录，内含 meta.json 与被保留的 blobs。
BATCHES_DIR = DATA_DIR / "batches"
INIT_SENTINEL = DATA_DIR / ".initialized"

REGISTRY_DB_NAME = "registry.db"
BLOBS_DIR_NAME = "blobs"

DIGEST_LEN = 64
