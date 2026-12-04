# 冷备恢复制品仓（FastAPI + SQLite）

制品仓从冷备快照恢复期间，已紧急下架的包**任何时候都不能重新被拉取**。
本服务用两阶段恢复 + 独立下架库实现这一保证，并对坏快照和下架库失效做 fail-closed 处理。
同一份代码还提供**取包批次**：构建机按锁文件建批、整批核对、换库/重启后仍能凭批次号取包。

## 1. 做成的功能

### 供包（任何阶段可用，受下架约束）
- `GET /v1/artifacts?name=` 制品列表，已下架制品自动过滤
- `GET /v1/artifacts/{name}/tags/{tag}` 按标签查索引；已下架与不存在同样返回 **404**
- `GET /v1/blobs/{sha256}` 按 SHA-256 摘要拉包；已下架返回 **404**，下载前重新校验摘要
- `POST /v1/artifacts`（请求体即制品内容，`X-Artifact-Name`/`X-Artifact-Tag` 头定位）上传，重复内容 409

### 紧急下架
- `POST /admin/takedowns` 按 SHA-256 下架，可带 `reason`，重复下架幂等；允许预先下架索引里尚不存在的摘要（恢复后才出现的包也能提前封死）
- `GET /admin/takedowns` 下架记录管理视图
- 下架记录存放在**独立的 `takedowns.db`**，恢复流程只换现库版本，永不写入或回滚该库

### 冷备快照恢复（两阶段，可中止）
- `POST /admin/recovery/prepare {"snapshot": "..."}`
  - 全量校验快照（库可读、索引自洽、每个 blob 存在且 SHA-256 与索引一致、size 一致），复制到 `staging/` 暂存
  - **不触碰现库**，准备期间索引查询、下载、下架全部照常
  - 坏快照返回 400，现库保持不变
- `POST /admin/recovery/commit`
  - 提交前再次校验暂存副本 + 确认下架库可读
  - 暂存目录提升为新版本 `releases/r-NNNN`，通过 `os.replace` **原子换链** `current`，请求只能看到旧版或新版
  - 切换后下架记录继续生效：恢复前下架、恢复途中确认下架的包，索引和下载均 404
- `POST /admin/recovery/abort` 丢弃暂存，回到 idle
- `GET /admin/recovery`、`GET /admin/recovery/events` 状态机与事件审计
- `GET /admin/snapshots` 列出快照并标注校验结果（预置一个好快照、一个坏快照）

### 安全兜底
- **坏快照不能替换现库**：校验失败的快照进不了暂存/提交，`current` 链接不变
- **下架记录读不到就暂停供包**：下架库丢失或损坏时，所有供包接口（列表/索引/下载/上传）返回 **503**，`/health` 标记 `paused`；恢复提交同样被 503 拒绝。下架库恢复后供包自动恢复，无需重启

### 取包批次（构建机分次下载 · 换库后仍取同一套包）
构建机按锁文件分次下载时，先按清单建一个批次，确认后凭批次号逐包取。设计保证：

- `POST /v1/batches` 接收 `{name, tag, sha256}` 清单，**整批只在一个确定的现库版本**
  （建批瞬间的 `current` release 目录）上核对索引与文件
  - 缺件（索引无该 name/tag、或磁盘无 blob）、摘要不符（索引摘要或文件实际哈希与预期不符）、
    size 不符、**已下架**，任一出现则整批 **409** 并逐条列出问题；不创建批次，**不开放部分下载**
  - `confirm` 默认 `true`：校验通过即确认可下载；传 `false` 只建 pending 草稿，需再调用 confirm
- 校验通过后，整批 blob 复制到 `batches/<batch-id>/blobs/` 并写 `meta.json`（自包含保留）
- `GET /v1/batches/{batch_id}/blobs/{sha256}` 取包
  - 只接受该批清单内的摘要，清单外一律 404；pending 未确认或已关闭批次一律 409
  - **每次取包都重新读 `takedowns.db`**：已下架 404；下架库读不到 **503** 停供
  - 保留文件读取与摘要校验在同一把批次锁内完成，文件缺失/被篡改则 404（fail-closed）
- **换库 / 退役 / 重启后仍可取**：批次文件自包含。`current` 切到新现库、旧 release 目录被
  移走、服务重启，只要批次未关闭，取包仍可用（`GET /v1/batches` 从磁盘恢复）
- `DELETE /v1/batches/{batch_id}` 关闭批次：标记 closed 后不再受理下载（409），
  删除该批 `blobs/`；**其他批次不受影响**；重复关闭幂等。服务启动时也会清理已关闭批次的残留文件

关键不变量：**下架判定发生在每个供包请求上，数据源是独立的 `takedowns.db` 而不是现库**，
所以无论 `current` 指向哪个版本、批次是何时建的，下架集合始终连续。

## 2. 目录布局

```
data/
├── current -> releases/r-0002      # 原子切换的符号链接
├── releases/r-0001/…               # 每次提交一个完整自包含版本
│   ├── registry.db                 # 现库索引（随恢复替换）
│   └── blobs/<sha256>
├── takedowns.db                    # 下架记录，独立持久，不随备份回滚
├── control.db                      # 恢复状态机 + 事件审计
├── snapshots/                      # 预置冷备快照（含 snap-…-bad）
├── staging/                        # prepare 暂存，commit/abort 后清空
└── batches/<batch-id>/             # 取包批次，自包含保留
    ├── meta.json                   # 批次清单 + 状态（open/pending/closed）
    └── blobs/<sha256>              # 建批时复制的包；关批后删除
```

## 3. 用 Docker Compose 启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:8000/health
# 交互式 API 文档： http://127.0.0.1:8000/docs
```

数据全部持久化在宿主机 `./data`（容器内 `/data`）。重置演示环境：

```bash
./demo/reset-via-docker.sh
```

不用 Docker 时也可本地运行：

```bash
pip install -r requirements.txt
ARTIFACT_DATA_DIR=./data python -m uvicorn app.__main__:app --host 0.0.0.0 --port 8000
```

## 4. 演示：恢复与下架交错的 API 请求

```bash
./demo/demo.sh                  # 默认 http://127.0.0.1:8000，可重复执行
BASE_URL=http://host:port ./demo/demo.sh
```

脚本按顺序演示：

1. 正常按标签查索引、按摘要拉包
2. `prepare` 好快照（现库不动，供包照常）
3. 准备期间紧急下架两个包：一个现库/快照都有，一个仅快照里有（提前封死）
4. `commit` 原子切换
5. 切换后验证：两个已下架包索引/下载全部 404，未下架包正常，下架记录仍在
6. 对坏快照 `prepare` 被 400 拒绝、现库不受影响
7. 再 `prepare` 后 `abort`，现库保持不变

### 取包批次演示：建批后换库取包

```bash
./demo/batch-demo.sh            # 独立脚本，可重复执行
```

脚本按顺序演示：上传两个内容唯一的新包 → 建批 → 混入缺件包整批 409 → `prepare`+`commit`
切换现库（新包从现库消失）→ 仍凭批次号取到同一套包（清单外的摘要 404）→ 下架其中一个包后
该批不再提供它（同批其他包仍可取）→ 关批后不再受理下载并释放文件。脚本每次上传新内容，
可反复执行。

### 等价的手工请求序列

```bash
# 查索引 -> 拿摘要 -> 拉包
curl -s http://127.0.0.1:8000/v1/artifacts/libalpha/tags/1.0
curl -s -OJ http://127.0.0.1:8000/v1/blobs/<sha256>

# prepare 期间一切照常
curl -s -X POST http://127.0.0.1:8000/admin/recovery/prepare \
  -H 'Content-Type: application/json' -d '{"snapshot":"snap-2026-11-good"}'

# 恢复途中确认下架（可针对快照里才出现的摘要）
curl -s -X POST http://127.0.0.1:8000/admin/takedowns \
  -H 'Content-Type: application/json' \
  -d '{"sha256":"<sha256>","reason":"emergency during recovery"}'

curl -s -X POST http://127.0.0.1:8000/admin/recovery/commit
# 之后 GET 索引和下载该摘要均为 404
```

### 取包批次 API 请求（建批 → 换库 → 取包）

```bash
# 1) 建批：包名、标签、预期 SHA-256 清单；整批在同一现库核对
curl -s -X POST http://127.0.0.1:8000/v1/batches \
  -H 'Content-Type: application/json' \
  -d '{"items":[
        {"name":"libalpha","tag":"1.0","sha256":"<alpha-sha256>"},
        {"name":"libbeta","tag":"2.0","sha256":"<beta-sha256>"}]}'
# 201 -> {"batch_id":"<uuid>","state":"open",...}
# 409 -> {"detail":{"error":"batch validation failed","problems":[...]}}（整批拒绝）

# 2) 换现库（例如冷备恢复提交）；旧 release 目录可直接移走
curl -s -X POST http://127.0.0.1:8000/admin/recovery/prepare \
  -H 'Content-Type: application/json' -d '{"snapshot":"snap-2026-11-good"}'
curl -s -X POST http://127.0.0.1:8000/admin/recovery/commit

# 3) 凭批次号 + 摘要取包（只能取该批清单内的摘要）
curl -s -OJ http://127.0.0.1:8000/v1/batches/<uuid>/blobs/<alpha-sha256>
# 清单外摘要 404；已下架 404；下架库读不到 503；批次已关 409

# 4) 构建结束关批：不再受理下载，释放本批保留文件
curl -s -X DELETE http://127.0.0.1:8000/v1/batches/<uuid>
```

## 5. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康态，含下架库可读性与恢复状态机 |
| GET | `/v1/artifacts[?name=]` | 列表（过滤下架） |
| GET | `/v1/artifacts/{name}/tags/{tag}` | 按标签查索引，下架/不存在 → 404 |
| GET | `/v1/blobs/{sha256}` | 按摘要下载，下架/不存在 → 404 |
| POST | `/v1/artifacts` | 上传（Header 带 name/tag，body 为内容） |
| POST | `/v1/batches` | 建取包批次（清单校验，整批同库；`confirm:false` 建草稿） |
| POST | `/v1/batches/{id}/confirm` | 确认 pending 批次可下载（幂等） |
| GET | `/v1/batches[?]` | 批次列表 / `GET /v1/batches/{id}` 批次详情 |
| GET | `/v1/batches/{id}/blobs/{sha256}` | 凭批次号+摘要取包（仅限该批清单；每次挡下架） |
| DELETE | `/v1/batches/{id}` | 关闭批次：停供并释放保留文件（幂等） |
| POST | `/admin/takedowns` | 按 SHA-256 下架（幂等） |
| GET | `/admin/takedowns` | 下架记录 |
| GET | `/admin/snapshots` | 快照清单及校验结果 |
| POST | `/admin/recovery/prepare` | 两阶段恢复：校验 + 暂存 |
| POST | `/admin/recovery/commit` | 原子切换（下架库不可读则 503） |
| POST | `/admin/recovery/abort` | 放弃暂存 |
| GET | `/admin/recovery` `/events` | 状态机与审计事件 |

## 6. 自测结果

测试：`pip install -r requirements-dev.txt && python -m pytest tests/ -q`

```
28 passed
```

覆盖：供包/上传、下架后索引与下载 404、恢复准备期间照常服务、准备期间下架在 commit 后继续生效（含仅快照存在的包）、abort、坏快照被拒且现库不变、重复 prepare 冲突、未知快照、下架库丢失/损坏时供包 503 且 commit 被拒、恢复后自动恢复供包。

批次新增覆盖（`tests/test_batches.py`）：建批后取包、清单外摘要 404、pending 需 confirm、
缺件/索引摘要不符/磁盘文件摘要不符/已下架均整批 409 且不创建批次、清单为空/坏摘要/批内重复 400、
建批后换库并物理移走旧 release 仍可取、真实模块重载（模拟重启）后未关闭批次仍可取、
建批后再下架该包取包 404、下架库丢失/损坏时批次取包 503 且建批 503、关批后取包 409 且保留文件删除、
其他批次不受影响、关批幂等、保留文件被篡改时取包 404、关闭批次重启后仍为 closed。

另在真实 uvicorn 进程上执行 `demo/demo.sh` 与 `demo/batch-demo.sh`（均 exit 0），
并用真实进程手工验证：建批 → `prepare/commit` 换库 → `rm -rf` 退役旧 release →
批次取包 200；`kill -9` 重启进程后未关闭批次取包 200；关批后 409 且 `blobs/` 已删；
下架库移走/写坏时批次取包 503、恢复后 200。

## 7. 剩余工作 / 已知边界

- 本环境无 Docker 守护进程，Compose 仅做了 YAML / Dockerfile 静态校验，未实际 `docker compose up`；容器构建逻辑与本地运行入口一致，建议在有 Docker 的环境执行一次 `./demo/reset-via-docker.sh` 复核
- 管理接口未加鉴权，生产部署应放在内网或加网关认证
- 历史 release 目录未做自动垃圾回收（保留是为了可回滚审计），需要时可按保留策略清理；
  取包批次同理，未关闭的批次会一直占用 `batches/<id>/` 的磁盘空间，需要上游流程负责关批或另加超时回收
- 批次保留文件按整批复制，建批耗时与占用随清单大小线性增长；未做增量/去重（同一摘要在不同批次会重复落盘）
- 大文件目前整包读入内存返回，未做流式/分块与 Range 支持（批次取包同样如此）
- 建批的「同一现库版本」靠建批瞬间解析 `current` 得到 release 目录；若运维在复制途中直接删除该
  release 目录，复制会失败并整批回滚（不会产生半批），但没有自动重试
- 单实例设计；多实例部署需要把状态机锁/批次锁换成分布式锁，并考虑共享卷的语义
