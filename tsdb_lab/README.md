# 冷热分区时序数据库实验（带快照隔离与崩溃切换恢复）

一个零第三方依赖的教学型时序数据库，演示四件事如何围绕**同一条分界水位线
`cutoff`** 协同工作：写入路由、跨分区查询、重新打包（repack）、历史清理。

## 核心不变量

### 1. 统一分界 cutoff

同一条单调递增的 `cutoff` 同时约束三个子系统：

| 子系统 | cutoff 的语义 |
| --- | --- |
| 写入路由 | **所有**写入都追加到现役热日志——包括 `ts < cutoff` 的迟到记录；cutoff 只在 repack 时决定哪些记录有资格迁冷 |
| 查询 | 快照记录创建时的 cutoff，跨冷热两区合并，同主键 `(series, ts)` 按 `version` 决胜 |
| 历史清理 | 只有 `max_ts < cutoff` 的旧代文件允许进入删除清单；跨越分界的旧热日志永久保留 |

### 2. 版本决胜（迟到记录不覆盖慢查询的旧版本）

每条记录带全库单调递增的 `version`，同主键高版本永远胜出。慢查询持有的
**快照**冻结文件世代：

- 热区：记录列表在快照创建时拷贝；
- 冷区：段文件不可变，快照在注册表中钉住它依赖的全部文件。

因此 repack 产生的迁移副本（哪怕同主键、新版本）无法覆盖慢查询已经拿到的
旧版本；快照关闭前，逐段移交会跳过它钉住的文件。

### 3. 崩溃切换状态机

`SWITCH.json` 两状态 + `MANIFEST.json` 原子提交：

```
准备暂存区 ──写──> prepared ──rename 现役目录 + 提交 manifest──> switched ──删日志/清理──> 完成
                       │                                                    │
                  进程中止                                              进程中止
                       ↓                                                    ↓
              重放：回滚，恢复旧目录                          重放：确认新目录（manifest 缺失则据日志补提交）
```

- `prepared`：现役目录从未切换，暂存热日志/临时冷目录全部丢弃，旧目录原样恢复；
- `switched`：rename 已发生，新冷目录带 `_SUCCESS` 校验和；若 manifest 已落盘则
  直接确认，否则依据切换日志补做 manifest 提交，再确认。

### 4. 两种历史保留策略

- `retain`：旧代文件长期保留，磁盘随 repack 轮次**线性累积**；
- `handoff`：逐段移交——无快照钉住的旧代文件在 repack 确认时立即删除，
  被钉住的登记到 `pending_delete`，快照释放后由 `cleanup_history()` 回收。
  磁盘占用恒定在最新一代。

## 目录布局

```
<root>/
├── MANIFEST.json            # 现役世代、cutoff、version 游标、pending_delete
├── SWITCH.json              # 仅切换期间存在（prepared/switched）
├── hot/
│   ├── hot-0001.log         # 追加写 JSONL；最新一份是现役日志
│   ├── .staged-hot-0002.log # repack 暂存（崩溃恢复时清理）
│   └── hot-0002.log
└── cold/
    ├── .tmp-cold-0002/      # 暂存冷目录（崩溃恢复时清理）
    └── cold-0002/
        ├── META.json        # 段清单 + 主键→字节偏移索引 + 时间边界
        ├── _SUCCESS         # 提交标记 + META 的 sha256
        └── seg-0001.log     # 按 (series, ts) 排序去重的不可变段
```

## 快速开始

```bash
# 端到端交错样例（5 个场景，全部带断言）
python3 -I demo/scenarios.py

# 正确性测试（14 个用例，含崩溃恢复与并发压力）
python3 -I -m unittest discover -s tests -v
```

`-I` 为隔离模式，忽略环境变量与当前目录的第三方模块，保证只加载标准库与本包。

## API 速览

```python
from tsdb import TSDB
from tsdb.engine import RETENTION_HANDOFF

db = TSDB.open("./data", RETENTION_HANDOFF)
db.write("cpu", 100, 1.5)                 # 路由：一律进现役热日志
db.repack(cutoff=200)                      # 打包：ts<200 迁冷，k 路归并去重
db.point_query("cpu", 100)                 # 现役视图点查询

with db.snapshot() as snap:                # 慢查询一致性视图
    for row in snap.scan("cpu", row_delay=0.01):
        ...                                # 期间任何 repack/迟到写都不影响结果

db.cleanup_history()                       # 逐段移交：回收快照已释放的旧代
db.verify()                                # 校验冷目录 _SUCCESS 与段完整性
db.close()
```

## 模块划分

- `tsdb/record.py`：`Point` 模型与 JSONL 编解码、主键定义；
- `tsdb/types.py`：`HotLog / ColdSegment / ColdDir` 数据类型；
- `tsdb/engine.py`：状态机、水位线路由、归并打包、快照注册表、逐段清理、崩溃恢复；
- `tsdb/snapshot.py`：冻结视图、点查询与 k 路归并扫描（可注入行延迟模拟慢查询）；
- `tsdb/diskio.py`：原子写（tmp+fsync+rename）、目录 fsync、磁盘核算；
- `demo/scenarios.py`：写入/打包/慢查询交错样例与 retain-vs-handoff 磁盘对照；
- `tests/`：14 个 `unittest` 用例（功能、崩溃恢复、边界、并发压力）。

## 演示输出要点

场景 5 在相同负载（5 轮 × 40 点）下的实测对照：

```
策略         总占用      现役数据     累积旧文件
retain      63.8KiB     17.8KiB      46.0KiB     # 5 代冷目录全保留
handoff     18.1KiB     17.8KiB        291B      # 只留最新一代
```

两种策略的查询结果（每个主键的 value/version）完全一致。
