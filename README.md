# 检定终端 WAL 报告追查台

两台检定终端从同一份台账恢复后各自签发报告。本工具读取两台终端**从空台账
开始记录**的自定义 WAL（预写日志），按「签发记录所在提交结束时」的台账
快照复原报告，再跨终端比对同号报告，并通过 Flask 网页展示。

## 业务规则与复原语义

- 样品台账按样品号记录**送检方**与**绝缘电阻读数**；签发记录只记**报告号
  与样品号**。
- 报告内容取自签发所在**提交结束时刻**的样品信息；该样品之后的更正不会
  改变已经复原出的原报告。
- 只恢复**完整提交**：没有提交标记收尾的批次是半写尾批（残批），整批跳过，
  页面显示残批的**起始字节偏移**。
- 比对结果：
  - **同号异内容**：逐行列出报告号、来源终端、样品号、送检方、原读数；
  - **同号同内容**：只列一次，并注明涉及哪些来源终端。

## 自定义 WAL 格式

只允许顺序追加，每条记录为 24 字节大端头部 + 定长 payload：

| 字段 | magic | crc32 | type | rsv | plen | seq | txn |
|---|---|---|---|---|---|---|---|
| 长度 | 4 B (`JWAL`) | 4 B | 1 B | 1 B | 2 B | 4 B | 8 B |

- crc32 覆盖头部第 8 字节起的部分与 payload；seq 从 0 连续递增。
- type：`1` 样品（46 B：sid/送检方/读数）、`2` 签发（26 B：报告号/sid）、
  `3` 提交标记（空 payload）。同 txn 的记录以提交标记收尾，否则为残批。
- 样品 payload：`sid(int32) | 送检方长度(uint16) | 送检方(UTF-8, 32 B) |
  读数(float64)`；签发 payload：`报告号长度(uint16) | 报告号(UTF-8, 20 B) |
  sid(int32)`，均为大端定长，两台终端记录按字节对齐。
- 魔数、CRC、序号、批次错误按结构性损坏处理并报错；残批是合法的半截写入，
  不报错，只给偏移。

## 补签页：单终端副本开账与并发补签

追查页只比对历史签发；补签页（`/backfill`，首页与页头均有入口）允许检定员
**用单台终端的一份 JWAL 副本开账**，为已入账样品补签报告。

### 操作流与业务规则

1. 在 `/backfill` 上传**一份** JWAL（`POST /backfill/ledgers`）。服务回放
   完整提交：原日志末尾的半写尾批**作废**，其起始偏移与丢弃字节数显示在
   工作台；尾批里的样品/签发均不入账。
2. 检定员输入样品号「查看」（`GET /backfill/<lid>?sid=…` 或
   `GET /backfill/api/<lid>/samples/<sid>`），页面显示送检方、最新读数、
   台账版本，并签发一个绑定 `(sid, version)` 的**查看凭证**。
3. 检定员填报告号点「签发」（`POST /backfill/<lid>/sign`，JSON 接口为
   `POST /backfill/api/<lid>/sign`）。同事可在另一窗口用复测表单
   （`POST /backfill/<lid>/retest`）录入该样品的复测读数。
4. **查看版本守卫**：每次已提交的复测都使该样品版本 +1——即使新读数与
   原值完全相同——旧凭证签发一律返回 `409 stale_view`，必须重新查看才能
   签发。复测只影响对应样品的版本，其他样品的旧凭证不受影响。
5. **拒签不占号**：「拒签」（`POST /backfill/<lid>/reject`）只写审计记录，
   不写 JWAL、不占用报告号，同一号之后仍可签发。
6. **号段唯一**：原日志中所有已签报告号与本账新签的号进入 `used_rids`
   （SQLite 主键 + 进程内锁 + `fcntl` 文件锁）。账内已签过的号不能再用；
   两人同时用同一**新号**给不同样品签发时，只有一人成功（另一人收到
   `409 rid_used`）。

### 持久化、字节保留与崩溃恢复

每个会话位于上传根目录的 `backfill/<lid>/`（Docker 中即命名卷
`upload-data` 内的 `/data/uploads/backfill/<lid>/`）：

| 文件 | 作用 |
|---|---|
| `original.jwal` | 上传副本，逐字节留档、永不修改 |
| `ledger.jwal` | 权威补签日志：开头**逐字节复制**原日志的完整提交前缀（残批尾截去），之后顺序追加复测样品批/补签签发批，每批含提交标记并 `fsync` |
| `state.db` | SQLite 物化状态：在档样品最新值与每样品版本、报告快照、已用号、查看凭证、拒签审计；JWAL 为权威日志，重开时回放重建 |
| `session.json` | 开账元数据（原始大小、残批偏移、前缀记录数等） |

* 下载（`GET /backfill/<lid>/download`）得到的 `ledger.jwal` 可直接用
  追查页或 `scripts/probe_cli.py` / `app.reconstruct.analyze` 复原：
  原日志完整提交字节不变，补签报告取**补签签发所在提交结束时刻**的
  样品快照，即检定员重新查看后确认的送检方与读数。
* 追加采用「整批构造 → 追加写入 → flush → fsync」。写入途中强停服务再
  启动，重开账时回放发现末尾半写尾批即截断作废：此前已确认（已响应成功）
  的复测与签发都在完整提交中，重启后仍然有效；半写尾批中尚未签成的报告号
  从未进入 `used_rids`，可继续用于补签。

### 补签 JSON API（便于并发/脚本驱动）

```text
GET  /backfill/api/<lid>/state            会话状态与最近报告
GET  /backfill/api/<lid>/samples          全部在档样品（sid/client/读数/版本）
GET  /backfill/api/<lid>/samples/<sid>    查看样品，返回 view_token
POST /backfill/api/<lid>/retest           {"sid":1,"resistance":128.5}
POST /backfill/api/<lid>/sign             {"sid":1,"rid":"BF-001","view_token":"…"}
POST /backfill/api/<lid>/reject           {"sid":1,"rid":"…"}
```

错误响应为 `{"ok":false,"code":...,"message":...}`，状态码：
`400 invalid_input/bad_jwal`、`404 ledger_not_found/unknown_sid`、
`409 stale_view/rid_used/view_required`。

## 内存设计（Linux 单进程，峰值 RSS 增量 ≤ 32 MiB，实测约 1.4 MiB）

- 解析全程流式读取（64 KiB 缓冲），不在内存保留日志内容；
- 样品台账只保留**在档样品**的最新值，样品号复用时旧值立即释放；生成器
  用有界样品池（默认 2000）模拟真实台账，日志再长也只反复更正同一批样品，
  因此台账字典规模与日志长度无关；
- 报告仅在签发时产出（总量很小），比对结果放内存匿名 SQLite（关闭即释放），
  进程不累积报告对象；
- 每个终端独立从空台账回放，互不影响；同进程可连续核对多对日志而不累积
  内存（见 `tests/check_memory.py`，3 次断尾后再核对完整日志）。

## 目录

```
app/wal.py            WAL 编码/流式解析（残批偏移、CRC、序号校验）
app/reconstruct.py    提交粒度回放、快照复原、SQLite 落盘与撞号比对
app/backfill.py       补签台账引擎：开账、版本守卫、号段唯一、追加落盘与断尾恢复
app/backfill_web.py   补签蓝图：工作台表单、JSON API、JWAL 下载
app/web.py            Flask 上传与追查结果页（注册补签蓝图与导航）
app/templates/backfill/  补签入口页与工作台
scripts/generate_wals.py  生成两台终端的日志（含撞号与半写尾批）
scripts/probe_cli.py      命令行核对
tests/                单测、Web 自测、补签端到端、内存与同进程复用核对
```

## Docker Compose 启动

```bash
docker compose up --build
# 追查页：http://localhost:8000/
# 补签页：http://localhost:8000/backfill
```

容器以单进程单线程运行 Flask（并发签发由台账引擎的锁与 SQLite 唯一约束
保证），上传的追查数据与补签会话（含 `ledger.jwal`、`state.db`）都保存在
命名卷 `upload-data`（容器内 `/data/uploads`）中；`docker compose restart`
或强停容器后再启动，已确认的复测与签发自动回放恢复。

## 本地自测

```bash
python3 -I tests/test_wal_reconstruct.py     # 核心逻辑（标准库即可）
python3 tests/test_web.py                    # 追查页 Web 自测（需要 Flask）
python3 tests/test_backfill.py               # 补签页端到端（17 个用例，含 64MiB 随仓日志）
python3 -I scripts/generate_wals.py --out-dir data/torn --size-mib 64
python3 -I scripts/generate_wals.py --out-dir data/complete --size-mib 64 --complete
python3 -I tests/check_memory.py \
    --torn-a data/torn/terminal-A.jwal --torn-b data/torn/terminal-B.jwal \
    --complete-a data/complete/terminal-A.jwal --complete-b data/complete/terminal-B.jwal
```

Web 自测需要 Flask：`python tests/test_web.py`；补签测试同样需要 Flask
（`python tests/test_backfill.py`，其中随仓 64 MiB 日志用例存在时自动运行）。
