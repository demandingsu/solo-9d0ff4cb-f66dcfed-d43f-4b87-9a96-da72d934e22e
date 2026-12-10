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
app/web.py            Flask 上传与结果页
scripts/generate_wals.py  生成两台终端的日志（含撞号与半写尾批）
scripts/probe_cli.py      命令行核对
tests/                单测、Web 自测、内存与同进程复用核对
```

## Docker Compose 启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

容器以单进程单线程运行 Flask，上传数据保存在命名卷 `upload-data` 中。

## 本地自测

```bash
python3 -I tests/test_wal_reconstruct.py     # 核心逻辑（标准库即可）
python3 -I scripts/generate_wals.py --out-dir data/torn --size-mib 64
python3 -I scripts/generate_wals.py --out-dir data/complete --size-mib 64 --complete
python3 -I tests/check_memory.py \
    --torn-a data/torn/terminal-A.jwal --torn-b data/torn/terminal-B.jwal \
    --complete-a data/complete/terminal-A.jwal --complete-b data/complete/terminal-B.jwal
```

Web 自测需要 Flask：`python tests/test_web.py`。
