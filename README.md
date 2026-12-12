# ringlog

Thread-safe structured ring-buffer logger — pure Python standard library.

## 用途

`logging` 模块很重，且默认无界累积、只有字符串消息。ringlog 面向需要**有界内存占用 + 结构化字段 + 之后可查询**的场景（长跑服务、嵌入式脚本、CLI 调试日志）：固定容量环形缓冲自动淘汰最老记录，字段以 JSON 行落盘，支持级别过滤、异步轮转、按条件查询缓冲内容。

## 特性

- **环形缓冲** — 固定容量 O(1) 追加，超出自动淘汰最旧记录
- **级别过滤** — DEBUG < INFO < WARNING < ERROR < CRITICAL
- **结构化字段** — `log.info("served", status=200, path="/")`，JSON 行输出
- **异步落盘** — 后台线程批量写文件，带大小轮转（`.1`、`.2` 备份）
- **查询 API** — `query(level=, contains=, since=, until=, limit=)`、`tail(n)`、`stats()`
- **线程安全** — 缓冲、队列、文件写入均加锁
- **零依赖** — Python 3.8+

## 示例

```python
from ringlog import Logger, Level

log = Logger("web", capacity=500, level=Level.INFO, sink="app.log", rotate_bytes=1_000_000)
log.info("server started", port=8080)
log.error("db down", host="db1")
try:
    1 / 0
except ZeroDivisionError as e:
    log.exception("boom", e)

for rec in log.query(level=Level.ERROR):
    print(rec.iso, rec.message, rec.fields)

print(log.stats())
log.close()   # drain async queue
```

## 测试

```bash
python -m unittest discover -s tests -v
```

MIT License.
