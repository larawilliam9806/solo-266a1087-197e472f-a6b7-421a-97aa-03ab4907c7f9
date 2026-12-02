# CI 构建缓存 API

共用的 SDK 编错了, 值班员撤回一件制品后, 它和直接或间接依赖它的制品都不能再命中,
流水线取缓存未命中时自行重建, 撤回后迟到的上传若仍引用失效依赖会被拒收。

FastAPI + SQLite(WAL), Docker Compose 一键启动。

## 启动

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000, 数据在 named volume cache-data 中
```

本地不起 Docker 也可以跑:

```bash
pip install -r requirements.txt
CACHE_DB_PATH=./cache.db uvicorn app.main:app --port 8000
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/artifacts` | 上传缓存: `{cache_key, content_b64, dependencies:[编号...]}` → `201 {id}`；依赖已失效/不存在 → `409` 并列出 `invalid_dependencies` / `unknown_dependencies` |
| POST | `/artifacts/{id}/revoke` | 按编号撤回: 该制品及所有直接、间接依赖它的制品一并失效 |
| GET | `/cache/{cache_key}` | 按键取缓存: 命中返回最新可用制品 `{hit:true, artifact_id, content_b64}`；否则 `{hit:false}` 未命中, 流水线重建 |
| GET | `/healthz` | 健康检查 |

制品内容一律 base64 编码传输, 服务端按 BLOB 存储。

## 演示与自测

```bash
./demo.sh                # 演示请求: 上传 → 取用 → 撤回级联失效 → 迟到上传被拒 → 恢复
python3 selftest.py      # 断言式自测(含并发场景), 针对全新空库运行
```

## 设计要点

- **失效传播**: 撤回时用递归 CTE 沿 `artifact_deps` 求出所有下游制品, 同一事务内置为无效;
  重复撤回幂等(`invalidated` 为本次新失效的数量)。
- **并发正确性**: 上传与撤回都在 `BEGIN IMMEDIATE` 事务里完成"校验/计算 + 写入",
  SQLite 同一时刻只有一个写事务, 因此不存在"校验时依赖有效、入库后依赖刚被撤回"的窗口:
  要么撤回先提交(上传看到失效, 409), 要么上传先提交(撤回的递归闭包把它一并失效)。
- **读写互不阻塞**: WAL 模式下读不阻塞写、写不阻塞读, 撤回期间无关缓存键的查询照常完成。
- **取缓存不扫描无关制品**: `(cache_key, valid, id DESC)` 索引直接定位该键最新一条有效记录;
  撤回反查走 `artifact_deps(dep_id)` 索引。

## 未完成 / 说明

- 本环境无 Docker, `Dockerfile` / `docker-compose.yml` 未实际构建过, 已用本地 uvicorn 跑通同一套代码。
- 无认证鉴权、无容量清理策略(制品只增不删), 生产化时需补充。
