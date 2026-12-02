# CI 构建缓存 API

共用的 SDK 编错了, 值班员撤回一件制品后, 它和直接或间接依赖它的制品都不能再命中,
流水线取缓存未命中时自行重建, 撤回后迟到的上传若仍引用失效依赖会被拒收。

FastAPI + SQLite(WAL), Docker Compose 一键启动。
`POST /artifacts` 同时支持两种上传:

- `application/json`(原协议): `{cache_key, content_b64, dependencies[]}`, base64 正文, 适合小制品;
- `application/octet-stream`(新增流式协议): 请求体就是原始字节, **缓存键和依赖编号放在查询参数**,
  边收边写暂存文件、分块入库, 正文缓冲不随制品大小增长, 适合 CI 上传大制品。

## 启动

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000, 数据与暂存都在 named volume cache-data (/data) 中
```

本地不起 Docker 也可以跑(与 Dockerfile 里的启动命令相同):

```bash
pip install -r requirements.txt
CACHE_DB_PATH=./cache.db CACHE_STAGING_DIR=./staging \
  python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

环境变量:

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CACHE_DB_PATH` | `/data/cache.db` | SQLite 数据库路径 |
| `CACHE_STAGING_DIR` | `<数据库所在目录>/staging` | 流式上传的暂存目录; 启动时清空其中残留 |

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/artifacts` | 上传缓存, 按 `Content-Type` 分流(见下) → `201 {id, cache_key, dependencies}`; 依赖已失效/不存在 → `409` 并列出 `invalid_dependencies` / `unknown_dependencies`; 参数错误 → `422`; 不支持的类型 → `415` |
| POST | `/artifacts/stream` | 与 `/artifacts` 流式分支完全相同的别名, 方便显式标注 |
| POST | `/artifacts/{id}/revoke` | 按编号撤回: 该制品及所有直接、间接依赖它的制品一并失效, 返回 `{revoked, invalidated}` |
| GET | `/cache/{cache_key:path}` | 按键取最新可用制品: 默认原 JSON `{hit:true, artifact_id, content_b64}`; 加 `?raw=1`(或 `Accept: application/octet-stream`)改为分块流式返回原始字节, 响应头 `X-Artifact-Id` 带编号; 未命中返回 `{hit:false}` |
| GET | `/healthz` | 健康检查 |

## 流式上传大制品(CI 用法)

请求: `POST /artifacts?cache_key=<键>&dependencies=<依赖编号...>`,
头 `Content-Type: application/octet-stream`, 请求体为制品原始字节。
查询参数里的依赖编号支持三种写法(可混用、去重、排序后存储):

- 重复参数: `?dependencies=1&dependencies=2`
- 逗号分隔: `?dependencies=1,2`
- JSON 数组: `?dependencies=[1,2]`

缓存键参数名支持 `cache_key`(也接受 `cacheKey` / `key`);
依赖参数名支持 `dependencies`(也接受 `dependency` / `dep_ids` / `dependency_ids` / `deps`)。

### curl 示例

```bash
# 1) 准备一个大制品(例如打包好的构建产物)
tar -czf build-artifact.tar.gz ./target

# 2) 流式上传: 键 + 依赖编号走查询参数, 原始字节走请求体
curl -sS -X POST \
  'http://127.0.0.1:8000/artifacts?cache_key=linux-x64-build&dependencies=12&dependencies=13' \
  -H 'Content-Type: application/octet-stream' \
  --data-binary @build-artifact.tar.gz
# -> 201 {"id": 42, "cache_key": "linux-x64-build", "dependencies": [12, 13]}

# 3) 原取缓存接口读回相同字节(JSON + base64), 流水线可直接解码
curl -sS 'http://127.0.0.1:8000/cache/linux-x64-build' \
  | python3 -c 'import json,sys,base64; print(len(base64.b64decode(json.load(sys.stdin)["content_b64"])))'

# 4) 大制品也可以用 raw 接口分块拉原始字节(不做 base64 膨胀)
curl -sS 'http://127.0.0.1:8000/cache/linux-x64-build?raw=1' -o build-artifact.tar.gz
```

完整的可运行演示(含 16MiB 制品上传、两种读回逐字节比对、JSON 级联撤回流程):

```bash
./demo.sh http://127.0.0.1:8000
```

### Python(标准库)示例

```python
import urllib.request

data = open("build-artifact.tar.gz", "rb").read()  # 生产中可分块/文件对象发送
req = urllib.request.Request(
    "http://127.0.0.1:8000/artifacts"
    "?cache_key=linux-x64-build&dependencies=12,13",
    data=data, method="POST",
    headers={"Content-Type": "application/octet-stream"},
)
with urllib.request.urlopen(req) as resp:
    print(resp.status, resp.read())  # 201 {"id": ...}
```

## 演示与自测

```bash
./demo.sh                 # 演示: JSON 全流程 + 流式上传/读回比对
python3 selftest.py       # 原断言式自测(20 项, 含并发), 针对全新空库
python3 stream_selftest.py [BASE_URL]   # 流式专项自测(33 项), 只依赖标准库
```

`stream_selftest.py` 覆盖:

- octet-stream 上传 + 原 JSON 接口 / `?raw=1` 读回, 8MiB 与 512KiB 载荷 SHA256 一致;
- 重复/逗号/别名查询参数、缺键 422、非法编号 422、错误 Content-Type 415;
- **慢传期间撤回依赖**: 用原生 socket 发出首块后挂起, 期间并发完成 JSON 上传、取缓存、
  撤回依赖(实测撤回约 8ms 返回, 不被慢传阻塞); 收齐后提交时复检发现依赖已撤回 → `409`
  且 `invalid_dependencies` 指出该编号; 数据库无此行、暂存目录无残留;
- **接收中断**: 发到一半断连 → 键未命中、无入库行、暂存文件清理; 之后服务仍可正常上传;
- **慢传但依赖始终有效** → 201 且读回哈希一致;
- 配合环境变量 `STAGING_DIR` / `CACHE_DB_PATH` 可直接核对服务端暂存目录与 SQLite。

重启残留清理的手动验证方式(已在本环境实测): 服务运行中 `kill -9` 一个慢传进程,
暂存目录会留下 `artifact-*.part`; 重新启动服务时 lifespan 清空暂存目录并打印
`removed N uncommitted staging residual(s)`, 已提交制品仍可读回。

## 设计要点

- **流式接收, 缓冲不随大小增长**: `async for chunk in request.stream()` 把每个 ASGI 块
  直接写入本次尝试独占的暂存文件 `staging/artifact-<uuid>.part`(uvicorn 超过 64KiB
  累积即暂停读入, 处理器持续排空); 接收路径不持有数据库连接或写事务。
- **分块入库**: 收齐后在线程池中开启 `BEGIN IMMEDIATE`, 先复检依赖, 再插入
  `zeroblob(大小)` 占位行, 通过 `sqlite3.Connection.blobopen` 的增量 BLOB 句柄按
  256KiB 块把暂存文件写进 BLOB, 最后写依赖关系并提交。Python 侧常驻缓冲与制品大小无关
  (tracemalloc 实测入库段 Python 分配峰值约 0.5MiB)。
- **提交时一致性**: 依赖校验与插入在同一个 `BEGIN IMMEDIATE` 写事务内, 与撤回的递归失效
  事务串行化: 要么撤回先提交(上传复检看到失效 → 409), 要么上传先提交(撤回闭包把它一并
  失效)。慢传的整个接收阶段不占写锁, 所以等字节期间同进程的其他上传/撤回/取缓存照常提交。
- **失败清理**: 接收中断(对端断连抛 `ClientDisconnect`)、参数/依赖 409、入库异常都会
  回滚事务(不新增 artifacts 行), 并在 `finally` 中删除本次暂存文件。
- **重启恢复**: 启动时清空 `CACHE_STAGING_DIR` 全部内容——崩溃/kill -9 的半成品只可能在
  暂存目录里(SQLite 事务原子提交, 不存在半条制品); 已提交数据在 SQLite 卷中不受影响。
- **失效传播**: 撤回用递归 CTE 沿 `artifact_deps` 求下游闭包, 同事务置 `valid=0`;
  重复撤回幂等(`invalidated` 为本次新失效数)。
- **读写互不阻塞**: WAL 下读不阻塞写、写不阻塞读; `(cache_key, valid, id DESC)` 索引
  定位最新有效记录, 撤回反查走 `artifact_deps(dep_id)` 索引。
- **大制品读取**: `GET /cache/{key}?raw=1` 用只读 BLOB 句柄按块流式返回; 默认 JSON
  接口保持原 `content_b64` 协议不变。

## 本次交付的实测记录(2026-12-02, 本机 Python 3.11 + 已安装 requirements)

- 原 `selftest.py` 20 项全部通过(含 4 读线程 + 2 上传线程 + 1 撤回线程并发场景),
  针对全新空库与改动后代码; `demo.sh` 8 个原始步骤 curl 全流程通过。
- 新增 `stream_selftest.py` 33 项全部通过: 8MiB 经 JSON 与 `?raw=1` 读回 SHA256 一致;
  96MiB 慢传(4s trickle)成功且哈希一致, raw 取回时服务端 RSS 稳定在 ~71MB;
  慢传挂起期间撤回依赖 8ms 提交, 慢传最终 `409 {"invalid_dependencies":[7]}`;
  中断上传无入库行、暂存清空。
- 重启测试: 植入的文件/目录残留与一次真实 `kill -9` 慢传留下的 2MiB `.part`,
  均在重启时被清扫(日志 `removed 2/1 uncommitted staging residual(s)`);
  重启后 8MiB/512KiB/96MiB 已提交制品哈希一致可读, 已撤回编号仍返回 409, 新上传成功。
- 内存边界: 分阶段 RSS 采样显示分块 blob 入库在 16/96MiB 下服务端进程峰值基本持平
  (~46MB, 不含框架基线的隔离测量); 朴素"整文件读入再绑定"在 16MiB 时峰值已达 ~93MB。
  说明: SQLite 对 `INSERT zeroblob(N)` 占位语句本身有一次性的原生临时分配(约 2N,
  语句结束即释放, 服务端 RSS 随后回落到基线), 发生在提交事务内而非等字节阶段。

## 未完成 / 说明

- **本环境没有 Docker/容器运行时**(无 `docker`/`podman` 可执行文件、无守护进程),
  因此 `docker compose up --build` 与 `Dockerfile` 未在本机实际构建运行;
  `docker-compose.yml` 已通过 YAML 解析校验, 应用以与镜像 CMD 相同的
  `uvicorn app.main:app --host 0.0.0.0 --port 8000` 方式在本机实测。
  在有 Docker 的环境应先跑 `docker compose up --build` 再 `./demo.sh` 与两个自测。
- 无认证鉴权、无容量清理策略(制品只增不删, 暂存/数据库卷需运维监控), 生产化需补充。
- 默认 JSON 取缓存仍按原协议把内容 base64 进 JSON 响应(大制品请用 `?raw=1` 或
  流式上传配套的 raw 读取); 未给 JSON 接口做 base64 分块流式编码。
