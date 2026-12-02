"""CI 构建缓存 API.

数据模型:
  artifacts      一件制品: 编号、缓存键、内容、是否有效
  artifact_deps  制品实际用到的依赖制品编号 (artifact_id 依赖 dep_id)

两种上传方式共用 POST /artifacts:
  1. application/json: 原协议, {cache_key, content_b64, dependencies[]},
     正文为 base64, 适合小制品。
  2. application/octet-stream: 流式上传大制品, 请求体就是原始字节,
     cache_key 与 dependencies 放在查询参数
     (支持 ?cache_key=K&dependencies=1&dependencies=2 以及逗号分隔
     ?dependencies=1,2, 也接受 cacheKey/key、dep_ids/deps 等别名)。

流式上传的内存与并发:
  - 接收时把 ASGI 块直接写入本次尝试独占的暂存文件 (<STAGING_DIR>/artifact-*.part),
    每块最多一个网络读块; 入库时用 zeroblob 占位 + sqlite3 增量 BLOB 句柄
    按 256KiB 分块把暂存文件写进 SQLite BLOB。
    接收与入库的常驻缓冲都不随制品大小增长。
  - 等后续字节期间不持有任何数据库连接/写事务, async 处理器挂起在 receive 上,
    事件循环照常服务同一进程里的 JSON 上传、撤回和取缓存。
  - 整份收齐后才在 BEGIN IMMEDIATE 事务里"复检依赖 + 插入 + 写依赖 + 提交":
    依赖在提交瞬间仍有效, 制品才随事务一起可见(可命中)。
    与撤回的递归失效事务靠同一个写锁串行化, 不存在校验/入库窗口。
  - 接收中断或入库失败: 回滚事务(不新增 artifacts 行)并删除本次暂存文件。
  - 进程重启时 lifespan 清空暂存目录, 杀死进程留下的 .part 残留不会被当作制品;
    已提交的制品在 SQLite 中, 照常可取。

失效传播:
  撤回制品 X 时, 用递归 CTE 找出所有直接或间接依赖 X 的制品, 同事务一并置为无效。
  上传时若引用的依赖已失效(或不存在), 拒绝入库并返回 409 与失效编号。

并发:
  SQLite WAL 模式: 读不阻塞写, 写不阻塞读, 撤回期间无关缓存键的查询照常完成。
  上传(提交阶段)与撤回都用 BEGIN IMMEDIATE 包住"检查/计算 + 写入", 二者串行化,
  不会出现"检查时依赖有效、入库后依赖已被撤回"的漏网制品:
  要么撤回先提交(上传看到失效, 拒绝), 要么上传先提交(撤回的递归闭包把它一并失效)。
"""

import base64
import binascii
import json
import logging
import os
import shutil
import sqlite3
import tempfile
from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect

logger = logging.getLogger("cache-api")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    )
    logger.addHandler(_handler)
logger.setLevel(logging.INFO)

DB_PATH = os.environ.get("CACHE_DB_PATH", "/data/cache.db")
DB_DIR = os.path.dirname(os.path.abspath(DB_PATH))
# 暂存目录默认与数据库同卷(容器里即 cache-data 卷), 可用 CACHE_STAGING_DIR 覆盖。
STAGING_DIR = os.environ.get("CACHE_STAGING_DIR", os.path.join(DB_DIR, "staging"))

# 文件 -> SQLite BLOB 的分块大小, 以及 raw 取缓存的流式块大小。
BLOB_CHUNK = 256 * 1024

CACHE_KEY_PARAMS = ("cache_key", "cacheKey", "key")
DEP_PARAMS = (
    "dependencies",
    "dependency",
    "dependencis",  # 容错常见拼写
    "dep_ids",
    "dependency_ids",
    "deps",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS artifacts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key  TEXT    NOT NULL,
    content    BLOB    NOT NULL,
    valid      INTEGER NOT NULL DEFAULT 1,
    created_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
-- 按键取缓存只走该索引, 无需扫描无关制品
CREATE INDEX IF NOT EXISTS idx_artifacts_key_valid_id
    ON artifacts (cache_key, valid, id DESC);

CREATE TABLE IF NOT EXISTS artifact_deps (
    artifact_id INTEGER NOT NULL REFERENCES artifacts (id),
    dep_id      INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, dep_id)
);
-- 撤回时按"谁依赖了我"反查
CREATE INDEX IF NOT EXISTS idx_deps_dep_id ON artifact_deps (dep_id);
"""


def connect(check_same_thread: bool = True) -> sqlite3.Connection:
    conn = sqlite3.connect(
        DB_PATH, timeout=30, isolation_level=None, check_same_thread=check_same_thread
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@asynccontextmanager
async def lifespan(_: FastAPI):
    os.makedirs(DB_DIR, exist_ok=True)
    os.makedirs(STAGING_DIR, exist_ok=True)
    # 重启清除未提交残留: 暂存目录里的一切都是上次进程接收/入库中断后留下的
    # 半成品(数据库事务原子提交, 不会有"半条制品"留在表里)。
    removed = 0
    for name in os.listdir(STAGING_DIR):
        path = os.path.join(STAGING_DIR, name)
        try:
            if os.path.isdir(path) and not os.path.islink(path):
                shutil.rmtree(path)
            else:
                os.unlink(path)
            removed += 1
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("startup: failed to remove staging residual %s", path, exc_info=True)
    if removed:
        logger.info("startup: removed %d uncommitted staging residual(s) in %s", removed, STAGING_DIR)
    conn = connect()
    try:
        conn.executescript(SCHEMA)
    finally:
        conn.close()
    yield


app = FastAPI(title="CI Build Cache API", lifespan=lifespan)


class UploadRequest(BaseModel):
    cache_key: str = Field(min_length=1)
    content_b64: str  # 制品内容, base64 编码
    dependencies: List[int] = []  # 实际用到的依赖制品编号


class UploadResponse(BaseModel):
    id: int
    cache_key: str
    dependencies: List[int]


# ---------------------------------------------------------------------------
# 依赖校验 (JSON 与流式两条上传路径共用, 都在 BEGIN IMMEDIATE 事务内调用)
# ---------------------------------------------------------------------------

def find_unusable_deps(conn: sqlite3.Connection, deps: List[int]):
    unknown, invalid = [], []
    for dep in deps:
        row = conn.execute(
            "SELECT valid FROM artifacts WHERE id = ?", (dep,)
        ).fetchone()
        if row is None:
            unknown.append(dep)
        elif row["valid"] == 0:
            invalid.append(dep)
    return unknown, invalid


def raise_dependencies_unusable(unknown: List[int], invalid: List[int]) -> None:
    raise HTTPException(
        status_code=409,
        detail={
            "error": "dependencies_unusable",
            "invalid_dependencies": invalid,
            "unknown_dependencies": unknown,
        },
    )


# ---------------------------------------------------------------------------
# 路径一: 原 JSON 上传 (行为与基线完全一致; 在线程池中执行同步 DB 逻辑)
# ---------------------------------------------------------------------------

def upload_json(req: UploadRequest) -> UploadResponse:
    """流水线上传缓存(JSON): 键 + base64 内容 + 依赖编号, 返回新编号."""
    try:
        content = base64.b64decode(req.content_b64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(422, "content_b64 is not valid base64")

    deps = sorted(set(req.dependencies))
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        unknown, invalid = find_unusable_deps(conn, deps)
        if unknown or invalid:
            conn.execute("ROLLBACK")
            raise_dependencies_unusable(unknown, invalid)
        cur = conn.execute(
            "INSERT INTO artifacts (cache_key, content, valid) VALUES (?, ?, 1)",
            (req.cache_key, content),
        )
        artifact_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO artifact_deps (artifact_id, dep_id) VALUES (?, ?)",
            [(artifact_id, d) for d in deps],
        )
        conn.execute("COMMIT")
        return UploadResponse(id=artifact_id, cache_key=req.cache_key, dependencies=deps)
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 路径二: application/octet-stream 流式上传
# ---------------------------------------------------------------------------

def _parse_int_token(token: str, raw: str) -> int:
    try:
        return int(token, 10)
    except ValueError:
        raise HTTPException(
            status_code=422,
            detail=f"dependency id must be an integer, got {raw!r}",
        )


def parse_stream_query(query_params) -> tuple[str, List[int]]:
    """从查询参数解析 cache_key 与依赖编号.

    依赖支持: 重复参数 (?dependencies=1&dependencies=2)、逗号分隔
    (?dependencies=1,2)、JSON 数组 (?dependencies=[1,2]), 以及多个别名。
    """
    key_values: List[str] = []
    for name in CACHE_KEY_PARAMS:
        key_values.extend(query_params.getlist(name))
    key_values = [v for v in key_values if v != ""]
    if not key_values:
        raise HTTPException(
            status_code=422,
            detail="missing required query parameter 'cache_key' (non-empty string)",
        )
    cache_key = key_values[0]

    raw_values: List[str] = []
    for name in DEP_PARAMS:
        raw_values.extend(query_params.getlist(name))

    deps: List[int] = []
    for raw in raw_values:
        token = raw.strip()
        if not token:
            continue
        if token.startswith("["):
            try:
                parsed = json.loads(token)
            except json.JSONDecodeError:
                raise HTTPException(
                    status_code=422, detail=f"invalid dependencies JSON array: {raw!r}"
                )
            if not isinstance(parsed, list):
                raise HTTPException(
                    status_code=422,
                    detail=f"dependencies parameter must be an integer list: {raw!r}",
                )
            for item in parsed:
                if isinstance(item, bool) or not isinstance(item, int):
                    raise HTTPException(
                        status_code=422,
                        detail=f"dependency id must be an integer, got {item!r}",
                    )
                deps.append(item)
        else:
            for part in token.split(","):
                part = part.strip()
                if part:
                    deps.append(_parse_int_token(part, raw))

    return cache_key, sorted(set(deps))


def commit_streamed_artifact(
    cache_key: str, staging_path: str, deps: List[int]
) -> UploadResponse:
    """整份字节已落到暂存文件后调用(工作线程): 提交时复检依赖并流式入库.

    事务内: 校验依赖 -> 插入 zeroblob 占位行 -> 分块把暂存文件写入 BLOB
    -> 写依赖关系 -> 提交。任何异常都回滚, 不会留下缓存条目。
    """
    file_size = os.path.getsize(staging_path)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        unknown, invalid = find_unusable_deps(conn, deps)
        if unknown or invalid:
            conn.execute("ROLLBACK")
            logger.info(
                "stream upload rejected at commit key=%r invalid=%s unknown=%s",
                cache_key, invalid, unknown,
            )
            raise_dependencies_unusable(unknown, invalid)

        cur = conn.execute(
            "INSERT INTO artifacts (cache_key, content, valid) "
            "VALUES (?, zeroblob(?), 1)",
            (cache_key, file_size),
        )
        artifact_id = cur.lastrowid

        # 增量 BLOB 写入: 每块 BLOB_CHUNK, Python 侧常驻内存与制品总大小无关。
        blob = conn.blobopen("artifacts", "content", artifact_id, readonly=False)
        try:
            with open(staging_path, "rb") as src:
                while True:
                    chunk = src.read(BLOB_CHUNK)
                    if not chunk:
                        break
                    blob.write(chunk)
        finally:
            blob.close()

        conn.executemany(
            "INSERT INTO artifact_deps (artifact_id, dep_id) VALUES (?, ?)",
            [(artifact_id, d) for d in deps],
        )
        conn.execute("COMMIT")
        logger.info(
            "stream upload committed id=%s key=%r bytes=%d deps=%s",
            artifact_id, cache_key, file_size, deps,
        )
        return UploadResponse(id=artifact_id, cache_key=cache_key, dependencies=deps)
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        logger.exception(
            "stream upload ingest failed key=%r staging=%s", cache_key, staging_path
        )
        raise
    finally:
        conn.close()


async def upload_octet_stream(request: Request) -> UploadResponse:
    """接收 octet-stream 原始字节到暂存文件, 收齐后提交入库。"""
    cache_key, deps = parse_stream_query(request.query_params)

    os.makedirs(STAGING_DIR, exist_ok=True)
    fd, staging_path = tempfile.mkstemp(
        prefix="artifact-", suffix=".part", dir=STAGING_DIR
    )
    received = 0
    out = os.fdopen(fd, "wb")
    try:
        try:
            async for chunk in request.stream():
                if chunk:
                    # 块大小由 ASGI 接收路径决定(通常 <= 一次 socket 读),
                    # 直接写页缓存; 真正可能阻塞的 fsync/入库都不在接收路径上。
                    out.write(chunk)
                    received += len(chunk)
        except ClientDisconnect:
            logger.info(
                "stream upload key=%r interrupted by client after %d bytes",
                cache_key, received,
            )
            raise HTTPException(
                status_code=400,
                detail="client disconnected before the artifact body was fully received",
            )
        finally:
            out.close()

        logger.info(
            "stream upload received key=%r bytes=%d, committing (deps=%s)",
            cache_key, received, deps,
        )
        # DB 复检+入库放到线程池, 避免大 BLOB 写入阻塞事件循环。
        return await run_in_threadpool(
            commit_streamed_artifact, cache_key, staging_path, deps
        )
    finally:
        # 无论提交成功(字节已进 SQLite)、409、中断还是入库失败, 都删除本次暂存。
        try:
            os.unlink(staging_path)
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("failed to unlink staging file %s", staging_path, exc_info=True)


# ---------------------------------------------------------------------------
# POST /artifacts 统一入口: 按 Content-Type 分流
# ---------------------------------------------------------------------------

async def create_artifact(request: Request) -> UploadResponse:
    content_type = request.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()

    if media_type == "" or media_type == "application/json":
        try:
            payload = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise HTTPException(400, "request body is not valid JSON")
        if not isinstance(payload, dict):
            raise HTTPException(422, "JSON request body must be an object")
        try:
            req = UploadRequest.model_validate(payload)
        except ValidationError as exc:
            # 与 FastAPI 原生请求体校验相同的 422 错误结构。
            raise RequestValidationError(exc.errors())
        return await run_in_threadpool(upload_json, req)

    if media_type == "application/octet-stream":
        return await upload_octet_stream(request)

    raise HTTPException(
        status_code=415,
        detail=(
            f"unsupported Content-Type {media_type!r}; "
            "use application/json (base64 content_b64) or "
            "application/octet-stream (raw bytes, cache_key/dependencies in query)"
        ),
    )


# 主入口就是题目要求的 POST /artifacts; /artifacts/stream 作为同实现别名,
# 方便显式标注流式调用方。
app.add_api_route(
    "/artifacts",
    create_artifact,
    methods=["POST"],
    response_model=UploadResponse,
    status_code=201,
)
app.add_api_route(
    "/artifacts/stream",
    create_artifact,
    methods=["POST"],
    response_model=UploadResponse,
    status_code=201,
    include_in_schema=False,
)


@app.post("/artifacts/{artifact_id}/revoke")
def revoke_artifact(artifact_id: int):
    """按编号撤回制品: 它和直接或间接依赖它的制品一并失效."""
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT valid FROM artifacts WHERE id = ?", (artifact_id,)
        ).fetchone()
        if row is None:
            conn.execute("ROLLBACK")
            raise HTTPException(404, f"artifact {artifact_id} not found")
        conn.execute(
            """
            WITH RECURSIVE doomed(id) AS (
                SELECT ?
                UNION
                SELECT d.artifact_id
                FROM artifact_deps d
                JOIN doomed x ON d.dep_id = x.id
            )
            UPDATE artifacts SET valid = 0
            WHERE valid = 1 AND id IN (SELECT id FROM doomed)
            """,
            (artifact_id,),
        )
        # CTE 前缀的 UPDATE 在 sqlite3 里 rowcount 不可靠, 用 changes() 取实际失效数
        invalidated = conn.execute("SELECT changes()").fetchone()[0]
        conn.execute("COMMIT")
        logger.info("revoke id=%s invalidated=%d", artifact_id, invalidated)
        return {"revoked": artifact_id, "invalidated": invalidated}
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def _iter_artifact_blob(artifact_id: int):
    """同步分块读出 BLOB; 经 Starlette 线程池逐块拉取, 故关闭同线程约束。"""
    conn = connect(check_same_thread=False)
    try:
        blob = conn.blobopen("artifacts", "content", artifact_id, readonly=True)
    except Exception:
        conn.close()
        raise
    try:
        while True:
            chunk = blob.read(BLOB_CHUNK)
            if not chunk:
                break
            yield chunk
    finally:
        blob.close()
        conn.close()


@app.get("/cache/{cache_key:path}")
def get_cache(
    cache_key: str,
    raw: Optional[str] = None,
    accept: Optional[str] = Header(default=None),
):
    """按键取缓存: 返回最新可用制品的编号和内容; 没有则未命中, 供流水线重建.

    默认返回原 JSON 协议 {hit, artifact_id, content_b64}。
    加 ?raw=1 或 Accept: application/octet-stream 时改为分块流式返回原始字节
    (响应头 X-Artifact-Id 带编号), 大制品不必 base64 膨胀/整包入内存。
    """
    want_raw = (raw is not None and raw.strip().lower() in ("1", "true", "yes")) or (
        accept is not None
        and "application/octet-stream" in accept.lower()
        and "application/json" not in accept.lower()
    )

    conn = connect()
    try:
        if want_raw:
            # 流式取字节只需要编号; 绝不能把整个 BLOB 查进行内存再走 blob 句柄。
            row = conn.execute(
                "SELECT id FROM artifacts "
                "WHERE cache_key = ? AND valid = 1 ORDER BY id DESC LIMIT 1",
                (cache_key,),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT id, content FROM artifacts "
                "WHERE cache_key = ? AND valid = 1 ORDER BY id DESC LIMIT 1",
                (cache_key,),
            ).fetchone()
    finally:
        conn.close()
    if row is None:
        return {"hit": False, "cache_key": cache_key}

    artifact_id = row["id"]
    if want_raw:
        return StreamingResponse(
            _iter_artifact_blob(artifact_id),
            media_type="application/octet-stream",
            headers={
                "X-Artifact-Id": str(artifact_id),
                "Cache-Key": cache_key,
                "Content-Disposition": f'attachment; filename="artifact-{artifact_id}.bin"',
            },
        )

    return {
        "hit": True,
        "cache_key": cache_key,
        "artifact_id": artifact_id,
        "content_b64": base64.b64encode(row["content"]).decode("ascii"),
    }


@app.get("/healthz")
def healthz():
    return {"status": "ok"}
