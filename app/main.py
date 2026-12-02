"""CI 构建缓存 API.

数据模型:
  artifacts      一件制品: 编号、缓存键、内容、是否有效
  artifact_deps  制品实际用到的依赖制品编号 (artifact_id 依赖 dep_id)

失效传播:
  撤回制品 X 时, 用递归 CTE 找出所有直接或间接依赖 X 的制品, 同事务一并置为无效.
  上传时若引用的依赖已失效(或不存在), 拒绝入库并返回 409 与失效编号.

并发:
  SQLite WAL 模式: 读不阻塞写, 写不阻塞读, 撤回期间无关缓存键的查询照常完成.
  上传与撤回都用 BEGIN IMMEDIATE 包住"检查/计算 + 写入", 二者串行化,
  不会出现"检查时依赖有效、入库后依赖已被撤回"的漏网制品:
  要么撤回先提交(上传看到失效, 拒绝), 要么上传先提交(撤回的递归闭包把它一并失效).
"""

import base64
import binascii
import os
import sqlite3
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("CACHE_DB_PATH", "/data/cache.db")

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


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@asynccontextmanager
async def lifespan(_: FastAPI):
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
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


@app.post("/artifacts", response_model=UploadResponse, status_code=201)
def upload_artifact(req: UploadRequest):
    """流水线上传缓存: 键 + 内容 + 实际用到的依赖制品编号, 返回新编号."""
    try:
        content = base64.b64decode(req.content_b64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(422, "content_b64 is not valid base64")

    deps = sorted(set(req.dependencies))
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        unknown, invalid = [], []
        for dep in deps:
            row = conn.execute(
                "SELECT valid FROM artifacts WHERE id = ?", (dep,)
            ).fetchone()
            if row is None:
                unknown.append(dep)
            elif row["valid"] == 0:
                invalid.append(dep)
        if unknown or invalid:
            conn.execute("ROLLBACK")
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "dependencies_unusable",
                    "invalid_dependencies": invalid,
                    "unknown_dependencies": unknown,
                },
            )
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
        return {"revoked": artifact_id, "invalidated": invalidated}
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.get("/cache/{cache_key:path}")
def get_cache(cache_key: str):
    """按键取缓存: 返回最新可用制品的编号和内容; 没有则未命中, 供流水线重建."""
    conn = connect()
    try:
        row = conn.execute(
            "SELECT id, content FROM artifacts "
            "WHERE cache_key = ? AND valid = 1 ORDER BY id DESC LIMIT 1",
            (cache_key,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return {"hit": False, "cache_key": cache_key}
    return {
        "hit": True,
        "cache_key": cache_key,
        "artifact_id": row["id"],
        "content_b64": base64.b64encode(row["content"]).decode("ascii"),
    }


@app.get("/healthz")
def healthz():
    return {"status": "ok"}
