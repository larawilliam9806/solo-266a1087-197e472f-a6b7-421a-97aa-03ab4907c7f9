#!/usr/bin/env python3
"""流式上传自测: octet-stream 上传/取回、查询参数形式、慢传期间依赖被撤回、
接收中断清理、慢传但依赖有效时成功。

用法:
    python3 stream_selftest.py [BASE_URL]            默认 http://127.0.0.1:8000
环境变量(可选, 用于服务端本地文件/库核对):
    STAGING_DIR    服务端暂存目录, 断言没有遗留 *.part
    CACHE_DB_PATH  服务端 SQLite 路径, 断言被拒/中断的键没有入库

只依赖标准库。建议针对全新空库运行(编号断言不依赖具体数值, 仅做存在性比较)。
"""
import hashlib
import json
import os
import socket
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("BASE_URL", "http://127.0.0.1:8000")
U = urllib.parse.urlparse(BASE)
HOST = U.hostname or "127.0.0.1"
PORT = U.port or 8000
STAGING_DIR = os.environ.get("STAGING_DIR", "")
DB_PATH = os.environ.get("CACHE_DB_PATH", "")

FAILED = []


def check(name, cond, extra=""):
    print(("PASS" if cond else "FAIL"), "-", name, extra)
    if not cond:
        FAILED.append(name)


def json_call(method, path, body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def json_upload(key, content, deps):
    return json_call("POST", "/artifacts",
                     {"cache_key": key, "content_b64": base64_b64(content),
                      "dependencies": deps})


def base64_b64(b: bytes) -> str:
    import base64
    return base64.b64encode(b).decode()


def cache_get_json(key):
    return json_call("GET", "/cache/" + urllib.parse.quote(key, safe=""))


def cache_get_raw(key, timeout=120):
    req = urllib.request.Request(
        BASE + "/cache/" + urllib.parse.quote(key, safe="") + "?raw=1"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), resp.headers.get("X-Artifact-Id")
    except urllib.error.HTTPError as e:
        return e.code, e.read(), e.headers.get("X-Artifact-Id")


def octet_upload(key, payload, dep_query="", content_type="application/octet-stream",
                 path="/artifacts", timeout=120):
    q = "cache_key=" + urllib.parse.quote(key, safe="")
    if dep_query:
        q += "&" + dep_query
    req = urllib.request.Request(BASE + path + "?" + q, data=payload, method="POST")
    req.add_header("Content-Type", content_type)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def read_http_response(sock, timeout=30):
    sock.settimeout(timeout)
    blob = b""
    while b"\r\n\r\n" not in blob:
        chunk = sock.recv(65536)
        if not chunk:
            break
        blob += chunk
    head, _, rest = blob.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        if b":" in line:
            k, v = line.split(b":", 1)
            headers[k.decode("latin1").lower()] = v.strip().decode("latin1")
    body = rest
    clen = int(headers.get("content-length", "0") or 0)
    while len(body) < clen:
        chunk = sock.recv(65536)
        if not chunk:
            break
        body += chunk
    return status, headers, body


def staging_parts():
    if not STAGING_DIR or not os.path.isdir(STAGING_DIR):
        return None
    return sorted(n for n in os.listdir(STAGING_DIR) if n.endswith(".part"))


def wait_staging_clean(timeout=6.0):
    deadline = time.time() + timeout
    parts = staging_parts()
    while parts and time.time() < deadline:
        time.sleep(0.2)
        parts = staging_parts()
    return parts


def db_key_count(key):
    if not DB_PATH or not os.path.exists(DB_PATH):
        return None
    conn = sqlite3.connect(DB_PATH, timeout=5)
    try:
        return conn.execute("SELECT COUNT(*) FROM artifacts WHERE cache_key=?", (key,)).fetchone()[0]
    finally:
        conn.close()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def main():
    st, h = json_call("GET", "/healthz")
    check("健康检查", st == 200 and h.get("status") == "ok", f"-> {st} {h}")

    # ---- 准备两个有效依赖 ----
    st, b1 = json_upload("st-base", b"base-bytes-v1", [])
    check("JSON 准备依赖 st-base", st == 201 and b1.get("id", 0) > 0, f"-> {st} {b1}")
    base_id = b1["id"]
    st, b2 = json_upload("st-base2", b"base-bytes-v2", [])
    check("JSON 准备依赖 st-base2", st == 201, f"-> {st} {b2}")
    base2_id = b2["id"]

    # ---- 小制品: 重复查询参数 + 原始字节往返 ----
    small = b"hello-stream-\x00\x01\x02-end"
    st, r = octet_upload("st-small", small,
                         f"dependencies={base_id}&dependencies={base2_id}")
    check("octet 上传(重复 deps 参数) 201", st == 201 and r.get("id") > 0
          and r.get("dependencies") == sorted([base_id, base2_id]), f"-> {st} {r}")
    small_id = r.get("id")
    st, r2 = cache_get_json("st-small")
    got = base64_decode(r2.get("content_b64", "")) if r2.get("hit") else b""
    check("原 JSON 取缓存读回相同字节", st == 200 and r2.get("artifact_id") == small_id
          and got == small, f"-> {st} hit={r2.get('hit')} len={len(got)}")

    # ---- 逗号分隔 + 别名 ----
    st, r = octet_upload("st-comma", b"comma-form", f"dependencies={base_id},{base2_id}")
    check("逗号分隔依赖参数", st == 201 and r.get("dependencies") == sorted([base_id, base2_id]),
          f"-> {st} {r}")
    # ---- 查询参数别名 cacheKey / dep_ids ----
    req = urllib.request.Request(
        BASE + f"/artifacts?cacheKey=st-alias&dep_ids={base_id}",
        data=b"alias-form", method="POST",
        headers={"Content-Type": "application/octet-stream"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            st_a, r_a = resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        st_a, r_a = e.code, json.loads(e.read() or b"{}")
    check("cacheKey/dep_ids 别名参数", st_a == 201 and r_a.get("dependencies") == [base_id],
          f"-> {st_a} {r_a}")

    # ---- 参数/类型错误 ----
    st, r = octet_upload("", b"x")  # cache_key 为空 -> 缺参数
    check("缺少 cache_key -> 422", st == 422, f"-> {st} {r}")
    st, r = octet_upload("st-bad-dep", b"x", "dependencies=notanint")
    check("依赖编号非整数 -> 422", st == 422, f"-> {st} {r}")
    st, r = octet_upload("st-wrong-ct", b"x", content_type="text/plain")
    check("不支持的 Content-Type -> 415", st == 415, f"-> {st} {r}")

    # ---- 大制品 8MiB: JSON base64 取回 + raw 流式取回, 哈希一致 ----
    n = 8 * 1024 * 1024
    pattern = bytes(range(256))
    big = (pattern * (n // 256 + 1))[:n]
    big_hash = sha(big)
    t0 = time.time()
    st, r = octet_upload("st-big", big, f"dependencies={base_id}", timeout=180)
    up_secs = time.time() - t0
    check("8MiB octet 上传成功", st == 201 and r.get("id", 0) > 0,
          f"-> {st} {r} upload={up_secs:.2f}s")
    big_id = r.get("id")

    st, r = cache_get_json("st-big")
    got_big = base64_decode(r.get("content_b64", "")) if r.get("hit") else b""
    check("8MiB 经原 JSON 接口读回且 SHA256 一致",
          st == 200 and r.get("artifact_id") == big_id and len(got_big) == n
          and sha(got_big) == big_hash,
          f"-> len={len(got_big)} sha_match={sha(got_big) == big_hash}")

    st, raw_bytes, xid = cache_get_raw("st-big")
    check("8MiB 经 ?raw=1 流式读回且 SHA256 一致",
          st == 200 and xid == str(big_id) and len(raw_bytes) == n and sha(raw_bytes) == big_hash,
          f"-> st={st} len={len(raw_bytes)} xid={xid}")

    parts = wait_staging_clean()
    check("正常上传后暂存目录无 .part 残留", parts == [], f"-> parts={parts} staging={STAGING_DIR!r}")

    # ---- 核心场景: 慢传期间撤回依赖, 收齐提交时必须 409 ----
    st, dep = json_upload("slow-dep", b"slow-dep-content", [])
    check("准备慢传场景依赖", st == 201, f"-> {st} {dep}")
    dep_id = dep["id"]
    key_revoked = "st-slow-revoked"
    body_size = 4 * 1024 * 1024
    slow_body = (pattern * (body_size // 256 + 1))[:body_size]
    first_chunk = 64 * 1024
    chunk = 256 * 1024

    slow_result = {}
    first_sent = threading.Event()
    finish_send = threading.Event()
    revoke_done_at = {}

    def slow_uploader():
        sock = None
        try:
            sock = socket.create_connection((HOST, PORT), timeout=30)
            path = (f"/artifacts?cache_key={key_revoked}&dependencies={dep_id}")
            req_head = (
                f"POST {path} HTTP/1.1\r\n"
                f"Host: {HOST}:{PORT}\r\n"
                f"Content-Type: application/octet-stream\r\n"
                f"Content-Length: {body_size}\r\n"
                f"Connection: close\r\n\r\n"
            )
            sock.sendall(req_head.encode("ascii"))
            sock.sendall(slow_body[:first_chunk])
            first_sent.set()
            if not finish_send.wait(25):
                slow_result["exc"] = "timed out waiting for main thread"
                return
            time.sleep(0.3)  # 让服务端确认挂在"等下一块字节"
            sent = first_chunk
            while sent < body_size:
                piece = slow_body[sent:sent + chunk]
                sock.sendall(piece)
                sent += len(piece)
                time.sleep(0.02)
            status, hdrs, body = read_http_response(sock, timeout=60)
            slow_result["status"] = status
            slow_result["body"] = body.decode("utf-8", "replace")
            slow_result["resp_at"] = time.time()
        except Exception as e:  # noqa: BLE001
            slow_result["exc"] = repr(e)
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    t = threading.Thread(target=slow_uploader, daemon=True)
    t.start()
    check("慢传线程发出首块", first_sent.wait(10), "")
    time.sleep(1.0)  # 服务端已读完首块并挂起等待后续字节

    # —— 慢传仍在进行时, 同一进程里的其他请求必须照常提交 ——
    t0 = time.time()
    st_h, _ = json_call("GET", "/healthz")
    st_up, during = json_upload("during-slow", b"uploaded-while-slow", [])
    upload_during_secs = time.time() - t0
    t0 = time.time()
    st_g, g = cache_get_json("st-base")
    get_during_secs = time.time() - t0
    t0 = time.time()
    st_rev, rev = json_call("POST", f"/artifacts/{dep_id}/revoke")
    revoke_secs = time.time() - t0
    revoke_done_at["t"] = time.time()

    check("慢传期间 health 正常", st_h == 200, f"-> {st_h}")
    check("慢传期间无关 JSON 上传仍 201 提交", st_up == 201 and during.get("id") > 0,
          f"-> {st_up} {during} ({upload_during_secs:.3f}s)")
    check("慢传期间取缓存照常命中", st_g == 200 and g.get("hit") is True,
          f"-> ({get_during_secs:.3f}s)")
    check("慢传期间撤回依赖仍可提交 200", st_rev == 200 and rev.get("revoked") == dep_id,
          f"-> {st_rev} {rev} ({revoke_secs:.3f}s)")
    check("撤回没有被慢传阻塞(<%dms)" % 10000, revoke_secs < 10, f"revoke={revoke_secs:.3f}s")

    finish_send.set()
    t.join(40)
    check("慢传线程已结束", not t.is_alive(), f"result={slow_result}")
    if "exc" in slow_result:
        check("慢传响应: 无 socket 异常", False, slow_result["exc"])
    else:
        try:
            detail = json.loads(slow_result["body"]).get("detail", {})
        except Exception:  # noqa: BLE001
            detail = {}
        inv = detail.get("invalid_dependencies", []) if isinstance(detail, dict) else []
        check("整份收齐但依赖已撤回 -> 409 并指出失效编号",
              slow_result.get("status") == 409 and inv == [dep_id],
              f"-> status={slow_result.get('status')} body={slow_result.get('body','')[:300]}")
        check("409 响应晚于撤回提交(提交时复检生效)",
              slow_result.get("resp_at", 0) >= revoke_done_at["t"] - 0.05,
              f"revoke_at={revoke_done_at['t']:.3f} resp_at={slow_result.get('resp_at')}")

    st, r = cache_get_json(key_revoked)
    check("被拒慢传的键取不到(未命中)", st == 200 and r.get("hit") is False, f"-> {r}")
    cnt = db_key_count(key_revoked)
    check("数据库中没有被拒慢传的制品行", cnt == 0, f"-> count={cnt} (DB={DB_PATH!r})")
    parts = wait_staging_clean()
    check("被拒慢传的暂存文件已清理", parts == [], f"-> parts={parts}")

    # ---- 接收中断: 发到一半断连, 清理本次暂存且不新增缓存 ----
    key_int = "st-interrupted"
    int_body = 4 * 1024 * 1024
    sock = socket.create_connection((HOST, PORT), timeout=30)
    try:
        head = (
            f"POST /artifacts?cache_key={key_int}&dependencies={base_id} HTTP/1.1\r\n"
            f"Host: {HOST}:{PORT}\r\n"
            f"Content-Type: application/octet-stream\r\n"
            f"Content-Length: {int_body}\r\n"
            f"Connection: close\r\n\r\n"
        )
        sock.sendall(head.encode("ascii"))
        sock.sendall(big[:128 * 1024])
        time.sleep(0.8)
    finally:
        sock.close()  # 模拟 CI 网络中断/进程被杀的对端断连
    time.sleep(1.2)
    st, r = cache_get_json(key_int)
    check("中断上传的键未命中", st == 200 and r.get("hit") is False, f"-> {r}")
    cnt = db_key_count(key_int)
    check("中断上传没有入库行", cnt == 0, f"-> count={cnt}")
    parts = wait_staging_clean()
    check("中断上传的暂存文件已清理", parts == [], f"-> parts={parts}")
    st, r = json_call("GET", "/healthz")
    check("中断后服务仍健康", st == 200, f"-> {st}")
    st, r = octet_upload("st-after-interrupt", b"after-interrupt", [])
    check("中断后新的流式上传仍成功", st == 201, f"-> {st} {r}")

    # ---- 慢传但依赖始终有效: 收齐后 201 且字节一致 ----
    st, okdep = json_upload("slow-ok-dep", b"ok", [])
    ok_id = okdep["id"]
    ok_key = "st-slow-ok"
    ok_body = (pattern * (512 * 1024 // 256 + 1))[:512 * 1024]
    ok_hash = sha(ok_body)
    sock = socket.create_connection((HOST, PORT), timeout=30)
    try:
        head = (
            f"POST /artifacts?cache_key={ok_key}&dependencies={ok_id} HTTP/1.1\r\n"
            f"Host: {HOST}:{PORT}\r\n"
            f"Content-Type: application/octet-stream\r\n"
            f"Content-Length: {len(ok_body)}\r\n"
            f"Connection: close\r\n\r\n"
        )
        sock.sendall(head.encode("ascii"))
        sent = 0
        while sent < len(ok_body):
            piece = ok_body[sent:sent + 32 * 1024]
            sock.sendall(piece)
            sent += len(piece)
            time.sleep(0.03)
        status, hdrs, body = read_http_response(sock, timeout=60)
    finally:
        sock.close()
    try:
        ok_resp = json.loads(body or b"{}")
    except Exception:  # noqa: BLE001
        ok_resp = {}
    check("慢传且依赖有效 -> 201", status == 201 and ok_resp.get("id") > 0,
          f"-> status={status} body={body[:200]!r}")
    st, r = cache_get_json(ok_key)
    got = base64_decode(r.get("content_b64", "")) if r.get("hit") else b""
    check("慢传成功的制品读回 SHA256 一致",
          r.get("artifact_id") == ok_resp.get("id") and sha(got) == ok_hash,
          f"-> len={len(got)} match={sha(got) == ok_hash}")

    parts = wait_staging_clean()
    check("全部场景结束后暂存目录干净", parts == [], f"-> parts={parts}")

    print()
    if FAILED:
        print(f"{len(FAILED)} 项失败: {FAILED}")
        sys.exit(1)
    print("流式自测全部通过")


def base64_decode(s):
    import base64
    return base64.b64decode(s)


if __name__ == "__main__":
    main()
