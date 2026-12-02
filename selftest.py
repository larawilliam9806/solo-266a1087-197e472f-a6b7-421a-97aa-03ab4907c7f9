#!/usr/bin/env python3
"""自测: 正常取用、撤回级联失效、撤回后迟到的上传被拒、并发下无关键查询不受阻。

用法: python3 selftest.py [BASE_URL]   默认 http://127.0.0.1:8000
只依赖标准库。注意: 针对全新空库运行(编号断言基于单调递增)。
"""
import base64
import json
import sys
import threading
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILED = []


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def b64(s):
    return base64.b64encode(s.encode()).decode()


def check(name, cond, extra=""):
    print(("PASS" if cond else "FAIL"), "-", name, extra)
    if not cond:
        FAILED.append(name)


def upload(key, content, deps):
    return call("POST", "/artifacts",
                {"cache_key": key, "content_b64": b64(content), "dependencies": deps})


def get(key):
    return call("GET", "/cache/" + key)


def main():
    # ---- 正常取用 ----
    st, sdk = upload("sdk", "sdk-v1", [])
    check("上传 sdk", st == 201 and sdk["id"] > 0, f"-> {st} {sdk}")
    sdk_id = sdk["id"]

    st, app = upload("app", "app-v1", [sdk_id])
    check("上传 app 依赖 sdk", st == 201, f"-> {st} {app}")
    app_id = app["id"]

    st, tests = upload("tests", "tests-v1", [app_id])
    check("上传 tests 间接依赖 sdk", st == 201, f"-> {st} {tests}")
    tests_id = tests["id"]

    st, r = get("sdk")
    got = base64.b64decode(r.get("content_b64", "")).decode() if r.get("hit") else ""
    check("取 sdk 命中且内容一致", st == 200 and r.get("hit") and got == "sdk-v1",
          f"-> {r}")

    st, r = get("no-such-key")
    check("取不存在的键未命中", st == 200 and r.get("hit") is False, f"-> {r}")

    # 同键更新: 返回最新可用制品
    st, sdk2 = upload("sdk", "sdk-v2", [])
    sdk2_id = sdk2["id"]
    st, r = get("sdk")
    check("同键再传后取到最新", r.get("artifact_id") == sdk2_id, f"-> {r}")

    # ---- 撤回: 级联失效 ----
    st, r = call("POST", f"/artifacts/{sdk_id}/revoke")
    check("撤回 sdk-v1", st == 200 and r.get("invalidated") >= 3, f"-> {r}")

    st, r = get("sdk")
    check("撤回后 sdk 键仍命中 sdk-v2(未受影响)", r.get("artifact_id") == sdk2_id, f"-> {r}")
    st, r = get("app")
    check("直接依赖被撤制品的 app 未命中", r.get("hit") is False, f"-> {r}")
    st, r = get("tests")
    check("间接依赖的 tests 未命中", r.get("hit") is False, f"-> {r}")

    # ---- 撤回后迟到的上传 ----
    st, r = upload("late", "stale", [sdk_id])
    inv = r.get("detail", {}).get("invalid_dependencies", [])
    check("迟到上传引用已撤制品被拒 409 并指出失效编号",
          st == 409 and inv == [sdk_id], f"-> {st} {r}")

    st, r = upload("late2", "stale", [app_id])
    inv = r.get("detail", {}).get("invalid_dependencies", [])
    check("引用被级联失效的制品同样被拒", st == 409 and inv == [app_id], f"-> {st} {r}")

    st, r = upload("late3", "stale", [10**9])
    unk = r.get("detail", {}).get("unknown_dependencies", [])
    check("引用不存在的编号被拒并指出", st == 409 and unk == [10**9], f"-> {st} {r}")

    # 合法上传在撤回后仍可进行
    st, app2 = upload("app", "app-v2", [sdk2_id])
    check("撤回后用有效依赖重新上传成功", st == 201, f"-> {st} {app2}")
    st, r = get("app")
    check("app 键恢复命中", r.get("artifact_id") == app2["id"], f"-> {r}")

    # ---- 并发: 撤回期间无关键查询照常完成, 上传与撤回并发不出错 ----
    st, base_art = upload("conc-base", "b", [])
    base_id = base_art["id"]
    dep_ids = []
    for i in range(10):
        st, a = upload(f"conc-{i}", f"c{i}", [base_id])
        dep_ids.append(a["id"])
    st, keep = upload("keep", "k", [])
    keep_id = keep["id"]
    upload("keep-user", "ku", [keep_id])

    errors, results = [], {"get_ok": 0, "upload_ok": 0, "revoke_ok": 0}

    def reader():
        try:
            for _ in range(30):
                st, r = get("keep")
                if st != 200 or not r.get("hit"):
                    errors.append(f"reader got {st} {r}")
                    return
                results["get_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"reader exc {e!r}")

    def uploader():
        try:
            for i in range(10):
                st, _ = upload("keep-user", f"ku-{i}", [keep_id])
                if st != 201:
                    errors.append(f"uploader got {st}")
                    return
                results["upload_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"uploader exc {e!r}")

    def revoker():
        try:
            st, r = call("POST", f"/artifacts/{base_id}/revoke")
            if st != 200:
                errors.append(f"revoker got {st}")
                return
            results["revoke_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"revoker exc {e!r}")

    threads = ([threading.Thread(target=reader) for _ in range(4)]
               + [threading.Thread(target=uploader) for _ in range(2)]
               + [threading.Thread(target=revoker)])
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    check("并发期间无 5xx/异常", not errors, f"-> {errors[:3]}")
    check("撤回期间无关键查询全部完成", results["get_ok"] == 120, f"-> {results}")
    check("并发上传全部成功", results["upload_ok"] == 20, f"-> {results}")
    check("并发撤回成功", results["revoke_ok"] == 1, f"-> {results}")

    st, r = get("conc-3")
    check("并发撤回后依赖制品未命中", r.get("hit") is False, f"-> {r}")
    st, r = get("keep")
    check("无关键仍命中", r.get("hit") is True, f"-> {r}")

    print()
    if FAILED:
        print(f"{len(FAILED)} 项失败: {FAILED}")
        sys.exit(1)
    print("全部自测通过")


if __name__ == "__main__":
    main()
