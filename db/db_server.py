#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品仓存储库服务（旧库/新库共用同一镜像，仅角色不同）。

- 仅依赖 Python 标准库：SQLite 持久化 + 极简 JSON/HTTP 协议，可离线启动。
- 每个库是独立容器、独立进程、独立数据文件，互不可见。
- 协议：
    POST /exec           {"statements":[{"sql":..,"params":[..]}, ...]}
                         单事务执行；二进制参数/结果以 {"__blob__": base64} 包装。
    POST /order_digest   {"upload_no":N}
                         服务端按块序拼接并计算整包 SHA-256/字节数/块数（不回传字节）。
    POST /assemble       {"upload_no":N,"artifact_no":M,"sha256":..,"ts":..}
                         服务端原子完成“收齐校验 -> 写制品原字节 -> 状态置定稿 -> 编号落库”，
                         大包字节始终留在库进程内，不经 web 中转。
    POST /digest         {"target":"artifacts"|"chunks"}
                         服务端逐行流式计算落盘 BLOB 的 SHA-256，只回摘要（对账用）。
    GET  /blob/artifacts/{no}
                         直接回制品原字节（供 web 流式代理下载，避免 base64 整包缓冲）。
"""
import base64
import hashlib
import json
import os
import re
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DB_PATH = os.environ.get("DB_PATH", "/data/storage.db")
PORT = int(os.environ.get("DB_PORT", "5001"))
ROLE = os.environ.get("DB_ROLE", "old")

SCHEMA = [
    # 上传单：upload_no 为全局递增上传单号；idem_key 为客户端幂等建单号
    """CREATE TABLE IF NOT EXISTS orders(
         upload_no    INTEGER PRIMARY KEY,
         idem_key     TEXT NOT NULL UNIQUE,
         total_chunks INTEGER NOT NULL,
         sha256       TEXT NOT NULL,
         status       TEXT NOT NULL DEFAULT 'open',   -- open / voided / finalized
         artifact_no  INTEGER,
         created_at   INTEGER NOT NULL,
         updated_at   INTEGER NOT NULL)""",
    # 分块：同一 (upload_no, chunk_index) 只认首次字节，重传幂等
    """CREATE TABLE IF NOT EXISTS chunks(
         upload_no   INTEGER NOT NULL,
         chunk_index INTEGER NOT NULL,
         data        BLOB NOT NULL,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         received_at INTEGER NOT NULL,
         PRIMARY KEY(upload_no, chunk_index))""",
    # 定稿制品：artifact_no 为全局递增制品号，存整包原字节
    """CREATE TABLE IF NOT EXISTS artifacts(
         artifact_no INTEGER PRIMARY KEY,
         upload_no   INTEGER NOT NULL UNIQUE,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         data        BLOB NOT NULL,
         created_at  INTEGER NOT NULL)""",
    # 编号发生器持久化（对账与展示用；服务内单点分配保证跨库连续）
    """CREATE TABLE IF NOT EXISTS counters(
         name  TEXT PRIMARY KEY,
         value INTEGER NOT NULL)""",
]

_WRITE_SQL_RE = re.compile(r"\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER|VACUUM)\b",
                           re.IGNORECASE)


class Store:
    """SQLite 存储：WAL + 每请求连接；读并发，写全局串行（SQLite 单写者）。"""

    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.path = path
        self.write_lock = threading.Lock()
        init = sqlite3.connect(path, timeout=30)
        try:
            init.execute("PRAGMA journal_mode=WAL")
            init.execute("PRAGMA synchronous=NORMAL")
            init.execute("PRAGMA busy_timeout=30000")
            for s in SCHEMA:
                init.execute(s)
            init.commit()
        finally:
            init.close()

    def connect(self):
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA cache_size=-2048")   # 约 2MiB 页缓存，控制进程 RSS
        return conn

    @staticmethod
    def _is_write(sql):
        return bool(_WRITE_SQL_RE.match(sql or ""))

    def batch(self, statements):
        """在一个事务里执行多条语句；任何一条失败整体回滚。

        只读批次不加全局锁（WAL 下读写不互斥），可与大包扫描/写入并发；
        含写语句的批次经 write_lock 串行并使用 BEGIN IMMEDIATE。
        """
        if any(self._is_write(sql) for sql, _p in statements):
            with self.write_lock:
                return self._run_batch(statements, immediate=True)
        return self._run_batch(statements, immediate=False)

    def _run_batch(self, statements, immediate):
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            results = []
            try:
                for sql, params in statements:
                    cur = conn.execute(sql, params)
                    rows = [list(r) for r in cur.fetchall()] if cur.description else []
                    results.append({"rows": rows, "rowcount": cur.rowcount})
                conn.execute("COMMIT")
                return {"ok": True, "results": results}
            except Exception as e:  # 约束冲突等 -> 整体回滚并回报
                conn.execute("ROLLBACK")
                return {"ok": False, "error": "%s: %s" % (type(e).__name__, e)}
        finally:
            conn.close()

    # ------------------------------------------------- 领域侧重活（字节不出库）
    def order_digest(self, upload_no):
        conn = self.connect()
        try:
            conn.execute("BEGIN")
            try:
                orow = conn.execute(
                    "SELECT total_chunks, status FROM orders WHERE upload_no=?",
                    [upload_no]).fetchone()
                if orow is None:
                    conn.execute("ROLLBACK")
                    return {"ok": False, "code": "order_not_found"}
                total, status = orow
                h = hashlib.sha256()
                n = 0
                size = 0
                cur = conn.execute(
                    "SELECT data, size FROM chunks WHERE upload_no=? ORDER BY chunk_index",
                    [upload_no])
                for data, sz in cur:
                    h.update(bytes(data))
                    n += 1
                    size += int(sz)
                conn.execute("COMMIT")
                return {"ok": True, "upload_no": upload_no, "total_chunks": total,
                        "status": status, "chunks": n, "size": size,
                        "sha256": h.hexdigest()}
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def assemble(self, upload_no, artifact_no, sha, ts):
        """原子定稿：校验收齐与整包 SHA，拼接原字节写 artifacts，守卫更新 orders。

        分两阶段：① 只读事务内完成块读取/拼接/哈希（WAL 读不阻塞写，且不持
        write_lock，避免大包计算堵住开单/作废/小传块的写事务）；② 写锁内只做
        状态守卫 + 制品写入 + 状态翻转 + 编号落库的短事务。
        """
        # ---- 阶段 1：读校验 + 拼包（不持有全局写锁）----
        conn = self.connect()
        try:
            conn.execute("BEGIN")
            try:
                orow = conn.execute(
                    "SELECT total_chunks, sha256, status, artifact_no "
                    "FROM orders WHERE upload_no=?", [upload_no]).fetchone()
                if orow is None:
                    conn.execute("ROLLBACK")
                    return {"ok": False, "code": "order_not_found",
                            "error": "order not found"}
                total, declared, status, old_art = orow
                if status == "finalized":
                    a = conn.execute(
                        "SELECT artifact_no, sha256, size FROM artifacts "
                        "WHERE upload_no=?", [upload_no]).fetchone()
                    conn.execute("COMMIT")
                    if a is None:
                        return {"ok": False, "code": "state_inconsistent"}
                    return {"ok": True, "already": True, "upload_no": upload_no,
                            "artifact_no": a[0], "sha256": a[1], "size": a[2]}
                if status == "voided":
                    conn.execute("ROLLBACK")
                    return {"ok": False, "code": "voided"}
                rows = conn.execute(
                    "SELECT data FROM chunks WHERE upload_no=? ORDER BY chunk_index",
                    [upload_no]).fetchall()
                if len(rows) < total:
                    conn.execute("ROLLBACK")
                    return {"ok": False, "code": "incomplete",
                            "received": len(rows), "total": total}
                blob = b"".join(bytes(r[0]) for r in rows)
                actual = hashlib.sha256(blob).hexdigest()
                if actual != sha or actual != declared:
                    conn.execute("ROLLBACK")
                    return {"ok": False, "code": "sha_mismatch",
                            "declared": declared, "actual": actual}
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

        # ---- 阶段 2：短写事务原子落库（web 侧同单锁已保证无同单并发流转）----
        with self.write_lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    orow = conn.execute(
                        "SELECT status FROM orders WHERE upload_no=?",
                        [upload_no]).fetchone()
                    if orow is None:
                        conn.execute("ROLLBACK")
                        return {"ok": False, "code": "order_not_found"}
                    if orow[0] == "finalized":
                        a = conn.execute(
                            "SELECT artifact_no, sha256, size FROM artifacts "
                            "WHERE upload_no=?", [upload_no]).fetchone()
                        conn.execute("COMMIT")
                        if a is None:
                            return {"ok": False, "code": "state_inconsistent"}
                        return {"ok": True, "already": True, "upload_no": upload_no,
                                "artifact_no": a[0], "sha256": a[1], "size": a[2]}
                    if orow[0] == "voided":
                        conn.execute("ROLLBACK")
                        return {"ok": False, "code": "voided"}
                    conn.execute(
                        "INSERT INTO artifacts(artifact_no,upload_no,sha256,size,data,"
                        "created_at) VALUES(?,?,?,?,?,?)",
                        [artifact_no, upload_no, declared, len(blob), blob, ts])
                    cur = conn.execute(
                        "UPDATE orders SET status='finalized',artifact_no=?,updated_at=? "
                        "WHERE upload_no=? AND status='open'",
                        [artifact_no, ts, upload_no])
                    if cur.rowcount != 1:
                        conn.execute("ROLLBACK")
                        return {"ok": False, "code": "state_changed"}
                    conn.execute(
                        "INSERT INTO counters(name,value) VALUES('artifact_no',?) "
                        "ON CONFLICT(name) DO UPDATE SET value=MAX(counters.value,excluded.value)",
                        [artifact_no])
                    conn.execute("COMMIT")
                    return {"ok": True, "already": False, "upload_no": upload_no,
                            "artifact_no": artifact_no, "sha256": declared,
                            "size": len(blob)}
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            finally:
                conn.close()

    def digest_all(self, target):
        """流式扫描落盘字节并计算 SHA-256，只回摘要，避免把 BLOB 读到 web。"""
        conn = self.connect()
        try:
            conn.execute("BEGIN")
            out = {}
            try:
                if target == "artifacts":
                    cur = conn.execute("SELECT artifact_no, data FROM artifacts ORDER BY artifact_no")
                    for no, data in cur:
                        out[str(no)] = hashlib.sha256(bytes(data)).hexdigest()
                elif target == "chunks":
                    cur = conn.execute(
                        "SELECT upload_no, chunk_index, data FROM chunks "
                        "ORDER BY upload_no, chunk_index")
                    for up, idx, data in cur:
                        out["%d:%d" % (up, idx)] = hashlib.sha256(bytes(data)).hexdigest()
                else:
                    conn.execute("ROLLBACK")
                    return {"ok": False, "error": "unknown target %r" % target}
                conn.execute("COMMIT")
                return {"ok": True, "target": target, "digests": out}
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def artifact_blob(self, no):
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT data, sha256, size FROM artifacts WHERE artifact_no=?",
                [no]).fetchone()
            if row is None:
                return None
            return {"data": bytes(row[0]), "sha256": row[1], "size": row[2]}
        finally:
            conn.close()


STORE = None
STORE_LOCK = threading.Lock()

# 大请求（切流同步批 / 大包传块，请求体 >256KiB）并发处理上限：
# 每个大请求都要经历 read body + JSON 解析 + base64 解码，限并发以压低进程峰值 RSS；
# 健康检查、状态、小查询与 ≤64KiB 传块等轻请求不受此闸限制。
HEAVY_SEM = threading.BoundedSemaphore(3)
HEAVY_BODY_BYTES = 256 * 1024
# 制品整包字节读取/下发的并发上限（每包可达数 MiB）。
BLOB_SEM = threading.BoundedSemaphore(4)
# 定稿拼包（读 4×2MiB 块并 join/hash）的并发上限，压住阶段一的瞬时内存。
ASSEMBLE_SEM = threading.BoundedSemaphore(2)


def get_store():
    global STORE
    if STORE is None:
        with STORE_LOCK:
            if STORE is None:
                STORE = Store(DB_PATH)
    return STORE


def enc(v):
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"__blob__": base64.b64encode(bytes(v)).decode("ascii")}
    return v


def dec(v):
    if isinstance(v, dict) and "__blob__" in v:
        return base64.b64decode(v["__blob__"])
    return v


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0:
            return {}
        raw = self.rfile.read(n)
        return json.loads(raw or b"{}")

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            self._json(200, {"ok": True, "role": ROLE})
        elif path == "/":
            self._json(200, {"service": "artifact-store", "role": ROLE, "db": DB_PATH})
        else:
            m = re.fullmatch(r"/blob/artifacts/(\d+)", path)
            if m:
                BLOB_SEM.acquire()
                try:
                    try:
                        art = get_store().artifact_blob(int(m.group(1)))
                    except Exception as e:
                        self._json(500, {"ok": False, "error": str(e)})
                        return
                    if art is None:
                        self._json(404, {"ok": False, "error": "artifact not found"})
                        return
                    data = art["data"]
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(len(data)))
                    self.send_header("X-Artifact-Sha256", art["sha256"])
                    self.send_header("X-Artifact-Size", str(art["size"]))
                    self.end_headers()
                    self.wfile.write(data)
                finally:
                    BLOB_SEM.release()
            else:
                self._json(404, {"error": "not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            clen = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            clen = 0
        heavy = (path == "/exec" and clen > HEAVY_BODY_BYTES)
        if heavy:
            HEAVY_SEM.acquire()
        try:
            self._handle_post(path)
        finally:
            if heavy:
                HEAVY_SEM.release()

    def _handle_post(self, path):
        try:
            body = self._read_json()
        except Exception as e:
            self._json(400, {"ok": False, "error": "bad json: %s" % e})
            return
        try:
            store = get_store()
            if path == "/exec":
                statements = [
                    (st["sql"], [dec(p) for p in st.get("params", [])])
                    for st in body.get("statements", [])
                ]
                result = store.batch(statements)
                if result.get("ok"):
                    for res in result["results"]:
                        res["rows"] = [[enc(v) for v in row] for row in res["rows"]]
                self._json(200, result)
            elif path == "/order_digest":
                self._json(200, store.order_digest(int(body.get("upload_no", 0))))
            elif path == "/assemble":
                ASSEMBLE_SEM.acquire()
                try:
                    self._json(200, store.assemble(
                        int(body.get("upload_no", 0)), int(body.get("artifact_no", 0)),
                        str(body.get("sha256", "")), int(body.get("ts", 0))))
                finally:
                    ASSEMBLE_SEM.release()
            elif path == "/digest":
                self._json(200, store.digest_all(str(body.get("target", ""))))
            else:
                self._json(404, {"ok": False, "error": "not found"})
        except Exception as e:
            import traceback
            traceback.print_exc()
            self._json(400, {"ok": False, "error": "%s: %s" % (type(e).__name__, e)})


def main():
    get_store()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print("[db-%s] listening on :%d, db=%s" % (ROLE, PORT, DB_PATH), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
