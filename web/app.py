#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品分块仓 · 切流网页服务（仅依赖 Python 标准库，可离线启动）。

切流原理（不停写、不硬切、失败可重试且收敛）：
  1) 业务写操作均幂等/单调：建单/传块 = INSERT OR IGNORE；作废/定稿 = 带状态守卫
     的 UPDATE / 原子 assemble；编号由本服务单点分配。
  2) 切流期间：写仍落旧库，同时只把“紧凑操作描述符”（不含大块字节）追加到日志；
     后台以【自适应分页 + 字节限批 + UPSERT 覆盖】把旧库全量同步到新库，再把描述符
     按类型分组、批量回捞旧库当前行（含 BLOB）同步新库。
  3) 翻 pointer 与所有写提交段用一把读写闸（RWLock）互斥：翻转取得写锁后确认
     没有在途写、日志已追平，才在同一临界区把主库指针原子切到新库。
  4) 新库中途异常 -> 本次切流标记 error，主库始终是旧库，旧库合法请求零失败；
     修复后 POST /api/cutover（与网页“重试切流”按钮同一接口）重新执行：
     全量 UPSERT 会用旧库最新状态覆盖新库里上次残留的陈旧行，失败窗口内的
     作废/定稿不再丢失，作废单不复活、定稿单不换号。
  5) 大包字节尽量留在库进程内（/order_digest、/assemble、/digest、/blob 流式下载），
     web 与库之间的全量同步按小批分页，峰值 RSS 受控；读接口不持有写闸/大锁，
     轻量请求不会被大包定稿/下载/对账堵住。
"""
import base64
import hashlib
import http.client
import json
import os
import re
import socket as _socket
import stat as _stat
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urlsplit

OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://db-old:5001")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://db-new:5001")
OLD_DB_CONTAINER = os.environ.get("OLD_DB_CONTAINER", "db-old")
AUTO_STOP_OLD_DB = os.environ.get("AUTO_STOP_OLD_DB", "1") != "0"
DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
PORT = int(os.environ.get("PORT", "8080"))
MAX_CHUNK = 32 * 1024 * 1024
MAX_TOTAL_CHUNKS = 100000

# 切流同步的内存边界：发送批次承载的原始 BLOB 字节上限；旧库侧分页大小自适应
# （见 copy_table_full），MiB 级 BLOB 表每页 1 行，小行表最多 32 行/页。
COPY_BATCH_BYTES = 3 * 1024 * 1024
DB_TIMEOUT = 20
# 大分块（请求体 >256KiB，即块约 >192KiB）并发处理上限：削平 12 单同时传 2MiB
# 时的 web 内存峰值；≤64KiB 的轻量传块/开单/作废/状态不受此闸限制。
HEAVY_CHUNK_SEM = threading.BoundedSemaphore(4)
HEAVY_BODY_BYTES = 256 * 1024


def now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------- DB client
class DbError(Exception):
    pass


def _base(target):
    return OLD_DB_URL if target == "old" else NEW_DB_URL


def _enc_param(p):
    if isinstance(p, (bytes, bytearray)):
        return {"__blob__": base64.b64encode(bytes(p)).decode("ascii")}
    return p


def db_exec(target, statements, timeout=DB_TIMEOUT):
    """statements: [(sql, [params...]), ...]，单事务执行，返回 [{rows,rowcount}]"""
    url = _base(target) + "/exec"
    payload = {"statements": [
        {"sql": sql, "params": [_enc_param(p) for p in params]}
        for sql, params in statements
    ]}
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            resp = json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            resp = json.loads(e.read())
        except Exception:
            raise DbError("db %s HTTP %s" % (target, e.code))
    except (urllib.error.URLError, OSError) as e:
        raise DbError("db %s unreachable: %s" % (target, e))
    if not resp.get("ok"):
        raise DbError("db %s: %s" % (target, resp.get("error", "unknown")))
    out = []
    for res in resp["results"]:
        rows = []
        for row in res["rows"]:
            rows.append([
                base64.b64decode(v["__blob__"]) if isinstance(v, dict) and "__blob__" in v else v
                for v in row
            ])
        out.append({"rows": rows, "rowcount": res["rowcount"]})
    return out


def db_one(target, sql, params=()):
    return db_exec(target, [(sql, list(params))])[0]["rows"]


def db_call(target, path, payload, timeout=DB_TIMEOUT):
    """调用库侧 JSON 领域端点；业务错误以 {ok:False,code:...} 返回，不抛异常。"""
    req = urllib.request.Request(
        _base(target) + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read())
        except Exception:
            raise DbError("db %s %s HTTP %s" % (target, path, e.code))
    except (urllib.error.URLError, OSError) as e:
        raise DbError("db %s unreachable: %s" % (target, e))


def db_digests(target, scope):
    r = db_call(target, "/digest", {"target": scope})
    if not r.get("ok"):
        raise DbError("db %s digest %s failed: %s" % (target, scope, r.get("error")))
    return r.get("digests") or {}


# ---------------------------------------------------------------- 业务操作 -> SQL
UPSERT_COUNTER = ("INSERT INTO counters(name,value) VALUES(?,?) "
                  "ON CONFLICT(name) DO UPDATE SET value=MAX(counters.value,excluded.value)")


def op_statements(op):
    """把一条已接受的业务操作翻译成幂等/单调的 SQL 序列（主库落库与旧路径兼容）。"""
    t = op["type"]
    if t == "create":
        return [
            ("INSERT OR IGNORE INTO orders"
             "(upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at)"
             " VALUES(?,?,?,?,'open',NULL,?,?)",
             [op["upload_no"], op["idem_key"], op["total_chunks"], op["sha256"],
              op["created_at"], op["created_at"]]),
            (UPSERT_COUNTER, ["upload_no", op["upload_no"]]),
        ]
    if t == "chunk":
        # data_b64 直接作为库协议的 __blob__ 参数透传：web 只解码一次用于校验/摘要，
        # 不再把 2MiB 字节重新 base64 编码一遍，降低峰值内存与 CPU。
        return [
            ("INSERT OR IGNORE INTO chunks(upload_no,chunk_index,data,sha256,size,received_at)"
             " VALUES(?,?,?,?,?,?)",
             [op["upload_no"], op["index"], {"__blob__": op["data_b64"]},
              op["sha256"], op["size"], op["received_at"]]),
        ]
    if t == "void":
        return [
            ("UPDATE orders SET status='voided',updated_at=? WHERE upload_no=? AND status='open'",
             [op["ts"], op["upload_no"]]),
        ]
    raise ValueError("bad op " + t)


def compact_op(op):
    """切流日志只保留描述符：大块字节已在旧库落盘，追平时按单号回捞，绝不长期持有 BLOB。"""
    t = op["type"]
    if t == "chunk":
        return {"type": "chunk", "upload_no": op["upload_no"], "index": op["index"],
                "sha256": op["sha256"], "size": op["size"], "received_at": op["received_at"]}
    if t == "finalize":
        return {"type": "finalize", "upload_no": op["upload_no"],
                "artifact_no": op["artifact_no"], "sha256": op["sha256"],
                "size": op["size"], "ts": op["ts"]}
    return dict(op)


# ---------------------------------------------------------------- 并发原语
class RWLock:
    """读写闸：多个写提交段可共享；切流翻转取写锁实现排他屏障。

    写者等待期间即阻止新读者进入，避免持续轻写流把翻转无限推迟。
    """

    def __init__(self):
        self.cond = threading.Condition(threading.Lock())
        self.readers = 0
        self.writer = False
        self.writer_waiting = False

    def read_acquire(self):
        with self.cond:
            while self.writer or self.writer_waiting:
                self.cond.wait()
            self.readers += 1

    def read_release(self):
        with self.cond:
            self.readers -= 1
            if self.readers == 0:
                self.cond.notify_all()

    def write_acquire(self):
        with self.cond:
            self.writer_waiting = True
            self.cond.notify_all()
            while self.writer or self.readers:
                self.cond.wait()
            self.writer = True

    def write_release(self):
        with self.cond:
            self.writer = False
            self.writer_waiting = False
            self.cond.notify_all()

    class _Read:
        def __init__(self, rw):
            self.rw = rw

        def __enter__(self):
            self.rw.read_acquire()
            return self

        def __exit__(self, *a):
            self.rw.read_release()

    class _Write:
        def __init__(self, rw):
            self.rw = rw

        def __enter__(self):
            self.rw.write_acquire()
            return self

        def __exit__(self, *a):
            self.rw.write_release()

    def read(self):
        return RWLock._Read(self)

    def write(self):
        return RWLock._Write(self)


# ---------------------------------------------------------------- 全局状态
class S:
    state_lock = threading.Lock()      # 保护 cutover/op_log/events/可达性等状态
    num_lock = threading.Lock()        # 编号发生器分配（纯内存，临界区极短）
    create_lock = threading.Lock()     # 建单幂等检查+分配+落库串行（均为小元数据）
    gate = RWLock()                    # 写提交段 vs 切流翻转屏障
    order_locks_guard = threading.Lock()
    order_locks = {}                   # upload_no -> Lock，同单状态流转串行、异单并行

    ready = False
    primary = "old"                   # 当前主库：old -> new（翻转在 gate 写锁内完成）
    migrating = False                 # 切流期间为 True（写操作追加描述符日志）
    op_log = []                       # 切流期间的紧凑增量描述符
    gen = 0                           # 切流尝试代号（失败重试 +1，旧线程结果作废）
    next_upload_no = 1                # 上传单号发生器（单点分配，跨库连续）
    next_artifact_no = 1              # 制品号发生器（单点分配，跨库连续）
    cutover = {"state": "idle", "started_at": None, "finished_at": None,
               "duration_ms": None, "copied_rows": 0, "replayed_ops": 0, "error": None}
    events = []                       # [ [ts_ms, msg], ... ]
    reconcile = None                  # 最近一次对账结果
    old_reachable = None
    new_reachable = None
    old_db_note = None

    @classmethod
    def order_lock(cls, no):
        with cls.order_locks_guard:
            lk = cls.order_locks.get(no)
            if lk is None:
                lk = threading.Lock()
                cls.order_locks[no] = lk
            return lk


def event(msg):
    with S.state_lock:
        S.events.append([now_ms(), msg])
        del S.events[:-200]
    print("[event] %s" % msg, flush=True)


class ApiError(Exception):
    def __init__(self, code, msg, **extra):
        super().__init__(msg)
        self.code = code
        self.msg = msg
        self.extra = extra


def commit_op(op):
    """已校验操作：在读写闸共享段内选主库 -> 落库 -> 追加切流描述符。

    与切流翻转（取写锁）线性互斥：翻转完成前的写一定落在旧库且描述符必入日志。
    返回 db_exec 结果（供调用方检查守卫 UPDATE 的 rowcount）。
    """
    with S.gate.read():
        p = S.primary
        results = db_exec(p, op_statements(op))
        if S.migrating:
            with S.state_lock:
                S.op_log.append(compact_op(op))
    return results


def commit_assemble(payload, desc):
    """定稿走库侧原子 assemble（大包字节不出库）；同样纳入切流屏障。"""
    with S.gate.read():
        p = S.primary
        r = db_call(p, "/assemble", payload)
        if r.get("ok") and S.migrating:
            with S.state_lock:
                S.op_log.append(desc)
    return p, r


# ---------------------------------------------------------------- 业务接口
def h_create(body):
    key = body.get("idem_key")
    total = body.get("total_chunks")
    sha = body.get("sha256")
    if not isinstance(key, str) or not key or len(key) > 200:
        raise ApiError(400, "idem_key must be a non-empty string (<=200 chars)")
    if not isinstance(total, int) or isinstance(total, bool) or not (1 <= total <= MAX_TOTAL_CHUNKS):
        raise ApiError(400, "total_chunks must be an int in [1,%d]" % MAX_TOTAL_CHUNKS)
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha):
        raise ApiError(400, "sha256 must be 64 hex chars")
    sha = sha.lower()
    # 建单是小元数据操作：全局 create_lock 保证同 idem_key 的检查-分配-落库原子，
    # 且不与大包传块/定稿争抢（它们只按单加锁、共用 gate 共享段）。
    with S.create_lock:
        p = S.primary
        rows = db_one(p, "SELECT upload_no,total_chunks,sha256,status,created_at"
                         " FROM orders WHERE idem_key=?", [key])
        if rows:
            no2, t2, s2, st2, ca2 = rows[0]
            if t2 == total and s2 == sha:
                # 同号同参 -> 回原号（幂等）
                return 200, {"upload_no": no2, "idem_key": key, "total_chunks": t2,
                             "sha256": s2, "status": st2, "created_at": ca2}
            # 同号异参 -> 冲突
            raise ApiError(409, "idem_key conflict: same key with different params",
                           existing={"upload_no": no2, "total_chunks": t2, "sha256": s2})
        with S.num_lock:
            no = S.next_upload_no
            S.next_upload_no += 1
        ts = now_ms()
        op = {"type": "create", "upload_no": no, "idem_key": key,
              "total_chunks": total, "sha256": sha, "created_at": ts}
        commit_op(op)
        return 201, {"upload_no": no, "idem_key": key, "total_chunks": total,
                     "sha256": sha, "status": "open", "created_at": ts}


def h_upload_chunk(no, body):
    idx = body.get("index")
    b64 = body.get("data_b64")
    if not isinstance(idx, int) or isinstance(idx, bool):
        raise ApiError(400, "index must be an int (0-based)")
    if not isinstance(b64, str):
        raise ApiError(400, "data_b64 must be base64 string")
    try:
        data = base64.b64decode(b64, validate=True)
    except Exception:
        raise ApiError(400, "data_b64 is not valid base64")
    if len(data) == 0:
        raise ApiError(400, "chunk must be non-empty")
    if len(data) > MAX_CHUNK:
        raise ApiError(400, "chunk too large")
    csha = hashlib.sha256(data).hexdigest()
    # 同单的传块/作废/定稿串行，避免状态检查与落库之间被同单流转插入。
    with S.order_lock(no):
        p = S.primary
        orows = db_one(p, "SELECT total_chunks,status FROM orders WHERE upload_no=?", [no])
        if not orows:
            raise ApiError(404, "order not found")
        total, status = orows[0]
        # 关键语义：作废单对【一切】传块（含已收块原样重传）一律 409，绝不复活/返 200。
        if status == "voided":
            raise ApiError(409, "order voided: all chunk uploads rejected")
        if idx < 0 or idx >= total:
            raise ApiError(400, "chunk index out of range [0,%d)" % total)
        # 只取摘要/元数据，不把已存 BLOB 拉回 web 做字节比较（SHA-256 即内容身份）。
        ex = db_one(p, "SELECT sha256,size,received_at FROM chunks"
                       " WHERE upload_no=? AND chunk_index=?", [no, idx])
        if ex:
            s, sz, ra = ex[0]
            if s == csha:
                # 同块原样重传 -> 回原回执（对定稿单的已收块同样适用，供切后复核）
                return 200, {"upload_no": no, "chunk_index": idx, "size": sz,
                             "sha256": s, "received_at": ra}
            # 异字节 -> 冲突，留原块
            raise ApiError(409, "chunk conflict: different bytes, original kept",
                           original={"sha256": s, "size": sz, "received_at": ra})
        if status == "finalized":
            raise ApiError(409, "order finalized: new chunk rejected")
        ts = now_ms()
        # 保留请求里的原始 base64 串透传落库；data 仅用于上面的校验与 SHA。
        op = {"type": "chunk", "upload_no": no, "index": idx, "data_b64": b64,
              "sha256": csha, "size": len(data), "received_at": ts}
        commit_op(op)
        return 201, {"upload_no": no, "chunk_index": idx, "size": len(data),
                     "sha256": csha, "received_at": ts}


def h_void(no):
    with S.order_lock(no):
        p = S.primary
        rows = db_one(p, "SELECT status,updated_at FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        st, ua = rows[0]
        if st == "finalized":
            raise ApiError(409, "order finalized: cannot void")
        if st == "voided":
            return 200, {"upload_no": no, "status": "voided", "updated_at": ua}
        ts = now_ms()
        results = commit_op({"type": "void", "upload_no": no, "ts": ts})
        # 守卫 UPDATE 未命中（理论上同单锁已串行，此处兜底）：以库内终态为准。
        if results[0]["rowcount"] == 0:
            rows2 = db_one(p, "SELECT status,updated_at FROM orders WHERE upload_no=?", [no])
            st2, ua2 = rows2[0]
            if st2 == "finalized":
                raise ApiError(409, "order finalized: cannot void")
            return 200, {"upload_no": no, "status": st2, "updated_at": ua2}
        return 200, {"upload_no": no, "status": "voided", "updated_at": ts}


def h_finalize(no):
    with S.order_lock(no):
        p = S.primary
        rows = db_one(p, "SELECT total_chunks,sha256,status,artifact_no"
                         " FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        total, sha, st, art = rows[0]
        if st == "finalized":
            # 重提 -> 回原制品号/原字节信息（库侧以 upload_no 唯一制品为准）
            arows = db_one(p, "SELECT sha256,size FROM artifacts WHERE artifact_no=?", [art])
            if not arows:
                arows = db_one(p, "SELECT sha256,size FROM artifacts WHERE upload_no=?", [no])
            return 200, {"upload_no": no, "artifact_no": art, "sha256": arows[0][0],
                         "size": arows[0][1], "status": "finalized"}
        if st == "voided":
            raise ApiError(409, "order voided: cannot finalize")
        # 收齐与整包 SHA 先在库进程内计算（不回传块字节），校验通过才分配制品号，
        # 保证失败的定稿绝不消耗编号 -> 两类编号始终 1..N 无缺口。
        dg = db_call(p, "/order_digest", {"upload_no": no})
        if not dg.get("ok"):
            if dg.get("code") == "order_not_found":
                raise ApiError(404, "order not found")
            raise DbError("order_digest failed: %s" % dg.get("error"))
        if dg["chunks"] < total:
            raise ApiError(409, "order incomplete", received=dg["chunks"], total=total)
        if dg["sha256"] != sha:
            raise ApiError(422, "sha256 mismatch", declared=sha, actual=dg["sha256"])
        with S.num_lock:
            ano = S.next_artifact_no
            S.next_artifact_no += 1
        ts = now_ms()
        payload = {"upload_no": no, "artifact_no": ano, "sha256": sha, "ts": ts}
        desc = {"type": "finalize", "upload_no": no, "artifact_no": ano,
                "sha256": sha, "size": dg["size"], "ts": ts}
        _p, r = commit_assemble(payload, desc)
        if not r.get("ok"):
            code = r.get("code")
            if code == "voided":
                raise ApiError(409, "order voided: cannot finalize")
            if code == "incomplete":
                raise ApiError(409, "order incomplete",
                               received=r.get("received"), total=r.get("total"))
            if code == "sha_mismatch":
                raise ApiError(422, "sha256 mismatch",
                               declared=r.get("declared", sha), actual=r.get("actual"))
            if code == "already_finalized":
                # 并发重提（同单锁下不应发生）：回原号，不产生新号
                return 200, {"upload_no": no, "artifact_no": r["artifact_no"],
                              "sha256": r["sha256"], "size": r["size"],
                              "status": "finalized"}
            raise ApiError(500, "finalize failed: %s" % r.get("error", code))
        return 200, {"upload_no": no, "artifact_no": ano, "sha256": sha,
                     "size": r["size"], "status": "finalized"}


def h_order_info(no):
    p = S.primary
    rows = db_one(p, "SELECT idem_key,total_chunks,sha256,status,artifact_no,"
                     "created_at,updated_at FROM orders WHERE upload_no=?", [no])
    if not rows:
        raise ApiError(404, "order not found")
    key, total, sha, st, art, ca, ua = rows[0]
    rc = db_one(p, "SELECT COUNT(*) FROM chunks WHERE upload_no=?", [no])[0][0]
    return 200, {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": sha,
                "status": st, "artifact_no": art, "received_chunks": rc,
                "created_at": ca, "updated_at": ua}


def h_artifact_info(no):
    p = S.primary
    rows = db_one(p, "SELECT upload_no,sha256,size,created_at"
                     " FROM artifacts WHERE artifact_no=?", [no])
    if not rows:
        raise ApiError(404, "artifact not found")
    up, sha, sz, ca = rows[0]
    return 200, {"artifact_no": no, "upload_no": up, "sha256": sha,
                 "size": sz, "created_at": ca}


# ---------------------------------------------------------------- 切流：分页 UPSERT 同步 + 描述符追平 + 闸内翻转
TABLE_COLS = {
    # table: (主键列元组, 列清单（主键列须在最前，便于游标取值）)
    "orders": (("upload_no",),
               "upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at"),
    "chunks": (("upload_no", "chunk_index"),
               "upload_no,chunk_index,data,sha256,size,received_at"),
    "artifacts": (("artifact_no",),
                  "artifact_no,upload_no,sha256,size,data,created_at"),
    "counters": (("name",), "name,value"),
}


def upsert_sql(table, cols):
    col_list = [c.strip() for c in cols.split(",")]
    pk = TABLE_COLS[table][0]
    ph = "(" + ",".join(["?"] * len(col_list)) + ")"
    if table == "counters":
        return UPSERT_COUNTER
    conflict = "(" + ",".join(pk) + ")"
    updates = ",".join("%s=excluded.%s" % (c, c) for c in col_list if c not in pk)
    return ("INSERT INTO %s(%s) VALUES%s ON CONFLICT %s DO UPDATE SET %s"
            % (table, cols, ph, conflict, updates))


def _blob_bytes(row):
    return sum(len(v) for v in row if isinstance(v, (bytes, bytearray)))


def _row_batches(rows):
    """按原始 BLOB 字节预算切批，避免单个 /exec 请求携带整表/超大 JSON。"""
    cur, cur_bytes = [], 0
    for r in rows:
        rb = _blob_bytes(r)
        if cur and (cur_bytes + rb > COPY_BATCH_BYTES or len(cur) >= 32):
            yield cur
            cur, cur_bytes = [], 0
        cur.append(r)
        cur_bytes += rb
    if cur:
        yield cur


def _send_upsert_batch(table, cols, rows):
    sql = upsert_sql(table, cols)
    if table == "counters":
        stmts = [(sql, [r[0], r[1]]) for r in rows]
    else:
        stmts = [(sql, list(r)) for r in rows]
    db_exec("new", stmts)


def _page_old(table, cols, pk, cursor, limit):
    """键集分页从旧库读一页；cursor 为上一页最后一行的主键元组。"""
    if len(pk) == 1:
        sql = "SELECT %s FROM %s" % (cols, table)
        params = []
        if cursor is not None:
            sql += " WHERE %s > ?" % pk[0]
            params.append(cursor[0])
        sql += " ORDER BY %s LIMIT ?" % pk[0]
        params.append(limit)
        return db_one("old", sql, params)
    # chunks 复合主键：(upload_no, chunk_index)
    if cursor is None:
        sql = ("SELECT %s FROM %s ORDER BY upload_no, chunk_index LIMIT ?"
               % (cols, table))
        return db_one("old", sql, [limit])
    cu, ci = cursor
    sql = ("SELECT %s FROM %s WHERE upload_no > ? OR (upload_no = ? AND chunk_index > ?)"
           " ORDER BY upload_no, chunk_index LIMIT ?" % (cols, table))
    return db_one("old", sql, [cu, cu, ci, limit])


def copy_table_full(table):
    """旧库全量 -> 新库：键集分页 + 字节限批 + 全列 UPSERT 覆盖。

    UPSERT 覆盖是失败重试收敛的关键：新库中上次残留的陈旧行（如作废前的 open）
    会被旧库当前最新值覆盖，而不是被 INSERT OR IGNORE 跳过。
    分页大小按上一页 BLOB 字节数自适应：小行表（demo 海量小块）放大页数提速；
    含 MiB 级 BLOB 的表保持每页 1 行，避免旧库单次响应把多个大包同时读入内存。
    """
    pk, cols = TABLE_COLS[table]
    blob_table = table in ("chunks", "artifacts")
    limit = 1 if blob_table else 100
    total = 0
    cursor = None
    while True:
        rows = _page_old(table, cols, pk, cursor, limit)
        if not rows:
            break
        page_bytes = sum(_blob_bytes(r) for r in rows)
        for batch in _row_batches(rows):
            _send_upsert_batch(table, cols, batch)
        total += len(rows)
        cursor = tuple(rows[-1][i] for i in range(len(pk)))
        if len(rows) < limit:
            break
        if blob_table:
            if page_bytes > 2 * 1024 * 1024 and limit > 1:
                limit = max(1, limit // 2)
            elif page_bytes < 256 * 1024 and limit < 32:
                limit = min(32, max(2, limit * 2))
    return total


def _sync_counter(name):
    crows = db_one("old", "SELECT value FROM counters WHERE name=?", [name])
    if crows:
        db_exec("new", [(UPSERT_COUNTER, [name, crows[0][0]])])


def _chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def sync_descriptor_batch(batch):
    """把一批紧凑描述符定向同步到新库：按类型分组、批量回捞旧库当前行、批量 UPSERT。

    相比逐条“查旧库+写新库”，分组后 RPC 数下降两个数量级；块键组大小取 8，
    保证即使每组都是 2MiB 大块，单次旧库响应也只有 ~16MiB 原始字节。
    """
    cols_o = TABLE_COLS["orders"][1]
    cols_c = TABLE_COLS["chunks"][1]
    cols_a = TABLE_COLS["artifacts"][1]
    for grp in _chunks(batch, 200):
        chunk_keys = [(d["upload_no"], d["index"]) for d in grp if d.get("type") == "chunk"]
        order_nos = []
        art_nos = []
        need_upload_ctr = False
        need_artifact_ctr = False
        for d in grp:
            t = d.get("type")
            no = d.get("upload_no")
            if t in ("create", "void", "finalize") and no not in order_nos:
                order_nos.append(no)
            if t == "create":
                need_upload_ctr = True
            if t == "finalize":
                art_nos.append(d["artifact_no"])
                need_artifact_ctr = True
        # 分块行：按 (单号,块号) 成组批量回捞
        for keys in _chunks(chunk_keys, 8):
            where = " OR ".join("(upload_no=? AND chunk_index=?)" for _ in keys)
            params = [v for k in keys for v in k]
            rows = db_one("old", "SELECT %s FROM chunks WHERE %s" % (cols_c, where), params)
            for rb in _row_batches(rows):
                _send_upsert_batch("chunks", cols_c, rb)
        # 单据行
        for nos in _chunks(order_nos, 100):
            ph = ",".join(["?"] * len(nos))
            rows = db_one("old", "SELECT %s FROM orders WHERE upload_no IN (%s)"
                          % (cols_o, ph), nos)
            if rows:
                _send_upsert_batch("orders", cols_o, rows)
        # 制品行（含原字节，按字节预算分批发送）
        for ans in _chunks(list(dict.fromkeys(art_nos)), 16):
            ph = ",".join(["?"] * len(ans))
            rows = db_one("old", "SELECT %s FROM artifacts WHERE artifact_no IN (%s)"
                          % (cols_a, ph), ans)
            for rb in _row_batches(rows):
                _send_upsert_batch("artifacts", cols_a, rb)
        # 编号发生器
        if need_upload_ctr:
            _sync_counter("upload_no")
        if need_artifact_ctr:
            _sync_counter("artifact_no")


def _cut_update(**kw):
    with S.state_lock:
        S.cutover.update(kw)


def flip_primary_to_new(replayed):
    """屏障翻转：取写闸 -> 收掉最后一批描述符并同步 -> 原子切主库指针。

    必须在 gate.write 内完成“尾批同步 + 指针翻转”，保证不存在已落旧库但未入日志/
    未同步新库的在途写。返回 True 表示已完成翻转。
    """
    with S.gate.write():
        with S.state_lock:
            tail = S.op_log
            S.op_log = []
        if tail:
            sync_descriptor_batch(tail)
            replayed += len(tail)
            _cut_update(replayed_ops=replayed)
        with S.state_lock:
            started = S.cutover.get("started_at")
            S.primary = "new"
            S.migrating = False
            S.cutover["state"] = "done"
            S.cutover["finished_at"] = time.time()
            S.cutover["duration_ms"] = int(
                (S.cutover["finished_at"] - started) * 1000) if started else None
            S.cutover["error"] = None
            dur = S.cutover["duration_ms"]
            copied = S.cutover["copied_rows"]
            reps = S.cutover["replayed_ops"]
    event("切流完成：主库已切至新库，耗时 %s ms，全量同步 %d 行，增量追平 %d 操作"
          % (dur, copied, reps))
    return True


def cutover_worker(gen):
    try:
        event("切流开始：旧库 → 新库（分页全量 UPSERT + 增量描述符追平，写入不中断）")
        _cut_update(state="copying")
        copied = 0
        for t in ("orders", "chunks", "artifacts", "counters"):
            n = copy_table_full(t)
            copied += n
            _cut_update(copied_rows=copied)
            event("全量同步 %s：%d 行" % (t, n))
        _cut_update(state="replaying")
        event("全量同步完成，开始追平切流期间增量操作日志")
        replayed = 0
        drain_started = time.time()
        DRAIN_MAX_SEC = 15.0   # 持续高并发轻写下的兜底：到点即走屏障收尾
        while True:
            with S.state_lock:
                batch = S.op_log
                S.op_log = []
            if batch:
                sync_descriptor_batch(batch)
                replayed += len(batch)
                _cut_update(replayed_ops=replayed)
                if time.time() - drain_started > DRAIN_MAX_SEC:
                    # 后台已持续追平；剩余尾批在翻转写锁内做定向同步（量很小）。
                    flip_primary_to_new(replayed)
                    break
                continue
            # 日志暂时排空：走屏障翻转；flip 内会在写锁中收掉最后在途写的尾批。
            flip_primary_to_new(replayed)
            break
    except Exception as e:
        with S.state_lock:
            if gen == S.gen:
                # 切流失败：新库数据可能不完整/陈旧，主库保持旧库（旧库是全量事实源，
                # 所有已接受写都已同步落旧库）；清空本代日志，等待恢复后整体重试。
                S.migrating = False
                S.op_log = []
                S.cutover["state"] = "error"
                S.cutover["error"] = "%s: %s" % (type(e).__name__, e)
        event("切流失败：%s（主库仍为旧库，旧库合法请求不受影响；新库恢复后可在页面"
              "点“重试切流”或再次 POST /api/cutover）" % e)
        return
    threading.Thread(target=auto_stop_old_db, daemon=True).start()


def h_cutover():
    with S.state_lock:
        st = S.cutover["state"]
        if st in ("copying", "replaying"):
            return 200, {"ok": True, "state": st, "note": "cutover already running"}
        if st == "done":
            return 200, {"ok": True, "state": "done", "note": "cutover already done",
                         "duration_ms": S.cutover["duration_ms"]}
        # idle 或 error：（重）试一次切流。错误态下按钮与接口都必须可重试。
        S.gen += 1
        gen = S.gen
        S.migrating = True
        S.op_log = []
        S.cutover = {"state": "copying", "started_at": time.time(), "finished_at": None,
                     "duration_ms": None, "copied_rows": 0, "replayed_ops": 0,
                     "error": None, "attempt": gen}
        threading.Thread(target=cutover_worker, args=(gen,), daemon=True).start()
    return 202, {"ok": True, "state": "copying", "attempt": gen}


# ---------------------------------------------------------------- 旧库容器管理
def _is_socket(path):
    try:
        return _stat.S_ISSOCK(os.stat(path).st_mode)
    except OSError:
        return False


def docker_stop_container(name):
    class UnixConn(http.client.HTTPConnection):
        def connect(self):
            self.sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            self.sock.settimeout(10)
            self.sock.connect(DOCKER_SOCK)
    c = UnixConn("localhost")
    c.request("POST", "/containers/%s/stop?t=3" % name)
    r = c.getresponse()
    r.read()
    code = r.status
    c.close()
    return code


def auto_stop_old_db():
    """切流完成后停掉旧库容器，验证新库可独立承载（可通过 AUTO_STOP_OLD_DB=0 关闭）。"""
    time.sleep(2)
    if not AUTO_STOP_OLD_DB:
        note = "AUTO_STOP_OLD_DB=0：请手动执行 docker stop %s 验证旧库独立性" % OLD_DB_CONTAINER
        with S.state_lock:
            S.old_db_note = note
        event(note)
        return
    if not _is_socket(DOCKER_SOCK):
        note = "未挂载 docker.sock：请手动执行 docker stop %s" % OLD_DB_CONTAINER
        with S.state_lock:
            S.old_db_note = note
        event(note)
        return
    try:
        code = docker_stop_container(OLD_DB_CONTAINER)
        if code in (204, 304):
            note = "旧库容器 %s 已停止；新库独立承载全部读写" % OLD_DB_CONTAINER
        else:
            note = "停止旧库容器返回 %s，请手动 docker stop %s" % (code, OLD_DB_CONTAINER)
    except Exception as e:
        note = "停止旧库容器失败：%s；请手动 docker stop %s" % (e, OLD_DB_CONTAINER)
    with S.state_lock:
        S.old_db_note = note
    event(note)


def probe_loop():
    while True:
        for url, attr in ((OLD_DB_URL, "old_reachable"), (NEW_DB_URL, "new_reachable")):
            try:
                with urllib.request.urlopen(url + "/health", timeout=1.5) as r:
                    ok = (r.status == 200)
            except Exception:
                ok = False
            with S.state_lock:
                setattr(S, attr, ok)
        time.sleep(2)


# ---------------------------------------------------------------- 对账
def h_reconcile(body):
    ledger_orders = body.get("orders") or []
    p = S.primary
    # 元数据查询（不含 BLOB）
    db_orders = {r[0]: r for r in db_one(
        p, "SELECT upload_no,idem_key,total_chunks,sha256,status,artifact_no FROM orders")}
    db_chunks = {}
    for r in db_one(p, "SELECT upload_no,chunk_index,sha256 FROM chunks"):
        db_chunks.setdefault(r[0], {})[r[1]] = r[2]
    db_arts = {r[0]: r for r in db_one(
        p, "SELECT artifact_no,upload_no,sha256,size FROM artifacts")}
    # 落盘字节摘要由库进程流式计算（web 不加载任何制品/块字节）
    art_dig = db_digests(p, "artifacts")
    ch_dig = db_digests(p, "chunks")

    mism = []
    led_nos = set()
    led_arts = set()
    for lo in ledger_orders:
        no = lo.get("upload_no")
        led_nos.add(no)
        o = db_orders.get(no)
        if not o:
            mism.append("单 #%s 库中缺失" % no)
            continue
        _no, key, total, sha, st, art = o
        if key != lo.get("idem_key"):
            mism.append("单 #%s 建单号不一致" % no)
        if total != lo.get("total_chunks"):
            mism.append("单 #%s 总块数不一致" % no)
        if sha != lo.get("sha256"):
            mism.append("单 #%s 声明SHA-256不一致" % no)
        if st != lo.get("status"):
            mism.append("单 #%s 状态不一致 库=%s 回执=%s" % (no, st, lo.get("status")))
        if (art if art is not None else None) != (lo.get("artifact_no") or None):
            mism.append("单 #%s 制品号不一致 库=%s 回执=%s" % (no, art, lo.get("artifact_no")))
        lch = {int(k): v for k, v in (lo.get("chunks") or {}).items()}
        dch = db_chunks.get(no, {})
        if set(dch) != set(lch):
            mism.append("单 #%s 块集合不一致 库=%s 回执=%s" % (no, sorted(dch), sorted(lch)))
        else:
            for i, s in lch.items():
                if dch[i] != s:
                    mism.append("单 #%s 块%d SHA-256(元数据)不一致" % (no, i))
                    break
                # 复核库内落盘字节本身的摘要，而不仅是登记的 sha 列
                if ch_dig.get("%s:%s" % (no, i)) != s:
                    mism.append("单 #%s 块%d 落盘字节SHA-256复核不一致" % (no, i))
                    break
        if lo.get("status") == "finalized" and art is not None:
            led_arts.add(art)
            a = db_arts.get(art)
            if not a:
                mism.append("制品 #%s 库中缺失" % art)
            else:
                _ano, up2, asha, asz = a
                if up2 != no:
                    mism.append("制品 #%s 归属单号不一致" % art)
                if asha != lo.get("sha256"):
                    mism.append("制品 #%s SHA-256不一致" % art)
                if asz != lo.get("size"):
                    mism.append("制品 #%s 大小不一致" % art)
                if art_dig.get(str(art)) != lo.get("sha256"):
                    mism.append("制品 #%s 库内落盘字节SHA-256复核不一致" % art)
    db_nos = set(db_orders)
    if db_nos != led_nos:
        mism.append("单号集合不一致 库-回执=%s 回执-库=%s"
                    % (sorted(db_nos - led_nos)[:5], sorted(led_nos - db_nos)[:5]))
    if db_nos and (min(db_nos) != 1 or max(db_nos) != len(db_nos)):
        mism.append("上传单号不连续（应 1..%d 连续无缺口）" % len(db_nos))
    db_art_nos = set(db_arts)
    if db_art_nos != led_arts:
        mism.append("制品号集合不一致 库=%s 回执=%s"
                    % (sorted(db_art_nos)[:8], sorted(led_arts)[:8]))
    if db_art_nos and (min(db_art_nos) != 1 or max(db_art_nos) != len(db_art_nos)):
        mism.append("制品号不连续（应 1..%d 连续无缺口）" % len(db_art_nos))
    result = {"state": "done", "ok": not mism, "checked": len(ledger_orders),
              "mismatches": mism[:200],
              "totals": {"orders": len(db_nos), "artifacts": len(db_art_nos),
                         "max_upload_no": max(db_nos) if db_nos else 0,
                         "max_artifact_no": max(db_art_nos) if db_art_nos else 0},
              "primary": p, "finished_at": time.time()}
    S.reconcile = result
    event("对账完成：%s（逐笔核对 %d 单，落盘字节逐块/逐制品复核）"
          % ("逐笔一致 ✓" if result["ok"] else "存在不一致 ✗", result["checked"]))
    return 200, result


def h_status():
    with S.state_lock:
        p = S.primary
        cut = dict(S.cutover)
        nun = S.next_upload_no
        nan = S.next_artifact_no
        events = list(reversed(S.events[-60:]))
        old_ok = S.old_reachable
        new_ok = S.new_reachable
        note = S.old_db_note
    counts = {"orders": 0, "open": 0, "voided": 0, "finalized": 0,
              "chunks": 0, "artifacts": 0}
    stats_error = None
    try:
        by = {r[0]: r[1] for r in db_one(p, "SELECT status,COUNT(*) FROM orders GROUP BY status")}
        nch = db_one(p, "SELECT COUNT(*) FROM chunks")[0][0]
        nar = db_one(p, "SELECT COUNT(*) FROM artifacts")[0][0]
        counts = {"orders": sum(by.values()), "open": by.get("open", 0),
                  "voided": by.get("voided", 0), "finalized": by.get("finalized", 0),
                  "chunks": nch, "artifacts": nar}
    except Exception as e:
        stats_error = "%s: %s" % (type(e).__name__, e)
    return 200, {
        "primary": p,
        "cutover": cut,
        "counters": {"next_upload_no": nun, "next_artifact_no": nan},
        "counts": counts,
        "stats_error": stats_error,
        "old_db_reachable": old_ok,
        "new_db_reachable": new_ok,
        "old_db_note": note,
        "auto_stop_old_db": AUTO_STOP_OLD_DB,
        "events": events,
    }


def h_recent_orders():
    p = S.primary
    rows = db_one(p, "SELECT upload_no,status,total_chunks,artifact_no,sha256"
                     " FROM orders ORDER BY upload_no DESC LIMIT 20")
    rc = {r[0]: r[1] for r in db_one(p, "SELECT upload_no,COUNT(*) FROM chunks"
                                         " GROUP BY upload_no")}
    return 200, {"orders": [
        {"upload_no": r[0], "status": r[1], "total_chunks": r[2], "artifact_no": r[3],
         "sha256": r[4], "received_chunks": rc.get(r[0], 0)} for r in rows]}


# ---------------------------------------------------------------- 页面
PAGE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>制品分块仓 · 切流控制台</title>
<style>
 body{font-family:system-ui,"PingFang SC","Microsoft YaHei",sans-serif;background:#0f1420;color:#dbe4f5;margin:0;padding:24px}
 h1{font-size:20px;margin:0 0 16px} h2{font-size:13px;color:#8fa3c8;margin:0 0 8px;font-weight:600}
 .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px;margin-bottom:16px}
 .card{background:#171e30;border:1px solid #26304a;border-radius:10px;padding:14px;min-height:86px}
 .big{font-size:22px;font-weight:700}
 .ok{color:#4ade80}.warn{color:#fbbf24}.bad{color:#f87171}.mut{color:#8fa3c8;font-size:12px}
 button{background:#2563eb;color:#fff;border:0;border-radius:8px;padding:9px 16px;font-size:14px;cursor:pointer;margin-top:8px}
 button.retry{background:#b91c1c}
 button:disabled{background:#334155;cursor:not-allowed}
 pre{background:#0b1020;border:1px solid #26304a;border-radius:10px;padding:12px;max-height:260px;overflow:auto;font-size:12px}
 table{border-collapse:collapse;width:100%;font-size:12px;background:#171e30;border:1px solid #26304a;border-radius:10px}
 td,th{border-bottom:1px solid #26304a;padding:5px 8px;text-align:left}
 .pill{display:inline-block;padding:2px 10px;border-radius:99px;font-size:13px}
 .p-old{background:#7c2d12;color:#fed7aa}.p-new{background:#14532d;color:#bbf7d0}
</style>
</head>
<body>
<h1>🗄️ 制品分块仓 · 换库切流控制台</h1>
<div class="grid">
 <div class="card"><h2>当前主库</h2><div id="primary" class="big">…</div><div id="primarysub" class="mut">全部读写指向当前主库</div></div>
 <div class="card"><h2>切流控制（不停写 · 不硬切 · 失败可重试）</h2><div id="cutstate" class="big">…</div><div id="cutinfo" class="mut"></div><br><button id="cutbtn" onclick="doCutover()">开始切流 → 新库</button></div>
 <div class="card"><h2>编号发生器（跨库递增不碰撞）</h2><div id="counters" class="big">…</div><div id="counterssub" class="mut"></div></div>
 <div class="card"><h2>库内统计</h2><div id="counts">…</div></div>
 <div class="card"><h2>旧库容器</h2><div id="olddb" class="big">…</div><div id="olddbsub" class="mut"></div></div>
 <div class="card"><h2>对账结果（库内 vs 压测回执）</h2><div id="recon" class="big">…</div><div id="reconsub" class="mut"></div></div>
</div>
<h2>最近单据</h2>
<table id="orders"><thead><tr><th>上传单号</th><th>状态</th><th>已收块/总块</th><th>制品号</th><th>SHA-256</th></tr></thead><tbody></tbody></table>
<h2>事件日志</h2><pre id="events"></pre>
<script>
let cutBusy=false;
function cutBtnState(c){
  const st=c&&c.state||'idle';
  if(cutBusy||st==='copying'||st==='replaying') return {disabled:true,label:'切流进行中…',retry:false};
  if(st==='done') return {disabled:true,label:'切流已完成 ✓',retry:false};
  if(st==='error') return {disabled:false,label:'重试切流 → 新库',retry:true};
  return {disabled:false,label:'开始切流 → 新库',retry:false};
}
async function doCutover(){
  if(cutBusy) return;
  cutBusy=true; renderCutButton((window.__lastCut||{}).cutover||{});
  try{ await fetch('/api/cutover',{method:'POST'}); }
  catch(e){}
  finally{ cutBusy=false; tick(); }
}
function esc(s){return String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))}
function fmt(ts){return ts?new Date(ts*1000).toLocaleTimeString():'-'}
function fmtMs(ts){return ts?new Date(ts).toLocaleTimeString():'-'}
function renderCutButton(c){
  const b=document.getElementById('cutbtn');
  const s=cutBtnState(c);
  b.disabled=s.disabled; b.textContent=s.label;
  b.className=s.retry?'retry':'';
}
async function tick(){
 try{
  const [s,r,o]=await Promise.all([
    fetch('/api/status').then(x=>x.json()),
    fetch('/api/reconcile').then(x=>x.json()),
    fetch('/api/orders/recent').then(x=>x.json())]);
  window.__lastCut=s;
  render(s,r,o);
 }catch(e){document.getElementById('primary').textContent='连接失败…';}
}
function render(s,r,o){
 if(!s)return;
 document.getElementById('primary').innerHTML=s.primary==='new'
   ?'<span class="pill p-new">新库 db-new</span>':'<span class="pill p-old">旧库 db-old</span>';
 const c=s.cutover||{};
 const cs=document.getElementById('cutstate');
 cs.textContent={idle:'未切流',copying:'全量同步中…',replaying:'增量追平中…',done:'切流完成 ✓',error:'切流失败（留用旧库）'}[c.state]||c.state;
 cs.className='big '+(c.state==='done'?'ok':(c.state==='error'?'bad':'warn'));
 let info=c.state==='idle'
   ?'压测进行中可随时点击切流'
   :`开始 ${fmt(c.started_at)} · 完成 ${fmt(c.finished_at)} · 切流耗时 ${c.duration_ms==null?'…':c.duration_ms+' ms'} · 全量同步 ${c.copied_rows} 行 · 增量追平 ${c.replayed_ops} 操作`;
 if(c.state==='error'&&c.error){info+='\\n原因：'+c.error+'\\n新库恢复后点击右侧“重试切流”，旧库期间的作废/定稿不会丢失';}
 document.getElementById('cutinfo').textContent=info;
 document.getElementById('cutinfo').style.whiteSpace='pre-line';
 renderCutButton(c);
 document.getElementById('counters').textContent=`单号 #${s.counters.next_upload_no-1} · 制品 #${s.counters.next_artifact_no-1}`;
 document.getElementById('counterssub').textContent=`下一上传单号 ${s.counters.next_upload_no} · 下一制品号 ${s.counters.next_artifact_no}（切库不清零、失败重试不重号）`;
 const k=s.counts||{};
 document.getElementById('counts').innerHTML=`开单 <b>${k.orders||0}</b>（在途 ${k.open||0} / 作废 ${k.voided||0} / 定稿 ${k.finalized||0}）<br>分块 <b>${k.chunks||0}</b> · 制品 <b>${k.artifacts||0}</b>`+(s.stats_error?`<br><span class="bad">库统计暂不可用：${esc(s.stats_error)}</span>`:'');
 const od=document.getElementById('olddb');
 if(s.old_db_reachable===true){od.innerHTML='<span class="warn">运行中</span>';}
 else if(s.old_db_reachable===false){od.innerHTML='<span class="ok">已停止</span>';}
 else{od.textContent='探测中…';}
 document.getElementById('olddbsub').textContent=s.old_db_note||(s.primary==='new'?'切流完成后可安全停止':'');
 const rc=document.getElementById('recon');
 if(r&&r.state==='done'){
   rc.innerHTML=r.ok?'<span class="ok">逐笔一致 ✓</span>':'<span class="bad">不一致 ✗</span>';
   let t=`逐笔核对 ${r.checked} 单 · 不匹配 ${r.mismatches.length} 笔 · 最大单号 #${r.totals.max_upload_no} · 最大制品号 #${r.totals.max_artifact_no}`;
   if(r.mismatches.length){t+=' ｜ '+r.mismatches.slice(0,3).map(esc).join('；');}
   document.getElementById('reconsub').textContent=t;
 }else{rc.textContent='等待压测端回执…';rc.className='big mut';}
 if(o&&o.orders){
   document.querySelector('#orders tbody').innerHTML=o.orders.map(x=>
     `<tr><td>#${x.upload_no}</td><td>${x.status}</td><td>${x.received_chunks}/${x.total_chunks}</td><td>${x.artifact_no==null?'-':'#'+x.artifact_no}</td><td class="mut">${esc(x.sha256.slice(0,18))}…</td></tr>`).join('');
 }
 document.getElementById('events').textContent=(s.events||[]).map(e=>`[${fmtMs(e[0])}] ${e[1]}`).join('\\n');
}
setInterval(tick,1000);tick();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------- HTTP 路由
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send_json(self, code, obj):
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
        if n > 256 * 1024 * 1024:
            raise ApiError(413, "body too large")
        try:
            return json.loads(self.rfile.read(n))
        except Exception:
            raise ApiError(400, "invalid json body")

    def _proxy_artifact(self, no):
        """从当前主库流式拉取制品原字节并转发给客户端（64KiB 分块，不整包缓冲）。"""
        p = S.primary
        u = urlsplit(_base(p))
        conn = http.client.HTTPConnection(u.hostname, u.port or 5001, timeout=60)
        try:
            conn.request("GET", "/blob/artifacts/%d" % no)
            resp = conn.getresponse()
            if resp.status != 200:
                try:
                    raw = resp.read(512)
                except Exception:
                    raw = b""
                self._send_json(404 if resp.status == 404 else 502,
                                {"error": "artifact fetch failed", "db_status": resp.status,
                                 "detail": raw[:200].decode("utf-8", "replace")})
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            clen = resp.getheader("Content-Length")
            if clen:
                self.send_header("Content-Length", clen)
            for hk in ("X-Artifact-Sha256", "X-Artifact-Size"):
                hv = resp.getheader(hk)
                if hv:
                    self.send_header(hk, hv)
            self.send_header("Content-Disposition",
                             'attachment; filename="artifact-%d.bin"' % no)
            self.end_headers()
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            try:
                self._send_json(502, {"error": "download proxy failed: %s" % e})
            except Exception:
                pass
        finally:
            conn.close()

    def _dispatch(self, method):
        path = urlparse(self.path).path
        try:
            if method == "GET":
                if path == "/":
                    body = PAGE.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if path == "/healthz":
                    return self._send_json(200 if S.ready else 503, {"ok": S.ready})
                if path == "/api/status":
                    code, obj = h_status()
                    return self._send_json(code, obj)
                if path == "/api/reconcile":
                    return self._send_json(200, S.reconcile or {"state": "pending"})
                if path == "/api/orders/recent":
                    code, obj = h_recent_orders()
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/orders/(\d+)", path)
                if m:
                    code, obj = h_order_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)/info", path)
                if m:
                    code, obj = h_artifact_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)", path)
                if m:
                    return self._proxy_artifact(int(m.group(1)))
                return self._send_json(404, {"error": "not found"})
            # POST
            if path == "/api/cutover":
                code, obj = h_cutover()
                return self._send_json(code, obj)
            if path == "/api/orders":
                code, obj = h_create(self._read_json())
                return self._send_json(code, obj)
            if path == "/api/reconcile":
                code, obj = h_reconcile(self._read_json())
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/chunks", path)
            if m:
                code, obj = h_upload_chunk(int(m.group(1)), self._read_json())
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/void", path)
            if m:
                code, obj = h_void(int(m.group(1)))
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/finalize", path)
            if m:
                code, obj = h_finalize(int(m.group(1)))
                return self._send_json(code, obj)
            return self._send_json(404, {"error": "not found"})
        except ApiError as e:
            try:
                self._send_json(e.code, {"error": e.msg, **e.extra})
            except Exception:
                pass
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            import traceback
            traceback.print_exc()
            try:
                self._send_json(500, {"error": "%s: %s" % (type(e).__name__, e)})
            except Exception:
                pass

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            clen = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            clen = 0
        heavy_chunk = (bool(re.fullmatch(r"/api/orders/\d+/chunks", path))
                       and clen > HEAVY_BODY_BYTES)
        if heavy_chunk:
            HEAVY_CHUNK_SEM.acquire()
        try:
            self._dispatch("POST")
        finally:
            if heavy_chunk:
                HEAVY_CHUNK_SEM.release()


# ---------------------------------------------------------------- 启动
def init():
    for _ in range(60):
        try:
            db_one("old", "SELECT 1")
            db_one("new", "SELECT 1")
            break
        except Exception:
            time.sleep(1)
    else:
        raise SystemExit("old/new db unreachable")
    with S.num_lock:
        m1 = db_one("old", "SELECT COALESCE(MAX(upload_no),0) FROM orders")[0][0]
        c1 = db_one("old", "SELECT value FROM counters WHERE name='upload_no'")
        S.next_upload_no = max(m1, c1[0][0] if c1 else 0) + 1
        m2 = db_one("old", "SELECT COALESCE(MAX(artifact_no),0) FROM artifacts")[0][0]
        c2 = db_one("old", "SELECT value FROM counters WHERE name='artifact_no'")
        S.next_artifact_no = max(m2, c2[0][0] if c2 else 0) + 1
        S.ready = True
    event("服务就绪：初始主库=旧库 db-old，下一上传单号 #%d，下一制品号 #%d"
          % (S.next_upload_no, S.next_artifact_no))


def main():
    init()
    threading.Thread(target=probe_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    srv.request_queue_size = 128
    print("[web] console on :%d" % PORT, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
