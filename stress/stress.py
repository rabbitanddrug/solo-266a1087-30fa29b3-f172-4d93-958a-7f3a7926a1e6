#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
并发压测端（仅标准库，可离线启动）。

持续并发地：开单（幂等建单号）→ 乱序传块 → 原样重传 → 异字节冲突 → 作废 →
定稿 → 重提 → 下载；在 40% 时点调用与网页按钮相同的接口触发切流；
切流后旧库容器被停掉，仍继续跑一段时间，最后：
  - 补齐所有在途单余块并定稿下载（含切前已传部分块的"马拉松"在途单）
  - 复核切前回执在新库上逐笔有效（重传回原回执 / 重提回原号 / 作废不复活）
  - 校验两类编号跨库递增不碰撞
  - 把全量回执推给 /api/reconcile 与库内逐笔对账
任何一次合法请求失败、或非法请求未被正确拒绝，都会计入失败并非零退出。
"""
import base64
import hashlib
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

WEB = os.environ.get("WEB_URL", "http://web:8080")
DURATION = float(os.environ.get("DURATION_SEC", "60"))
WORKERS = int(os.environ.get("WORKERS", "10"))
TRIGGER = os.environ.get("TRIGGER_CUTOVER", "1") != "0"
CUTOVER_FRAC = float(os.environ.get("CUTOVER_FRAC", "0.4"))
MARATHON_ORDERS = int(os.environ.get("MARATHON_ORDERS", "3"))
MARATHON_CHUNKS = int(os.environ.get("MARATHON_CHUNKS", "8"))
# 大规模场景（SCENARIO=big）：默认精确复现“12 单 × 4 × 2MiB”并发分块包
SCENARIO = os.environ.get("SCENARIO", "demo")
BIG_ORDERS = int(os.environ.get("BIG_ORDERS", "12"))
BIG_CHUNKS = int(os.environ.get("BIG_CHUNKS", "4"))
BIG_CHUNK_MB = float(os.environ.get("BIG_CHUNK_MB", "2"))
BIG_CUTOVER_AT = float(os.environ.get("BIG_CUTOVER_AT", "6"))
# 可选自治故障演练：经挂载的 docker.sock 在切流中途停掉 db-new，恢复后由本端重试切流
FAULT_INJECT = os.environ.get("FAULT_INJECT", "0") != "0"
NEW_DB_CONTAINER = os.environ.get("NEW_DB_CONTAINER", "db-new")
DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")

START = time.time()
DEADLINE = START + DURATION


def log(m):
    print("[stress +%6.1fs] %s" % (time.time() - START, m), flush=True)


def api(method, path, body=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(WEB + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        try:
            return e.code, e.read()
        except Exception:
            return e.code, b""
    except Exception as e:
        return 0, ("transport:%s" % e).encode("utf-8")


def jj(raw):
    try:
        return json.loads(raw)
    except Exception:
        return {"_raw": raw[:200].decode(errors="replace")
                if isinstance(raw, (bytes, bytearray)) else str(raw)}


class Ledger:
    """压测端账本：记录每一笔回执，作为对账与复核的唯一事实来源。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.orders = {}            # upload_no -> order dict
        self.failures = []
        self.legal_ok = self.legal_bad = 0
        self.illegal_ok = self.illegal_bad = 0
        self.cutover_trigger_at = None

    def check(self, cond, msg, legal=True):
        with self.lock:
            if legal:
                if cond:
                    self.legal_ok += 1
                else:
                    self.legal_bad += 1
                    if len(self.failures) < 500:
                        self.failures.append("LEGAL-FAIL: " + msg)
            else:
                if cond:
                    self.illegal_ok += 1
                else:
                    self.illegal_bad += 1
                    if len(self.failures) < 500:
                        self.failures.append("ILLEGAL-FAIL: " + msg)

    def add(self, o):
        with self.lock:
            self.orders[o["upload_no"]] = o

    def all(self):
        with self.lock:
            return list(self.orders.values())


L = Ledger()


# ---------------------------------------------------------------- 基本动作
def make_order(rng, total=None, bad_sha=False):
    """开单：幂等建单号 + 总块数 + 整包 SHA-256；同时验证同号同参回原号、异参报冲突。"""
    total = total if total is not None else rng.randint(1, 8)
    parts = [rng.randbytes(rng.randint(256, 4096)) for _ in range(total)]
    blob = b"".join(parts)
    true_sha = hashlib.sha256(blob).hexdigest()
    declared = ("0" * 64) if bad_sha else true_sha
    key = uuid.uuid4().hex
    st, raw = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": declared})
    body = jj(raw)
    L.check(st == 201 and body.get("upload_no", 0) >= 1,
            "create order failed st=%s body=%s" % (st, body))
    if st != 201:
        return None
    no = body["upload_no"]
    # 同号同参 -> 回原号
    st2, b2 = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": declared})
    b2 = jj(b2)
    L.check(st2 == 200 and b2.get("upload_no") == no
            and b2.get("created_at") == body.get("created_at"),
            "dup create same-params mismatch st=%s %s vs %s" % (st2, b2, body))
    # 同号异参 -> 冲突
    st3, _ = api("POST", "/api/orders",
                 {"idem_key": key, "total_chunks": total + 1, "sha256": declared})
    L.check(st3 == 409, "dup create diff-params expected 409 got %s" % st3, legal=False)
    st4, _ = api("POST", "/api/orders",
                 {"idem_key": key, "total_chunks": total, "sha256": "f" * 64})
    L.check(st4 == 409, "dup create diff-sha expected 409 got %s" % st4, legal=False)
    o = {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": declared,
         "size": len(blob), "status": "open", "artifact_no": None,
         "chunks": {}, "data": {i: parts[i] for i in range(total)},
         "created_at": time.time(), "bad_sha": bad_sha, "finalized_at": None}
    L.add(o)
    return o


def up_chunk(o, i):
    st, raw = api("POST", "/api/orders/%d/chunks" % o["upload_no"],
                  {"index": i, "data_b64": base64.b64encode(o["data"][i]).decode("ascii")})
    return st, jj(raw)


def do_upload(o, i):
    st, b = up_chunk(o, i)
    ok = (st == 201 and b.get("chunk_index") == i
          and b.get("sha256") == hashlib.sha256(o["data"][i]).hexdigest()
          and b.get("size") == len(o["data"][i]))
    L.check(ok, "upload chunk no=%s idx=%s st=%s body=%s" % (o["upload_no"], i, st, b))
    if st == 201:
        o["chunks"][i] = b
        return b
    return None


def reupload_check(o, i):
    """同块原样重传 -> 回原回执（逐字段相等）。"""
    st, b = up_chunk(o, i)
    L.check(st == 200 and b == o["chunks"][i],
            "reupload receipt mismatch no=%s idx=%s st=%s %s vs %s"
            % (o["upload_no"], i, st, b, o["chunks"][i]))


def conflict_check(o, i, rng):
    """异字节 -> 409 且留原块。"""
    while True:
        bad = rng.randbytes(max(1, len(o["data"][i])))
        if bad != o["data"][i]:
            break
    st, _ = api("POST", "/api/orders/%d/chunks" % o["upload_no"],
                {"index": i, "data_b64": base64.b64encode(bad).decode("ascii")})
    L.check(st == 409, "conflict chunk expected 409 got %s" % st, legal=False)
    st2, b2 = up_chunk(o, i)
    L.check(st2 == 200 and b2 == o["chunks"][i],
            "original chunk lost after conflict no=%s idx=%s" % (o["upload_no"], i))


def void_order(o):
    no = o["upload_no"]
    st, raw = api("POST", "/api/orders/%d/void" % no)
    b = jj(raw)
    L.check(st == 200 and b.get("status") == "voided",
            "void failed no=%s st=%s %s" % (no, st, b))
    o["status"] = "voided"
    # 关键语义：作废单对【一切】传块都必须 409 —— 包括切前已收块的原样重传
    have = sorted(o["chunks"])
    if have:
        st0, b0 = up_chunk(o, have[0])
        L.check(st0 == 409,
                "voided order accepted re-upload of RECEIVED chunk no=%s idx=%s st=%s body=%s"
                % (no, have[0], st0, b0), legal=False)
    # 拒收后续传块（尚未收到的块）
    missing = [i for i in range(o["total_chunks"]) if i not in o["chunks"]]
    if missing:
        st2, _ = up_chunk(o, missing[0])
        L.check(st2 == 409, "voided order accepted missing chunk st=%s" % st2, legal=False)
    # 拒收定稿
    st3, _ = api("POST", "/api/orders/%d/finalize" % no)
    L.check(st3 == 409, "voided order finalize expected 409 got %s" % st3, legal=False)
    # 重复作废幂等
    st4, b4 = api("POST", "/api/orders/%d/void" % no)
    L.check(st4 == 200 and jj(b4).get("status") == "voided",
            "re-void failed st=%s" % st4)


def finalize_order(o):
    no = o["upload_no"]
    st, raw = api("POST", "/api/orders/%d/finalize" % no)
    b = jj(raw)
    if o["bad_sha"]:
        L.check(st == 422, "bad-sha finalize expected 422 got %s" % st, legal=False)
        return False
    ok = (st == 200 and b.get("artifact_no", 0) >= 1
          and b.get("sha256") == o["sha256"] and b.get("size") == o["size"])
    L.check(ok, "finalize failed no=%s st=%s %s" % (no, st, b))
    if st != 200:
        return False
    ano = b["artifact_no"]
    # 重提 -> 回原号
    st2, b2 = api("POST", "/api/orders/%d/finalize" % no)
    b2 = jj(b2)
    L.check(st2 == 200 and b2.get("artifact_no") == ano,
            "re-finalize mismatch %s vs %s" % (b2, b))
    # 按制品号下载原字节
    st3, raw3 = api("GET", "/api/artifacts/%d" % ano)
    got = raw3 if st3 == 200 else b""
    expect = b"".join(o["data"][i] for i in range(o["total_chunks"]))
    L.check(st3 == 200 and got == expect
            and hashlib.sha256(got).hexdigest() == o["sha256"],
            "download mismatch artifact=%s st=%s" % (ano, st3))
    o["status"] = "finalized"
    o["artifact_no"] = ano
    o["finalized_at"] = time.time()
    return True


# ---------------------------------------------------------------- 压测线程
def worker(wid):
    rng = random.Random(hash((os.getpid(), wid, time.time_ns())) & 0xFFFFFFFF)
    first = True
    while time.time() < DEADLINE - 2:
        o = make_order(rng)
        if o is None:
            time.sleep(0.2)
            continue
        no = o["upload_no"]
        if first:
            first = False
            # 非法块：空块 / 越界块号 -> 400
            st, _ = api("POST", "/api/orders/%d/chunks" % no,
                        {"index": 0, "data_b64": ""})
            L.check(st == 400, "empty chunk expected 400 got %s" % st, legal=False)
            st, _ = api("POST", "/api/orders/%d/chunks" % no,
                        {"index": o["total_chunks"],
                         "data_b64": base64.b64encode(b"x").decode("ascii")})
            L.check(st == 400, "oob chunk expected 400 got %s" % st, legal=False)
        # 约 18% 的单在中途作废
        void_at = rng.randint(0, o["total_chunks"]) if rng.random() < 0.18 else None
        idxs = list(range(o["total_chunks"]))
        rng.shuffle(idxs)                      # 乱序传块
        voided = False
        for k, i in enumerate(idxs):
            if time.time() > DEADLINE:
                break
            if void_at is not None and k >= void_at:
                void_order(o)
                voided = True
                break
            if do_upload(o, i) is None:
                break
            r = rng.random()
            if r < 0.25:
                reupload_check(o, i)
            elif r < 0.40:
                conflict_check(o, i, rng)
        if voided or o["status"] == "voided" or time.time() > DEADLINE:
            continue
        for i in range(o["total_chunks"]):     # 补齐余块
            if i not in o["chunks"]:
                if do_upload(o, i) is None:
                    break
        if all(i in o["chunks"] for i in range(o["total_chunks"])):
            finalize_order(o)
        # 偶发：故意填错整包 SHA-256 的单 -> 定稿必须 422，随后作废
        if rng.random() < 0.10:
            bo = make_order(rng, total=rng.randint(1, 3), bad_sha=True)
            if bo:
                for i in range(bo["total_chunks"]):
                    do_upload(bo, i)
                finalize_order(bo)             # 期望 422
                void_order(bo)
        time.sleep(rng.random() * 0.01)


def marathon():
    """“马拉松”在途单：切流前开单并只传部分块，跨切流、跨旧库停机，收尾时才补齐。"""
    rng = random.Random(20261209)
    orders = []
    for _ in range(MARATHON_ORDERS):
        o = make_order(rng, total=MARATHON_CHUNKS)
        if o:
            orders.append(o)
        time.sleep(0.3)
    if not orders:
        return
    interval = max(1.0, DURATION * 0.8 / (MARATHON_CHUNKS - 1))
    while time.time() < DEADLINE:
        for o in orders:
            allowed = min(MARATHON_CHUNKS - 1,
                          int((time.time() - o["created_at"]) / interval))
            missing = [i for i in range(MARATHON_CHUNKS) if i not in o["chunks"]]
            rng.shuffle(missing)
            while missing and len(o["chunks"]) < allowed:
                do_upload(o, missing.pop())
        time.sleep(0.4)
    log("马拉松在途单压线状态：%s"
        % ["#%s=%d/%d" % (o["upload_no"], len(o["chunks"]), o["total_chunks"]) for o in orders])


def cutover_trigger():
    """在 40% 时点触发切流（与网页按钮调用同一接口）。"""
    time.sleep(DURATION * CUTOVER_FRAC)
    st, raw = api("POST", "/api/cutover")
    L.cutover_trigger_at = time.time()
    log("已触发切流（等价于点击网页按钮） st=%s body=%s" % (st, raw[:160]))
    L.check(st in (200, 202), "cutover request failed st=%s" % st)


def monitor():
    while True:
        st, raw = api("GET", "/api/status")
        s = jj(raw)
        fin = sum(1 for o in L.all() if o["status"] == "finalized")
        vd = sum(1 for o in L.all() if o["status"] == "voided")
        c = s.get("cutover", {})
        log("orders=%d finalized=%d voided=%d legal_bad=%d illegal_bad=%d primary=%s cutover=%s"
            % (len(L.all()), fin, vd, L.legal_bad, L.illegal_bad,
               s.get("primary"), c.get("state")))
        time.sleep(5)


# ---------------------------------------------------------------- 收尾与对账
def drain():
    """补齐所有在途单余块并定稿下载（此时旧库容器已停）。"""
    log("进入收尾：补齐在途单并定稿（旧库已停，全部走新库）")
    for o in L.all():
        if o["status"] != "open":
            continue
        if o["bad_sha"]:
            finalize_order(o)          # 422
            void_order(o)
            continue
        for i in range(o["total_chunks"]):
            if i not in o["chunks"]:
                do_upload(o, i)
        finalize_order(o)


def verify_persistence():
    """切前回执复核：重传回原回执、重提回原号、作废单不复活。"""
    if not L.cutover_trigger_at:
        return
    pre = [o for o in L.all() if o["created_at"] < L.cutover_trigger_at]
    random.shuffle(pre)
    for o in pre[:12]:
        no = o["upload_no"]
        if o["status"] == "finalized":
            st, b = api("POST", "/api/orders/%d/finalize" % no)
            L.check(st == 200 and jj(b).get("artifact_no") == o["artifact_no"],
                    "post-cutover re-finalize mismatch no=%s" % no)
            i0 = sorted(o["chunks"])[0]
            st2, b2 = up_chunk(o, i0)
            L.check(st2 == 200 and b2 == o["chunks"][i0],
                    "post-cutover chunk receipt mismatch no=%s" % no)
            st3, raw3 = api("GET", "/api/artifacts/%d" % o["artifact_no"])
            L.check(st3 == 200 and hashlib.sha256(raw3).hexdigest() == o["sha256"],
                    "post-cutover download mismatch no=%s" % no)
        elif o["status"] == "voided":
            st, _ = api("POST", "/api/orders/%d/finalize" % no)
            L.check(st == 409, "voided order resurrected no=%s st=%s" % (no, st), legal=False)
            # 已收块重传在切流/重试切流后仍必须 409（旧缺陷曾返回 200）
            have = sorted(o["chunks"])
            if have:
                stx, bx = up_chunk(o, have[0])
                L.check(stx == 409,
                        "post-cutover voided re-upload RECEIVED chunk no=%s idx=%s st=%s %s"
                        % (no, have[0], stx, bx), legal=False)
            missing = [i for i in range(o["total_chunks"]) if i not in o["chunks"]]
            if missing:
                st2, _ = up_chunk(o, missing[0])
                L.check(st2 == 409, "voided order accepted chunk post-cutover no=%s" % no,
                        legal=False)
    log("切前回执复核完成（%d 单抽样）" % min(12, len(pre)))


def check_numbering():
    """两类编号跨库递增不碰撞：切流完成后分配的号必须大于切流前分配的号。"""
    st, raw = api("GET", "/api/status")
    s = jj(raw)
    fin_at = (s.get("cutover") or {}).get("finished_at")
    trig = L.cutover_trigger_at
    if not fin_at or not trig:
        return
    pre = [o["upload_no"] for o in L.all() if o["created_at"] < trig - 1]
    post = [o["upload_no"] for o in L.all() if o["created_at"] > fin_at + 1]
    if pre and post:
        L.check(min(post) > max(pre),
                "upload_no 跨库递增失败 pre_max=%s post_min=%s" % (max(pre), min(post)))
    pre_a = [o["artifact_no"] for o in L.all()
             if o["finalized_at"] and o["finalized_at"] < trig - 1]
    post_a = [o["artifact_no"] for o in L.all()
              if o["finalized_at"] and o["finalized_at"] > fin_at + 1]
    if pre_a and post_a:
        L.check(min(post_a) > max(pre_a),
                "artifact_no 跨库递增失败 pre_max=%s post_min=%s" % (max(pre_a), min(post_a)))
    log("编号跨库递增校验：单号 %d→%d，制品号 %d→%d"
        % (max(pre) if pre else 0, min(post) if post else 0,
           max(pre_a) if pre_a else 0, min(post_a) if post_a else 0))


def reconcile():
    orders = []
    for o in sorted(L.all(), key=lambda x: x["upload_no"]):
        orders.append({
            "upload_no": o["upload_no"], "idem_key": o["idem_key"],
            "total_chunks": o["total_chunks"], "sha256": o["sha256"],
            "status": o["status"], "artifact_no": o["artifact_no"], "size": o["size"],
            "chunks": {str(i): hashlib.sha256(o["data"][i]).hexdigest() for i in o["chunks"]},
        })
    body = {"orders": orders,
            "upload_nos": sorted(o["upload_no"] for o in L.all()),
            "artifact_nos": sorted(o["artifact_no"] for o in L.all() if o["artifact_no"])}
    st, raw = api("POST", "/api/reconcile", body)
    res = jj(raw)
    ok = st == 200 and res.get("ok") is True
    L.check(ok, "reconcile failed st=%s mismatches=%s"
            % (st, json.dumps(res.get("mismatches"), ensure_ascii=False)[:800]), legal=False)
    return res


# ---------------------------------------------------------------- 大规模场景（12 单 × 4 × 2MiB）
def docker_sock_call(method, path):
    import http.client
    import socket as _socket

    class UnixConn(http.client.HTTPConnection):
        def connect(self):
            self.sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            self.sock.settimeout(10)
            self.sock.connect(DOCKER_SOCK)

    c = UnixConn("localhost")
    c.request(method, path)
    r = c.getresponse()
    body = r.read()
    code = r.status
    c.close()
    return code, body


def wait_cutover_state(wanted, timeout=60):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        _st, raw = api("GET", "/api/status")
        c = (jj(raw).get("cutover") or {})
        last = c.get("state")
        if last in wanted:
            return c
        time.sleep(0.25)
    return {"state": last}


def fault_injector():
    """自治故障演练（FAULT_INJECT=1，需挂载 docker.sock）：
    切流中途停 db-new -> 确认 web 留用旧库且零失败表象 -> 重启 db-new -> 接口重试切流。"""
    c = wait_cutover_state({"copying", "replaying"}, timeout=30)
    log("故障注入器：观测到切流状态=%s，准备停 %s" % (c.get("state"), NEW_DB_CONTAINER))
    time.sleep(0.4)
    try:
        code, _ = docker_sock_call("POST", "/containers/%s/stop?t=1" % NEW_DB_CONTAINER)
        log("故障注入：已停止 %s（docker stop -> %s）" % (NEW_DB_CONTAINER, code))
    except Exception as e:
        L.check(False, "fault inject stop db-new failed: %s" % e, legal=False)
        return
    err = wait_cutover_state({"error"}, timeout=30)
    st, raw = api("GET", "/api/status")
    s = jj(raw)
    L.check(st == 200 and s.get("primary") == "old" and err.get("state") == "error",
            "故障窗口应留用旧库且切流=error：st=%s primary=%s cutover=%s body=%s"
            % (st, s.get("primary"), err.get("state"), raw[:200]))
    # 故障窗口内的轻量请求也必须快速成功（由外部延迟探针另测；此处保证语义）
    k = "fault-probe-%s" % uuid.uuid4().hex
    st2, b2 = api("POST", "/api/orders",
                  {"idem_key": k, "total_chunks": 1, "sha256": hashlib.sha256(b"x").hexdigest()})
    L.check(st2 == 201, "故障窗口开单失败 st=%s %s" % (st2, b2))
    if st2 == 201:
        no = jj(b2).get("upload_no")
        st3, _ = api("POST", "/api/orders/%d/void" % no)
        L.check(st3 == 200, "故障窗口作废失败 no=%s st=%s" % (no, st3))
    try:
        code, _ = docker_sock_call("POST", "/containers/%s/start" % NEW_DB_CONTAINER)
        log("故障恢复：已启动 %s（docker start -> %s）" % (NEW_DB_CONTAINER, code))
    except Exception as e:
        L.check(False, "fault recover start db-new failed: %s" % e, legal=False)
        return
    end = time.time() + 30
    while time.time() < end:
        _st, raw = api("GET", "/api/status")
        if jj(raw).get("new_db_reachable") is True:
            break
        time.sleep(1)
    time.sleep(1)
    st, raw = api("POST", "/api/cutover")
    log("故障恢复后接口重试切流 st=%s body=%s" % (st, raw[:160]))
    L.check(st in (200, 202), "retry cutover request failed st=%s" % st)
    c = wait_cutover_state({"done", "error"}, timeout=120)
    L.check(c.get("state") == "done", "重试切流未完成 done：%s" % c)


def make_big_order(i):
    """12 单规模的一单：BIG_CHUNKS 块、每块 BIG_CHUNK_MB MiB，确定性随机字节。"""
    rng = random.Random(90000 + i * 7919)
    total = BIG_CHUNKS
    csize = int(BIG_CHUNK_MB * 1024 * 1024)
    parts = [rng.randbytes(csize) for _ in range(total)]
    blob = b"".join(parts)
    sha = hashlib.sha256(blob).hexdigest()
    key = "big-%d-%s" % (i, uuid.uuid4().hex)
    st, raw = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": sha})
    body = jj(raw)
    L.check(st == 201 and body.get("upload_no", 0) >= 1,
            "big create failed i=%s st=%s body=%s" % (i, st, body))
    if st != 201:
        return None
    no = body["upload_no"]
    st2, b2 = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": sha})
    b2 = jj(b2)
    L.check(st2 == 200 and b2.get("upload_no") == no
            and b2.get("created_at") == body.get("created_at"),
            "big dup create mismatch st=%s %s vs %s" % (st2, b2, body))
    o = {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": sha,
         "size": len(blob), "status": "open", "artifact_no": None,
         "chunks": {}, "data": {k: parts[k] for k in range(total)},
         "created_at": time.time(), "bad_sha": False, "finalized_at": None}
    L.add(o)
    return o


def big_order_worker(o, plan):
    rng = random.Random((o["upload_no"] * 104729) & 0xFFFFFFFF)
    idxs = list(range(o["total_chunks"]))
    rng.shuffle(idxs)
    if plan == "void_mid":
        # 切流窗口内只传部分块即作废：验证作废单一切传块/定稿 409 且重试切流后不复活
        for i in idxs[:2]:
            if do_upload(o, i) is None:
                return
            if rng.random() < 0.3:
                reupload_check(o, i)
        time.sleep(0.2)
        void_order(o)
        return
    if plan == "marathon":
        # 缓慢传块，刻意跨越切流/故障重试/旧库停机，收尾才定稿
        for i in idxs:
            if do_upload(o, i) is None:
                return
            if rng.random() < 0.2:
                reupload_check(o, i)
            time.sleep(0.8)
        finalize_order(o)
        return
    # normal：乱序传完全部块（含原样重传/异字节冲突抽检），定稿并下载逐字节校验
    for i in idxs:
        if do_upload(o, i) is None:
            return
        r = rng.random()
        if r < 0.2:
            reupload_check(o, i)
        elif r < 0.32:
            conflict_check(o, i, rng)
    finalize_order(o)


def big_cutover_timer():
    time.sleep(BIG_CUTOVER_AT)
    st, raw = api("POST", "/api/cutover")
    L.cutover_trigger_at = time.time()
    log("BIG 已触发切流（等价网页按钮） st=%s body=%s" % (st, raw[:160]))
    L.check(st in (200, 202), "big cutover request failed st=%s" % st)


def run_big():
    log("BIG 场景开始：%d 单 × %d 块 × %.1fMiB（共 %.1fMiB 块数据），%d 路并发开单/传块"
        % (BIG_ORDERS, BIG_CHUNKS, BIG_CHUNK_MB,
           BIG_ORDERS * BIG_CHUNKS * BIG_CHUNK_MB, BIG_ORDERS))
    threading.Thread(target=monitor, daemon=True).start()
    created = []

    def create_one(i):
        o = make_big_order(i)
        if o:
            created.append(o)

    cts = [threading.Thread(target=create_one, args=(i,)) for i in range(BIG_ORDERS)]
    for t in cts:
        t.start()
    for t in cts:
        t.join()
    if not created:
        log("BIG：没有任何开单成功，终止")
        return False
    if TRIGGER:
        threading.Thread(target=big_cutover_timer, daemon=True).start()
    if FAULT_INJECT:
        threading.Thread(target=fault_injector, daemon=True).start()
    void_set = {2, 7, 10} & set(range(BIG_ORDERS))
    marathon_set = {0, 5} & set(range(BIG_ORDERS))
    wts = []
    for i, o in enumerate(created):
        plan = "void_mid" if i in void_set else ("marathon" if i in marathon_set else "normal")
        wts.append(threading.Thread(target=big_order_worker, args=(o, plan)))
    for t in wts:
        t.start()
    for t in wts:
        t.join()
    return finish_run()


def run_demo():
    log("压测开始：duration=%ss workers=%d（网页控制台可同步观察切流）" % (DURATION, WORKERS))
    threading.Thread(target=monitor, daemon=True).start()
    mt = threading.Thread(target=marathon)
    mt.start()
    tt = None
    if TRIGGER:
        tt = threading.Thread(target=cutover_trigger)
        tt.start()
    workers = [threading.Thread(target=worker, args=(i,)) for i in range(WORKERS)]
    for t in workers:
        t.start()
    for t in workers:
        t.join()
    mt.join()
    if tt:
        tt.join()
    return finish_run()


def finish_run():
    time.sleep(1)
    drain()
    verify_persistence()
    check_numbering()
    time.sleep(1)
    res = reconcile()
    st, raw = api("GET", "/api/status")
    s = jj(raw)
    c = s.get("cutover", {})
    print("=" * 72, flush=True)
    print("场景=%s 切流: state=%s duration_ms=%s copied=%s replayed=%s primary=%s old_db=%s"
          % (SCENARIO, c.get("state"), c.get("duration_ms"), c.get("copied_rows"),
             c.get("replayed_ops"), s.get("primary"),
             "reachable" if s.get("old_db_reachable") else "STOPPED"), flush=True)
    print("合法请求: ok=%d bad=%d ｜ 非法请求拦截: ok=%d bad=%d"
          % (L.legal_ok, L.legal_bad, L.illegal_ok, L.illegal_bad), flush=True)
    print("对账: ok=%s checked=%s mismatches=%d"
          % (res.get("ok"), res.get("checked"), len(res.get("mismatches", []))), flush=True)
    for f in L.failures[:50]:
        print("  " + f, flush=True)
    ok = L.legal_bad == 0 and L.illegal_bad == 0 and res.get("ok") is True
    print("RESULT: " + ("PASS ✅" if ok else "FAIL ❌"), flush=True)
    return ok


def wait_web():
    for _ in range(120):
        st, _ = api("GET", "/healthz")
        if st == 200:
            return True
        time.sleep(1)
    log("web 未就绪，退出")
    return False


def main():
    if not wait_web():
        sys.exit(1)
    ok = run_big() if SCENARIO == "big" else run_demo()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
