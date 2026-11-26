#!/usr/bin/env python3
"""“换卷后双库启动核对 / 错挂拦截 / 旧卷配对 / 中断重启”真机自测。

本脚本会用与 Docker 相同的 gunicorn --preload --workers 4 方式，在本机
临时目录里反复起停真实 HTTP 服务，覆盖题目要求的三类人工自测：

  1. 错挂一库：控制库来自 A 卷、集群库来自 B 卷 / 或缺一个库
     -> 首页与 /api/boot 说明原因；POST 写操作 409；原库文件哈希不变；
     挂回正确库并重启后恢复。
  2. 旧卷配对：两份结构完整但无 drill_id 的旧库（含班次/Job）
     -> 网页/接口确认配对 -> 两库同号、数据原样保留、可写、重启仍配对。
  3. 中断后重启：确定性模拟“配对/重置进行到一半 + marker”后重启自动前滚；
     外加 4 轮对 4-worker gunicorn 的 SIGKILL 混沌（写/重置/配对交错），
     重启后两库必定同号 ready，演练写可成功。

用法：
    PYTHONPATH=/path/to/flask-and-requests:. \\
        python3 scripts/boot_pair_check.py
可选环境：
    PORT=8791            起始端口（会用到 PORT 与 PORT+1）
    KEEP_DIR=1           保留临时目录并打印路径，便于事后查看
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

try:
    import requests
except ImportError:
    print("本脚本需要 requests：pip install requests（或把其所在目录加入 PYTHONPATH）")
    raise

from app.engine import Engine  # noqa: E402
from app.pairing import MARKER_NAME, new_drill_id  # noqa: E402

FAILURES: list[str] = []
CHECKS = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def checkpoint(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        con.close()


def strip_id(path: Path, table: str) -> None:
    con = sqlite3.connect(path)
    try:
        con.execute(f"DELETE FROM {table} WHERE key='drill_id'")
        con.commit()
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        con.close()


def read_ids(data_dir: Path) -> tuple[str | None, str | None]:
    cid = kid = None
    cp = data_dir / "drill.db"
    kp = data_dir / "cluster.db"
    if cp.exists():
        con = sqlite3.connect(cp)
        try:
            r = con.execute("SELECT value FROM meta WHERE key='drill_id'").fetchone()
            cid = r[0] if r else None
        except sqlite3.Error:
            cid = "<unreadable>"
        finally:
            con.close()
    if kp.exists():
        con = sqlite3.connect(kp)
        try:
            r = con.execute(
                "SELECT value FROM cluster_meta WHERE key='drill_id'"
            ).fetchone()
            kid = r[0] if r else None
        except sqlite3.Error:
            kid = "<unreadable>"
        finally:
            con.close()
    return cid, kid


class GunicornServer:
    def __init__(self, data_dir: Path, port: int):
        self.data_dir = data_dir
        self.port = port
        self.base = f"http://127.0.0.1:{port}"
        self.proc: subprocess.Popen | None = None
        self.log_path = data_dir.parent / f"gunicorn-{port}.log"
        self._log = open(self.log_path, "ab")  # noqa: SIM115

    def start(self, timeout: float = 40.0) -> None:
        env = os.environ.copy()
        env["DATA_DIR"] = str(self.data_dir)
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = str(REPO_ROOT) + (os.pathsep + existing if existing else "")
        cmd = [
            sys.executable, "-m", "gunicorn",
            "--preload", "--workers", "4", "--worker-class", "sync",
            "--bind", f"127.0.0.1:{self.port}", "--timeout", "30",
            "app.web:app",
        ]
        self.proc = subprocess.Popen(
            cmd, cwd=str(REPO_ROOT), env=env,
            stdout=self._log, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        deadline = time.time() + timeout
        last = ""
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"gunicorn 提前退出 code={self.proc.returncode}; "
                    f"日志：\n{self.log_path.read_text(errors='replace')[-3000:]}"
                )
            try:
                r = requests.get(f"{self.base}/api/health", timeout=2)
                if r.status_code == 200 and r.json().get("ok"):
                    return
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
                time.sleep(0.4)
        raise RuntimeError(f"等待 gunicorn 就绪超时：{last}\n日志：{self.log_path}")

    def hard_kill(self) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                self.proc.kill()
            try:
                self.proc.wait(timeout=6)
            except Exception:  # noqa: BLE001
                pass
        # 兜底：清理同端口残留 worker（极端情况下进程组回收失败）
        subprocess.run(
            ["pkill", "-9", "-f", f"gunicorn.*127.0.0.1:{self.port}"],
            capture_output=True,
        )
        time.sleep(0.6)

    def close(self) -> None:
        self.hard_kill()
        try:
            self._log.close()
        except Exception:  # noqa: BLE001
            pass


def post(base: str, path: str, body: dict | None = None, timeout: float = 20):
    return requests.post(f"{base}{path}", json=body or {}, timeout=timeout)


def scenario_wrong_mount(root: Path, port: int) -> None:
    print("\n========== 场景 1：错挂一库（异号 / 缺库 / 挂回恢复） ==========")
    vol_a, vol_b, mount = root / "volA", root / "volB", root / "mount"
    for d in (vol_a, vol_b, mount):
        d.mkdir(parents=True, exist_ok=True)
    Engine(vol_a / "drill.db", vol_a / "cluster.db")
    Engine(vol_b / "drill.db", vol_b / "cluster.db")
    id_a = read_ids(vol_a)[0]
    id_b = read_ids(vol_b)[1]
    check("两个捐赠卷演练号不同", bool(id_a) and bool(id_b) and id_a != id_b,
          f"A={id_a} B={id_b}")

    checkpoint(vol_a / "drill.db"); checkpoint(vol_b / "cluster.db")
    shutil.copy2(vol_a / "drill.db", mount / "drill.db")
    shutil.copy2(vol_b / "cluster.db", mount / "cluster.db")

    srv = GunicornServer(mount, port)
    try:
        srv.start()
        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("health 仍 200 但 pair_ready=false", h["ok"] and h["pair_ready"] is False
              and h["reason_code"] == "id_mismatch", str(h))

        boot = requests.get(f"{srv.base}/api/boot", timeout=5).json()["boot"]
        check("/api/boot 裁决 id_mismatch", boot["mode"] == "blocked"
              and boot["reason_code"] == "id_mismatch")

        html = requests.get(f"{srv.base}/", timeout=5).text
        check("首页服务端直出“演练号不一致”说明", "演练号不一致" in html and id_a in html
              and id_b in html)
        check("首页列出控制库与集群库状态", "控制库" in html and "集群库" in html)

        hc, hk = sha256(mount / "drill.db"), sha256(mount / "cluster.db")
        for path, body in [
            ("/api/clock/advance", {"seconds": 30}),
            ("/api/scheduler/run", {}),
            ("/api/faults/lost-receipt", {"repo_id": "repo-alpha", "armed": True}),
            ("/api/reconcile", {}),
        ]:
            r = post(srv.base, path, body)
            check(f"错号时 POST {path} 被拒 409", r.status_code == 409
                  and r.json().get("error") == "pair_not_ready",
                  f"HTTP {r.status_code}")
        check("所有写被拒后 drill.db 字节不变", sha256(mount / "drill.db") == hc)
        check("所有写被拒后 cluster.db 字节不变", sha256(mount / "cluster.db") == hk)

        # 停服，把正确的 A 集群库挂回，再启动 -> 恢复
        srv.hard_kill()
        checkpoint(vol_a / "cluster.db")
        shutil.copy2(vol_a / "cluster.db", mount / "cluster.db")
        for suf in ("-wal", "-shm"):
            p = Path(str(mount / "cluster.db") + suf)
            if p.exists() and suf == "-wal":
                p.unlink()
        srv.start()
        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("挂回同对库重启后 ready", h["pair_ready"] is True and h["drill_id"] == id_a,
              str(h))
        r = post(srv.base, "/api/clock/advance", {"seconds": 60})
        check("恢复后写操作 200", r.status_code == 200 and r.json()["ok"])

        # 再删掉集群库模拟缺库
        srv.hard_kill()
        for name in ("cluster.db", "cluster.db-wal", "cluster.db-shm"):
            p = mount / name
            if p.exists():
                p.unlink()
        srv.start()
        boot = requests.get(f"{srv.base}/api/boot", timeout=5).json()["boot"]
        check("缺集群库 -> missing_one_db 且页面说明",
              boot["reason_code"] == "missing_one_db"
              and boot["cluster"]["file_state"] == "missing"
              and "不存在" in boot["message"])
        r = post(srv.base, "/api/scheduler/run", {"repo_id": "repo-alpha"})
        check("缺库时调度 409", r.status_code == 409)
    finally:
        srv.close()


def scenario_old_pair(root: Path, port: int) -> None:
    print("\n========== 场景 2：两份完整旧库都无号 -> 网页确认配对 ==========")
    old = root / "oldvol"
    old.mkdir(parents=True)
    eng = Engine(old / "drill.db", old / "cluster.db")
    eng.advance_clock(600)
    out = eng.run_scheduling("repo-alpha")
    job_id = out["created"][0]["job_id"]
    eng.finish_job(job_id)
    shift_count = sqlite3.connect(old / "drill.db").execute(
        "SELECT COUNT(*) FROM shifts").fetchone()[0]
    job_count = eng.cluster.count_jobs()
    strip_id(old / "drill.db", "meta")
    strip_id(old / "cluster.db", "cluster_meta")

    srv = GunicornServer(old, port)
    try:
        srv.start()
        boot = requests.get(f"{srv.base}/api/boot", timeout=5).json()["boot"]
        check("旧卷首启裁决 pairable", boot["mode"] == "pairable" and boot["can_pair"] is True)
        html = requests.get(f"{srv.base}/", timeout=5).text
        check("首页出现“确认配对”入口与旧库说明", "确认配对" in html and "没有演练号" in html)

        # 4 个并发配对请求打 4 worker：恰好 1 个成功
        with ThreadPoolExecutor(max_workers=4) as pool:
            rs = list(pool.map(lambda _: post(srv.base, "/api/drill/pair",
                                              {"confirm": True}, timeout=30), range(4)))
        ok = [r for r in rs if r.status_code == 200 and r.json().get("ok")]
        bad = [r for r in rs if r.status_code == 409]
        check("并发配对恰好 1 个成功、其余 409", len(ok) == 1 and len(bad) == 3,
              f"ok={len(ok)} conflict={len(bad)}")
        did = ok[0].json()["drill_id"]

        cid, kid = read_ids(old)
        check("配对后两库同号", bool(did) and cid == did and kid == did, f"{cid} / {kid}")

        con = sqlite3.connect(old / "drill.db")
        shifts_after = con.execute("SELECT COUNT(*) FROM shifts").fetchone()[0]
        created = con.execute(
            "SELECT COUNT(*) FROM shifts WHERE status='CREATED' AND cluster_job_id=?",
            (job_id,)).fetchone()[0]
        sim_now = int(con.execute(
            "SELECT value FROM meta WHERE key='sim_now_ts'").fetchone()[0])
        con.close()
        check("配对原地保留全部班次", shifts_after == shift_count,
              f"{shifts_after}=={shift_count}")
        check("配对保留已建班次与 Job 关联", created == 1)
        check("配对保留模拟时钟（未重置）", sim_now == 1795658400 + 600)
        check("集群 Job 原样保留", eng.cluster.count_jobs() == job_count == 1)

        r = post(srv.base, "/api/scheduler/run", {"repo_id": "repo-alpha"})
        check("配对后调度写操作 200", r.status_code == 200 and r.json()["ok"])

        # 优雅重启（停进程再启动，模拟 compose restart）
        srv.hard_kill()
        srv.start()
        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("重启后仍 ready 且同号", h["pair_ready"] and h["drill_id"] == did)
        check("重启后 Job 仍在", requests.get(
            f"{srv.base}/api/cluster/jobs", timeout=5).json()["jobs"].__len__() >= 1)
    finally:
        srv.close()


def scenario_interrupt(root: Path, port: int) -> None:
    print("\n========== 场景 3：中途中断 / SIGKILL 后重启 ==========")
    # 3a. 确定性：配对写到一半（只有控制库有号）+ pair marker
    half_pair = root / "half-pair"
    half_pair.mkdir(parents=True)
    eng = Engine(half_pair / "drill.db", half_pair / "cluster.db")
    eng.run_scheduling("repo-beta")
    strip_id(half_pair / "drill.db", "meta")
    strip_id(half_pair / "cluster.db", "cluster_meta")
    did = new_drill_id()
    marker = half_pair / MARKER_NAME
    marker.write_text(json.dumps({"op": "pair", "drill_id": did}))
    con = sqlite3.connect(half_pair / "drill.db")
    con.execute("INSERT INTO meta(key,value) VALUES('drill_id',?)", (did,))
    con.commit(); con.close()

    srv = GunicornServer(half_pair, port)
    try:
        srv.start()  # --preload 阶段就会执行 startup 前滚
        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("半配对+marker：重启自动补号 ready", h["pair_ready"] and h["drill_id"] == did, str(h))
        cid, kid = read_ids(half_pair)
        check("两库最终都是 marker 中的号", cid == kid == did)
        check("原 Job 保留", Engine(half_pair / "drill.db",
                                   half_pair / "cluster.db").cluster.count_jobs() == 1)
        check("marker 已清理", not marker.exists())
    finally:
        srv.close()

    # 3b. 确定性：reset 只删了控制库 + reset marker
    half_reset = root / "half-reset"
    half_reset.mkdir(parents=True)
    eng = Engine(half_reset / "drill.db", half_reset / "cluster.db")
    eng.advance_clock(900); eng.run_scheduling("repo-alpha")
    new_id = new_drill_id()
    (half_reset / MARKER_NAME).write_text(
        json.dumps({"op": "reset", "drill_id": new_id}))
    (half_reset / "drill.db").unlink()
    for suf in ("-wal", "-shm"):
        p = Path(str(half_reset / "drill.db") + suf)
        if p.exists():
            p.unlink()

    srv = GunicornServer(half_reset, port + 1)
    try:
        srv.start()
        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("半重置+marker：重启完成重建 ready", h["pair_ready"]
              and h["drill_id"] == new_id, str(h))
        cid, kid = read_ids(half_reset)
        check("重建后两库同号为 reset 号", cid == kid == new_id)
        check("集群旧 Job 已随重置清空",
              Engine(half_reset / "drill.db", half_reset / "cluster.db"
                     ).cluster.count_jobs() == 0)
    finally:
        srv.close()

    # 3c. SIGKILL 混沌：写/调度/重置交错中反复 kill -9 整个 gunicorn 进程组
    chaos = root / "chaos"
    chaos.mkdir(parents=True)
    Engine(chaos / "drill.db", chaos / "cluster.db")
    srv = GunicornServer(chaos, port + 2)
    stop_load = threading.Event()

    def loader() -> None:
        i = 0
        while not stop_load.is_set():
            i += 1
            try:
                choice = i % 5
                if choice in (0, 1):
                    post(srv.base, "/api/clock/advance",
                         {"seconds": random.choice([10, 30, 60])}, timeout=3)
                elif choice in (2, 3):
                    post(srv.base, "/api/scheduler/run", {}, timeout=4)
                else:
                    post(srv.base, "/api/drill/reset", {}, timeout=6)
            except Exception:  # noqa: BLE001  被杀时连接失败是预期
                time.sleep(0.05)

    try:
        srv.start()
        for rnd in range(4):
            stop_load.clear()
            threads = [threading.Thread(target=loader, daemon=True) for _ in range(6)]
            for t in threads:
                t.start()
            time.sleep(random.uniform(0.5, 1.1))
            stop_load.set()
            srv.hard_kill()
            for t in threads:
                t.join(timeout=3)
            # 中途硬重启：startup/marker 必须把库收敛成完整一对
            srv.start()
            h = requests.get(f"{srv.base}/api/health", timeout=5).json()
            cid, kid = read_ids(chaos)
            print(f"  chaos round {rnd + 1}: health={h.get('mode')} ids=({cid},{kid})")
            if not (h.get("ok") and cid and cid == kid):
                check(f"混沌第 {rnd + 1} 轮后两库同号 ready", False, str(h))
                break
        else:
            check("4 轮 SIGKILL 混沌后两库始终收敛为同号", True)

        h = requests.get(f"{srv.base}/api/health", timeout=5).json()
        check("混沌结束 health ready", h["pair_ready"] is True, str(h))
        r = post(srv.base, "/api/drill/reset", {}, timeout=20)
        check("混沌后可正常 reset", r.status_code == 200 and r.json()["ok"])
        r = post(srv.base, "/api/scheduler/run", {"repo_id": "repo-alpha"}, timeout=20)
        check("混沌恢复后调度写成功", r.status_code == 200
              and len(r.json()["summary"]["created"]) == 1)
        cid, kid = read_ids(chaos)
        check("终态两库同号", cid == kid and bool(cid))
    finally:
        stop_load.set()
        srv.close()


def main() -> int:
    port = int(os.environ.get("PORT", "8791"))
    keep = os.environ.get("KEEP_DIR") == "1"
    root = Path(tempfile.mkdtemp(prefix="boot-pair-check-"))
    print(f"临时工作目录：{root}")
    try:
        scenario_wrong_mount(root / "s1", port)
        scenario_old_pair(root / "s2", port + 10)
        scenario_interrupt(root / "s3", port + 20)
    finally:
        if keep:
            print(f"KEEP_DIR=1，保留：{root}")
        else:
            shutil.rmtree(root, ignore_errors=True)

    print(f"\n共 {CHECKS} 项检查，失败 {len(FAILURES)} 项")
    if FAILURES:
        print("FAILED:", FAILURES)
        return 1
    print("ALL BOOT/PAIR CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
