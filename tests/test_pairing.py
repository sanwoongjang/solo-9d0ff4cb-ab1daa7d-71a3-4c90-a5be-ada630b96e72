"""启动核对 / 双库配对 / 错挂拦截 / 崩溃恢复 / 并发交错测试。

运行：
    PYTHONPATH=/workspace python3 -m unittest tests.test_pairing -v
（如 Flask 装在独立目录：把该目录加到 PYTHONPATH 即可）
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.config import ANCHOR_TS  # noqa: E402
from app.engine import Engine  # noqa: E402
from app.pairing import (  # noqa: E402
    MARKER_NAME,
    MODE_BLOCKED,
    MODE_PAIRABLE,
    MODE_READY,
    PairActionError,
    PairNotReady,
    new_drill_id,
)

REPO = "repo-alpha"


def _checkpoint(path: Path) -> None:
    """把 WAL 合并回主库，方便用复制主 .db 文件模拟“错挂一个库”。"""
    con = sqlite3.connect(path)
    try:
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        con.close()


def strip_drill_id(path: Path, table: str) -> None:
    con = sqlite3.connect(path)
    try:
        con.execute(f"DELETE FROM {table} WHERE key='drill_id'")
        con.commit()
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        con.close()


def clone_pair(src_dir: Path, dst_dir: Path) -> None:
    dst_dir.mkdir(parents=True, exist_ok=True)
    _checkpoint(src_dir / "drill.db")
    _checkpoint(src_dir / "cluster.db")
    shutil.copy2(src_dir / "drill.db", dst_dir / "drill.db")
    shutil.copy2(src_dir / "cluster.db", dst_dir / "cluster.db")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


class PairSetupBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.data = self.root / "data"
        self.data.mkdir()
        self.eng = Engine(self.data / "drill.db", self.data / "cluster.db")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def drill_ids(self, d: Path | None = None) -> tuple[str | None, str | None]:
        d = d or self.data
        c = sqlite3.connect(d / "drill.db")
        try:
            row = c.execute("SELECT value FROM meta WHERE key='drill_id'").fetchone()
            cid = row[0] if row else None
        finally:
            c.close()
        k = sqlite3.connect(d / "cluster.db")
        try:
            row = k.execute(
                "SELECT value FROM cluster_meta WHERE key='drill_id'"
            ).fetchone()
            kid = row[0] if row else None
        finally:
            k.close()
        return cid, kid


class TestFreshBootAndReset(PairSetupBase):
    def test_empty_volume_bootstraps_same_new_drill_id(self):
        rep = self.eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_READY)
        self.assertTrue(rep["ready"])
        cid, kid = self.drill_ids()
        self.assertIsNotNone(cid)
        self.assertEqual(cid, kid)
        self.assertTrue(cid.startswith("DRILL-"))
        self.assertTrue((self.data / "drill.db").exists())
        self.assertTrue((self.data / "cluster.db").exists())
        # 启动后可立即演练
        out = self.eng.run_scheduling(REPO)
        self.assertEqual(len(out["created"]), 1)

    def test_reset_writes_fresh_same_id_to_both(self):
        id1 = self.eng.boot.inspect()["drill_id"]
        self.eng.advance_clock(600)
        self.eng.run_scheduling(REPO)
        id2 = self.eng.reset()["boot"]["drill_id"]
        self.assertNotEqual(id1, id2)
        cid, kid = self.drill_ids()
        self.assertEqual(cid, id2)
        self.assertEqual(kid, id2)
        self.assertEqual(self.eng.store.get_sim_now(), ANCHOR_TS)
        self.assertEqual(self.eng.cluster.count_jobs(), 0)
        # reset 后仍可正常写
        self.assertEqual(len(self.eng.run_scheduling(REPO)["created"]), 1)

    def test_reset_works_even_when_blocked(self):
        # 删掉集群库制造 blocked
        (self.data / "cluster.db").unlink()
        for suf in ("-wal", "-shm"):
            p = Path(str(self.data / "cluster.db") + suf)
            if p.exists():
                p.unlink()
        e2 = Engine(self.data / "drill.db", self.data / "cluster.db")
        self.assertFalse(e2.boot.inspect()["ready"])
        st = e2.reset()
        self.assertTrue(st["pair_ready"])
        cid, kid = self.drill_ids()
        self.assertEqual(cid, kid)
        self.assertEqual(cid, st["boot"]["drill_id"])


class TestWrongMountBlocked(PairSetupBase):
    def _make_mismatch_dir(self) -> Path:
        a = self.root / "volA"
        b = self.root / "volB"
        Engine(a / "drill.db", a / "cluster.db")
        Engine(b / "drill.db", b / "cluster.db")
        m = self.root / "mount"
        m.mkdir()
        # 错挂：A 的控制库 + B 的集群库
        clone_pair(a, self.root / "_unused_a_full")
        shutil.copy2(a / "drill.db", m / "drill.db")
        shutil.copy2(b / "cluster.db", m / "cluster.db")
        return m

    def test_id_mismatch_blocks_all_writes_and_preserves_files(self):
        m = self._make_mismatch_dir()
        eng = Engine(m / "drill.db", m / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertEqual(rep["reason_code"], "id_mismatch")

        h_control = sha256(m / "drill.db")
        h_cluster = sha256(m / "cluster.db")

        write_calls = [
            lambda: eng.advance_clock(30),
            lambda: eng.run_scheduling(),
            lambda: eng.run_scheduling(REPO),
            lambda: eng.set_fault(REPO, True),
            lambda: eng.lookup_shift(1),
            lambda: eng.reconcile_lost_receipts(),
            lambda: eng.finish_job("job-does-not-matter"),
        ]
        for call in write_calls:
            with self.assertRaises(PairNotReady):
                call()

        # 原库文件一个字节都没被改写
        self.assertEqual(sha256(m / "drill.db"), h_control)
        self.assertEqual(sha256(m / "cluster.db"), h_cluster)
        # 时钟也没被推进
        con = sqlite3.connect(m / "drill.db")
        try:
            now = int(con.execute(
                "SELECT value FROM meta WHERE key='sim_now_ts'"
            ).fetchone()[0])
        finally:
            con.close()
        self.assertEqual(now, ANCHOR_TS)

    def test_missing_cluster_db_blocks(self):
        m = self.root / "miss"
        m.mkdir()
        shutil.copy2(self.data / "drill.db", m / "drill.db")
        eng = Engine(m / "drill.db", m / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertEqual(rep["reason_code"], "missing_one_db")
        self.assertEqual(rep["cluster"]["file_state"], "missing")
        with self.assertRaises(PairNotReady):
            eng.advance_clock(10)

    def test_missing_control_db_blocks(self):
        m = self.root / "miss2"
        m.mkdir()
        shutil.copy2(self.data / "cluster.db", m / "cluster.db")
        eng = Engine(m / "drill.db", m / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["reason_code"], "missing_one_db")
        self.assertEqual(rep["control"]["file_state"], "missing")
        with self.assertRaises(PairNotReady):
            eng.run_scheduling()

    def test_one_sided_id_blocks(self):
        strip_drill_id(self.data / "cluster.db", "cluster_meta")
        eng = Engine(self.data / "drill.db", self.data / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertEqual(rep["reason_code"], "one_sided_id")
        with self.assertRaises(PairNotReady):
            eng.advance_clock(10)

    def test_directory_mount_is_explained(self):
        # Docker 把不存在的文件路径挂成宿主机目录的经典错挂
        d = self.root / "dirmount"
        d.mkdir()
        (d / "cluster.db").mkdir()
        shutil.copy2(self.data / "drill.db", d / "drill.db")
        eng = Engine(d / "drill.db", d / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertEqual(rep["cluster"]["file_state"], "directory")
        self.assertIn("目录", rep["message"])
        with self.assertRaises(PairNotReady):
            eng.run_scheduling()

    def test_garbage_file_is_explained_and_preserved(self):
        d = self.root / "garbage"
        d.mkdir()
        shutil.copy2(self.data / "drill.db", d / "drill.db")
        garbage = d / "cluster.db"
        garbage.write_bytes(b"this is definitely not a sqlite database" * 4)
        h = sha256(garbage)
        eng = Engine(d / "drill.db", d / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertIn(rep["cluster"]["file_state"], ("not_sqlite", "corrupt"))
        with self.assertRaises(PairNotReady):
            eng.run_scheduling()
        self.assertEqual(sha256(garbage), h)


class TestPairOldVolume(PairSetupBase):
    def _make_old_volume_with_data(self, d: Path) -> str:
        d.mkdir(exist_ok=True)
        eng = Engine(d / "drill.db", d / "cluster.db")
        eng.advance_clock(600)
        out = eng.run_scheduling(REPO)
        job_id = out["created"][0]["job_id"]
        # 模拟“加演练号机制之前”的旧库：结构完整、有班次/Job，但没有 drill_id
        strip_drill_id(d / "drill.db", "meta")
        strip_drill_id(d / "cluster.db", "cluster_meta")
        return job_id

    def test_pair_in_place_preserves_shifts_jobs_and_clock(self):
        d = self.root / "oldvol"
        job_id = self._make_old_volume_with_data(d)

        eng = Engine(d / "drill.db", d / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_PAIRABLE)
        self.assertTrue(rep["can_pair"])
        shifts_before = rep["control"]["counts"]["shifts"]
        jobs_before = rep["cluster"]["counts"]["jobs"]
        self.assertGreaterEqual(shifts_before, 1)
        self.assertEqual(jobs_before, 1)

        out = eng.pair_drills()
        did = out["drill_id"]
        self.assertTrue(did)
        cid, kid = self.drill_ids(d)
        self.assertEqual(cid, did)
        self.assertEqual(kid, did)

        # 班次 / Job / 模拟时钟全部保留
        self.assertEqual(eng.store.get_sim_now(), ANCHOR_TS + 600)
        self.assertEqual(eng.cluster.count_jobs(), 1)
        job = eng.cluster.get_job(job_id)
        self.assertIsNotNone(job)
        st = eng.state()
        self.assertEqual(st["boot"]["drill_id"], did)
        created = [s for s in st["shifts"] if s["status"] == "CREATED"]
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0]["cluster_job_id"], job_id)

        # 配对后写操作可用
        eng.advance_clock(60)
        self.assertEqual(eng.store.get_sim_now(), ANCHOR_TS + 660)

    def test_pair_survives_restart(self):
        d = self.root / "oldvol2"
        self._make_old_volume_with_data(d)
        eng1 = Engine(d / "drill.db", d / "cluster.db")
        did = eng1.pair_drills()["drill_id"]

        eng2 = Engine(d / "drill.db", d / "cluster.db")  # 模拟重启
        rep = eng2.boot.inspect()
        self.assertEqual(rep["mode"], MODE_READY)
        self.assertEqual(rep["drill_id"], did)
        self.assertEqual(eng2.cluster.count_jobs(), 1)
        out = eng2.run_scheduling(REPO)
        # 时钟在 T0+600，第 2 班被运行中的首班挡住，不报错即可继续演练
        self.assertIn("blocked", out)

    def test_incomplete_schema_is_not_pair_allowed(self):
        d = self.root / "incomplete"
        self._make_old_volume_with_data(d)
        # 控制库删掉关键表 -> 结构不完整
        con = sqlite3.connect(d / "drill.db")
        con.execute("DROP TABLE shifts")
        con.commit()
        con.close()
        eng = Engine(d / "drill.db", d / "cluster.db")
        rep = eng.boot.inspect()
        self.assertEqual(rep["mode"], MODE_BLOCKED)
        self.assertEqual(rep["reason_code"], "schema_incomplete")
        with self.assertRaises(PairActionError):
            eng.pair_drills()
        with self.assertRaises(PairNotReady):
            eng.advance_clock(10)


class TestCrashRecovery(PairSetupBase):
    def test_crash_mid_pair_rolls_forward_on_restart(self):
        d = self.root / "crashpair"
        d.mkdir()
        eng = Engine(d / "drill.db", d / "cluster.db")
        eng.run_scheduling(REPO)
        strip_drill_id(d / "drill.db", "meta")
        strip_drill_id(d / "cluster.db", "cluster_meta")

        # 模拟：配对意图已落 marker、只写完控制库号就被 kill -9
        did = new_drill_id()
        eng.boot._write_marker({"op": "pair", "drill_id": did})
        eng.boot._write_drill_id("control", did)
        self.assertEqual(eng.boot.inspect()["reason_code"], "one_sided_id")

        # 重启：新 Engine startup 按 marker 前滚，补齐集群库号
        eng2 = Engine(d / "drill.db", d / "cluster.db")
        rep = eng2.boot.inspect()
        self.assertTrue(rep["ready"], rep)
        self.assertEqual(rep["drill_id"], did)
        self.assertFalse((d / MARKER_NAME).exists())
        # 数据还在，且可写
        self.assertEqual(eng2.cluster.count_jobs(), 1)
        eng2.advance_clock(30)

    def test_genuine_one_sided_without_marker_stays_blocked(self):
        # 没有 marker 的“只有一库有号”是真实错挂，绝不能自动补号
        did = new_drill_id()
        self.eng.boot._write_drill_id("control", did)
        # 此时 cluster 已有首启 id；改成“只有控制库有号”：删掉集群号
        con = sqlite3.connect(self.data / "cluster.db")
        con.execute("DELETE FROM cluster_meta WHERE key='drill_id'")
        con.commit()
        con.close()
        eng2 = Engine(self.data / "drill.db", self.data / "cluster.db")
        rep = eng2.boot.inspect()
        self.assertEqual(rep["reason_code"], "one_sided_id")
        self.assertFalse(rep["ready"])
        with self.assertRaises(PairNotReady):
            eng2.run_scheduling()

    def test_crash_mid_reset_rolls_forward_on_restart(self):
        old_id = self.eng.boot.inspect()["drill_id"]
        self.eng.advance_clock(900)
        self.eng.run_scheduling(REPO)

        new_id = new_drill_id()
        # 模拟 reset：marker 已写、只删了控制库就被杀，旧集群库还在（异号）
        self.eng.boot._write_marker({"op": "reset", "drill_id": new_id})
        (self.data / "drill.db").unlink()
        for suf in ("-wal", "-shm"):
            p = Path(str(self.data / "drill.db") + suf)
            if p.exists():
                p.unlink()

        eng2 = Engine(self.data / "drill.db", self.data / "cluster.db")
        rep = eng2.boot.inspect()
        self.assertTrue(rep["ready"], rep)
        self.assertEqual(rep["drill_id"], new_id)
        cid, kid = self.drill_ids()
        self.assertEqual((cid, kid), (new_id, new_id))
        self.assertNotEqual(old_id, new_id)
        self.assertEqual(eng2.cluster.count_jobs(), 0)
        self.assertEqual(eng2.store.get_sim_now(), ANCHOR_TS)
        self.assertFalse((self.data / MARKER_NAME).exists())

    def test_crash_during_bootstrap_completes_pair(self):
        d = self.root / "crashboot"
        d.mkdir()
        did = new_drill_id()
        marker = d / MARKER_NAME
        marker.write_text(json.dumps({"op": "bootstrap", "drill_id": did}))
        # 只建了控制库（含号），集群库文件还不存在
        Store = __import__("app.store", fromlist=["Store"]).Store
        Store(d / "drill.db").init_schema()
        con = sqlite3.connect(d / "drill.db")
        con.execute("INSERT INTO meta(key,value) VALUES('drill_id',?)", (did,))
        con.commit()
        con.close()

        eng = Engine(d / "drill.db", d / "cluster.db")
        rep = eng.boot.inspect()
        self.assertTrue(rep["ready"], rep)
        self.assertEqual(rep["drill_id"], did)
        self.assertTrue((d / "cluster.db").exists())
        self.assertFalse(marker.exists())


class TestInterleavingConcurrency(PairSetupBase):
    def test_writes_and_resets_interleaved_never_error_and_stay_paired(self):
        errors: list[Exception] = []
        lock = threading.Lock()

        def writer(i: int) -> None:
            try:
                for j in range(6):
                    self.eng.advance_clock(60)
                    self.eng.run_scheduling(REPO)
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(exc)

        def resetter() -> None:
            try:
                for _ in range(4):
                    time.sleep(0.015)
                    self.eng.reset()
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(exc)

        with ThreadPoolExecutor(max_workers=10) as pool:
            fw = [pool.submit(writer, i) for i in range(8)]
            fr = [pool.submit(resetter)]
            for f in fw + fr:
                f.result(timeout=60)

        self.assertEqual(errors, [])
        rep = self.eng.boot.inspect()
        self.assertTrue(rep["ready"])
        cid, kid = self.drill_ids()
        self.assertEqual(cid, kid)

    def test_writes_rejected_before_pair_allowed_after(self):
        # 把首启好的一对改成“两库无号旧库”
        strip_drill_id(self.data / "drill.db", "meta")
        strip_drill_id(self.data / "cluster.db", "cluster_meta")
        eng = Engine(self.data / "drill.db", self.data / "cluster.db")

        n = 6
        barrier = threading.Barrier(n + 1)
        outcomes: list[str] = []
        olock = threading.Lock()

        def writer() -> None:
            barrier.wait()
            try:
                eng.advance_clock(10)
                with olock:
                    outcomes.append("ok-before-pair")
            except PairNotReady:
                with olock:
                    outcomes.append("blocked")

        with ThreadPoolExecutor(max_workers=n) as pool:
            futs = [pool.submit(writer) for _ in range(n)]
            barrier.wait()  # 放行所有写，此时配对尚未发生
            deadline = time.time() + 10
            while time.time() < deadline and len(outcomes) < n:
                time.sleep(0.02)
            # 所有写都应已被闸门拒绝
            self.assertEqual(outcomes, ["blocked"] * n)
            self.assertEqual(eng.store.get_sim_now(), ANCHOR_TS)
            did = eng.pair_drills()["drill_id"]
            for f in futs:
                f.result(timeout=10)

        # 配对之后的写全部成功
        for _ in range(3):
            eng.advance_clock(10)
        self.assertEqual(eng.store.get_sim_now(), ANCHOR_TS + 30)
        self.assertTrue(did)

    def test_concurrent_pair_and_writes_single_pair_wins(self):
        strip_drill_id(self.data / "drill.db", "meta")
        strip_drill_id(self.data / "cluster.db", "cluster_meta")
        eng = Engine(self.data / "drill.db", self.data / "cluster.db")

        pair_results: list[str] = []
        pair_errors: list[Exception] = []
        stop = threading.Event()

        def pairer() -> None:
            # 多个配对请求并发：恰好一个成功，其余收到 PairActionError，
            # 最终两库号一致（不会写出两个不同号）。
            try:
                out = eng.pair_drills()
                pair_results.append(out["drill_id"])
            except PairActionError:
                pass
            except Exception as exc:  # noqa: BLE001
                pair_errors.append(exc)

        def writer() -> None:
            while not stop.is_set():
                try:
                    eng.advance_clock(5)
                except (PairNotReady, PairActionError):
                    time.sleep(0.005)
                except Exception:  # noqa: BLE001
                    pass

        with ThreadPoolExecutor(max_workers=12) as pool:
            wfuts = [pool.submit(writer) for _ in range(6)]
            pfuts = [pool.submit(pairer) for _ in range(4)]
            for f in pfuts:
                f.result(timeout=30)
            stop.set()
            for f in wfuts:
                f.result(timeout=30)

        self.assertEqual(pair_errors, [])
        self.assertEqual(len(pair_results), 1, pair_results)
        rep = eng.boot.inspect()
        self.assertTrue(rep["ready"])
        self.assertEqual(rep["drill_id"], pair_results[0])
        cid, kid = self.drill_ids()
        self.assertEqual(cid, kid)


class TestWebLayer(unittest.TestCase):
    def setUp(self) -> None:
        import importlib.util
        if importlib.util.find_spec("flask") is None:
            self.skipTest("Flask 未安装，跳过 HTTP 层测试")
        self._tmp = tempfile.TemporaryDirectory()
        self.d = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _client(self, d: Path | None = None):
        from app.web import create_app
        app = create_app(d or self.d)
        app.testing = True
        return app.test_client()

    def test_index_ssr_and_boot_api(self):
        c = self._client()
        html = c.get("/").get_data(as_text=True)
        self.assertIn("启动核对", html)
        self.assertIn("控制库", html)
        self.assertIn("集群库", html)
        b = c.get("/api/boot").get_json()["boot"]
        self.assertTrue(b["ready"])
        self.assertIn(b["drill_id"], html)
        h = c.get("/api/health").get_json()
        self.assertTrue(h["ok"])
        self.assertTrue(h["pair_ready"])
        self.assertEqual(h["mode"], "ready")

    def test_blocked_write_returns_409_with_boot(self):
        # 先在默认 d 建一对，再删掉集群库
        c0 = self._client()
        bid = c0.get("/api/boot").get_json()["boot"]["drill_id"]
        (self.d / "cluster.db").unlink()
        c = self._client()  # 重新构造 Engine 做启动核对
        r = c.post("/api/clock/advance", json={"seconds": 10})
        self.assertEqual(r.status_code, 409)
        data = r.get_json()
        self.assertFalse(data["ok"])
        self.assertEqual(data["error"], "pair_not_ready")
        self.assertEqual(data["boot"]["reason_code"], "missing_one_db")
        # 页面仍 200 且能解释
        html = c.get("/").get_data(as_text=True)
        self.assertIn("cluster.db", html)
        self.assertIn("不存在", html)
        # reset 恢复
        rr = c.post("/api/drill/reset", json={})
        self.assertEqual(rr.status_code, 200)
        self.assertTrue(rr.get_json()["state"]["pair_ready"])
        self.assertNotEqual(rr.get_json()["boot"]["drill_id"], bid)

    def test_pair_endpoint_for_old_volume(self):
        # 造有数据的旧卷
        eng = Engine(self.d / "drill.db", self.d / "cluster.db")
        eng.run_scheduling(REPO)
        strip_drill_id(self.d / "drill.db", "meta")
        strip_drill_id(self.d / "cluster.db", "cluster_meta")

        c = self._client()
        self.assertEqual(c.get("/api/boot").get_json()["boot"]["mode"], "pairable")
        r = c.post("/api/drill/pair", json={"confirm": True})
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
        data = r.get_json()
        self.assertTrue(data["ok"])
        self.assertTrue(data["state"]["pair_ready"])
        # 配对后写接口可用
        r2 = c.post("/api/clock/advance", json={"seconds": 60})
        self.assertEqual(r2.status_code, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
