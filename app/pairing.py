"""双库“演练号”配对与启动核对。

换数据卷后，值班员必须知道 ``drill.db``（演练控制库）和 ``cluster.db``
（模拟集群库）是不是同一次演练的一对。本模块负责：

1. **只读体检**（``inspect_pair``）：文件是否存在/是否挂成目录/空文件/损坏、
   schema 是否完整、两库各自的演练号；全程用 ``mode=ro`` 打开，绝不写原库。
2. **裁决状态**：
   - ``ready``     两库结构完整且演练号一致 —— 允许演练写操作；
   - ``pairable``  两份结构完整的旧库都没有演练号 —— 可由值班员网页确认后原地补号；
   - ``blocked``   缺库 / 文件不可用 / 结构不全 / 号不一致 / 只有一库有号 —— 拒绝写。
3. **空卷首启自动建一对同号新库**；**重置**时两库同写一个新演练号。
4. **崩溃安全**：配对/重置/首启引导前先原子落一个意图 marker
   （``.drill-pair.json``），中途被杀/重启后 ``startup()`` 按 marker 前滚，
   保证演练写操作面对的永远是“完整配好的一对库”。

演练号在两库中的存放位置：
- 控制库 ``meta`` 表，键 ``drill_id``；
- 集群库 ``cluster_meta`` 表，键 ``drill_id``。

读取时也兼容常见别名键，便于识别外部工具/旧版本写入的编号；但本系统只写
规范键 ``drill_id``，避免给“删掉某个键模拟只有一库有号”的核对场景留下残留号。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import quote

from .cluster import ClusterDB
from .store import Store

# --------------------------------------------------------------------------- 常量

DRILL_ID_KEY = "drill_id"
# 仅用于“识别”外部库可能使用的别名，不会主动写入
DRILL_ID_KEY_ALIASES = ("drill_no", "drill_number", "drill_code", "drill_uuid")

MARKER_NAME = ".drill-pair.json"
COORD_LOCK_NAME = ".drill-coord.lock"

MODE_READY = "ready"
MODE_PAIRABLE = "pairable"
MODE_BLOCKED = "blocked"

# 文件级状态
FILE_OK = "ok"
FILE_MISSING = "missing"
FILE_DIRECTORY = "directory"
FILE_EMPTY = "empty_file"
FILE_NOT_SQLITE = "not_sqlite"
FILE_CORRUPT = "corrupt"

_FILE_STATE_TEXT = {
    FILE_OK: "文件可正常打开",
    FILE_MISSING: "文件不存在",
    FILE_DIRECTORY: "该路径是一个目录而不是数据库文件",
    FILE_EMPTY: "是 0 字节空文件，不是有效的 SQLite 库",
    FILE_NOT_SQLITE: "文件头不是 SQLite 格式（可能挂错了文件）",
    FILE_CORRUPT: "数据库损坏或无法读取",
}

# 判定“结构完整”所需的表与关键列（覆盖当前版本全部读写路径）
CONTROL_REQUIRED_SCHEMA: dict[str, list[str]] = {
    "meta": ["key", "value"],
    "repositories": ["id", "name"],
    "shifts": [
        "id", "repo_id", "seq", "due_ts", "deadline_ts", "idem_key", "status",
        "skip_reason", "cluster_job_id", "job_source", "pending_lost_receipt",
        "recovered_after_skip", "blocked_by_job_id",
    ],
    "attempts": ["id", "shift_id", "idem_key", "sim_ts", "outcome"],
    "events": ["id", "sim_ts", "level", "repo_id", "message"],
}

CLUSTER_REQUIRED_SCHEMA: dict[str, list[str]] = {
    "jobs": [
        "job_id", "idempotency_key", "repo_id", "shift_due_ts", "status",
        "created_ts", "ended_ts", "end_result",
    ],
    "cluster_meta": ["key", "value"],
}

# 体检时顺便统计的行数（表不存在就给 None）
_CONTROL_COUNTS = [
    ("shifts", "shifts"), ("jobs_ref", "shifts"), ("events", "events"),
    ("attempts", "attempts"), ("repositories", "repositories"),
]
_CLUSTER_COUNTS = [("jobs", "jobs"), ("running_jobs", "jobs"), ("meta_keys", "cluster_meta")]


class PairNotReady(Exception):
    """双库未配成可用的一对；所有演练写操作都必须拒绝。"""

    def __init__(self, report: dict[str, Any]):
        self.report = report
        super().__init__(report.get("message") or "控制库与集群库尚未配成同一演练号的一对")


class PairActionError(Exception):
    """配对/重置动作在当前状态下无法完成（如对非 pairable 状态调用配对）。"""

    def __init__(self, code: str, message: str, report: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.report = report


def new_drill_id() -> str:
    """生成人眼可辨且唯一的演练号。"""
    return "DRILL-" + time.strftime("%Y%m%d-%H%M%S", time.gmtime()) + "-" + uuid.uuid4().hex[:8]


# --------------------------------------------------------------------------- 只读体检

def _ro_connect(path: Path) -> sqlite3.Connection:
    # 绝对路径 + mode=ro：体检绝不创建/修改数据库文件
    uri = "file:" + quote(str(path.resolve())) + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=6.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=6000")
    return conn


def _read_drill_id(conn: sqlite3.Connection, meta_table: str) -> tuple[str | None, str | None]:
    """返回 (drill_id, 实际命中的键名)。规范键优先，其次常见别名。"""
    try:
        rows = conn.execute(f"SELECT key, value FROM {meta_table}").fetchall()
    except sqlite3.Error:
        return None, None
    kv = {r["key"]: r["value"] for r in rows}
    for key in (DRILL_ID_KEY, *DRILL_ID_KEY_ALIASES):
        val = kv.get(key)
        if val is not None and str(val).strip():
            return str(val).strip(), key
    return None, None


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str] | None:
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    except sqlite3.Error:
        return None
    if not rows:
        return None
    return {r["name"] for r in rows}


def _safe_count(conn: sqlite3.Connection, table: str, where: str = "") -> int | None:
    try:
        return int(conn.execute(f"SELECT COUNT(*) FROM {table} {where}").fetchone()[0])
    except sqlite3.Error:
        return None


def inspect_side(
    role: str,
    label: str,
    path: str | Path,
    meta_table: str,
    required_schema: dict[str, list[str]],
) -> dict[str, Any]:
    """对单侧库文件做只读体检，返回可直接渲染/JSON 化的 dict。"""
    p = Path(path)
    side: dict[str, Any] = {
        "role": role,
        "label": label,
        "path": str(p),
        "file_state": None,
        "file_state_text": "",
        "size_bytes": None,
        "schema_complete": None,
        "missing_schema": [],
        "drill_id": None,
        "drill_id_key": None,
        "counts": {},
        "error": None,
    }

    if not p.exists():
        side["file_state"] = FILE_MISSING
        side["file_state_text"] = _FILE_STATE_TEXT[FILE_MISSING]
        side["schema_complete"] = False
        return side
    if p.is_dir():
        side["file_state"] = FILE_DIRECTORY
        side["file_state_text"] = _FILE_STATE_TEXT[FILE_DIRECTORY]
        side["schema_complete"] = False
        return side

    try:
        side["size_bytes"] = p.stat().st_size
    except OSError as exc:
        side["file_state"] = FILE_CORRUPT
        side["error"] = str(exc)
        side["file_state_text"] = _FILE_STATE_TEXT[FILE_CORRUPT] + f"：{exc}"
        side["schema_complete"] = False
        return side

    if side["size_bytes"] == 0:
        side["file_state"] = FILE_EMPTY
        side["file_state_text"] = _FILE_STATE_TEXT[FILE_EMPTY]
        side["schema_complete"] = False
        return side

    conn: sqlite3.Connection | None = None
    try:
        conn = _ro_connect(p)
        # quick_check 比 integrity_check 快，演练库很小；非 ok 即视为损坏
        try:
            qc = conn.execute("PRAGMA quick_check").fetchone()
            qc_text = qc[0] if qc else None
        except sqlite3.DatabaseError as exc:
            qc_text = None
            side["error"] = str(exc)
        if qc_text is not None and str(qc_text).lower() != "ok":
            side["file_state"] = FILE_CORRUPT
            side["file_state_text"] = _FILE_STATE_TEXT[FILE_CORRUPT] + f"：{qc_text}"
            side["schema_complete"] = False
            return side

        existing_tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing: list[str] = []
        for table, cols in required_schema.items():
            if table not in existing_tables:
                missing.append(f"缺少表 {table}")
                continue
            have = _table_columns(conn, table) or set()
            for col in cols:
                if col not in have:
                    missing.append(f"{table} 缺少列 {col}")
        side["missing_schema"] = missing
        side["schema_complete"] = not missing
        side["file_state"] = FILE_OK
        side["file_state_text"] = _FILE_STATE_TEXT[FILE_OK]

        drill_id, key = _read_drill_id(conn, meta_table)
        side["drill_id"] = drill_id
        side["drill_id_key"] = key

        if role == "control":
            side["counts"] = {
                "shifts": _safe_count(conn, "shifts"),
                "events": _safe_count(conn, "events"),
                "attempts": _safe_count(conn, "attempts"),
                "repositories": _safe_count(conn, "repositories"),
            }
        else:
            side["counts"] = {
                "jobs": _safe_count(conn, "jobs"),
                "running_jobs": _safe_count(
                    conn, "jobs", "WHERE status='RUNNING'"
                ),
            }
        return side
    except sqlite3.OperationalError as exc:
        # 例如权限问题、无法打开、只读 WAL 异常等
        side["file_state"] = FILE_CORRUPT
        side["error"] = str(exc)
        side["file_state_text"] = f"无法读取数据库：{exc}"
        side["schema_complete"] = False
        return side
    except sqlite3.DatabaseError as exc:
        msg = str(exc)
        low = msg.lower()
        if "file is not a database" in low or "is not a database" in low:
            code = FILE_NOT_SQLITE
        else:
            code = FILE_CORRUPT
        side["file_state"] = code
        side["error"] = msg
        side["file_state_text"] = _FILE_STATE_TEXT[code] + (f"：{msg}" if msg else "")
        side["schema_complete"] = False
        return side
    except sqlite3.Error as exc:
        side["file_state"] = FILE_CORRUPT
        side["error"] = str(exc)
        side["file_state_text"] = f"无法读取数据库：{exc}"
        side["schema_complete"] = False
        return side
    finally:
        if conn is not None:
            conn.close()


def inspect_pair(control_path: str | Path, cluster_path: str | Path) -> dict[str, Any]:
    """体检并裁决两库能否一起用。返回完整报告 dict（含给页面的中文文案）。"""
    control = inspect_side(
        "control", "演练控制库 drill.db", control_path, "meta", CONTROL_REQUIRED_SCHEMA
    )
    cluster = inspect_side(
        "cluster", "模拟集群库 cluster.db", cluster_path,
        "cluster_meta", CLUSTER_REQUIRED_SCHEMA,
    )
    return _decide(control, cluster)


def _side_brief(s: dict[str, Any]) -> str:
    if s["file_state"] != FILE_OK:
        return f"{s['label']}（{s['path']}）{s['file_state_text']}"
    if not s["schema_complete"]:
        return f"{s['label']}结构不完整：" + "；".join(s["missing_schema"][:6])
    if s["drill_id"]:
        return f"{s['label']}演练号 {s['drill_id']}"
    return f"{s['label']}结构完整但没有演练号（旧库）"


def _decide(control: dict[str, Any], cluster: dict[str, Any]) -> dict[str, Any]:
    cid, kid = control.get("drill_id"), cluster.get("drill_id")
    both_main_missing = (
        control["file_state"] == FILE_MISSING and cluster["file_state"] == FILE_MISSING
    )

    report: dict[str, Any] = {
        "mode": MODE_BLOCKED,
        "ready": False,
        "can_pair": False,
        "reason_code": "unpaired",
        "status_text": "双库不能配套使用 · 演练写操作已停用",
        "message": "",
        "advice": (
            "请核对数据卷挂载，把属于同一次演练的 drill.db 与 cluster.db 一并挂回；"
            "修正后点“重新检测”。也可由值班员明确确认后重置两库。"
        ),
        "drill_id": None,
        "control": control,
        "cluster": cluster,
        "sides": [control, cluster],
        "both_main_missing": both_main_missing,
    }

    # 1) 文件级问题（缺库 / 挂成目录 / 空文件 / 损坏 / 非 SQLite）
    bad_files = [s for s in (control, cluster) if s["file_state"] != FILE_OK]
    if bad_files:
        states = {s["file_state"] for s in bad_files}
        if len(bad_files) == 1 and FILE_MISSING in states:
            miss = bad_files[0]
            other = cluster if miss is control else control
            report["reason_code"] = "missing_one_db"
            report["message"] = (
                f"缺少{miss['label']}：文件 {miss['path']} 不存在。"
                "换数据卷/重新挂载后，很可能只挂回了另一个库或漏挂了文件。"
                f"当前{_side_brief(other)}。在两库齐备且演练号配对前，"
                "服务端拒绝一切演练写操作，现存数据库文件原样保留、不会被自动改写。"
            )
        elif both_main_missing:
            report["reason_code"] = "missing_both_db"
            report["message"] = (
                f"两个数据库文件都不存在：{control['path']} 与 {cluster['path']}。"
                "如果服务已经启动过，这通常意味着数据目录被卸载、挂成了空卷或挂载点错误。"
                "为避免在错挂的空目录上悄悄开新演练，运行期间不会自动建库；"
                "请检查 Docker 卷/挂载后重新检测，或显式重置。"
            )
        else:
            report["reason_code"] = "db_file_unusable"
            detail = "；".join(_side_brief(s) for s in bad_files)
            report["message"] = (
                "至少有一个数据库文件无法按预期使用，两库不能确认是同一对："
                f"{detail}。为保护原库，服务端不会尝试修复或覆盖，"
                "并已拒绝全部演练写操作。请换回完整的一对库后重新检测。"
            )
        return report

    # 2) 结构不完整
    incomplete = [s for s in (control, cluster) if not s["schema_complete"]]
    if incomplete:
        report["reason_code"] = "schema_incomplete"
        detail = "；".join(_side_brief(s) for s in incomplete)
        report["message"] = (
            "两个库文件都能打开，但结构不完整，不能安全配对或承载当前版本的演练："
            f"{detail}。系统不会自动删除这些文件；请换回结构完整的一对旧库，或重置为新演练。"
        )
        return report

    # 3) 编号配对裁决
    if cid and kid and cid == kid:
        report.update(
            mode=MODE_READY,
            ready=True,
            reason_code="paired",
            status_text="双库已配对 · 可正常演练",
            drill_id=cid,
            message=(
                f"启动核对通过：控制库与集群库结构完整，且写有相同演练号 "
                f"{cid}，两份库属于同一次演练，可以一起使用。"
            ),
            advice="",
        )
        return report

    if cid and kid and cid != kid:
        report["reason_code"] = "id_mismatch"
        report["status_text"] = "演练号不一致 · 演练写操作已停用"
        report["message"] = (
            f"两库演练号不一致：控制库为 {cid}，集群库为 {kid}。"
            "它们不像是同一次演练产生的一对库（常见于换卷时错挂了另一份 drill.db 或 "
            "cluster.db）。若继续演练，班次可能关联到错误集群里的 Job，因此服务端"
            "拒绝全部演练写操作；两个原库文件均保留不动。请挂回同一次演练的一对库后"
            "重新检测，或在确认无需保留旧数据后重置两库。"
        )
        return report

    if bool(cid) != bool(kid):
        numbered = control if cid else cluster
        unnumbered = cluster if cid else control
        other_id = cid if cid else kid
        report["reason_code"] = "one_sided_id"
        report["status_text"] = "只有一个库写有演练号 · 演练写操作已停用"
        report["message"] = (
            f"只有{numbered['label']}写有演练号 {other_id}，"
            f"{unnumbered['label']}没有演练号。可能只挂回了其中一个库，"
            "或另一个库是未编号的旧库。系统不会猜测性地把号码补进另一库，"
            "已拒绝全部演练写操作并保留原文件。请核对挂载；若实际是两份都无号的"
            "完整旧库，下方会出现配对入口。"
        )
        return report

    # 4) 两库结构完整且都无号 -> 可配对旧卷
    report.update(
        mode=MODE_PAIRABLE,
        can_pair=True,
        reason_code="both_unidentified",
        status_text="两份无号旧库 · 待值班员确认配对",
        advice=(
            "点击“确认配对”后，系统会生成同一个新演练号并原地写入两库，"
            "不删文件、不重建表，已有班次与集群 Job 全部保留。"
        ),
        message=(
            "控制库与集群库的结构都完整，但两库都没有演练号 —— 这符合加入"
            "“演练号配对”机制之前留下的旧数据卷特征。值班员确认它们确实是一对后，"
            "可以在网页上完成配对：系统把同一个新演练号分别原地补写进 drill.db 的 "
            "meta 与 cluster.db 的 cluster_meta，班次、事件和集群 Job 均原样保留。"
        ),
    )
    return report


# --------------------------------------------------------------------------- 启动/配对/重置

class BootManager:
    """持有路径与协调锁，执行启动恢复、首启引导、配对与重置。

    所有会改变“配对状态”的方法都必须在 ``coord.write()`` 排他锁内调用
    对应的 ``_locked`` 实现；``startup/pair_existing/force_reset`` 已包好。
    """

    def __init__(
        self,
        control_path: str | Path,
        cluster_path: str | Path,
        coord: Any,
    ):
        self.control_path = Path(control_path)
        self.cluster_path = Path(cluster_path)
        self.coord = coord
        self.data_dir = self.control_path.parent
        self.marker_path = self.data_dir / MARKER_NAME
        # 本进程启动时做了什么（供首页/接口展示“空卷首启已自动配对”等）
        self.startup_note: str = ""

    # ---- 体检 ---------------------------------------------------------------
    def inspect(self) -> dict[str, Any]:
        rep = inspect_pair(self.control_path, self.cluster_path)
        rep["startup_note"] = self.startup_note
        rep["marker_present"] = self.marker_path.exists()
        return rep

    def require_ready(self) -> dict[str, Any]:
        """快速裁决；未配对直接抛 PairNotReady。不长期持锁。"""
        rep = self.inspect()
        if not rep["ready"]:
            raise PairNotReady(rep)
        return rep

    # ---- marker（崩溃意图日志） ---------------------------------------------
    def _write_marker(self, payload: dict[str, Any]) -> None:
        payload = dict(payload)
        payload["pid"] = os.getpid()
        payload["updated_real"] = time.strftime("%Y-%m-%d %H:%M:%S")
        tmp = self.marker_path.with_name(
            f".{MARKER_NAME}.tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
        )
        data = json.dumps(payload, ensure_ascii=False, indent=2)
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.marker_path)
        try:
            dir_fd = os.open(str(self.data_dir), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    def _read_marker(self) -> dict[str, Any] | None:
        try:
            with open(self.marker_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
        except FileNotFoundError:
            return None
        except (OSError, json.JSONDecodeError):
            # marker 损坏不应阻止启动：改名保留现场，按无 marker 体检
            try:
                bad = self.marker_path.with_suffix(".corrupt")
                os.replace(self.marker_path, bad)
            except OSError:
                pass
            return None

    def _clear_marker(self) -> None:
        try:
            self.marker_path.unlink()
        except FileNotFoundError:
            pass

    # ---- 建库/写号原语 --------------------------------------------------------
    def _write_drill_id(self, side: str, drill_id: str) -> None:
        if side == "control":
            db: Store | ClusterDB = Store(self.control_path)
            table = "meta"
        else:
            db = ClusterDB(self.cluster_path)
            table = "cluster_meta"
        conn = db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                f"INSERT INTO {table}(key, value) VALUES(?, ?) "  # noqa: S608
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (DRILL_ID_KEY, drill_id),
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _init_fresh_db(self, side: str, drill_id: str) -> None:
        """建 schema 并写入演练号（用于空卷引导 / 重置）。"""
        if side == "control":
            s = Store(self.control_path)
            s.init_schema()
        else:
            c = ClusterDB(self.cluster_path)
            c.init_schema()
        # init_schema 已提交，再在独立立即事务里写号
        self._write_drill_id(side, drill_id)

    def _remove_db_files(self) -> None:
        for p in (
            self.control_path,
            Path(str(self.control_path) + "-wal"),
            Path(str(self.control_path) + "-shm"),
            self.cluster_path,
            Path(str(self.cluster_path) + "-wal"),
            Path(str(self.cluster_path) + "-shm"),
        ):
            try:
                p.unlink()
            except FileNotFoundError:
                pass
            except IsADirectoryError:
                # Docker 错挂可能把路径挂成目录；重置不应递归删目录里的东西，
                # 交给上层报错提示人工处理。
                raise PairActionError(
                    "path_is_directory",
                    f"{p} 是一个目录（常见于 Docker 把不存在的文件路径挂成了目录）。"
                    "为避免删除挂载点内容，重置不会递归删除目录；请先停服并在宿主机/"
                    "卷上移除该错误挂载目录后再启动。",
                )

    # ---- 启动 ----------------------------------------------------------------
    def startup(self) -> dict[str, Any]:
        """容器/进程启动时调用：恢复未完成操作，或为空卷自动建一对新库。"""
        with self.coord.write():
            marker = self._read_marker()
            if marker and marker.get("drill_id"):
                op = marker.get("op")
                did = str(marker["drill_id"])
                if op == "reset":
                    # 已明确授权的重置：中途死掉就把“全新一对”做完
                    self._remove_db_files()
                    self._init_fresh_db("control", did)
                    self._init_fresh_db("cluster", did)
                    self._clear_marker()
                    self.startup_note = (
                        f"检测到上次“重置”在中途中断，已按重置意图完成重建，"
                        f"两库写入同一新演练号 {did}。"
                    )
                elif op == "bootstrap":
                    self._recover_bootstrap(did)
                    rep = self.inspect()
                    if rep["ready"]:
                        self._clear_marker()
                        self.startup_note = (
                            f"检测到首次启动建库中途中断，已补建完成，演练号 {did}。"
                        )
                    else:
                        self.startup_note = "首次启动引导未完成且存在外部库文件，已保持停用并保留现场。"
                    return rep
                elif op == "pair":
                    self._roll_forward_pair(did)
                    rep = self.inspect()
                    if rep["ready"]:
                        self._clear_marker()
                        self.startup_note = (
                            f"检测到“配对”在写入演练号中途中断，已原地补写完成，"
                            f"两库配对号 {did}，原有班次与 Job 保留。"
                        )
                    else:
                        # 出现异号冲突等：保留 marker 现场（改名），交页面说明
                        self._stash_conflict_marker()
                        self.startup_note = (
                            "未完成的配对与现有库编号冲突，已保持写停用并保留原库。"
                        )
                    return rep
                # 未知 op：清掉 marker，按普通体检处理
                self._clear_marker()

            rep = self.inspect()
            if rep["both_main_missing"]:
                did = new_drill_id()
                self._write_marker({"op": "bootstrap", "drill_id": did})
                self._init_fresh_db("control", did)
                self._init_fresh_db("cluster", did)
                self._clear_marker()
                self.startup_note = (
                    f"空数据卷首次启动：已建立控制库与集群库，并写入同一个新演练号 {did}。"
                )
                rep = self.inspect()
            return rep

    def _recover_bootstrap(self, did: str) -> None:
        """marker=bootstrap 的前滚：缺的建、无号的补、已是本号的跳过、异号不动。"""
        for side, path, table, req in (
            ("control", self.control_path, "meta", CONTROL_REQUIRED_SCHEMA),
            ("cluster", self.cluster_path, "cluster_meta", CLUSTER_REQUIRED_SCHEMA),
        ):
            st = inspect_side(side, "", path, table, req)
            if st["file_state"] == FILE_MISSING:
                self._init_fresh_db(side, did)
            elif st["file_state"] == FILE_OK and st["schema_complete"]:
                if st["drill_id"] is None:
                    self._write_drill_id(side, did)
                # 已有 did：幂等；异号：留给最终 inspect 裁决 blocked

    def _roll_forward_pair(self, did: str) -> None:
        """把演练号原地补进“结构完整且无号（或已有本号）”的库。异号库绝不覆盖。"""
        for side, path, table, req in (
            ("control", self.control_path, "meta", CONTROL_REQUIRED_SCHEMA),
            ("cluster", self.cluster_path, "cluster_meta", CLUSTER_REQUIRED_SCHEMA),
        ):
            st = inspect_side(side, "", path, table, req)
            if st["file_state"] != FILE_OK or not st["schema_complete"]:
                continue
            if st["drill_id"] is None:
                self._write_drill_id(side, did)
            # 已有相同 did：之前写过，跳过；异号：不覆盖，最终裁决会 blocked

    def _stash_conflict_marker(self) -> None:
        if not self.marker_path.exists():
            return
        dest = self.data_dir / f"{MARKER_NAME}.conflict-{uuid.uuid4().hex[:6]}"
        try:
            os.replace(self.marker_path, dest)
        except OSError:
            pass

    # ---- 值班员确认配对 ------------------------------------------------------
    def pair_existing(self) -> dict[str, Any]:
        with self.coord.write():
            rep = self.inspect()
            if rep["mode"] != MODE_PAIRABLE:
                raise PairActionError(
                    rep["reason_code"],
                    "只有“两份结构完整且都没有演练号”的旧库才能确认配对；"
                    f"当前状态：{rep['status_text']}。{rep['message']}",
                    rep,
                )
            did = new_drill_id()
            self._write_marker({"op": "pair", "drill_id": did})
            self._roll_forward_pair(did)
            rep2 = self.inspect()
            if not rep2["ready"] or rep2["drill_id"] != did:
                self._stash_conflict_marker()
                raise PairActionError(
                    rep2["reason_code"],
                    "配对未能完成：写入后核对仍未通过，已保留原库与现场。"
                    + rep2["message"],
                    rep2,
                )
            # 配对成功：幂等补齐 schema（CREATE TABLE/INDEX IF NOT EXISTS），
            # 不删数据；随后清 marker。
            Store(self.control_path).init_schema()
            ClusterDB(self.cluster_path).init_schema()
            self._clear_marker()
            rep3 = self.inspect()
            rep3["paired_drill_id"] = did
            return rep3

    # ---- 正常重置 ------------------------------------------------------------
    def force_reset(self, drill_id: str | None = None) -> dict[str, Any]:
        """删除两个库文件并重建一对同号新库（调用方需已做二次确认）。"""
        did = drill_id or new_drill_id()
        with self.coord.write():
            self._write_marker({"op": "reset", "drill_id": did})
            self._remove_db_files()
            self._init_fresh_db("control", did)
            self._init_fresh_db("cluster", did)
            self._clear_marker()
            self.startup_note = f"演练已重置：两库重建并写入新演练号 {did}。"
            rep = self.inspect()
            rep["reset_drill_id"] = did
            return rep
