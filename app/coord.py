"""跨线程 / 跨进程的演练写操作协调锁。

为什么需要它：
- 演练写操作要求“执行期间”两库始终是完整配好的一对；
- 配对 / 重置会跨“控制库 + 集群库”两个文件做多步变更，还会删文件重建；
- gunicorn 有 4 个 worker 进程，进程内锁不够，必须用文件锁（flock）；
- 同一进程内再配一个读写锁，避免本进程线程在等待 flock 时与写者互相饥饿/自死锁。

语义：
- 普通演练写操作 / state 读取拿 ``read()``（共享），可并发；
- 配对 / 重置 / 启动恢复拿 ``write()``（排他），与所有 read() 互斥；
- 进程被 SIGKILL / 中途重启时 fd 关闭，flock 由内核自动释放，不会留下死锁；
- 锁文件本身只创建、绝不删除（删除重建锁文件会让不同进程锁到不同 inode 而失效）。
"""
from __future__ import annotations

import contextlib
import fcntl
import os
import threading
import time
from pathlib import Path
from typing import Iterator

DEFAULT_TIMEOUT_SEC = 25.0


class CoordBusy(RuntimeError):
    """等待协调锁超时（有配对/重置或大量写操作长时间占用）。"""


class _ReadWriteLock:
    """写者优先的简单读写锁（不可重入；调用方不要嵌套获取同一把锁）。"""

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0

    def acquire_read(self, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while self._writer or self._writers_waiting > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(min(remaining, 0.1))
            self._readers += 1
            return True

    def release_read(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers <= 0:
                self._readers = 0
                self._cond.notify_all()

    def acquire_write(self, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            self._writers_waiting += 1
            try:
                while self._writer or self._readers > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._cond.wait(min(remaining, 0.1))
                self._writer = True
                return True
            finally:
                self._writers_waiting -= 1

    def release_write(self) -> None:
        with self._cond:
            self._writer = False
            self._cond.notify_all()


_LOCKS: dict[str, "CoordLock"] = {}
_LOCKS_GUARD = threading.Lock()


def coord_lock_for(lock_path: str | Path) -> "CoordLock":
    """同一绝对路径在本进程内复用同一个 CoordLock（保证线程间互斥原语共享）。"""
    key = str(Path(lock_path).expanduser().resolve())
    with _LOCKS_GUARD:
        lk = _LOCKS.get(key)
        if lk is None:
            lk = CoordLock(key)
            _LOCKS[key] = lk
        return lk


class CoordLock:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._rw = _ReadWriteLock()
        try:
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            # 目录已存在等情况无妨；真正 open 时若仍失败会抛出
            pass

    def _flock_with_timeout(self, fd: int, flags: int, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(fd, flags | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise CoordBusy(
                        f"等待双库协调锁超时（{timeout:.0f}s），请稍后重试；"
                        "若正在配对/重置请等待其完成"
                    )
                time.sleep(0.05)

    @contextlib.contextmanager
    def read(self, timeout: float = DEFAULT_TIMEOUT_SEC) -> Iterator[None]:
        if not self._rw.acquire_read(timeout):
            raise CoordBusy("进程内读写锁（读）等待超时")
        fd: int | None = None
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o644)
            self._flock_with_timeout(fd, fcntl.LOCK_SH, timeout)
            yield
        finally:
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                os.close(fd)
            self._rw.release_read()

    @contextlib.contextmanager
    def write(self, timeout: float = DEFAULT_TIMEOUT_SEC) -> Iterator[None]:
        if not self._rw.acquire_write(timeout):
            raise CoordBusy("进程内读写锁（写）等待超时")
        fd: int | None = None
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o644)
            self._flock_with_timeout(fd, fcntl.LOCK_EX, timeout)
            yield
        finally:
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                os.close(fd)
            self._rw.release_write()
