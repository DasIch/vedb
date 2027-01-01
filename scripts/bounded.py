"""Bound command lifetime and, on Linux, aggregate mutation worker memory."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


class MemoryLimitExceeded(RuntimeError):
    pass


def linux_tree(root):
    """Return living descendants including Cargo's separate process groups."""
    children = {}
    memory = {}
    session = set()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            # comm can contain spaces and parentheses. Fields after it start at 3.
            fields = (entry / "stat").read_bytes().rsplit(b") ", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        pid = int(entry.name)
        if int(fields[3]) == root:
            session.add(pid)
        children.setdefault(int(fields[1]), []).append(pid)
        memory[pid] = int(fields[21])
    # Include any process groups left in our session after a parent exits.
    session.add(root)
    tree = list(session)
    for pid in tree:
        for child in children.get(pid, ()):
            if child not in session:
                tree.append(child)
                session.add(child)
    return tree, sum(memory.get(pid, 0) for pid in tree) * os.sysconf("SC_PAGE_SIZE")


def kill_group(pid, sig):
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass


def stop(child, *, urgent):
    # The outer process owns a session, but cargo-mutants starts Cargo in a
    # separate group. On Linux freeze the entire tree before killing leaves.
    if not urgent:
        kill_group(child.pid, signal.SIGINT)
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
    if sys.platform == "linux":
        frozen = set()
        while True:
            tree, _ = linux_tree(child.pid)
            new = set(tree) - frozen
            if child.returncode is not None:
                new.discard(child.pid)
            if not new:
                break
            for pid in new:
                try:
                    os.kill(pid, signal.SIGSTOP)
                except ProcessLookupError:
                    pass
            frozen.update(new)
        for pid in reversed(tree):
            if pid not in frozen:
                continue
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    kill_group(child.pid, signal.SIGKILL)
    child.wait(timeout=5)


def run(argv, *, timeout=120, check=True, memory_mib=None, progress=None, **kwargs):
    deadline = time.monotonic() + timeout
    with subprocess.Popen(argv, start_new_session=True, **kwargs) as child:
        try:
            while True:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise subprocess.TimeoutExpired(argv, timeout)
                if progress:
                    progress()
                if memory_mib and sys.platform == "linux":
                    _, rss = linux_tree(child.pid)
                    if rss > memory_mib * 1024**2:
                        raise MemoryLimitExceeded(
                            f"mutation tree used {rss // 1024**2} MiB, limit {memory_mib} MiB")
                try:
                    interval = min(left, 0.1) if progress or memory_mib else left
                    stdout, stderr = child.communicate(timeout=interval)
                    break
                except subprocess.TimeoutExpired:
                    continue
        except BaseException as exc:
            stop(child, urgent=isinstance(exc, MemoryLimitExceeded))
            raise
        result = subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)
        if check:
            result.check_returncode()
        return result


def output(argv, **kwargs):
    return run(argv, stdout=subprocess.PIPE, **kwargs).stdout
