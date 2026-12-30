"""Bound process lifetime, including a stalled mutation baseline."""
import os
import signal
import subprocess


def run(argv, *, timeout=120, check=True, **kwargs):
    with subprocess.Popen(argv, start_new_session=True, **kwargs) as child:
        try:
            stdout, stderr = child.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            # cargo-mutants owns a separate group for its Cargo process. Give
            # its interrupt handler time to stop that group and restore files.
            try:
                os.killpg(child.pid, signal.SIGINT)
                child.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                pass
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait(timeout=5)
            raise
        result = subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)
        if check:
            result.check_returncode()
        return result


def output(argv, **kwargs):
    return run(argv, stdout=subprocess.PIPE, **kwargs).stdout
