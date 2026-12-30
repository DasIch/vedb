"""Container entry point. Check kernel enforcement before reporting measurements."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

CG = Path("/sys/fs/cgroup")
MIB = 1024 * 1024


def read(name):
    return (CG / name).read_text().strip()


def written(device):
    for line in read("io.stat").splitlines():
        key, *stats = line.split()
        if key == device:
            return int(dict(item.split("=") for item in stats).get("wbytes", 0))
    return 0


def verify(profile):
    cpu, memory, io = read("cpu.max"), read("memory.max"), read("io.max")
    print(profile, "cpu.max", cpu, "memory.max", memory, "io.max", io or "unlimited")
    if profile in ("memory", "combined"):
        assert memory == str(128 * MIB) and read("memory.swap.max") == "0"
    if profile in ("cpu", "combined"):
        quota, period = map(int, cpu.split())
        assert quota * 2 == period
    if profile in ("io", "combined"):
        device, *limits = io.split()
        assert {"rbps=10485760", "wbps=10485760"} <= set(limits)
        before = written(device)
        with tempfile.TemporaryFile(dir="/pressure") as probe:
            probe.write(os.urandom(MIB))
            probe.flush()
            os.fsync(probe.fileno())
            for _ in range(50):
                if written(device) >= before + MIB:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(f"No write accounting for /pressure on {device}")


if __name__ == "__main__":
    if sys.argv[1] == "device":
        dev = os.stat("/pressure").st_dev
        disk = (Path("/sys/dev/block") / f"{os.major(dev)}:{os.minor(dev)}").resolve(strict=True)
        if (disk / "partition").exists():
            disk = disk.parent
        print("/dev/" + disk.name)
        sys.exit(0)
    if sys.argv[1] == "scan":
        from batch_scan import benchmark
        for spill in (False, True):
            benchmark(sys.argv[2], spill, sys.argv[3])
        sys.exit(0)
    verify(sys.argv[1])
    # Keep clean, reclaimable pages resident at the start of every profile.
    # This leaves room for the kernel to reclaim cache under the memory cap.
    with tempfile.TemporaryFile(dir="/pressure") as cache:
        for _ in range(64):
            cache.write(bytes(MIB))
        cache.flush()
        os.fsync(cache.fileno())
        try:
            for mode, binary in (("scalar", "/scalar/vedb"), ("batch", "target/debug/vedb")):
                # Exercise the node cap itself. The foreground override is
                # deliberately larger than the 960 KiB left for requests.
                spill_env = dict(os.environ, VEDB_NODE_BYTES=str(96 * MIB + 960 * 1024),
                                 VEDB_ENGINE_BYTES="48MiB", VEDB_CHECKPOINT_BYTES="8MiB",
                                 VEDB_RECOVERY_BYTES="8MiB", VEDB_HEADROOM_BYTES="32MiB")
                subprocess.run([sys.executable, "tests/spill_pressure.py", binary],
                               env=spill_env, check=True, timeout=150)
                subprocess.run([sys.executable, "-u", __file__, "scan", mode, binary],
                               check=True, timeout=300)
        finally:
            if (CG / "memory.peak").exists():
                print("memory.peak", read("memory.peak"))
            for name in ("cpu.stat", "memory.events", "io.stat"):
                print(name, read(name))
