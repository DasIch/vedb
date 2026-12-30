"""Check Rust production line coverage and, on PRs, coverage of added lines."""

import re
import subprocess
import sys
from pathlib import Path


def test_lines(path):
    # Rustfmt puts the closing brace of our cfg(test) functions and inline
    # modules at the attribute's indentation. External modules end with ';'.
    closing = None
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if closing is None:
            if line.strip() not in ("#[cfg(test)]", "#[test]", "#[tokio::test]", "#[hegel::test]"):
                continue
            closing = line[:len(line) - len(line.lstrip())] + "}"
        elif line == closing or re.fullmatch(r"\s*mod \w+;", line):
            closing = None
        yield number
    if closing is not None:
        raise ValueError(f"Unclosed test block in {path}")


def production_lines(report):
    src = Path("src").resolve()
    counts = {}
    path = None
    for line in report:
        if line.startswith("SF:"):
            path = Path(line[3:].strip()).resolve()
            if not path.is_relative_to(src) or path.stem == "tests" or (
                path == src / "database/simulation.rs" or src / "database/simulation" in path.parents
            ):
                path = None
                continue
            excluded = set(test_lines(path))
        elif path and line.startswith("DA:"):
            number, hits, *_ = line[3:].split(",")
            key = path, int(number)
            if key[1] not in excluded:
                counts[key] = counts.get(key, 0) + int(hits)
    return counts


def added_lines(base, path):
    diff = subprocess.check_output(
        ["git", "diff", "--unified=0", "--no-color", base, "--", str(path)],
        text=True,
    )
    for start, count in re.findall(r"^@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", diff, re.M):
        yield from range(int(start), int(start) + int(count or 1))


def check(label, counts, floor):
    total = len(counts)
    hit = sum(value > 0 for value in counts.values())
    if not total:
        print(f"{label} has no executable lines")
        return True
    print(f"{label} {hit}/{total} ({hit / total:.2%}), minimum {floor}%")
    return hit * 100 >= floor * total


if __name__ == "__main__":
    with open(sys.argv[1]) as report:
        lines = production_lines(report)
    if not lines:
        sys.exit("Missing production coverage")
    passed = check("Production", lines, 95)
    if len(sys.argv) > 2 and sys.argv[2]:
        changed = {(p, n) for p in {p for p, _ in lines} for n in added_lines(sys.argv[2], p)}
        # git diff omits new files until they enter the index.
        new_files = subprocess.check_output(
            ["git", "ls-files", "--others", "-z", "--", "src"], text=True
        )
        untracked = {Path(p).resolve() for p in new_files.split("\0") if p}
        patch = {key: hits for key, hits in lines.items() if key in changed or key[0] in untracked}
        passed &= check("Changed", patch, 92)
        for (path, number), hits in sorted(patch.items()):
            if not hits:
                print(f"Uncovered {path.relative_to(Path.cwd())}:{number}")
    sys.exit(0 if passed else 1)
