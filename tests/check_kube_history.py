"""Recheck a full Kubernetes or loopback matrix against the simulator input."""
import argparse
import json
from pathlib import Path

from kube_history import validate_matrix


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("observations", type=Path, nargs="+")
    args = parser.parse_args()
    sources = [json.loads(line) for line in args.source.read_text().splitlines()]

    def observations():
        for path in args.observations:
            with path.open() as stream:
                for line in stream:
                    result = json.loads(line)
                    print(path, result["faults"], result["isolation"], result["seed"], flush=True)
                    yield result

    validate_matrix(sources, observations())
    print("Complete fault and isolation matrix checked")


if __name__ == "__main__":
    main()
