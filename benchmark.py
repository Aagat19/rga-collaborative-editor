"""Micro-benchmarks for the RGA implementation.

    python benchmark.py                 # current implementation
    python benchmark.py --sizes 1000 5000 20000

Scenarios
---------
append     one user types N characters at the end
middle     N characters typed at random positions (cursor jumps around)
remote     a second replica applies all N operations, shuffled (out of order)
render     time for text() on the final document
"""

from __future__ import annotations

import argparse
import random
import time
from typing import Callable, Dict

import crdt_editor


def timed(function: Callable[[], object]) -> float:
    started = time.perf_counter()
    function()
    return time.perf_counter() - started


def run(module, size: int, seed: int = 1) -> Dict[str, float]:
    rga_class = module.RGA
    results: Dict[str, float] = {}

    source = rga_class("a")
    def append() -> None:
        for index in range(size):
            source.apply(source.make_insert(index, "x"))
    results["append"] = timed(append)

    middle = rga_class("m")
    rng = random.Random(seed)
    operations = []
    def random_positions() -> None:
        for count in range(size):
            operation = middle.make_insert(rng.randrange(count + 1), "y")
            middle.apply(operation)
            operations.append(operation)
    results["middle"] = timed(random_positions)

    shuffled = list(operations)
    random.Random(seed).shuffle(shuffled)
    remote = rga_class("r")
    def apply_remote() -> None:
        for operation in shuffled:
            remote.apply(operation)
    results["remote"] = timed(apply_remote)
    assert remote.text() == middle.text()

    results["render"] = timed(middle.text)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sizes", type=int, nargs="+", default=[1000, 5000, 20000])
    args = parser.parse_args()
    print(f"{'N':>7} | {'append':>9} | {'middle':>9} | {'remote':>9} | {'render':>9}   (seconds)")
    for size in args.sizes:
        r = run(crdt_editor, size)
        print(f"{size:>7} | {r['append']:>9.3f} | {r['middle']:>9.3f} | "
              f"{r['remote']:>9.3f} | {r['render']:>9.4f}")
        per_op_us = r["append"] / size * 1e6
        print(f"{'':>7}   append ~ {per_op_us:.1f} us per keystroke")


if __name__ == "__main__":
    main()
