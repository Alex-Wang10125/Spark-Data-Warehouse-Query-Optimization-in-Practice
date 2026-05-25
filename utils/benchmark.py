"""Performance benchmark utilities."""

import time


class Benchmark:
    def __init__(self, name):
        self.name = name
        self._start = None
        self._elapsed = None
        self._metrics = {}

    def start(self):
        self._start = time.time()
        return self

    def stop(self):
        if self._start is None:
            raise RuntimeError("Benchmark not started")
        self._elapsed = time.time() - self._start
        return self

    @property
    def elapsed(self):
        return self._elapsed

    def record_metric(self, key, value):
        self._metrics[key] = value
        return self

    def report(self):
        lines = [f"  [{self.name}] {self._elapsed:.2f}s"]
        for k, v in self._metrics.items():
            lines.append(f"    {k}: {v}")
        return "\n".join(lines)


def compare(optimized, baseline):
    """Generate comparison table between optimized and baseline results."""
    if baseline == 0:
        return "N/A (baseline is 0)"

    ratio = optimized / baseline
    if ratio < 1:
        change = f"↓ {(1 - ratio) * 100:.1f}%"
    else:
        change = f"↑ {(ratio - 1) * 100:.1f}%"

    return {
        "baseline": f"{baseline:.2f}",
        "optimized": f"{optimized:.2f}",
        "change": change,
        "ratio": f"{ratio:.2f}x",
    }


def print_comparison_table(title, metrics):
    """Pretty-print a before/after comparison table."""
    print(f"\n{'='*70}")
    print(f"  {title}")
    print(f"{'='*70}")
    header = f"  {'Metric':<30} {'Before':>12} {'After':>12} {'Change':>12}"
    print(header)
    print(f"  {'-'*66}")
    for label, before, after in metrics:
        cmp = compare(after, before)
        if isinstance(cmp, str):
            print(f"  {label:<30} {before:>12.2f} {after:>12.2f} {'N/A':>12}")
        else:
            print(f"  {label:<30} {cmp['baseline']:>12} {cmp['optimized']:>12} {cmp['change']:>12}")
    print(f"{'='*70}\n")
