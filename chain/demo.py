"""Verbose live walk-through of the three mandated scenarios.

Drives the REAL two-layer TCP chain and prints every timeline line and
check result. Default runs all three scenarios in Strategy A (edge entry
archive); use ``--mode backend`` for Strategy B or ``--mode both`` for the
full A/B comparison of the scenario matrix.

Usage:
    python3 -m chain.demo                # edge mode, S1+S2+S3 verbose
    python3 -m chain.demo --mode backend
    python3 -m chain.demo --mode both
"""
from __future__ import annotations

import argparse
import asyncio
import sys

from .scenarios import run_all


BANNER = r"""
======================================================================
 两层本地代理链 · 取消传递 / 身份回查 / 多路复用隔离 · 实景演示
 client -> P1 entry -> P2 mid -> Backend executor (real loopback TCP)
======================================================================
"""


async def _run_mode(mode: str) -> bool:
    print(f"\n########## 策略 {mode.upper()}："
          f"{'结果在入口 P1 记录 (edge store)' if mode == 'edge' else '结果只在执行端留档 (backend archive)'} "
          f"##########\n", flush=True)
    reports = await run_all(mode, verbose=True)
    total_p = sum(sum(c.passed for c in r.checks) for r in reports)
    total_t = sum(len(r.checks) for r in reports)
    print(f"\n[demo:{mode}] 场景合计 {total_p}/{total_t} 项检查通过；"
          f"总体={'PASS' if all(r.passed for r in reports) else 'FAIL'}", flush=True)
    return all(r.passed for r in reports)


async def amain(mode: str) -> int:
    print(BANNER, flush=True)
    modes = ("edge", "backend") if mode == "both" else (mode,)
    ok = True
    for m in modes:
        ok = await _run_mode(m) and ok
    print("\n" + "=" * 70)
    print("演示结束：" + ("全部场景检查通过 ✅" if ok else "存在失败检查 ❌"))
    print("成本对比实测见：python3 -m chain.benchmark -> results/report.md")
    print("=" * 70)
    return 0 if ok else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the three chain scenarios verbosely")
    parser.add_argument("--mode", choices=("edge", "backend", "both"),
                        default="edge", help="archival strategy to demonstrate")
    args = parser.parse_args()
    sys.exit(asyncio.run(amain(args.mode)))


if __name__ == "__main__":
    main()
