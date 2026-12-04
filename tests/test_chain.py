"""Deterministic correctness tests for the cancellation / retrieval /
multiplexing / reconnect chain. Run:

    python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import asyncio
import unittest

from chain.client import ChainClient
from chain.nodes import Topology, TopoConfig
from chain.scenarios import (
    scenario_s1_disconnect,
    scenario_s2_late_result,
    scenario_s3_reconnect,
)


class ChainScenarioTests(unittest.IsolatedAsyncioTestCase):
    async def test_s1_disconnect_cancel_edge(self):
        rep = await scenario_s1_disconnect("edge")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_s1_disconnect_cancel_backend(self):
        rep = await scenario_s1_disconnect("backend")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_s2_late_result_edge(self):
        rep = await scenario_s2_late_result("edge")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_s2_late_result_backend(self):
        rep = await scenario_s2_late_result("backend")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_s3_sequential_reconnect_edge(self):
        rep = await scenario_s3_reconnect("edge")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_s3_sequential_reconnect_backend(self):
        rep = await scenario_s3_reconnect("backend")
        self.assertTrue(rep.passed, msg=_failures(rep))

    async def test_cancel_survives_uplink_reconnect(self):
        """Cancel is in the delayed-forward window when entry->mid drops;
        redrive re-arms the req_id and the cancel still reaches backend."""
        cfg = TopoConfig(mode="edge", ttl=3.0, reconnect_delay=0.02,
                         chunk=0.02, cancel_delay=0.2)
        topo = Topology(cfg, scenario="test-cancel-reconn")
        port = await topo.start()
        client = await ChainClient("127.0.0.1", port, topo.metrics,
                                   reconnect_delay=0.02).start()
        try:
            call = await client.run("tc-cancel-reconn", duration=2.0)
            await asyncio.sleep(0.10)
            await client.cancel(call)
            await asyncio.sleep(0.05)  # cancel is sleeping in forwarding delay
            await topo.entry.uplink.drop_and_wait_reconnect(timeout=6)
            result = await call.wait_result(8)
            self.assertEqual(result["status"], "cancelled", result)
            hops = [e["hop"] for e in topo.metrics.cancel_events
                    if e["req_id"] == "tc-cancel-reconn"]
            self.assertIn("backend-rx", hops, hops)
            redrives = [e for e in topo.metrics.scenario_events
                        if e.get("event") == "redrive" and e.get("node") == "entry"
                        and e.get("req_id") == "tc-cancel-reconn"]
            self.assertTrue(redrives, "expected entry redrive for the request")
        finally:
            await client.close()
            await topo.stop()

    async def test_ttl_sweep_cleans_archive_and_query_misses(self):
        cfg = TopoConfig(mode="backend", ttl=0.30, sweep_interval=0.05)
        topo = Topology(cfg, scenario="test-ttl")
        port = await topo.start()
        client = await ChainClient("127.0.0.1", port, topo.metrics).start()
        try:
            calls = [await client.run(f"ttl-{i}", duration=0.02, answer=f"a{i}")
                     for i in range(8)]
            for c in calls:
                r = await c.wait_result(5)
                self.assertEqual(r["status"], "ok")
            store = topo.owner_store
            self.assertIsNotNone(store)
            self.assertEqual(store.put_total, 8)
            sweep = await store.wait_expiry_and_sweep(margin=0.05)
            self.assertEqual(sweep["reaped"], 8, sweep)
            self.assertEqual(len(store), 0)
            q = await client.query("ttl-0")
            self.assertFalse(q["found"])
        finally:
            await client.close()
            await topo.stop()

    async def test_many_streams_one_connection_isolation(self):
        """20 concurrent streams on ONE connection; cancel the odd (long)
        ones, the even (short) ones must all succeed with their own payloads.

        Timing is synchronization-driven rather than fixed sleeps so the test
        stays deterministic under unittest's debug event loop (which schedules
        this many concurrent streams much more slowly than plain asyncio).
        """
        cfg = TopoConfig(mode="edge", ttl=3.0, chunk=0.02)
        topo = Topology(cfg, scenario="test-mux")
        port = await topo.start()
        client = await ChainClient("127.0.0.1", port, topo.metrics,
                                   reconnect_delay=0.05).start()
        try:
            n = 20
            calls = []
            for i in range(n):
                # Odd streams are long-lived victims of cancellation; even
                # streams are short jobs that must complete untouched.
                duration = 0.30 if i % 2 == 0 else 5.0
                calls.append(await client.run(f"mux-{i:02d}", duration=duration,
                                              answer=f"payload-{i}"))
            # Barrier: every backend job must be registered before cancels.
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 20.0
            starts: set[str] = set()
            while loop.time() < deadline:
                starts = {e.get("req_id") for e in topo.metrics.scenario_events
                          if e.get("event") == "backend-run-start"}
                if all(f"mux-{i:02d}" in starts for i in range(n)):
                    break
                await asyncio.sleep(0.01)
            else:
                self.fail(f"not all {n} jobs started; started={sorted(starts)}")
            for i, c in enumerate(calls):
                if i % 2 == 1:
                    await client.cancel(c)
            outcomes = await asyncio.gather(*[c.wait_result(20) for c in calls],
                                           return_exceptions=True)
            for i, out in enumerate(outcomes):
                if i % 2 == 1:
                    self.assertIsInstance(out, dict, (i, out))
                    self.assertEqual(out["status"], "cancelled", (i, out))
                else:
                    self.assertIsInstance(out, dict, (i, out))
                    self.assertEqual(out["status"], "ok", (i, out))
                    self.assertEqual(out["answer"], f"payload-{i}", (i, out))
            self.assertEqual(client.link.conn_count, 1)
            # Every cancellation actually reached the executor.
            for i in range(1, n, 2):
                hops = [e["hop"] for e in topo.metrics.cancel_events
                        if e["req_id"] == f"mux-{i:02d}"]
                self.assertIn("backend-rx", hops, (i, hops))
        finally:
            await client.close()
            await topo.stop()


def _failures(rep) -> str:
    return "; ".join(f"{c.name}: {c.detail}" for c in rep.checks if not c.passed)


if __name__ == "__main__":
    unittest.main(verbosity=2)
