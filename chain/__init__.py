"""Two-layer local proxy chain: cancellation propagation, identity-based result
retrieval and multiplexed connection isolation.

Modules
-------
protocol : length-prefixed, stream-multiplexed binary frame protocol.
mux      : MuxSession / StreamHandle / MuxServer over asyncio TCP.
links    : auto-reconnecting upstream Link with re-drive hooks.
stores   : TTL ResultStore and Metrics counters.
nodes    : EntryProxy (P1), MidProxy (P2), Backend executor.
client   : ChainClient with run / cancel / query / disconnect / reconnect.
scenarios: the three mandated real-run scenarios + correctness assertions.
benchmark: identical workloads under ``edge`` vs ``backend`` archival modes,
           emits results/benchmark.json and results/report.md.
demo     : verbose walk-through of the scenarios.
"""

__all__ = ["protocol", "mux", "links", "stores", "nodes", "client", "scenarios", "benchmark", "demo"]
