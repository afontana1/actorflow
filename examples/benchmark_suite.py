from __future__ import annotations

import asyncio
from pathlib import Path

from actorflow.testing.benchmarks import benchmark_durable_mailbox, benchmark_event_store, benchmark_local_send, benchmark_parallel_graph


async def main() -> None:
    root = Path('.bench-data')
    root.mkdir(exist_ok=True)

    results = [
        await benchmark_local_send(2000),
        benchmark_durable_mailbox(root / 'mailbox.jsonl', 2000),
        await benchmark_event_store(root / 'events', 1000),
        await benchmark_parallel_graph(20),
    ]
    for result in results:
        print(f"{result.name}: iterations={result.iterations} duration={result.duration_seconds:.6f}s ops/s={result.ops_per_second:.2f}")


if __name__ == '__main__':
    asyncio.run(main())
