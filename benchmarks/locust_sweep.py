"""Run reproducible Locust publish-load steps against one broker."""

import argparse
import asyncio
import contextlib
import os
from pathlib import Path
import sys
from uuid import uuid4

from async_throughput import local_broker
from pylogstream_client.config import BrokerAddress


async def sweep(args):
    if args.broker:
        identifier, host, port = args.broker
        target = contextlib.nullcontext(BrokerAddress(identifier, host, int(port)))
    else:
        target = local_broker()
    args.output.mkdir(parents=True, exist_ok=True)
    locustfile = Path(__file__).parent / "locust" / "locustfile.py"
    async with target as broker:
        for users in args.users:
            for repetition in range(1, args.repetitions + 1):
                output = args.output / f"users-{users}-run-{repetition}"
                environment = dict(os.environ, PYLOG_BENCH_TOPIC=f"load-{uuid4().hex}",
                                   PYLOG_BENCH_PAYLOAD_BYTES=str(args.size),
                                   PYLOG_BENCH_ACKS=str(args.acks))
                process = await asyncio.create_subprocess_exec(
                    sys.executable, "-m", "locust", "-f", str(locustfile), "--headless",
                    "--host", f"tcp://{broker.host}:{broker.port}", "--users", str(users),
                    "--spawn-rate", str(users), "--run-time", f"{args.seconds}s", "--reset-stats",
                    "--stop-timeout", "6", "--csv", str(output), "--only-summary",
                    env=environment,
                )
                try:
                    if await asyncio.wait_for(process.wait(), args.seconds + 30):
                        raise RuntimeError(f"Locust failed at {users} users, repetition {repetition}")
                finally:
                    if process.returncode is None:
                        process.terminate()
                        await process.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", nargs=3, metavar=("ID", "HOST", "PORT"))
    parser.add_argument("--users", nargs="+", type=int, default=[1, 8, 32, 128])
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--acks", type=int, choices=[1, -1], default=1)
    parser.add_argument("--output", required=True, type=Path)
    options = parser.parse_args()
    if min(*options.users, options.seconds, options.size, options.repetitions) < 1:
        parser.error("users, seconds, size and repetitions must be positive")
    asyncio.run(sweep(options))
