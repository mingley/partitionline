"""Forward local Kafka frames and record keys, versions, correlations and durations."""

import argparse
import asyncio
import itertools
import json
import struct
import time


async def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("listen", type=int)
    cli.add_argument("broker", type=int)
    cli.add_argument("output")
    args = cli.parse_args()
    connections = itertools.count()
    with open(args.output, "w", buffering=1) as output:

        def record(kind, **fields):
            output.write(
                json.dumps(dict(kind=kind, clock_ns=time.monotonic_ns(), **fields))
                + "\n"
            )

        async def connection(app_read, app_write):
            ident = next(connections)
            try:
                up_read, up_write = await asyncio.open_connection(
                    "127.0.0.1", args.broker
                )
            except OSError:
                app_write.close()
                return
            outstanding = {}
            record("open", connection=ident)

            async def forward(reader, writer, request):
                try:
                    while True:
                        prefix = await reader.readexactly(4)
                        size = struct.unpack(">i", prefix)[0]
                        if size < 4 or size > 16 * 1024 * 1024:
                            raise ValueError("unexpected frame size")
                        frame = await reader.readexactly(size)
                        stamp = time.monotonic_ns()
                        if request:
                            key, version, correlation = struct.unpack_from(
                                ">hhi", frame
                            )
                            length = struct.unpack_from(">h", frame, 8)[0]
                            client = frame[10 : 10 + max(0, length)].decode(
                                errors="replace"
                            )
                            outstanding[correlation] = (key, version, client, stamp)
                        else:
                            correlation = struct.unpack_from(">i", frame)[0]
                            key, version, client, start = outstanding.pop(correlation)
                            record(
                                "reply",
                                connection=ident,
                                key=key,
                                version=version,
                                client_id=client,
                                correlation=correlation,
                                request_ns=start,
                                reply_ns=stamp,
                                response_bytes=size,
                            )
                        writer.write(prefix + frame)
                        await writer.drain()
                except (asyncio.IncompleteReadError, ConnectionError):
                    pass
                finally:
                    writer.close()

            try:
                await asyncio.gather(
                    forward(app_read, up_write, True),
                    forward(up_read, app_write, False),
                )
            finally:
                record("close", connection=ident, outstanding=len(outstanding))

        async with await asyncio.start_server(
            connection, "127.0.0.1", args.listen
        ) as s:
            print("ready", flush=True)
            await s.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
