"""Forward a local TCP port to one NetBird address through NetBird's SOCKS5 proxy.

NetBird's netstack mode (no TUN device, as on Colab) offers only a SOCKS5
proxy that takes IP addresses, of peers or of routed network resources. The BlobForge worker speaks plain HTTPS,
so the notebook points the coordinator's name at 127.0.0.1 in /etc/hosts and
runs this forwarder. TLS stays end to end: the certificate is still checked
against the real name.

    python netbird_forward.py --peer 100.64.0.10 --port 443 --socks-port 1080
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import ipaddress


async def _connect(peer: str, port: int, socks_port: int):
    reader, writer = await asyncio.open_connection("127.0.0.1", socks_port)
    try:
        writer.write(b"\x05\x01\x00")
        if await reader.readexactly(2) != b"\x05\x00":
            raise ConnectionError("SOCKS5 proxy wants authentication")
        address = ipaddress.ip_address(peer)
        writer.write(b"\x05\x01\x00" + (b"\x04" if address.version == 6 else b"\x01")
                     + address.packed + port.to_bytes(2, "big"))
        _version, status, _reserved, kind = await reader.readexactly(4)
        if status:
            raise ConnectionError(f"SOCKS5 connect to {peer}:{port} failed with status {status}")
        length = {1: 4, 4: 16}.get(kind)
        if length is None:
            length = (await reader.readexactly(1))[0]
        await reader.readexactly(length + 2)
    except BaseException:
        writer.close()
        raise
    return reader, writer


async def _pump(reader, writer) -> None:
    while chunk := await reader.read(65536):
        writer.write(chunk)
        await writer.drain()
    if writer.can_write_eof():
        writer.write_eof()


async def serve(peer: str, port: int, socks_port: int, listen_port: int):
    running = set()

    async def handle(reader, writer):
        # asyncio keeps only weak references to tasks.
        running.add(task := asyncio.current_task())
        task.add_done_callback(running.discard)
        remote = None
        try:
            upstream, remote = await _connect(peer, port, socks_port)
            await asyncio.gather(_pump(reader, remote), _pump(upstream, writer))
        except (OSError, asyncio.IncompleteReadError) as exc:
            print(f"forward failed: {exc}", flush=True)
        finally:
            for side in (writer, remote):
                if side is not None:
                    side.close()
                    with contextlib.suppress(OSError):
                        await side.wait_closed()

    return await asyncio.start_server(handle, "127.0.0.1", listen_port)


async def _main(args) -> None:
    server = await serve(str(args.peer), args.port, args.socks_port, args.listen_port)
    print(f"127.0.0.1:{args.listen_port} -> {args.peer}:{args.port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--peer", required=True, type=ipaddress.ip_address, help="IPv4 or IPv6 address to reach")
    parser.add_argument("--port", type=int, default=443)
    parser.add_argument("--socks-port", type=int, default=1080)
    parser.add_argument("--listen-port", type=int, default=443)
    asyncio.run(_main(parser.parse_args()))
