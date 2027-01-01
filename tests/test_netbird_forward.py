import asyncio
import runpy
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "evaluators/marker1_colab/netbird_forward.py"
FORWARD = runpy.run_path(str(SCRIPT), run_name="probe")


async def _run(payload: bytes, status: int = 0, peer: str = "100.64.0.10"):
    requests = []

    async def socks(reader, writer):
        assert await reader.readexactly(3) == b"\x05\x01\x00"
        writer.write(b"\x05\x00")
        head = await reader.readexactly(4)
        requests.append(head + await reader.readexactly({1: 6, 4: 18}[head[3]]))
        writer.write(bytes([5, status, 0, 1]) + bytes(6))
        if not status:
            writer.write((await reader.read(-1))[::-1])
            await writer.drain()
        writer.close()

    proxy = await asyncio.start_server(socks, "127.0.0.1", 0)
    forward = await FORWARD["serve"](peer, 443, proxy.sockets[0].getsockname()[1], 0)
    async with proxy, forward:
        reader, writer = await asyncio.open_connection(*forward.sockets[0].getsockname())
        writer.write(payload)
        writer.write_eof()
        answer = await reader.read(-1)
        writer.close()
    return requests, answer


@pytest.mark.parametrize("size", [5, 3_000_000])
def test_forwards_both_directions_to_the_peer(size):
    payload = bytes(i % 251 for i in range(size))
    requests, answer = asyncio.run(asyncio.wait_for(_run(payload), 30))
    assert requests == [b"\x05\x01\x00\x01\x64\x40\x00\x0a\x01\xbb"]
    assert answer == payload[::-1]


def test_reaches_an_ipv6_address():
    requests, answer = asyncio.run(asyncio.wait_for(_run(b"abc", peer="fd00::1"), 30))
    assert requests == [b"\x05\x01\x00\x04\xfd" + bytes(14) + b"\x01\x01\xbb"]
    assert answer == b"cba"


def test_closes_the_client_when_the_peer_is_unreachable():
    _requests, answer = asyncio.run(asyncio.wait_for(_run(b"", status=5), 30))
    assert answer == b""
