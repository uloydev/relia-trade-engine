"""Loopback, one framed request/reply per TCP connection, like relia-node/network.rs."""

import asyncio
import re
from collections import Counter, deque
from contextlib import suppress
from time import monotonic_ns


KEY = re.compile(rb"qd-fill-[0-9]{6}")


async def frame(reader):
    header = await reader.readexactly(4)
    size = int.from_bytes(header, 'little')
    if size > 64 * 1024 * 1024:
        raise ValueError('oversized peer frame')
    return header + await reader.readexactly(size)


def append_source(packet):
    # Postcard RpcRequest::AppendEntries, then Vote { LeaderId { term, node_id }, committed }.
    if packet[4:5] != b'\x01':
        return None
    pos = 5
    fields = []
    for _ in range(2):
        value = 0
        for shift in range(0, 70, 7):
            byte = packet[pos]
            pos += 1
            value |= (byte & 127) << shift
            if byte < 128:
                break
        else:
            raise ValueError('bad postcard integer')
        fields.append(value)
    return tuple(fields) if packet[pos] == 1 else None


class Link:
    def __init__(self, destination, host, port, rtt_ms, observed, key_pattern=KEY):
        self.destination, self.host, self.port = destination, host, port
        self.delay = rtt_ms / 2000
        self.observed = observed
        self.key_pattern = key_pattern
        self.counts = Counter()
        self.success_intervals_ns = deque(maxlen=32768)

    async def relay(self, reader, writer):
        upstream = None
        try:
            async with asyncio.timeout(3):
                request = await frame(reader)
                received = monotonic_ns()
                source = append_source(request)
                keys = self.key_pattern.findall(request) if source else []
                if source:
                    self.counts['append_requests_including_heartbeats'] += 1
                if keys:
                    self.counts['append_requests_with_workload_key'] += 1
                    self.observed(self.destination, source, [k.decode() for k in keys])
                remote, upstream = await asyncio.open_connection(self.host, self.port)
                if self.delay:
                    await asyncio.sleep(self.delay)
                upstream.write(request)
                await upstream.drain()
                reply = await frame(remote)
                if self.delay:
                    await asyncio.sleep(self.delay)
                writer.write(reply)
                await writer.drain()
                # RpcResponse::AppendEntries(Result::Ok(AppendEntriesResponse::Success)).
                if keys and reply[4:] == b'\x01\x00\x00':
                    self.counts['workload_append_success_replies'] += 1
                    self.counts[f'workload_append_success_from_{source[1]}'] += 1
                    self.success_intervals_ns.append(monotonic_ns() - received)
        except (OSError, EOFError, TimeoutError, ValueError, IndexError):
            self.counts['relay_errors'] += 1
        finally:
            for stream in (upstream, writer):
                if stream is not None:
                    stream.close()
                    with suppress(OSError):
                        await stream.wait_closed()


async def echo_frame(reader, writer):
    try:
        async with asyncio.timeout(3):
            writer.write(await frame(reader))
            await writer.drain()
    finally:
        writer.close()


async def calibrate(host, proxy_port):
    # Same proxy port and forwarding path; the loopback echo backend replaces Raft during setup.
    samples = []
    for _ in range(20):
        reader, writer = await asyncio.open_connection(host, proxy_port)
        try:
            probe = b'\x01\x00\x00\x00X'
            start = monotonic_ns()
            writer.write(probe)
            await writer.drain()
            reply = await asyncio.wait_for(frame(reader), 3)
            samples.append(monotonic_ns() - start)
            if reply != probe:
                raise RuntimeError('replica link echo mismatch')
        finally:
            writer.close()
            await writer.wait_closed()
    return samples
