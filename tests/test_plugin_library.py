"""The cases of the-plugin-library.std.md, one test each, against a plugin channel that records what
arrives and says what it is told to."""

import asyncio
import mmap
import os
import pathlib
import shutil
import socket
import struct
import tempfile
import threading
import time
import unittest

import grpc
from google.protobuf import duration_pb2
from yoke.plugin.v1 import (
    families_pb2,
    register_pb2,
    register_pb2_grpc,
    session_pb2,
    session_pb2_grpc,
)

from yoke_sdk import base, plugin

SOURCE = (
    pathlib.Path(__file__).resolve().parent.parent / "src" / "yoke_sdk" / "plugin.py"
)


def accepted():
    return register_pb2.RegisterResponse(
        outcome=register_pb2.RegisterResponse.OUTCOME_ACCEPTED,
        session_id="sid-1",
        granted=register_pb2.Surface(),
        heartbeat=register_pb2.HeartbeatTerms(
            interval=duration_pb2.Duration(nanos=100_000_000), tolerance=3
        ),
    )


class Channel(register_pb2_grpc.RegisterServicer, session_pb2_grpc.SessionServicer):
    """A plugin channel: what it saw, and what it will answer."""

    def __init__(self, answer, bind):
        self.answer, self.bind = answer, bind
        self.registrations, self.bound_when_registered = [], []
        self.sessions = 0
        self.received = []  # (arrival, envelope)
        self.to_unit = None

    async def Register(self, request, context):
        self.registrations.append(request)
        self.bound_when_registered.append(os.path.exists(self.bind))
        return self.answer

    async def Open(self, request_iterator, context):
        self.sessions += 1
        out = asyncio.Queue()
        self.to_unit = out

        async def inbound():
            async for e in request_iterator:
                self.received.append((time.monotonic(), e))
                if (
                    e.WhichOneof("payload") == "session"
                    and e.session.WhichOneof("kind") == "close"
                ):
                    # The Core ends the stream on a CLOSE.
                    await out.put(None)
                    return

        reading = asyncio.create_task(inbound())
        try:
            while (e := await out.get()) is not None:
                yield e
        finally:
            reading.cancel()


def station():
    return plugin.Declaration(
        id="com.yoke.station.acquire",
        needs=["device:instrument"],
        streams=[
            plugin.Stream("station.spectra"),
            plugin.Stream(
                "station.diagnostics", tolerates_loss=True, tolerates_reorder=True
            ),
        ],
        commands=["calibrate"],
        queries=["head-status"],
        occurrences=["calibration.drift"],
        capabilities=[
            plugin.Capability(
                "stream.spectra.publish", plugin.Object(stream="station.spectra")
            ),
            plugin.Capability(
                "stream.diagnostics.publish",
                plugin.Object(stream="station.diagnostics"),
            ),
            plugin.Capability(
                "command.calibrate.accept", plugin.Object(command="calibrate")
            ),
            plugin.Capability(
                "query.head-status.answer", plugin.Object(query="head-status")
            ),
            plugin.Capability(
                "event.calibration-drift.report",
                plugin.Object(occurrence="calibration.drift"),
            ),
        ],
    )


def payload(e):
    return e.WhichOneof("payload")


class ThePluginLibrary(unittest.IsolatedAsyncioTestCase):
    async def bench(self, answer):
        self.dir = tempfile.mkdtemp(prefix="ykp")
        self.addCleanup(shutil.rmtree, self.dir, True)
        os.makedirs(os.path.join(self.dir, "plugins"))
        socket = os.path.join(self.dir, "plugin.sock")
        bind = os.path.join(self.dir, "plugins", "acquire.sock")
        self.channel = Channel(answer, bind)
        server = grpc.aio.server()
        register_pb2_grpc.add_RegisterServicer_to_server(self.channel, server)
        session_pb2_grpc.add_SessionServicer_to_server(self.channel, server)
        server.add_insecure_port("unix://" + socket)
        await server.start()
        self.addAsyncCleanup(server.stop, None)
        self.env = {
            "YOKE_PLUGIN": "com.yoke.station.acquire",
            "YOKE_UNIT": "acquire",
            "YOKE_SOCKET": socket,
            "YOKE_BIND": bind,
            "YOKE_TOKEN": "t-1",
        }
        return self.channel

    async def start(self, declaration=None):
        unit = await plugin.start(declaration or station(), self.env.get)
        self.addAsyncCleanup(unit.close)
        return unit

    async def received(self, found, within=2.0):
        deadline = time.monotonic() + within
        while time.monotonic() < deadline:
            for _, e in self.channel.received:
                if found(e):
                    return e
            await asyncio.sleep(0.01)
        self.fail("the channel never received it")

    async def send(self, **fields):
        await self.channel.to_unit.put(
            session_pb2.Envelope(session_id="sid-1", **fields)
        )

    async def opened(self):
        await self.received(lambda e: payload(e) == "session")

    # std: yoke-sdk-python:the-plugin-library.01
    async def test_a_declaration_generates_the_manifest(self):
        self.assertEqual(
            station().manifest(),
            """manifest: 1
id: com.yoke.station.acquire
protocol: 1
needs:
  - device:instrument
streams:
  - id: station.spectra
  - id: station.diagnostics
    tolerates_loss: true
    tolerates_reorder: true
commands:
  - id: calibrate
queries:
  - id: head-status
occurrences:
  - id: calibration.drift
capabilities:
  - name: stream.spectra.publish
    governs:
      stream: station.spectra
  - name: stream.diagnostics.publish
    governs:
      stream: station.diagnostics
  - name: command.calibrate.accept
    governs:
      command: calibrate
  - name: query.head-status.answer
    governs:
      query: head-status
  - name: event.calibration-drift.report
    governs:
      occurrence: calibration.drift
""",
        )

    # std: yoke-sdk-python:the-plugin-library.02
    async def test_nothing_the_model_does_not_have_can_be_declared(self):
        import dataclasses

        for kind in (
            plugin.Declaration,
            plugin.Stream,
            plugin.Capability,
            plugin.Object,
        ):
            for field in dataclasses.fields(kind):
                for forbidden in ("endpoint", "autostart", "digest", "description"):
                    self.assertNotIn(
                        forbidden,
                        field.name,
                        f"{kind.__name__} lets an author set {field.name}",
                    )

    # std: yoke-sdk-python:the-plugin-library.03
    async def test_the_registration_claims_what_the_manifest_declares(self):
        channel = await self.bench(accepted())
        d = station()
        await self.start(d)
        r = channel.registrations[0]
        self.assertEqual(
            (r.plugin, r.unit, r.token, r.protocol),
            ("com.yoke.station.acquire", "acquire", "t-1", 1),
        )
        self.assertEqual((r.language, r.sdk_line), ("python", plugin.SDK_LINE))
        self.assertEqual(
            list(r.declared.capabilities), [c.name for c in d.capabilities]
        )
        self.assertEqual(
            list(r.declared.streams), ["station.spectra", "station.diagnostics"]
        )
        self.assertEqual(list(r.declared.commands), d.commands)
        self.assertEqual(list(r.declared.queries), d.queries)
        self.assertEqual(list(r.declared.occurrences), d.occurrences)

    # std: yoke-sdk-python:the-plugin-library.04
    async def test_the_units_socket_is_bound_before_it_registers(self):
        channel = await self.bench(accepted())
        await self.start()
        self.assertEqual(channel.bound_when_registered, [True])

    # std: yoke-sdk-python:the-plugin-library.05
    async def test_a_refusal_is_surfaced_and_never_retried(self):
        channel = await self.bench(
            register_pb2.RegisterResponse(
                outcome=register_pb2.RegisterResponse.OUTCOME_REFUSED,
                stage=register_pb2.STAGE_AUTHENTICATION,
                code="admission.auth.consumed",
                message="the token was already spent",
            )
        )
        with self.assertRaises(base.Refusal) as refused:
            await plugin.start(station(), self.env.get)
        self.assertEqual(
            (refused.exception.code, refused.exception.stage),
            ("admission.auth.consumed", "authentication"),
        )
        await asyncio.sleep(0.2)
        self.assertEqual((len(channel.registrations), channel.sessions), (1, 0))

    # std: yoke-sdk-python:the-plugin-library.06
    async def test_an_acceptance_with_restrictions_names_what_was_withheld(self):
        answer = accepted()
        answer.outcome = (
            register_pb2.RegisterResponse.OUTCOME_ACCEPTED_WITH_RESTRICTIONS
        )
        answer.granted.CopyFrom(
            register_pb2.Surface(
                streams=["station.spectra"], capabilities=["stream.spectra.publish"]
            )
        )
        answer.withheld.CopyFrom(
            register_pb2.Surface(
                streams=["station.diagnostics"],
                capabilities=["stream.diagnostics.publish"],
                occurrences=["calibration.drift"],
            )
        )
        await self.bench(answer)
        unit = await self.start()
        a = unit.admission
        self.assertTrue(a.restricted)
        self.assertEqual(a.granted.streams, ["station.spectra"])
        self.assertEqual(a.withheld.streams, ["station.diagnostics"])
        self.assertEqual(a.withheld.capabilities, ["stream.diagnostics.publish"])
        self.assertEqual(a.withheld.occurrences, ["calibration.drift"])

    # std: yoke-sdk-python:the-plugin-library.07
    async def test_the_session_opens_and_beats_on_the_cores_terms(self):
        channel = await self.bench(accepted())
        unit = await self.start()
        await unit.health(10, "ready")
        await asyncio.sleep(0.45)
        first = channel.received[0][1]
        self.assertEqual(
            (payload(first), first.session.WhichOneof("kind"), first.session_id),
            ("session", "open", "sid-1"),
        )
        beats = [at for at, e in channel.received if payload(e) == "health"]
        self.assertGreaterEqual(len(beats), 3, f"{len(beats)} heartbeats in 450 ms")
        for earlier, later in zip(beats, beats[1:]):
            self.assertGreaterEqual(later - earlier, 0.05)

    # std: yoke-sdk-python:the-plugin-library.13
    async def test_a_beat_repeats_the_authors_last_report(self):
        channel = await self.bench(accepted())
        unit = await self.start()

        def health():
            return [
                f"{e.health.grade} {e.health.line}"
                for _, e in channel.received
                if payload(e) == "health"
            ]

        await asyncio.sleep(0.35)
        self.assertEqual(
            health(), [], "a report reached the channel before the author's"
        )
        await unit.health(40, "warming")
        await asyncio.sleep(0.35)
        first = health()
        await unit.health(10, "ready")
        await asyncio.sleep(0.35)
        reports = health()
        second = reports[reports.index("10 ready") :]
        self.assertGreaterEqual(len(first), 3, first)
        self.assertEqual(set(first), {"40 warming"}, first)
        self.assertGreaterEqual(len(second), 3, second)
        self.assertEqual(set(second), {"10 ready"}, second)

    # std: yoke-sdk-python:the-plugin-library.08
    async def test_the_end_of_a_session_is_surfaced_and_nothing_reconnects(self):
        channel = await self.bench(accepted())
        unit = await self.start()
        await self.opened()
        await self.send(
            message_id="c-1",
            session=families_pb2.SessionMessage(
                revoked=families_pb2.SessionMessage.Revoked(
                    cause=families_pb2.SessionMessage.Revoked.CAUSE_PLUGIN_DISABLED,
                    line="an operator disabled it",
                )
            ),
        )
        end = await asyncio.wait_for(unit.next(), 2)
        self.assertIsInstance(end, plugin.Ended)
        self.assertEqual(
            (end.closed, end.cause, end.line),
            (False, "plugin disabled", "an operator disabled it"),
        )
        self.assertIsNone(await asyncio.wait_for(unit.next(), 2))
        await asyncio.sleep(0.3)
        self.assertEqual((len(channel.registrations), channel.sessions), (1, 1))

    # std: yoke-sdk-python:the-plugin-library.09
    async def test_an_orderly_close_is_the_units(self):
        await self.bench(accepted())
        unit = await self.start()
        await unit.close()
        await self.received(
            lambda e: payload(e) == "session"
            and e.session.WhichOneof("kind") == "close"
        )
        end = await asyncio.wait_for(unit.next(), 3)
        self.assertIsInstance(end, plugin.Ended)
        self.assertTrue(end.closed)

    # std: yoke-sdk-python:the-plugin-library.10
    async def test_what_the_core_sends_is_surfaced_and_answered_correlated(self):
        await self.bench(accepted())
        unit = await self.start()
        await self.opened()
        await self.send(
            message_id="c-1",
            control=families_pb2.Control(
                command=families_pb2.Control.Command(type="calibrate")
            ),
        )
        await self.send(
            message_id="c-2",
            query=families_pb2.Query(
                question=families_pb2.Query.Question(type="head-status")
            ),
        )
        command = await asyncio.wait_for(unit.next(), 2)
        self.assertIsInstance(command, plugin.Command)
        self.assertEqual(command.type, "calibrate")
        question = await asyncio.wait_for(unit.next(), 2)
        self.assertIsInstance(question, plugin.Question)
        self.assertEqual(question.type, "head-status")
        await unit.ack(command, plugin.Outcome.DONE, "calibrated")
        await unit.answer(question, b"42")
        ack = await self.received(lambda e: payload(e) == "ack")
        self.assertEqual(ack.correlation_id, "c-1")
        answer = await self.received(lambda e: payload(e) == "query")
        self.assertEqual(answer.correlation_id, "c-2")

    # std: yoke-sdk-python:the-plugin-library.18
    async def test_a_question_or_a_command_is_failed_correlated(self):
        await self.bench(accepted())
        unit = await self.start()
        await self.opened()
        await self.send(
            message_id="c-1",
            control=families_pb2.Control(
                command=families_pb2.Control.Command(type="calibrate")
            ),
        )
        await self.send(
            message_id="c-2",
            query=families_pb2.Query(
                question=families_pb2.Query.Question(type="head-status")
            ),
        )
        command = await asyncio.wait_for(unit.next(), 2)
        question = await asyncio.wait_for(unit.next(), 2)
        await unit.fail(command.id, "calibration.stuck", "the arm did not move")
        await unit.fail(question, "head.unknown", "no head is fitted")
        failed = await self.received(
            lambda e: payload(e) == "error" and e.correlation_id == "c-1"
        )
        self.assertEqual(failed.error.code, "calibration.stuck")
        self.assertEqual(failed.error.message, "the arm did not move")
        failed = await self.received(
            lambda e: payload(e) == "error" and e.correlation_id == "c-2"
        )
        self.assertEqual(failed.error.code, "head.unknown")
        self.assertEqual(failed.error.message, "no head is fitted")

    # std: yoke-sdk-python:the-plugin-library.11
    async def test_an_occurrence_carries_the_authors_severity_or_is_refused(self):
        channel = await self.bench(accepted())
        unit = await self.start()
        with self.assertRaises(base.Error):
            await unit.report("calibration.drift", None, "drifting")
        await asyncio.sleep(0.1)
        self.assertFalse(
            any(payload(e) == "event" for _, e in channel.received),
            "an occurrence with no severity was sent",
        )
        await unit.report("calibration.drift", plugin.Severity.of(40), "drifting")
        event = await self.received(lambda e: payload(e) == "event")
        self.assertEqual(
            (event.event.occurrence, event.event.severity), ("calibration.drift", 40)
        )

    # std: yoke-sdk-python:the-plugin-library.12
    async def test_nothing_is_emitted_on_a_stream_not_activated(self):
        channel = await self.bench(accepted())
        unit = await self.start()
        with self.assertRaises(base.Refusal) as refused:
            await unit.emit("station.spectra", b"x")
        self.assertEqual(refused.exception.code, "stream.inactive")
        self.assertEqual(
            sorted(os.listdir(os.path.join(self.dir, "plugins"))), ["acquire.sock"]
        )
        await asyncio.sleep(0.1)
        self.assertFalse(
            any(payload(e) == "data" for _, e in channel.received),
            "data reached the channel",
        )

    def listening(self):
        """A packet socket and a datagram socket the test listens on, as the Core would for two
        activated streams, and an address nothing listens on."""
        self.ordered = os.path.join(self.dir, "spectra.sock")
        self.framed = os.path.join(self.dir, "preview.sock")
        self.nobody = os.path.join(self.dir, "nobody.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        listener.bind(self.ordered)
        listener.listen(1)
        listener.setblocking(False)
        self.addCleanup(listener.close)
        self.packets = asyncio.Queue()

        async def accept():
            loop = asyncio.get_running_loop()
            conn, _ = await loop.sock_accept(listener)
            with conn:
                while packet := await loop.sock_recv(conn, 1 << 16):
                    await self.packets.put(packet)
            await self.packets.put(None)

        task = asyncio.create_task(accept())
        self.addCleanup(task.cancel)
        self.datagrams = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.datagrams.bind(self.framed)
        self.datagrams.settimeout(2)
        self.addCleanup(self.datagrams.close)

    async def activate(self, message_id, stream, transport, address):
        await self.send(
            message_id=message_id,
            control=families_pb2.Control(
                activate=families_pb2.Control.Activate(
                    stream=stream, transport=transport, address=address
                )
            ),
        )

    async def acked(self, message_id):
        e = await self.received(
            lambda e: e.correlation_id == message_id and payload(e) == "ack"
        )
        return e.ack

    async def handed(self, unit, kind):
        async def first():
            while True:
                event = await unit.next()
                if isinstance(event, kind):
                    return event

        return await asyncio.wait_for(first(), 2)

    # std: yoke-sdk-python:the-plugin-library.14
    async def test_an_activation_connects_the_library_and_is_acknowledged(self):
        Activate = families_pb2.Control.Activate
        await self.bench(accepted())
        self.listening()
        unit = await self.start()
        await self.opened()
        await self.activate(
            "c-1", "station.spectra", Activate.TRANSPORT_ORDERED, self.ordered
        )
        self.assertEqual(
            (await self.acked("c-1")).outcome, families_pb2.Ack.OUTCOME_DONE
        )
        a = await self.handed(unit, plugin.Activated)
        self.assertEqual((a.stream, a.transport), ("station.spectra", "ordered"))
        await self.activate(
            "c-2", "station.preview", Activate.TRANSPORT_FRAMED, self.framed
        )
        self.assertEqual(
            (await self.acked("c-2")).outcome, families_pb2.Ack.OUTCOME_DONE
        )
        a = await self.handed(unit, plugin.Activated)
        self.assertEqual((a.stream, a.transport), ("station.preview", "framed"))
        await self.activate(
            "c-3", "station.diagnostics", Activate.TRANSPORT_ORDERED, self.nobody
        )
        failed = await self.acked("c-3")
        self.assertEqual(failed.outcome, families_pb2.Ack.OUTCOME_FAILED)
        self.assertTrue(failed.line, "the failure says nothing")
        with self.assertRaises(base.Refusal) as refused:
            await unit.emit("station.diagnostics", b"x")
        self.assertEqual(refused.exception.code, "stream.inactive")

    # std: yoke-sdk-python:the-plugin-library.15
    async def test_emit_writes_one_envelope_per_packet_or_one_frame_per_datagram(self):
        Activate = families_pb2.Control.Activate
        channel = await self.bench(accepted())
        self.listening()
        unit = await self.start()
        await self.opened()
        await self.activate(
            "c-1", "station.spectra", Activate.TRANSPORT_ORDERED, self.ordered
        )
        await self.acked("c-1")
        await self.activate(
            "c-2", "station.preview", Activate.TRANSPORT_FRAMED, self.framed
        )
        await self.acked("c-2")
        texts = [b"one", b"two", b"three"]
        for text in texts:
            await unit.emit("station.spectra", text)
            await unit.emit("station.preview", text)
        for n, text in enumerate(texts, 1):
            packet = await asyncio.wait_for(self.packets.get(), 2)
            e = session_pb2.Envelope.FromString(packet)
            self.assertTrue(
                e.message_id and e.session_id == "sid-1" and e.sent_at_unix_nano > 0, e
            )
            self.assertEqual(payload(e), "data")
            self.assertEqual((e.data.sequence, e.data.payload), (n, text))
            frame = self.datagrams.recv(256)
            sequence, clock = struct.unpack("<QQ", frame[:16])
            self.assertEqual((sequence, frame[16:]), (n, text))
            self.assertGreater(clock, 0)
        self.assertFalse(
            any(payload(e) == "data" for _, e in channel.received),
            "data reached the Session",
        )

    # std: yoke-sdk-python:the-plugin-library.16
    async def test_a_stop_closes_the_transport_and_emit_is_refused_after_it(self):
        Activate = families_pb2.Control.Activate
        await self.bench(accepted())
        self.listening()
        unit = await self.start()
        await self.opened()
        await self.activate(
            "c-1", "station.spectra", Activate.TRANSPORT_ORDERED, self.ordered
        )
        await self.acked("c-1")
        await self.send(
            message_id="c-2",
            control=families_pb2.Control(
                stop=families_pb2.Control.Stop(stream="station.spectra")
            ),
        )
        self.assertEqual(
            (await self.acked("c-2")).outcome, families_pb2.Ack.OUTCOME_DONE
        )
        stopped = await self.handed(unit, plugin.Stopped)
        self.assertEqual(stopped.stream, "station.spectra")
        with self.assertRaises(base.Refusal) as refused:
            await unit.emit("station.spectra", b"after")
        self.assertEqual(refused.exception.code, "stream.inactive")
        self.assertIsNone(
            await asyncio.wait_for(self.packets.get(), 2),
            "a packet reached the socket after the stop",
        )

    def core_ring(self, slots, capacity):
        """A ring of layout 1 behind a packet socket, as the Core creates one: the first connection is
        handed the descriptor that writes, on one byte."""
        size = 64 + slots * (32 + capacity)
        fd = os.memfd_create("yoke-test", os.MFD_CLOEXEC)
        self.addCleanup(os.close, fd)
        os.ftruncate(fd, size)
        mem = mmap.mmap(fd, size)
        self.addCleanup(mem.close)
        mem[0:8] = b"YOKERING"
        struct.pack_into("<III", mem, 8, 1, slots, capacity)
        path = os.path.join(self.dir, "ring.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        listener.bind(path)
        listener.listen(1)
        self.addCleanup(listener.close)

        def hand():
            conn, _ = listener.accept()
            socket.send_fds(conn, [b"\0"], [fd])
            self.held = conn  # the Core keeps it open for the life of the stream

        thread = threading.Thread(target=hand, daemon=True)
        thread.start()
        return path, mem

    # std: yoke-sdk-python:the-plugin-library.17
    async def test_activated_on_the_ring_emit_publishes_into_it(self):
        Activate = families_pb2.Control.Activate
        channel = await self.bench(accepted())
        unit = await self.start()
        await self.opened()
        self.assertIn(
            Activate.TRANSPORT_SHARED_OBJECT,
            channel.registrations[0].transports,
            "the registration does not offer the shared ring",
        )
        slots, capacity = 4, 64
        path, mem = self.core_ring(slots, capacity)
        await self.activate(
            "c-1", "station.preview", Activate.TRANSPORT_SHARED_OBJECT, path
        )
        self.assertEqual(
            (await self.acked("c-1")).outcome, families_pb2.Ack.OUTCOME_DONE
        )
        a = await self.handed(unit, plugin.Activated)
        self.assertEqual((a.stream, a.transport), ("station.preview", "shared object"))
        for i in (1, 2, 3):
            await unit.emit("station.preview", bytes([i, 0xDD]))
        self.assertEqual(struct.unpack_from("<Q", mem, 24)[0], 3)
        for n in (1, 2, 3):
            at = 64 + ((n - 1) % slots) * (32 + capacity)
            sequence, clock, length = struct.unpack_from("<QQI", mem, at)
            self.assertEqual((sequence, length), (n, 2), f"frame {n}")
            self.assertGreater(clock, 0, f"frame {n} has no clock")
            self.assertEqual(bytes(mem[at + 32 : at + 34]), bytes([n, 0xDD]))
        with self.assertRaises(base.Refusal) as refused:
            await unit.emit("station.preview", bytes(65))
        self.assertEqual(refused.exception.code, "stream.inactive")
        self.assertIn("64", str(refused.exception))
        self.assertEqual(
            struct.unpack_from("<Q", mem, 24)[0], 3, "the refused frame was published"
        )

    # std: yoke-sdk-python:the-plugin-library.19
    async def test_on_a_stream_socket_emit_writes_each_message_after_its_length(self):
        Activate = families_pb2.Control.Activate
        d = plugin.Declaration(
            id="com.yoke.station.acquire",
            streams=[
                plugin.Stream("station.raw", tolerates_loss=True, max_frame=4 << 20),
                plugin.Stream("station.plain"),
            ],
        )
        m = d.manifest()
        self.assertIn("max_frame: 4194304", m)
        self.assertEqual(m.count("max_frame"), 1)
        channel = await self.bench(accepted())
        path = os.path.join(self.dir, "framed.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(path)
        listener.listen(1)
        self.addCleanup(listener.close)
        got = []

        def read():
            conn, _ = listener.accept()
            with conn:
                head = b""
                while len(head) < 4:
                    head += conn.recv(4 - len(head))
                (length,) = struct.unpack("<I", head)
                body = b""
                while len(body) < length:
                    body += conn.recv(length - len(body))
                got.append(body)

        reader = threading.Thread(target=read)
        reader.start()
        unit = await self.start()
        await self.opened()
        offered = list(channel.registrations[0].transports)
        for t in (
            Activate.TRANSPORT_SHARED_OBJECT,
            Activate.TRANSPORT_ORDERED_STREAM,
            Activate.TRANSPORT_FRAMED_STREAM,
        ):
            self.assertIn(t, offered)
        await self.activate(
            "c-1", "station.preview", Activate.TRANSPORT_FRAMED_STREAM, path
        )
        self.assertEqual(
            (await self.acked("c-1")).outcome, families_pb2.Ack.OUTCOME_DONE
        )
        a = await self.handed(unit, plugin.Activated)
        self.assertEqual(a.transport, "framed stream")
        await unit.emit("station.preview", bytes(600 << 10))
        await asyncio.to_thread(reader.join, 3)
        self.assertEqual(len(got), 1)
        self.assertEqual(len(got[0]), 16 + (600 << 10))
        self.assertEqual(struct.unpack("<Q", got[0][:8])[0], 1)

    # std: yoke-sdk-python:the-plugin-library.20
    def test_a_declaration_says_what_it_uses_and_the_secrets_it_rewrites(self):
        d = plugin.Declaration(
            id="com.yoke.calendar",
            needs=["unit:accounts", "secret:refresh"],
            uses={
                "accounts": plugin.Use(
                    questions=["oauth.token"], streams=["oauth.status"]
                )
            },
            rewrites=["refresh"],
            capabilities=[
                plugin.Capability(
                    "query.oauth-token.ask",
                    plugin.Object(
                        use=plugin.UseObject("accounts", query="oauth.token")
                    ),
                ),
                plugin.Capability(
                    "stream.oauth-status.follow",
                    plugin.Object(
                        use=plugin.UseObject("accounts", stream="oauth.status")
                    ),
                ),
            ],
        )
        self.assertEqual(
            d.manifest(),
            "manifest: 1\n"
            "id: com.yoke.calendar\n"
            "protocol: 1\n"
            "needs:\n"
            "  - unit:accounts\n"
            "  - secret:refresh\n"
            "uses:\n"
            "  accounts:\n"
            "    questions:\n"
            "      - oauth.token\n"
            "    streams:\n"
            "      - oauth.status\n"
            "rewrites:\n"
            "  - refresh\n"
            "capabilities:\n"
            "  - name: query.oauth-token.ask\n"
            "    governs:\n"
            "      use:\n"
            "        need: accounts\n"
            "        query: oauth.token\n"
            "  - name: stream.oauth-status.follow\n"
            "    governs:\n"
            "      use:\n"
            "        need: accounts\n"
            "        stream: oauth.status\n",
        )
        plain = station().manifest()
        for key in ("uses:", "rewrites:", "use:"):
            self.assertNotIn(key, plain)

    # std: yoke-sdk-python:the-plugin-library.21
    async def test_a_question_surfaces_who_asked_its_deadline_and_its_chain(self):
        await self.bench(accepted())
        unit = await self.start()
        await self.opened()
        chain = "0123456789abcdef0123456789abcdef"
        await self.send(
            message_id="c-1",
            query=families_pb2.Query(
                question=families_pb2.Query.Question(
                    type="head-status",
                    payload=b"p",
                    asker="unit:archive",
                    deadline=1_795_000_000_123,
                    chain=chain,
                )
            ),
        )
        question = await asyncio.wait_for(unit.next(), 2)
        self.assertEqual(
            (
                question.id,
                question.asker,
                round(question.deadline * 1000),
                question.chain,
            ),
            ("c-1", "unit:archive", 1_795_000_000_123, chain),
        )
        await unit.answer(question, b"42")
        answered = await self.received(lambda e: payload(e) == "query")
        self.assertEqual(answered.correlation_id, "c-1")

    # std: yoke-sdk-python:the-plugin-library.22
    def test_a_secret_the_unit_rewrites_is_replaced_in_place(self):
        directory = tempfile.mkdtemp(prefix="yks")
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, "value")
        with open(path, "wb") as f:
            f.write(b"first")
        plugin.rewrite(path, b"second")
        with open(path, "rb") as f:
            self.assertEqual(f.read(), b"second")
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        self.assertEqual(os.listdir(directory), ["value"])
        os.chmod(directory, 0o500)
        self.addCleanup(os.chmod, directory, 0o700)
        if os.access(directory, os.W_OK):
            self.skipTest("this account writes a directory whatever its mode")
        with self.assertRaises(OSError):
            plugin.rewrite(path, b"third")
        with open(path, "rb") as f:
            self.assertEqual(f.read(), b"second")

    # std: yoke-sdk-python:the-plugin-library.23
    async def test_a_family_is_declared_and_the_library_says_it_offers_families(self):
        manifest = cameras().manifest()
        self.assertIn(
            "  - id: camera.video\n    max_frame: 4194304\n    family: true\n    instances: 2\n"
            "    label: image/jpeg\n    stops_unwatched: true\n",
            manifest,
        )
        self.assertIn("  - id: camera.audio\n    family: true\ncapabilities:", manifest)
        plain = station().manifest()
        for key in ("family", "instances", "label", "stops_unwatched"):
            self.assertNotIn(key, plain, f"a stream that is no family says {key}")
        await self.bench(cameras_granted())
        await self.start(cameras())
        self.assertTrue(
            self.channel.registrations[0].families,
            "the registration does not say the library offers families",
        )

    # std: yoke-sdk-python:the-plugin-library.24
    async def test_an_offer_is_checked_in_the_cores_order_and_sent(self):
        await self.bench(cameras_granted())
        unit = await self.start(cameras())
        await self.opened()
        first = await unit.offer("camera.video", "usb-1-2")
        self.assertEqual(
            first,
            plugin.Offered(
                "camera.video.usb-1-2", "camera.video", "usb-1-2", 4 << 20, "image/jpeg"
            ),
        )
        for family, key, kw, code in (
            ("camera.still", "usb-1", {}, "scope.undeclared"),
            ("camera.audio", "mic-1", {}, "scope.withheld"),
            ("camera.video", "USB_1", {}, "stream.member.key"),
            ("camera.video", "usb-1-2", {}, "stream.member.offered"),
            (
                "camera.video",
                "usb-2",
                {"max_frame": (4 << 20) + 1},
                "stream.member.max_frame",
            ),
            ("camera.video", "usb-2", {"label": "image\tjpeg"}, "stream.member.label"),
        ):
            with self.assertRaises(
                base.Refusal, msg=f"offering {family}.{key}"
            ) as refused:
                await unit.offer(family, key, **kw)
            self.assertEqual(refused.exception.code, code, f"offering {family}.{key}")
        second = await unit.offer(
            "camera.video", "usb-2", max_frame=1 << 20, label="video/h264"
        )
        self.assertEqual((second.max_frame, second.label), (1 << 20, "video/h264"))
        with self.assertRaises(base.Refusal) as refused:
            await unit.offer("camera.video", "usb-3")
        self.assertEqual(refused.exception.code, "stream.family.full")

        def offers():
            return [
                e.session.stream_offer
                for _, e in self.channel.received
                if payload(e) == "session"
                and e.session.WhichOneof("kind") == "stream_offer"
            ]

        deadline = time.monotonic() + 2
        while len(offers()) < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        sent = offers()
        self.assertEqual(
            [(o.key, o.max_frame, o.label) for o in sent],
            [("usb-1-2", 0, ""), ("usb-2", 1 << 20, "video/h264")],
        )
        self.assertEqual(
            [o.stream for o in unit.offers()],
            ["camera.video.usb-1-2", "camera.video.usb-2"],
        )

    # std: yoke-sdk-python:the-plugin-library.25
    async def test_a_withdrawal_is_sent_and_ends_the_member(self):
        Activate = families_pb2.Control.Activate
        await self.bench(cameras_granted())
        self.listening()
        unit = await self.start(cameras())
        await self.opened()
        await unit.offer("camera.video", "usb-1")
        await self.activate(
            "c-1", "camera.video.usb-1", Activate.TRANSPORT_ORDERED, self.ordered
        )
        await self.acked("c-1")
        await unit.emit("camera.video.usb-1", b"frame")
        await unit.withdraw("camera.video", "usb-1")
        await self.received(
            lambda e: payload(e) == "session"
            and e.session.WhichOneof("kind") == "stream_withdraw"
            and (e.session.stream_withdraw.family, e.session.stream_withdraw.key)
            == ("camera.video", "usb-1")
        )
        with self.assertRaises(base.Refusal) as refused:
            await unit.emit("camera.video.usb-1", b"late")
        self.assertEqual(refused.exception.code, "stream.inactive")
        with self.assertRaises(base.Refusal) as refused:
            await unit.withdraw("camera.video", "usb-1")
        self.assertEqual(refused.exception.code, "stream.member.unknown")
        self.assertEqual(unit.offers(), [])
        await unit.offer("camera.video", "usb-1")


def cameras():
    """A Plugin with a family of two members, labelled, that stops unwatched, and a family it is not
    granted."""
    return plugin.Declaration(
        id="com.yoke.station.acquire",
        streams=[
            plugin.Stream(
                "camera.video",
                family=True,
                instances=2,
                max_frame=4 << 20,
                label="image/jpeg",
                stops_unwatched=True,
            ),
            plugin.Stream("camera.audio", family=True),
        ],
        capabilities=[
            plugin.Capability(
                "stream.video.publish", plugin.Object(stream="camera.video")
            ),
            plugin.Capability(
                "stream.audio.publish", plugin.Object(stream="camera.audio")
            ),
        ],
    )


def cameras_granted():
    """An acceptance granting ``camera.video`` alone."""
    a = accepted()
    a.granted.CopyFrom(
        register_pb2.Surface(
            capabilities=["stream.video.publish"], streams=["camera.video"]
        )
    )
    return a


if __name__ == "__main__":
    unittest.main()
