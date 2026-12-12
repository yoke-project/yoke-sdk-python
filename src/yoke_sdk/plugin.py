"""The library a Plugin unit is written with.

One declaration is both the Manifest the library generates and the surface its registration claims,
so the two cannot be written apart. Starting a unit performs the first acts in their order: read the
environment, bind the unit's own socket, register, open the Session — and then beats on the terms the
Core assigned, repeating the author's last health report. Everything the Session brings is surfaced,
its end included: a Session that ends ends the incarnation, and the library never reconnects, never
retries an admission, never polls, never creates a stream's transport and never chooses a severity or
a grade.
"""

import asyncio
import dataclasses
import enum
import json
import os
import re
import socket
import struct
import threading
import time

from yoke.plugin.v1 import (
    families_pb2,
    register_pb2,
    register_pb2_grpc,
    session_pb2_grpc,
)

from yoke_sdk import __version__, _ring
from yoke_sdk.base import (
    PLUGIN_CONTRACT,
    Envelopes,
    Misuse,
    Refusal,
    TransportError,
    dial,
    environment,
    refusal_of,
)

# What this library says it is, at admission.
SDK_LINE = "yoke-sdk-python " + __version__


@dataclasses.dataclass
class Stream:
    """A stream the Plugin may publish, and what its data tolerates."""

    id: str
    tolerates_loss: bool = False
    tolerates_reorder: bool = False
    max_frame: int = 0
    """The largest payload the stream emits, in bytes; zero is the Core's default, 1 MiB."""
    family: bool = False
    """Makes the stream a kind rather than a stream: its members, ``<id>.<key>``, are offered while the
    unit runs, with :meth:`Unit.offer`, and each is started and emitted on as any stream."""
    instances: int = 0
    """How many members a family may have offered at once; zero is the Core's default, 8."""
    label: str = ""
    """What the data is, as a media type: printable ASCII, at most 64 bytes. The Core carries it to
    clients and never reads it."""
    stops_unwatched: bool = False
    """Has the Core stop the stream, or a family's member, when it flows with nobody receiving it."""


@dataclasses.dataclass(frozen=True)
class Offered:
    """A member of a family the unit offered: ``stream`` is ``<family>.<key>``, the name it is started
    and emitted on by."""

    stream: str
    family: str
    key: str
    max_frame: int
    label: str


_KEY_WIDTH = 16
_LABEL_CEILING = 64
_KEY = re.compile(r"[a-z0-9-]{1,%d}" % _KEY_WIDTH)


def _label_ok(label):
    return len(label) <= _LABEL_CEILING and all(0x20 <= ord(c) <= 0x7E for c in label)


@dataclasses.dataclass
class Use:
    """What a Plugin uses of one ``unit`` need: questions it asks and streams it follows, in the bound
    unit's vocabulary. There are no commands: a unit never instructs another."""

    questions: list = dataclasses.field(default_factory=list)
    streams: list = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class UseObject:
    """A question or a stream a Plugin uses through a ``unit`` need: set ``query`` or ``stream``."""

    need: str
    query: str | None = None
    stream: str | None = None


@dataclasses.dataclass
class Object:
    """The one thing a capability governs: set exactly one field."""

    stream: str | None = None
    command: str | None = None
    query: str | None = None
    occurrence: str | None = None
    surface: str | None = None
    use: UseObject | None = None
    """A question or a stream of a ``unit`` need, named in the declaration's ``uses``."""


@dataclasses.dataclass
class Capability:
    """What an operator may grant, governing exactly one object."""

    name: str
    governs: Object


def _scalar(value):
    """A value as YAML writes it: plain where it is an identifier, quoted otherwise."""
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]*", value):
        return value
    return json.dumps(value)


@dataclasses.dataclass
class Declaration:
    """What a Plugin says about itself: what is true of the binary wherever it runs."""

    id: str
    needs: list = dataclasses.field(default_factory=list)
    streams: list = dataclasses.field(default_factory=list)
    commands: list = dataclasses.field(default_factory=list)
    queries: list = dataclasses.field(default_factory=list)
    occurrences: list = dataclasses.field(default_factory=list)
    capabilities: list = dataclasses.field(default_factory=list)
    uses: dict = dataclasses.field(default_factory=dict)
    """For each ``unit`` need, the Use the Plugin makes of the unit bound to it."""
    rewrites: list = dataclasses.field(default_factory=list)
    """The ``secret`` needs whose value the unit replaces itself, with ``rewrite``."""

    def manifest(self):
        """The document the declaration generates."""
        lines = [
            "manifest: 1",
            f"id: {_scalar(self.id)}",
            f"protocol: {PLUGIN_CONTRACT}",
        ]
        if self.needs:
            lines.append("needs:")
            lines += [f"  - {_scalar(n)}" for n in self.needs]
        if self.streams:
            lines.append("streams:")
            for s in self.streams:
                lines.append(f"  - id: {_scalar(s.id)}")
                if s.tolerates_loss:
                    lines.append("    tolerates_loss: true")
                if s.tolerates_reorder:
                    lines.append("    tolerates_reorder: true")
                if s.max_frame:
                    lines.append(f"    max_frame: {s.max_frame}")
                if s.family:
                    lines.append("    family: true")
                if s.instances:
                    lines.append(f"    instances: {s.instances}")
                if s.label:
                    lines.append(f"    label: {_scalar(s.label)}")
                if s.stops_unwatched:
                    lines.append("    stops_unwatched: true")
        for key, ids in (
            ("commands", self.commands),
            ("queries", self.queries),
            ("occurrences", self.occurrences),
        ):
            if ids:
                lines.append(f"{key}:")
                lines += [f"  - id: {_scalar(i)}" for i in ids]
        if self.uses:
            lines.append("uses:")
            for need in sorted(self.uses):
                u = self.uses[need]
                lines.append(
                    f"  {_scalar(need)}:" + ("" if u.questions or u.streams else " {}")
                )
                for key, ids in (("questions", u.questions), ("streams", u.streams)):
                    if ids:
                        lines.append(f"    {key}:")
                        lines += [f"      - {_scalar(i)}" for i in ids]
        if self.rewrites:
            lines.append("rewrites:")
            lines += [f"  - {_scalar(n)}" for n in self.rewrites]
        if self.capabilities:
            lines.append("capabilities:")
            for c in self.capabilities:
                lines += [f"  - name: {_scalar(c.name)}", "    governs:"]
                g = c.governs
                if g.use is not None:
                    lines += ["      use:", f"        need: {_scalar(g.use.need)}"]
                    if g.use.query is not None:
                        lines.append(f"        query: {_scalar(g.use.query)}")
                    if g.use.stream is not None:
                        lines.append(f"        stream: {_scalar(g.use.stream)}")
                    continue
                kind, governed = next(
                    (k, v)
                    for k, v in dataclasses.asdict(g).items()
                    if v is not None and k != "use"
                )
                lines.append(f"      {kind}: {_scalar(governed)}")
        return "\n".join(lines) + "\n"

    def _surface(self):
        """What the registration claims: the declaration again, from the same value."""
        return register_pb2.Surface(
            capabilities=[c.name for c in self.capabilities],
            streams=[s.id for s in self.streams],
            commands=self.commands,
            queries=self.queries,
            occurrences=self.occurrences,
        )


@dataclasses.dataclass
class Scope:
    """Five lists: what was granted, or what was withheld."""

    capabilities: list
    streams: list
    commands: list
    queries: list
    occurrences: list

    @classmethod
    def of(cls, surface):
        return cls(
            list(surface.capabilities),
            list(surface.streams),
            list(surface.commands),
            list(surface.queries),
            list(surface.occurrences),
        )


@dataclasses.dataclass
class Admission:
    """What the Core answered."""

    restricted: bool
    granted: Scope
    withheld: Scope  # item by item


@dataclasses.dataclass
class Command:
    """An instruction the Core sent, to be acknowledged."""

    id: str
    type: str
    payload: bytes


@dataclasses.dataclass
class Question:
    """A question the Core asked, to be answered. The Core states who asked, the instant the asker
    stops waiting and the chain the question belongs to; the unit states none of them. A unit asking
    on a need's channel while it answers names ``id`` as the cause."""

    id: str
    type: str
    payload: bytes
    asker: str = ""
    """``unit:<unit>``, ``channel:<name>`` or ``operator:<person>``."""
    deadline: float = 0.0
    """The instant the asker stops waiting, in seconds since the epoch."""
    chain: str = ""
    """The chain's identity, 32 lower-case hex digits."""


@dataclasses.dataclass
class Activated:
    """A stream the unit may now emit on, and where."""

    stream: str
    transport: str
    address: str


@dataclasses.dataclass
class Stopped:
    """A stream the unit may no longer emit on."""

    stream: str


@dataclasses.dataclass
class Refused:
    """An error the Core answered a message with."""

    correlation: str
    error: Refusal


@dataclasses.dataclass
class Ended:
    """The end of the Session: closed by this unit, or revoked by the Core. Nothing follows it."""

    closed: bool
    cause: (
        str | None
    )  # for a revocation: liveness lost, plugin disabled, scope exceeded, protocol failure
    line: str


class Outcome(enum.IntEnum):
    """What became of a command."""

    ACCEPTED = 1
    DONE = 2
    FAILED = 3


class Severity:
    """How routine or alarming an occurrence is, from 0 to 99: the author's statement and nobody
    else's."""

    def __init__(self, value):
        self.value = value

    @classmethod
    def of(cls, n):
        """A severity the author states."""
        return cls(n)


def _words(name, prefix):
    """An enumerator's name as a person reads it: CAUSE_PLUGIN_DISABLED is 'plugin disabled'."""
    return name.removeprefix(prefix).lower().replace("_", " ")


_END = object()


class Unit:
    """A started unit and its Session."""

    def __init__(self, admission, session_id, call, outbound, server, channel):
        self.admission = admission
        self._envelopes = Envelopes(session_id)
        self._call, self._outbound, self._server, self._channel = (
            call,
            outbound,
            server,
            channel,
        )
        self._events = asyncio.Queue()
        self._ended = self._closing = False
        # Each activated stream: its connection, whether it is framed, and the last sequence written.
        self._active = {}
        # The author's last health report, which every beat repeats; none until one.
        self._health = None
        # The declaration's families, by identifier, and the members offered and not withdrawn.
        self._families = {}
        self._offered = {}
        self._tasks = []

    def _send(self, family, message, to=None):
        if self._ended or self._outbound is None:
            raise Refusal("session.revoked", "the Session has ended")
        e = (
            self._envelopes.answer(to, family, message)
            if to
            else self._envelopes.seal(family, message)
        )
        self._outbound.put_nowait(e)

    def _finish(self, end):
        """Ends the Session once: the end is surfaced, nothing follows it, and nothing more is sent."""
        if self._ended:
            return
        self._ended = True
        for flow in self._active.values():
            flow.close()
        self._active.clear()
        if self._outbound is not None:
            self._outbound.put_nowait(_END)
            self._outbound = None
        self._events.put_nowait(end)
        self._events.put_nowait(_END)
        for task in self._tasks:
            if task is not asyncio.current_task():
                task.cancel()
        self._server.close()

    async def _receive(self):
        try:
            async for e in self._call:
                family = e.WhichOneof("payload")
                if family == "session" and e.session.WhichOneof("kind") == "revoked":
                    r = e.session.revoked
                    cause = _words(
                        families_pb2.SessionMessage.Revoked.Cause.Name(r.cause),
                        "CAUSE_",
                    )
                    self._finish(Ended(False, cause, r.line))
                    return
                if family == "control":
                    kind = e.control.WhichOneof("kind")
                    if kind == "command":
                        c = e.control.command
                        self._events.put_nowait(
                            Command(e.message_id, c.type, c.payload)
                        )
                    elif kind == "activate":
                        a = e.control.activate
                        transport = _words(
                            families_pb2.Control.Activate.Transport.Name(a.transport),
                            "TRANSPORT_",
                        )
                        try:
                            flow = _connect(a)
                        except OSError as failure:
                            self._send(
                                "ack",
                                families_pb2.Ack(
                                    outcome=families_pb2.Ack.OUTCOME_FAILED,
                                    line=f"the transport of {a.stream} at {a.address} cannot be reached: {failure}",
                                ),
                                to=e.message_id,
                            )
                            continue
                        former = self._active.pop(a.stream, None)
                        if former is not None:
                            former.close()
                        self._active[a.stream] = flow
                        self._send(
                            "ack",
                            families_pb2.Ack(outcome=families_pb2.Ack.OUTCOME_DONE),
                            to=e.message_id,
                        )
                        self._events.put_nowait(
                            Activated(a.stream, transport, a.address)
                        )
                    elif kind == "stop":
                        flow = self._active.pop(e.control.stop.stream, None)
                        if flow is not None:
                            flow.close()
                        self._send(
                            "ack",
                            families_pb2.Ack(outcome=families_pb2.Ack.OUTCOME_DONE),
                            to=e.message_id,
                        )
                        self._events.put_nowait(Stopped(e.control.stop.stream))
                elif family == "query" and e.query.WhichOneof("kind") == "question":
                    q = e.query.question
                    self._events.put_nowait(
                        Question(
                            e.message_id,
                            q.type,
                            q.payload,
                            q.asker,
                            q.deadline / 1000,
                            q.chain,
                        )
                    )
                elif family == "error":
                    self._events.put_nowait(
                        Refused(e.correlation_id, refusal_of(e.error))
                    )
            ended = "the stream ended"
        except Exception as failure:
            ended = str(failure)
        if self._closing:
            self._finish(Ended(True, None, ""))
        else:
            self._finish(
                Ended(False, "liveness lost", "the Session's stream ended: " + ended)
            )

    async def _beat(self, interval):
        # Before the author's first report it sends nothing: a grade is the author's statement, and a
        # unit that never reports loses its liveness as a unit that sends nothing does.
        while not self._ended:
            await asyncio.sleep(interval)
            if self._health is None:
                continue
            try:
                self._send(
                    "health",
                    families_pb2.Health(
                        grade=self._health.grade, line=self._health.line
                    ),
                )
            except Refusal:
                return

    async def next(self):
        """The next thing the Session brings, in order; None once the end has been surfaced. The
        incarnation is then over, and the process should finish."""
        event = await self._events.get()
        if event is _END:
            self._events.put_nowait(_END)
            return None
        return event

    async def close(self):
        """Ends the Session in order: a CLOSE, the unit's own departure."""
        if self._ended or self._closing:
            return
        self._closing = True
        self._send(
            "session",
            families_pb2.SessionMessage(close=families_pb2.SessionMessage.Close()),
        )
        # Nothing more is sent: the Core ends the stream on a CLOSE.
        self._outbound.put_nowait(_END)
        self._outbound = None

        async def depart():
            # If the Core does not end the stream, the departure still is one.
            await asyncio.sleep(2)
            self._finish(Ended(True, None, ""))

        self._tasks.append(asyncio.create_task(depart()))

    async def ack(self, command, outcome, line=""):
        """Says what became of a command, correlated to it."""
        self._send(
            "ack", families_pb2.Ack(outcome=int(outcome), line=line), to=command.id
        )

    async def answer(self, question, payload):
        """Answers a question, correlated to it."""
        self._send(
            "query",
            families_pb2.Query(answer=families_pb2.Query.Answer(payload=payload)),
            to=question.id,
        )

    async def fail(self, about, code, message=""):
        """Says what went wrong with a message the Core sent, correlated to it: a code in the unit's own
        terms and a message for a person. ``about`` is the Command or the Question, or its identity. It
        is the unit's answer, so the exchange closes and whoever asked is refused with the code carried;
        a question failed is not also answered."""
        to = getattr(about, "id", about)
        if not to:
            raise Misuse(
                "a failure answers a message the Core sent, and none was named"
            )
        self._send("error", families_pb2.Error(code=code, message=message), to=to)

    async def report(self, occurrence, severity, line="", detail=b""):
        """Reports an occurrence of a declared class, with the author's severity. With none it is
        refused: the library never states one on the author's behalf."""
        if not isinstance(severity, Severity):
            raise Misuse(
                "an occurrence is reported with the author's severity, and none was stated"
            )
        if not 0 <= severity.value <= 99:
            raise Misuse(
                f"a severity runs from 0 to 99, and {severity.value} is not one"
            )
        self._send(
            "event",
            families_pb2.Event(
                occurrence=occurrence, severity=severity.value, line=line, detail=detail
            ),
        )

    async def health(self, grade, line=""):
        """Reports how well the unit is: a grade from 0 to 99, and a line. The library repeats the last
        report at every beat, and sends no beat before the first: a unit keeps its liveness only once
        its author has reported, so the first report must come within the tolerance the Core assigned.
        """
        if not 0 <= grade <= 99:
            raise Misuse(f"a grade runs from 0 to 99, and {grade} is not one")
        self._health = families_pb2.Health(grade=grade, line=line)
        self._send("health", families_pb2.Health(grade=grade, line=line))

    async def offer(self, family, key, max_frame=0, label=""):
        """Makes a member of one of the unit's families: ``<family>.<key>``, which a client may then
        start, and which is emitted on as any stream once the Core activates it. It is checked here as
        the Core checks it, in the same order, and refused with the Core's code; the Core checks it
        again. ``max_frame`` and ``label`` narrow the family's for this member; zero values keep it.
        """
        member = f"{family}.{key}"
        f = self._families.get(family)
        if f is None:
            raise Refusal("scope.undeclared", f"the Plugin declares no family {family}")
        if family not in self.admission.granted.streams:
            raise Refusal(
                "scope.withheld", f"the family {family} is declared and not granted"
            )
        if not _KEY.fullmatch(key):
            raise Refusal(
                "stream.member.key",
                f"the key {key!r} is not [a-z0-9-], 1 to {_KEY_WIDTH} bytes",
            )
        if member in self._offered:
            raise Refusal(
                "stream.member.offered", f"the member {member} is already offered"
            )
        instances = f.instances or 8
        if sum(1 for o in self._offered.values() if o.family == family) >= instances:
            raise Refusal(
                "stream.family.full",
                f"the family {family} already has its {instances} members",
            )
        largest = f.max_frame or 1 << 20
        if max_frame < 0 or max_frame > largest:
            raise Refusal(
                "stream.member.max_frame",
                f"the member's largest frame, {max_frame} bytes, is above the family's {largest}",
            )
        if not _label_ok(label):
            raise Refusal(
                "stream.member.label",
                f"the label {label!r} is not printable ASCII of at most {_LABEL_CEILING} bytes",
            )
        offered = Offered(member, family, key, max_frame or largest, label or f.label)
        self._send(
            "session",
            families_pb2.SessionMessage(
                stream_offer=families_pb2.SessionMessage.StreamOffer(
                    family=family, key=key, max_frame=max_frame, label=label
                )
            ),
        )
        self._offered[member] = offered
        return offered

    async def withdraw(self, family, key):
        """Ends a member the unit offered: the name no longer exists, whatever flowed on it stops, and an
        emission on it is refused as on any stream not active."""
        member = f"{family}.{key}"
        flow = self._active.pop(member, None)
        if flow is not None:
            flow.close()
        if self._offered.pop(member, None) is None:
            raise Refusal(
                "stream.member.unknown", f"the member {member} is not offered"
            )
        self._send(
            "session",
            families_pb2.SessionMessage(
                stream_withdraw=families_pb2.SessionMessage.StreamWithdraw(
                    family=family, key=key
                )
            ),
        )

    def offers(self):
        """The members the unit has offered and not withdrawn, in the order of their names."""
        return [self._offered[m] for m in sorted(self._offered)]

    async def emit(self, stream, payload):
        """Sends data on a stream, on the transport its activation named: one data envelope per packet
        on the ordered transport, one frame per datagram on the framed one, numbered from 1 within the
        activation. Only the Core creates a stream's transport, so a stream it has not activated has
        nowhere to be written, and the library refuses rather than make one.
        """
        flow = self._active.get(stream)
        if flow is None:
            raise Refusal(
                "stream.inactive", f"the stream {stream} has not been activated"
            )
        with flow.lock:
            flow.sequence += 1
            if flow.ring is not None:
                try:
                    flow.ring.publish(time.time_ns(), payload)
                except ValueError as failure:
                    # Refused as an oversized datagram is on the framed transport: the transport took
                    # nothing.
                    flow.sequence -= 1
                    raise Refusal(
                        "stream.inactive",
                        f"the transport of {stream} took nothing: {failure}",
                    ) from failure
                return
            if flow.framed:
                message = struct.pack("<QQ", flow.sequence, time.time_ns()) + payload
            else:
                message = self._envelopes.seal(
                    "data", families_pb2.Data(sequence=flow.sequence, payload=payload)
                ).SerializeToString()
            try:
                if flow.lengthed:
                    flow.conn.sendall(struct.pack("<I", len(message)) + message)
                else:
                    flow.conn.send(message)
            except OSError as failure:
                raise Refusal(
                    "stream.inactive",
                    f"the transport of {stream} took nothing: {failure}",
                ) from failure


@dataclasses.dataclass
class _Flow:
    """One activated stream: the library's connection to its transport, and the last sequence. On the
    shared ring the connection is held for the stream's life and the frames go into the ring.
    """

    conn: socket.socket
    framed: bool
    sequence: int = 0
    lengthed: bool = False
    """A stream socket: each message is written whole, after its length as a u32 little-endian."""
    ring: _ring.Writer = None
    lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)

    def close(self):
        """Lets the transport go, and the ring's mapping with it, once nothing is being emitted on it."""
        with self.lock:
            self.conn.close()
            if self.ring is not None:
                self.ring.close()
                self.ring = None


def _connect(a):
    """Reaches the transport an activation names, as the Core created it."""
    Activate = families_pb2.Control.Activate
    if a.transport == Activate.TRANSPORT_ORDERED:
        kind, framed = socket.SOCK_SEQPACKET, False
    elif a.transport == Activate.TRANSPORT_FRAMED:
        kind, framed = socket.SOCK_DGRAM, True
    elif a.transport == Activate.TRANSPORT_SHARED_OBJECT:
        return _connect_ring(a)
    elif a.transport in (
        Activate.TRANSPORT_ORDERED_STREAM,
        Activate.TRANSPORT_FRAMED_STREAM,
    ):
        conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            conn.connect(a.address)
        except OSError:
            conn.close()
            raise
        return _Flow(
            conn, a.transport == Activate.TRANSPORT_FRAMED_STREAM, lengthed=True
        )
    else:
        raise OSError(f"the transport {a.transport} is not one this library reaches")
    conn = socket.socket(socket.AF_UNIX, kind)
    try:
        conn.connect(a.address)
    except OSError:
        conn.close()
        raise
    return _Flow(conn, framed)


def _connect_ring(a):
    """Reaches a stream's ring: connects to the socket the activation names and takes the descriptor the
    Core hands the first connection, on one byte."""
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        conn.connect(a.address)
        _, fds, _, _ = socket.recv_fds(conn, 1, 1)
        if len(fds) != 1:
            raise OSError(f"the ring of {a.stream}: no descriptor was handed")
        try:
            ring = _ring.Writer(fds[0])
        except ValueError as failure:
            raise OSError(f"the ring of {a.stream}: {failure}") from failure
        finally:
            for fd in fds:
                os.close(fd)
    except OSError:
        conn.close()
        raise
    return _Flow(conn, False, ring=ring)


async def start(declaration, getenv=os.environ.get):
    """Starts a unit from the environment getenv reads: bind, register, open the Session. A refusal is
    raised with its stage and code, and nothing is tried again."""
    env = environment(getenv)
    # Bind before registering: registered and unreachable is the one order that is wrong.
    try:
        os.remove(env.bind)
    except FileNotFoundError:
        pass
    try:
        server = await asyncio.start_unix_server(
            lambda reader, writer: writer.close(), path=env.bind
        )
    except OSError as failure:
        raise TransportError(
            f"the unit's socket {env.bind} cannot be bound: {failure}"
        ) from failure
    channel = dial(env.socket)
    try:
        response = await register_pb2_grpc.RegisterStub(channel).Register(
            register_pb2.RegisterRequest(
                plugin=env.plugin,
                unit=env.unit,
                token=env.token,
                protocol=PLUGIN_CONTRACT,
                language="python",
                sdk_line=SDK_LINE,
                declared=declaration._surface(),
                # This library offers a family's members, so a Manifest may declare a family.
                families=True,
                # This library writes the shared ring, so a stream of it that tolerates loss may be
                # carried there.
                transports=[
                    families_pb2.Control.Activate.TRANSPORT_SHARED_OBJECT,
                    families_pb2.Control.Activate.TRANSPORT_ORDERED_STREAM,
                    families_pb2.Control.Activate.TRANSPORT_FRAMED_STREAM,
                ],
            )
        )
    except Exception as failure:
        server.close()
        await channel.close()
        raise TransportError(str(failure)) from failure
    if response.outcome == register_pb2.RegisterResponse.OUTCOME_REFUSED:
        server.close()
        await channel.close()
        raise Refusal(
            response.code,
            response.message,
            _words(register_pb2.Stage.Name(response.stage), "STAGE_"),
        )

    outbound = asyncio.Queue()

    async def requests():
        while (e := await outbound.get()) is not _END:
            yield e

    call = session_pb2_grpc.SessionStub(channel).Open(requests())
    unit = Unit(
        Admission(
            response.outcome
            == register_pb2.RegisterResponse.OUTCOME_ACCEPTED_WITH_RESTRICTIONS,
            Scope.of(response.granted),
            Scope.of(response.withheld),
        ),
        response.session_id,
        call,
        outbound,
        server,
        channel,
    )
    unit._families = {s.id: s for s in declaration.streams if s.family}
    # The first envelope is the OPEN, carrying the identity admission issued.
    unit._send(
        "session", families_pb2.SessionMessage(open=families_pb2.SessionMessage.Open())
    )
    unit._tasks.append(asyncio.create_task(unit._receive()))
    interval = response.heartbeat.interval.ToTimedelta().total_seconds()
    if interval > 0:
        unit._tasks.append(asyncio.create_task(unit._beat(interval)))
    return unit


def rewrite(path, value):
    """Replaces the value of a secret the Plugin declares in ``rewrites``, at ``path`` — the value
    ``${bind.<name>}`` resolved to — without a restart: the new value is written beside it as
    ``value.new``, flushed, and renamed over it, so a reader meets the old value or the new one and never
    a part of either. The Core never opens it; the unit reads it again when it next needs it.
    """
    directory = os.path.dirname(path)
    new = os.path.join(directory, "value.new")
    try:
        fd = os.open(new, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, value)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename(new, path)
    except OSError:
        try:
            os.remove(new)
        except OSError:
            pass
        raise
    try:
        d = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(d)
        finally:
            os.close(d)
    except OSError:
        pass
