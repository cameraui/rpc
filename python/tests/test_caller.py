from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from test_drain import DrainNC, answers, make_client, until

from camera_ui_rpc import (
    CALLER_ACCESS_HEADER,
    CALLER_CONN_HEADER,
    CALLER_ROLE_HEADER,
    CALLER_USER_HEADER,
    RPCCaller,
    RPCException,
    caller,
    caller_is_viewer,
)
from camera_ui_rpc.codec import decode, encode

VIEWER = (CALLER_ROLE_HEADER, "viewer")


def header_block(*lines: tuple[str, str]) -> bytes:
    return b"NATS/1.0\r\n" + b"".join(f"{key}: {value}\r\n".encode() for key, value in lines) + b"\r\n"


async def viewer(*_args: Any) -> bool:
    await asyncio.sleep(0)
    return caller_is_viewer()


def sync_viewer() -> bool:
    return caller_is_viewer()


def stream_viewer() -> Iterator[bool]:
    yield caller_is_viewer()


async def send(nc: DrainNC, subject: str, body: bytes, headers: bytes = b"") -> None:
    namespace = subject.rsplit(".", 1)[0] + ".>"
    sid = next(s._id for s in nc._subs.values() if s._subject in (subject, namespace))
    await nc._process_msg(sid, subject.encode(), b"", body, headers)


async def ask(nc: DrainNC, subject: str, seq: int, headers: bytes = b"") -> None:
    await send(nc, subject, encode({"id": f"req.{seq}", "method": "call", "params": []}), headers)


@pytest.mark.parametrize(
    "options",
    [{}, {"namespace_subscription": True}, {"drop_expired": True}],
    ids=["per method", "namespace", "drop expired"],
)
def test_a_handler_sees_a_viewer_caller(options: dict[str, Any]) -> None:
    async def run() -> None:
        client, nc = make_client()
        await client.register_handler("who", {"viewer": viewer, "sync": sync_viewer}, **options)
        await ask(nc, "rpc.who.viewer", 0)
        await ask(nc, "rpc.who.viewer", 1, header_block(VIEWER))
        await ask(nc, "rpc.who.viewer", 2, header_block((CALLER_ROLE_HEADER, "admin"), VIEWER))
        await ask(nc, "rpc.who.sync", 3, header_block(VIEWER))
        await until(lambda: len(answers(nc)) == 4)
        assert answers(nc) == {"req.0": False, "req.1": True, "req.2": True, "req.3": True}

    asyncio.run(run())


@pytest.mark.parametrize("namespace_subscription", [False, True])
def test_a_chunked_request_keeps_its_viewer_caller(namespace_subscription: bool) -> None:
    async def run() -> None:
        client, nc = make_client()
        await client.register_handler(
            "who", {"viewer": viewer}, namespace_subscription=namespace_subscription
        )
        body = encode({"id": "req.0", "method": "call", "params": ["x" * 64]})
        step = 16
        header = {
            "type": "chunked",
            "transferId": "t1",
            "totalChunks": -(-len(body) // step),
            "totalSize": len(body),
            "chunkSize": step,
        }
        chunked = (("x-chunked-transfer", "header"), ("x-chunk-id", "t1"), VIEWER)
        await send(nc, "rpc.who.viewer", encode(header), header_block(*chunked))
        for index, start in enumerate(range(0, len(body), step)):
            lines = (("x-chunked-transfer", "chunk"), ("x-chunk-id", "t1"), ("x-chunk-index", str(index)))
            await send(nc, "rpc.who.viewer", body[start : start + step], header_block(*lines))
        await until(lambda: "req.0" in answers(nc))
        assert answers(nc) == {"req.0": True}

    asyncio.run(run())


def test_a_sync_stream_handler_sees_its_viewer_caller() -> None:
    async def run() -> None:
        client, nc = make_client()
        await client.register_handler("who", {"stream": stream_viewer})
        body = encode(
            {"id": "s.1", "method": "call", "params": {"__stream": True, "__streamSubject": "stream.s.1"}}
        )
        await send(nc, "rpc.who.stream", body, header_block(VIEWER))
        await until(lambda: any(p["subject"] == "stream.s.1" for p in nc.published))
        first = decode(next(p["data"] for p in nc.published if p["subject"] == "stream.s.1"))
        assert first == {"id": "s.1", "type": "data", "data": True}

    asyncio.run(run())


def test_a_pull_handler_sees_its_viewer_caller_on_every_step() -> None:
    async def run() -> None:
        client, nc = make_client()

        async def pull_viewer() -> AsyncIterator[bool]:
            yield caller_is_viewer()
            yield caller_is_viewer()

        await client.register_handler("who", {"pull": pull_viewer})
        body = encode(
            {
                "id": "p1",
                "method": "call",
                "params": [{"__pullIterator": True, "__iteratorId": "p1", "args": []}],
            }
        )
        await send(nc, "rpc.who.pull", body, header_block(VIEWER))
        await until(lambda: any(p["subject"] == "rpc.reply.p1" for p in nc.published))
        responses = "_rpc.iterator.p1.response"
        for step in (1, 2):
            await send(nc, "_rpc.iterator.p1.request", encode({"id": "p1", "type": "next"}))
            await until(lambda: sum(p["subject"] == responses for p in nc.published) == step)
        values = [decode(p["data"])["value"] for p in nc.published if p["subject"] == responses]
        assert values == [True, True]

    asyncio.run(run())


def test_a_handler_registered_during_a_viewer_call_tells_the_next_caller_apart() -> None:
    async def run() -> None:
        client, nc = make_client()

        async def register() -> bool:
            await client.register_handler("late", {"viewer": viewer})
            return caller_is_viewer()

        await client.register_handler("who", {"register": register})
        await ask(nc, "rpc.who.register", 0, header_block(VIEWER))
        await until(lambda: len(answers(nc)) == 1)
        await ask(nc, "rpc.late.viewer", 1)
        await until(lambda: len(answers(nc)) == 2)
        assert answers(nc) == {"req.0": True, "req.1": False}

    asyncio.run(run())


def test_outside_a_handler_there_is_no_viewer() -> None:
    assert caller_is_viewer() is False


async def pull_viewer() -> AsyncIterator[int]:
    yield 1


async def watch_viewer(_callback: Any) -> None:
    return None


ON_C1 = header_block(VIEWER, (CALLER_CONN_HEADER, "c1"))


def served(request: dict[str, Any], headers: bytes = ON_C1) -> list[str]:
    async def run() -> list[str]:
        client, nc = make_client()
        handlers = {"viewer": viewer, "pull": pull_viewer, "watch": watch_viewer}
        await client.register_handler("who", handlers, namespace_subscription=True)
        await send(nc, f"rpc.who.{request.pop('method')}", encode({**request, "method": "call"}), headers)
        await asyncio.sleep(0.05)
        return [p["subject"] for p in nc.published]

    return asyncio.run(run())


@pytest.mark.parametrize(
    ("request_", "reply"),
    [
        ({"id": "c1.1", "method": "viewer", "params": []}, "rpc.reply.c1.1"),
        (
            {
                "id": "c1.2",
                "method": "pull",
                "params": [{"__pullIterator": True, "__iteratorId": "c1.2", "args": []}],
            },
            "rpc.reply.c1.2",
        ),
        (
            {
                "id": "c1.3",
                "method": "watch",
                "params": {"__callback": True, "__callbackSubject": "rpc.cb.c1.3", "args": []},
            },
            "rpc.reply.c1.3",
        ),
        (
            {
                "id": "c1.4",
                "method": "pull",
                "params": {"__stream": True, "__streamSubject": "stream.x.c1.4", "args": []},
            },
            "stream.x.c1.4",
        ),
    ],
    ids=["call", "pull", "callback", "stream"],
)
def test_a_viewer_call_is_answered_under_its_own_connection(request_: dict[str, Any], reply: str) -> None:
    assert reply in served(request_)


@pytest.mark.parametrize(
    "request_",
    [
        {"id": "c2.1", "method": "viewer", "params": []},
        {"id": "c1.>", "method": "viewer", "params": []},
        {"id": "c2.1", "method": "missing", "params": []},
        {
            "id": "c1.2",
            "method": "pull",
            "params": [{"__pullIterator": True, "__iteratorId": "c2.2", "args": []}],
        },
        {
            "id": "c1.3",
            "method": "watch",
            "params": {"__callback": True, "__callbackSubject": "rpc.cb.c2.3", "args": []},
        },
        {
            "id": "c1.4",
            "method": "viewer",
            "params": {"__stream": True, "__streamSubject": "stream.x.c2.4", "args": []},
        },
        {
            "id": "c1.4",
            "method": "viewer",
            "params": {"__stream": True, "__streamSubject": "stream.x.c1.5", "args": []},
        },
        {"method": "viewer", "params": {"__stream": True, "__streamSubject": "stream.x.c1.4", "args": []}},
        {
            "id": "c1.4",
            "method": "watch",
            "params": {
                "__callback": True,
                "__streamSubject": "stream.x.c1.4",
                "__callbackSubject": "rpc.cb.c2.3",
                "args": [],
            },
        },
        {
            "id": "c1.4",
            "method": "pull",
            "params": [
                {
                    "__pullIterator": True,
                    "__streamSubject": "stream.x.c1.4",
                    "__iteratorId": "c2.2",
                    "args": [],
                }
            ],
        },
    ],
    ids=[
        "foreign id",
        "wildcard id",
        "unknown method",
        "foreign iterator",
        "foreign callback",
        "foreign stream",
        "stream of another call",
        "stream without an id",
        "own stream subject on a foreign callback",
        "own stream subject on a foreign iterator",
    ],
)
def test_a_viewer_call_bound_to_another_connection_is_dropped(request_: dict[str, Any]) -> None:
    assert served(request_) == []


def test_a_viewer_call_from_a_proxy_without_the_connection_is_served() -> None:
    assert "rpc.reply.c2.1" in served({"id": "c2.1", "method": "viewer", "params": []}, header_block(VIEWER))


USER = header_block(VIEWER, (CALLER_USER_HEADER, "u1"), (CALLER_ACCESS_HEADER, "h1"))
USER_CALLER = RPCCaller(True, "u1", "h1")

KINDS = {
    "call": ("call", ["cam1"], "rpc.reply.r1"),
    "sync call": ("plain", ["cam1"], "rpc.reply.r1"),
    "pull": ("items", [{"__pullIterator": True, "args": ["cam1"]}], "rpc.reply.r1"),
    "callback": (
        "watch",
        [{"__callback": True, "__callbackSubject": "rpc.cb.r1", "args": ["cam1"]}],
        "rpc.reply.r1",
    ),
    "pull callback": (
        "frames",
        [{"__pullCallback": True, "__callbackSubject": "_rpc.cb.r1", "args": ["cam1"]}],
        "rpc.reply.r1",
    ),
    "stream": (
        "items",
        {"__stream": True, "__streamSubject": "stream.r1", "args": ["cam1"]},
        "stream.r1",
    ),
}


class Who:
    def __init__(self) -> None:
        self.seen: list[RPCCaller | None] = []

    def handlers(self) -> dict[str, Any]:
        async def call(_camera_id: str) -> str:
            await asyncio.sleep(0)
            self.seen.append(caller())
            return "ran"

        def plain(_camera_id: str) -> str:
            self.seen.append(caller())
            return "ran"

        async def items(_camera_id: str) -> AsyncIterator[int]:
            self.seen.append(caller())
            yield 1

        async def watch(_camera_id: str, _callback: Any) -> Any:
            self.seen.append(caller())
            return None

        async def frames(_camera_id: str, _callbacks: Any) -> AsyncIterator[None]:
            self.seen.append(caller())
            yield

        return {"call": call, "plain": plain, "items": items, "watch": watch, "frames": frames}


async def answer(nc: DrainNC, kind: str, headers: bytes = b"") -> dict[str, Any]:
    method, params, reply = KINDS[kind]
    await send(nc, f"rpc.who.{method}", encode({"id": "r1", "method": "call", "params": params}), headers)
    await until(lambda: any(p["subject"] == reply for p in nc.published))
    return decode(next(p["data"] for p in nc.published if p["subject"] == reply))


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        (b"", None),
        (header_block((CALLER_ACCESS_HEADER, "h1")), None),
        (header_block((CALLER_USER_HEADER, "u1")), RPCCaller(False, "u1")),
        (USER, USER_CALLER),
        (header_block(VIEWER), RPCCaller(True)),
        (
            header_block(
                (CALLER_ROLE_HEADER, "admin"),
                (CALLER_USER_HEADER, "boss"),
                (CALLER_ACCESS_HEADER, "all"),
                VIEWER,
                (CALLER_USER_HEADER, "u1"),
                (CALLER_ACCESS_HEADER, "h1"),
            ),
            USER_CALLER,
        ),
    ],
    ids=[
        "server",
        "access without a user",
        "admin",
        "viewer",
        "viewer of an old server",
        "forged",
    ],
)
def test_the_caller_of_a_call(headers: bytes, expected: RPCCaller | None) -> None:
    async def run() -> None:
        client, nc = make_client()
        who = Who()
        await client.register_handler("who", who.handlers())
        await answer(nc, "call", headers)
        assert who.seen == [expected]

    asyncio.run(run())


def test_two_calls_at_once_keep_their_callers() -> None:
    async def run() -> None:
        client, nc = make_client()
        who = Who()
        await client.register_handler("who", who.handlers(), concurrency={"call": 2})
        body = encode({"id": "r1", "method": "call", "params": ["cam1"]})
        await asyncio.gather(
            *(send(nc, "rpc.who.call", body, header_block(VIEWER, (CALLER_USER_HEADER, u))) for u in "ab")
        )
        await until(lambda: len(who.seen) == 2)
        assert sorted(str(c.user_id) for c in who.seen if c) == ["a", "b"]

    asyncio.run(run())


@pytest.mark.parametrize("slow", [False, True], ids=["at once", "slow"])
@pytest.mark.parametrize("allowed", [True, False], ids=["allowed", "refused"])
@pytest.mark.parametrize(
    "options",
    [{}, {"namespace_subscription": True}, {"drop_expired": True}, {"concurrency": {"call": 2}}],
    ids=["per method", "namespace", "drop expired", "concurrent"],
)
@pytest.mark.parametrize("kind", KINDS)
def test_authorize_decides_before_the_method_runs(
    kind: str, options: dict[str, Any], allowed: bool, slow: bool
) -> None:
    async def run() -> None:
        client, nc = make_client()
        who = Who()
        asked: list[tuple[str, Any, RPCCaller]] = []

        def decide(method: str, args: list[Any], current: RPCCaller) -> None:
            asked.append((method, args[0], current))
            if not allowed:
                raise RPCException("FORBIDDEN", "no")

        async def decide_late(method: str, args: list[Any], current: RPCCaller) -> None:
            await asyncio.sleep(0.001)
            decide(method, args, current)

        authorize = decide_late if slow else decide
        await client.register_handler("who", who.handlers(), authorize=authorize, **options)
        response = await answer(nc, kind, USER)
        assert asked == [(KINDS[kind][0], "cam1", USER_CALLER)]
        if allowed:
            assert response.get("error") is None
            if kind in ("call", "sync call", "callback"):
                assert who.seen == [USER_CALLER]
        else:
            assert response["error"]["code"] == "FORBIDDEN"
            assert who.seen == []

    asyncio.run(run())


@pytest.mark.parametrize("args", [{"cam2": None, 0: "cam1"}, "cam1"], ids=["map", "text"])
@pytest.mark.parametrize("kind", ["pull", "callback", "pull callback", "stream"])
def test_a_session_needs_a_list_of_arguments(kind: str, args: Any) -> None:
    async def run() -> None:
        client, nc = make_client()
        who = Who()
        asked: list[Any] = []
        await client.register_handler("who", who.handlers(), authorize=lambda *call: asked.append(call))

        method, params, reply = KINDS[kind]
        setup = {**(params[0] if isinstance(params, list) else params), "args": args}
        body = encode(
            {"id": "r1", "method": "call", "params": [setup] if isinstance(params, list) else setup}
        )
        await send(nc, f"rpc.who.{method}", body, USER)
        await until(lambda: any(p["subject"] == reply for p in nc.published))
        response = decode(next(p["data"] for p in nc.published if p["subject"] == reply))
        assert response["error"]["code"] == "INVALID_PARAMS"
        assert asked == []
        assert who.seen == []

    asyncio.run(run())


def test_authorize_is_not_asked_for_the_server() -> None:
    async def run() -> None:
        client, nc = make_client()

        def refuse(*_args: Any) -> None:
            raise RPCException("FORBIDDEN", "no")

        await client.register_handler("who", Who().handlers(), authorize=refuse)
        assert (await answer(nc, "call"))["result"] == "ran"

    asyncio.run(run())
