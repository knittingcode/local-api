#!/usr/bin/python3 -I
"""Scripted wire peer for testing failure paths the SDK prevents."""

import hashlib
import json
from pathlib import Path
import socket
import struct
import sys


def main():
    root = Path(__file__).resolve().parents[1]
    contract = hashlib.sha256((root / "openapi.json").read_bytes()).hexdigest()
    manifest = json.loads((root / "plugin.json").read_bytes())
    plugin = manifest["pluginId"]
    with socket.socket(fileno=3) as ipc, ipc.makefile("rb") as reader:
        def send(**message):
            data = json.dumps(message).encode()
            ipc.sendall(struct.pack(">I", len(data)) + data)

        def receive():
            header = reader.read(4)
            if not header:
                sys.exit(0)
            return json.loads(reader.read(struct.unpack(">I", header)[0]))

        send(type="hello", pluginId="wrong" if plugin == "bad-id" else plugin,
             release="0.1.0", versions=["2.0"] if plugin == "bad-version" else ["1.0"])
        frame = receive()
        if frame["type"] == "fatal":
            return
        session = frame["sessionId"]
        send(type="register", sessionId=session, contractSha256=contract,
             operations=["hello", "write", "slow", "cancelled"], topics=["greeting.sent.v1"])
        assert receive()["type"] == "registered"

        pending = set()
        cancelled = 0
        while True:
            frame = receive()
            kind = frame["type"]
            if kind == "ping":
                send(type="pong", sessionId=session, id=frame["id"])
                continue
            if kind == "cancel":
                if frame["id"] in pending:
                    pending.remove(frame["id"])
                    cancelled += 1
                continue
            if kind != "invoke":
                return
            operation = frame["operationId"]
            if operation == "slow":
                pending.add(frame["id"])
                continue
            if operation == "write":
                body = frame["body"]
            elif operation == "cancelled":
                body = {"count": cancelled}
            elif plugin == "bad-event":
                send(type="publish", sessionId=session, topic="greeting.sent.v1", data={"invalid": True})
                continue
            else:
                body = {"invalid": True}
            send(type="result", sessionId=session, id=frame["id"], status=200, body=body)


if __name__ == "__main__":
    main()
