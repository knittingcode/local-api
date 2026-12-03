"""Test real HTTP, owner CLI, and Unix IPC in a disposable XDG home."""

import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


def wait_for(predicate, seconds=15):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        try:
            result = predicate()
            if result:
                return result
        except (ConnectionError, http.client.HTTPException, subprocess.CalledProcessError):
            pass
        time.sleep(0.05)
    raise AssertionError(f"condition not met: {predicate.__name__}")


def run(binary, sdk, root):
    bundle = root / "example"
    subprocess.run(["python3", sdk / "examples/example/build.py", bundle], check=True)
    env = os.environ | {
        "XDG_CONFIG_HOME": str(root / "config"),
        "XDG_DATA_HOME": str(root / "data"),
        "XDG_RUNTIME_DIR": str(root / "run"),
        "LOCAL_API_TIMEOUT_MS": "600",
    }

    Path(env["XDG_RUNTIME_DIR"]).mkdir(mode=0o700)

    def cli(*args, check=True):
        return subprocess.run([binary, *args], env=env, check=check, capture_output=True, text=True)

    def state(plugin):
        return json.loads(cli("plugins", "inspect", plugin).stdout)

    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]

    def request(method, path, credential=None, *, extra=None, body=None, stream=False):
        headers = {} if extra is None else dict(extra)
        if credential:
            headers["Authorization"] = f"Bearer {credential}"
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request(method, path, body=body, headers=headers)
        response = conn.getresponse()
        if stream:
            return conn, response
        try:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
        finally:
            conn.close()

    def install(path, *scopes):
        flags = [flag for scope in scopes for flag in ("--scope", scope)]
        return cli("plugins", "install", path, "--alias", *flags)

    def specialized(plugin):
        target = root / plugin
        shutil.copytree(bundle, target)
        manifest = json.loads((target / "plugin.json").read_bytes())
        manifest["pluginId"] = plugin
        contract = json.loads((target / "openapi.json").read_bytes())
        hello = contract["paths"]["/hello"]["get"]
        contract["paths"] = {"/hello": {"get": hello}}
        message = hello["responses"]["200"]["content"]
        for path, method, operation in (
            ("/write", "post", "write"), ("/slow", "get", "slow"),
            ("/cancelled", "get", "cancelled"),
        ):
            spec = {"operationId": operation, "x-local-api-scope": "example.read"}
            content = message if operation != "cancelled" else {"application/json": {
                "schema": {"type": "object", "required": ["count"], "properties": {"count": {"type": "integer"}}},
            }}
            spec["responses"] = {"200": {"description": "response", "content": content}}
            if method == "post":
                spec["requestBody"] = {"required": True, "content": message}
            contract["paths"][path] = {method: spec}
        data = json.dumps(contract).encode()
        manifest["contract"]["sha256"] = hashlib.sha256(data).hexdigest()
        (target / "openapi.json").write_bytes(data)
        (target / "plugin.json").write_text(json.dumps(manifest), encoding="utf-8")
        shutil.copyfile(Path(__file__).with_name("fixture_worker.py"), target / "bin/example")
        return target

    log = root / "engine.log"

    def start_engine():
        with log.open("a") as output:
            return subprocess.Popen(
                [binary, "serve", "--port", str(port)], env=env, stdout=output, stderr=output
            )

    def stop_engine(engine):
        if engine.poll() is None:
            engine.terminate()
            try:
                engine.wait(timeout=8)
            except subprocess.TimeoutExpired:
                engine.kill()
                engine.wait()
                raise
        assert engine.returncode == 0, "engine exited unexpectedly"

    engine = start_engine()
    try:
        assert wait_for(lambda: request("GET", "/health")) == (200, {"status": "ok"})
        assert json.loads(cli("status").stdout)["plugins"] == []
        cli("doctor")
        credentials = Path(env["XDG_CONFIG_HOME"]) / "local-api"
        read = (credentials / "read.token").read_text()
        write = (credentials / "write.token").read_text()
        assert request("GET", "/api/v1/plugins")[0] == 401
        assert request("GET", "/api/v1/plugins", "0" * 64)[0] == 401
        assert request("GET", "/api/v1/plugins", read) == (200, [])
        assert request("GET", "/health", extra={"Host": "localhost"})[0] == 400
        assert request("GET", "/health", extra={"Origin": "https://example.test"})[0] == 400
        assert request("GET", "/health", extra={"Sec-Fetch-Site": "cross-site"})[0] == 400
        assert request("GET", "/example/hello", read)[0] == 404

        invalid = root / "invalid"
        shutil.copytree(bundle, invalid)
        manifest = json.loads((invalid / "plugin.json").read_bytes())
        manifest["manifestVersion"] = 2
        (invalid / "plugin.json").write_text(json.dumps(manifest), encoding="utf-8")
        assert cli("plugins", "install", invalid, check=False).returncode != 0

        install(bundle, "example.read")
        # A successful install must be visible to the next owner CLI request.
        assert state("example")["approvedScopes"] == ["example.read"]
        assert [entry["id"] for entry in json.loads(cli("plugins", "list").stdout)] == ["example"]
        wait_for(lambda: state("example")["state"] == "ready")
        assert request("GET", "/api/v1/events?topic=example%2Fgreeting.sent.v1", read)[0] == 403
        assert request("GET", "/example/hello", read)[0] == 200
        install(bundle, "example.read", "example.events")
        wait_for(lambda: "example.events" in state("example")["approvedScopes"]
                 and state("example")["state"] == "ready")
        assert request("GET", "/api/v1/system/status", read)[0] == 200
        assert request("GET", "/api/v1/plugins/example", read)[1]["mount"] == "/api/v1/plugins/example"
        assert request("GET", "/example/status", read) == (200, {"status": "ready"})
        assert request("GET", "/example/echo/test", read) == (200, {"value": "test"})
        assert request("GET", "/example/echo/" + "a" * 129, read)[0] == 400
        assert request("GET", "/example/echo/%2f", read)[0] == 400
        assert request("GET", "/example/echo/test?unknown=1", read)[0] == 400
        assert request("GET", "/api/v1/plugins/example/hello", read)[0] == 200

        event_url = "/api/v1/events?topic=example%2Fgreeting.sent.v1"
        assert request("GET", event_url)[0] == 401
        assert request("GET", event_url, read, extra={"Last-Event-ID": "1"})[0] == 400
        conn, events = request("GET", event_url, read, stream=True)
        try:
            assert events.status == 200
            assert events.getheader("Content-Type").startswith("text/event-stream")
            assert request("GET", "/example/hello", read) == (200, {"message": "Hello from Local API"})
            event_text = b""
            while b"data:" not in event_text:
                line = events.readline()
                assert line, "SSE ended before the greeting"
                event_text += line
            assert b"event: example/greeting.sent.v1" in event_text
            assert b"Hello from Local API" in event_text

            launches = state("example")["launches"]
            children = set()
            for file in Path(f"/proc/{engine.pid}/task").glob("*/children"):
                children.update(map(int, file.read_text().split()))
            assert len(children) == 1, children
            os.kill(children.pop(), signal.SIGKILL)
            assert b"data:" not in events.read()
            wait_for(lambda: state("example")["launches"] > launches and state("example")["state"] == "ready")
            assert request("GET", "/example/status", read)[0] == 200
        finally:
            conn.close()

        cli("plugins", "disable", "example")
        assert state("example")["state"] == "disabled"
        assert request("GET", "/example/status", read)[0] == 503
        cli("plugins", "enable", "example")
        assert state("example")["enabled"] is True
        wait_for(lambda: state("example")["state"] == "ready")

        for plugin, phase in (("bad-id", "registration_denied"), ("bad-version", "incompatible")):
            install(specialized(plugin), "example.read")
            wait_for(lambda: state(plugin)["state"] == phase)
            assert request("GET", f"/{plugin}/hello", read)[0] == 503

        install(specialized("faults"), "example.read")
        wait_for(lambda: state("faults")["state"] == "ready")
        json_media = {"Content-Type": "application/json"}
        body = '{"message":"test"}'
        assert request("POST", "/faults/write", read, extra=json_media, body=body)[0] == 403
        assert request("POST", "/faults/write", write, body=body)[0] == 415
        assert request("POST", "/faults/write", write, extra=json_media, body="{}")[0] == 400
        assert request("POST", "/faults/write", write, extra=json_media, body=body) == (200, {"message": "test"})
        assert request("GET", "/faults/slow", read)[0] == 504
        wait_for(lambda: request("GET", "/faults/cancelled", read) == (200, {"count": 1}))
        assert request("GET", "/faults/hello", read)[0] == 502

        install(specialized("bad-event"), "example.read", "example.events")
        wait_for(lambda: state("bad-event")["state"] == "ready")
        conn, events = request("GET", "/api/v1/events?topic=bad-event%2Fgreeting.sent.v1", read, stream=True)
        try:
            assert events.status == 200
            assert request("GET", "/bad-event/hello", read)[0] == 502
            assert b"invalid" not in events.read()
            assert request("GET", "/example/status", read)[0] == 200
        finally:
            conn.close()
        shutil.rmtree(bundle)
        stop_engine(engine)
        engine = start_engine()
        assert wait_for(lambda: request("GET", "/health")) == (200, {"status": "ok"})
        wait_for(lambda: state("example")["state"] == "ready")
        assert request("GET", "/example/echo/test", read) == (200, {"value": "test"})
    except Exception:
        print(log.read_text(), file=sys.stderr)
        raise
    finally:
        stop_engine(engine)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="local-api-test-") as directory:
        run(Path(sys.argv[1]), Path(sys.argv[2]), Path(directory))
