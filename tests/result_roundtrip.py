"""Exercise the built sidecar over HTTP, including an actual process restart."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

TOKEN = "fixture-workspace-a"
PAYLOAD = b'{"report":"' + b"read-only evidence " * 24 + b'"}\n'


def request(port, path, body=None, token=TOKEN):
    req = Request(f"http://127.0.0.1:{port}{path}",
                  data=json.dumps(body).encode() if body is not None else None,
                  headers={"Content-Type": "application/json", "Authorization": "Bearer " + token})
    try:
        with urlopen(req, timeout=3) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


@contextmanager
def service(binary, results, source, token, grants=()):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with subprocess.Popen([binary, "--mount", f"/inputs=disk:{source}", "serve",
                           "--port", str(port), "--fixed-mounts", "--results-dir", str(results),
                           *(arg for name in grants for arg in ("--allow-command", name))],
                          env={**os.environ, "AGENTVFS_HTTP_TOKEN": token}) as process:
        try:
            deadline = time.monotonic() + 10
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    if request(port, "/healthz")[0] == 200:
                        break
                except URLError:
                    time.sleep(0.05)
            else:
                raise RuntimeError("sidecar failed to listen")
            yield port
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=5)


def run(binary):
    with tempfile.TemporaryDirectory() as tmp:
        source, first, second = [Path(tmp, p) for p in ("source", "a", "b")]
        for folder in (source, first, second):
            folder.mkdir()
        (source / "report.json").write_bytes(PAYLOAD)
        binary_data = bytes(range(256)) * 2
        (source / "buffer").write_bytes(binary_data)
        with service(binary, first, source, TOKEN) as port:
            def call(cmd):
                status, body = request(port, "/execute", {"cmdline": cmd, "result_mode": "file"})
                assert status == 200, (status, body)
                return json.loads(body)

            cmd = "cat /inputs/report.json"
            saved = call(cmd)
            result = saved["result"]
            assert result["bytes"] == len(PAYLOAD) and result["content_type"] == "application/json"
            assert saved["stdout"].encode() == PAYLOAD[:256]
            path = result["path"]
            assert call(cmd)["result"]["path"] != path
            blob = call("cat /inputs/buffer")["result"]
            assert blob["content_type"] == "application/octet-stream"
            before = sorted(first.iterdir())
            assert request(port, "/execute", {"cmdline": "echo overwritten > " + path, "result_mode": "file"})[0] == 422
            assert request(port, "/execute", {"mounts": {"/extra": "ram"}, "cmdline": cmd})[0] == 403
            assert request(port, "/execute", {"cmdline": cmd, "caller": {"tenant": "b"}, "result_mode": "file"})[0] == 403
            assert sorted(first.iterdir()) == before
        with service(binary, first, source, TOKEN, ("cat", "echo", "grep", "wc")) as port:
            cmd = "echo 'a|b'|grep 'a|b'|wc -l"
            status, body = request(port, "/execute", {"cmdline": cmd, "result_mode": "file"})
            assert status == 200 and json.loads(body)["stdout"].strip() == "1", (status, body)
            status, body = request(port, "/execute", {"cmdline": "echo '>'"})
            assert status == 200 and json.loads(body)["stdout"] == ">\n"
            for cmd in ("cp /inputs/report.json /inputs/published",
                        "cat /inputs/missing|cp /inputs/report.json /inputs/published",
                        "echo public>/inputs/published"):
                status, body = request(port, "/execute", {"cmdline": cmd, "result_mode": "file"})
                assert status == 403, (cmd, status, body)
            assert not (source / "published").exists()
            assert request(port, "/execute", {"cmdline": "echo 'unfinished"})[0] == 422
        (source / "report.json").unlink()
        (source / "buffer").unlink()
        with service(binary, first, source, TOKEN) as port:
            status, body = request(port, "/execute", {"cmdline": "cat " + path})
            assert status == 200 and json.loads(body)["stdout"].encode() == PAYLOAD
            name = blob["path"].split("/")[-1]
            raw = f"/results/{name}?offset=0&limit=256"
            assert request(port, raw, token="fixture-workspace-b")[0] == 401
            assert request(port, raw) == (200, binary_data[:256])
            assert request(port, f"/results/{name}?offset=256&limit=65536") == (200, binary_data[256:])
            assert request(port, f"/results/{name}?offset=0&limit=65537")[0] == 400
            status, body = request(port, "/execute", {"cmdline": "ls /_tools_results"})
            assert status == 200 and name in json.loads(body)["stdout"]
        with service(binary, second, source, "fixture-workspace-b") as port:
            assert request(port, raw, token="fixture-workspace-b")[0] == 404
        print(f"report bytes={len(PAYLOAD)} preview=256 sha256={hashlib.sha256(PAYLOAD).hexdigest()} reopened byte-for-byte after restart")
        print("shell: quoted-pipe -> grep -> wc = 1; quoted > is data; unmatched quote=422")
        print("grants: copy=403; pipeline containing denied copy=403 before first read; redirection=403; no publication")
        print("binary pages=256+256; overwrite=422; mount override=403; foreign bearer=401; separate workspace=404")


def compare_strands_shell(binary):
    fixtures = Path(__file__).parent / "fixtures" / "strands-shell"
    for name in ("echo_n_flag", "echo_plain_keeps_new_escapes_literal", "redirect_digit_word"):
        with tempfile.TemporaryDirectory() as workspace:
            stdout = bytearray()
            for line in (fixtures / (name + ".sh")).read_text().splitlines():
                completed = subprocess.run([binary, "--mount", f"/=disk:{workspace}", "run", line],
                                           env={**os.environ, "RUST_LOG": "off"},
                                           capture_output=True, timeout=5, check=True)
                assert not completed.stderr, (name, completed.stderr)
                stdout.extend(completed.stdout)
            expected = (fixtures / (name + ".expected")).read_bytes()
            assert expected == b"status: 0\nstderr: empty\n--- stdout\n" + stdout, (name, stdout)
            print(f"Strands Shell fixture {name}: stdout exact ({len(stdout)} bytes), stderr empty, exit 0")


if __name__ == "__main__":
    run(sys.argv[1])
    compare_strands_shell(sys.argv[1])
