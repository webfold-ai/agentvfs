#!/usr/bin/env python3
"""Black-box CLI and HTTP tests for the *implemented* RAM/disk mounts."""
import json
import os
from pathlib import Path
import subprocess
import unittest
import urllib.error
import urllib.request

BIN = os.environ.get("AGENTVFS_BIN", "agentvfs")
URL = os.environ.get("AGENTVFS_URL", "http://127.0.0.1:8770")
TOKEN = os.environ.get("AGENTVFS_HTTP_TOKEN", "test-only-token")
FIXTURE = Path(__file__).parent / "fixtures"


def request(mounts, cmdline, token=TOKEN):
    payload = json.dumps({"mounts": mounts, "cmdline": cmdline}).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(URL + "/execute", payload, headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


class CliTests(unittest.TestCase):
    def test_ram_roundtrip(self):
        result = subprocess.run([BIN, "--mount", "/work=ram", "run", "echo hello > /work/x"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_disk_read_and_missing_resource(self):
        result = subprocess.run([BIN, "--mount", f"/fixtures=disk:{FIXTURE}", "run", "cat /fixtures/hello.txt"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "agentvfs fixture\n")
        bad = subprocess.run([BIN, "--mount", "/db=sangdb:unused", "info"], capture_output=True, text=True)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("unknown mount spec", bad.stderr)


@unittest.skipUnless(os.environ.get("AGENTVFS_URL"), "set AGENTVFS_URL for HTTP integration")
class HttpTests(unittest.TestCase):
    def test_health(self):
        with urllib.request.urlopen(URL + "/healthz", timeout=5) as response:
            self.assertEqual(response.read(), b"ok")

    def test_auth(self):
        self.assertEqual(request({}, "echo hello", token=None)[0], 401)
        self.assertEqual(request({}, "echo hello", token="wrong")[0], 401)

    def test_disk_read(self):
        status, body = request({"/fixtures": "disk:/fixtures"}, "cat /fixtures/hello.txt")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["stdout"], "agentvfs fixture\n")

    def test_ram_is_request_scoped(self):
        status, body = request({"/work": "ram"}, "echo private > /work/key")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["redirected_to"], "/work/key")
        status, body = request({"/work": "ram"}, "cat /work/key")
        self.assertEqual(status, 422, body)

    def test_bad_mount_fails_closed(self):
        status, body = request({"/db": "sangdb:unused"}, "ls /db")
        self.assertEqual(status, 400, body)
        self.assertIn("unknown mount spec", body)


if __name__ == "__main__":
    unittest.main(verbosity=2)
