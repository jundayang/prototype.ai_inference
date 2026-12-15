#!/usr/bin/env python3
"""Check tracked source for private key blocks and common credential formats.

This narrow deterministic check is not a replacement for organizational secret
scanning. It intentionally does not inspect generated, ignored certificates.
"""
import re
import subprocess

files = subprocess.check_output(["git", "ls-files", "-z"]).split(b"\0")
patterns = [
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----"),
    re.compile(rb"gh[pousr]_" + rb"[A-Za-z0-9]{30,}"),
    re.compile(rb"github_pat_" + rb"[A-Za-z0-9_]{40,}"),
    re.compile(rb"AKIA" + rb"[A-Z0-9]{16}"),
]
checked = 0
for raw in files:
    if not raw:
        continue
    path = raw.decode()
    with open(path, "rb") as source:
        data = source.read()
    assert not path.endswith((".key", ".pem", ".p12", ".pfx")), path
    assert not any(pattern.search(data) for pattern in patterns), path
    checked += 1
print(f"Tracked-file key/credential scan passed: {checked} files")
