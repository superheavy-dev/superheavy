"""Runs the estimate with a browser-sign-in connection in every unattended mode, with the
browser launcher replaced by a stub, and checks that it fails at once with directions instead of
opening a browser and waiting."""
import fcntl, os, pty, subprocess, sys, tempfile, time
from pathlib import Path

command = [Path(sys.argv[1]).resolve(), *sys.argv[2:]]
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    marker = root / "launched"
    for name in ["open", "xdg-open"]:
        launcher = root / name
        launcher.write_text(f'#!/bin/sh\ntouch "{marker}"\n')
        launcher.chmod(0o700)
    (root / "connections.toml").write_text('''[default]
account = "fixture-account"
user = "fixture@example.invalid"
role = "ESTIMATE"
warehouse = "XS"
authenticator = "externalbrowser"
''')
    env = {"PATH": f"{root}:/usr/bin:/bin", "HOME": str(root), "SNOWFLAKE_HOME": str(root),
           "TERM": "xterm-256color", "NO_COLOR": "1", "SUPERHEAVY_TELEMETRY": "off"}
    for label, args, tty_in, tty_err in [("--yes on a terminal", ["--yes"], True, True),
                                         ("--json on a terminal", ["--json"], True, True),
                                         ("stdin not a terminal", [], False, True),
                                         ("stderr not a terminal", [], True, False)]:
        main, sub = pty.openpty()
        started = time.monotonic()
        process = subprocess.Popen([*command, *args], env=env, cwd=root,
                                   stdin=sub if tty_in else subprocess.DEVNULL,
                                   stderr=sub if tty_err else subprocess.PIPE,
                                   stdout=subprocess.PIPE)
        os.close(sub)
        fcntl.fcntl(main, fcntl.F_SETFL, os.O_NONBLOCK)
        output = b""
        try:
            while process.poll() is None and time.monotonic() - started < 5:
                try:
                    output += os.read(main, 65536)
                except OSError:
                    time.sleep(0.02)
            waited = process.poll() is None
            if waited:
                process.kill()
            out, err = process.communicate(timeout=5)
            try:
                output += os.read(main, 65536)
            except OSError:
                pass
        finally:
            os.close(main)
        text = (output + (err or b"")).decode(errors="replace")
        assert not waited, f"{label}: still waiting after 5 s"
        assert process.returncode != 0, label
        assert not marker.exists(), f"{label}: opened the browser"
        assert "private_key_file" in text and "token_file_path" in text, (label, text)
        print(f"{label}: exits {process.returncode} in {time.monotonic() - started:.2f} s with directions")
