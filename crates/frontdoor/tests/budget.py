"""Checks that the front door's memory stays bounded and that slow clients hold back no one.

    python3 -I crates/frontdoor/tests/budget.py <superheavy binary> <workdir> <mode> [args]

Runs the front door against a local stand-in for Snowflake, so it needs no account, and prints
one JSON line per probe. Exits non-zero when a check fails.

Requests that hold their bodies back come from one client, and the probes that must still be
answered come from another.

stall [holders]  Opens <holders> connections that send only the headers of a request declaring a
                 256 MiB body, then times an ordinary statement and a login from another client.
                 Every one must be answered within 5 seconds.
gzip K [MiB]     Sends K concurrent query requests whose gzip body decodes to a statement of MiB
                 MiB. Each must be answered or refused with 503, and the front door's memory must
                 stay within its body and decoding budgets.
plain MiB        Sends one uncompressed query request of MiB MiB, with the same memory check.
fill             Opens chunked requests of falling sizes until the front door refuses them, keeps
                 them alive one byte at a time, and checks that another client's statements and
                 logins are answered for two minutes.
fill-ips [ip ...] Opens one chunked request of 256 MiB less 4 KiB from each client address
                 (default four addresses of one IPv6 /64), keeps them alive one byte at a time,
                 and checks that another client's statements and logins are answered for two
                 minutes.
pool-fill [ip ...] Keeps 16 requests per client address (default four addresses) that send
                 only the headers of a request declaring an 8 MiB body, reopening any the front
                 door closes, and checks that another client's statements and logins are
                 answered for 90 seconds.
"""
import gzip, http.client, json, os, pathlib, socket, subprocess, sys, threading, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

binary, work, mode = os.path.abspath(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve(), sys.argv[3]
args = sys.argv[4:]
work.mkdir(parents=True, exist_ok=True)

class Snowflake(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def _answer(self):
        n = int(self.headers.get("Content-Length") or 0)
        while n > 0:
            chunk = self.rfile.read(min(n, 1 << 20)); n -= len(chunk)
            if not chunk: break
        if self.path.startswith("/session/v1/login-request"):
            body = {"success": True, "code": None, "data": {"sessionId": 7, "token": "standin-token", "parameters": [], "sessionInfo": {}}}
        else:
            body = {"success": True, "code": None, "data": {"queryId": "01b-" + uuid.uuid4().hex[:8], "parameters": [], "rowset": [["1"]]}}
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers(); self.wfile.write(data)
    do_POST = do_GET = _answer

def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]

up = ThreadingHTTPServer(("127.0.0.1", 0), Snowflake)
threading.Thread(target=up.serve_forever, daemon=True).start()
port = free_port()
(work / "fd.toml").write_text(
    f'listen = "127.0.0.1:{port}"\nsnowflake = "http://127.0.0.1:{up.server_address[1]}"\n'
    'audit_log = "audit.jsonl"\nsession_store = "sessions"\n[clients]\nallow = ["10.0.0.0/8", "2001:db8::/32"]\n'
    'trusted_proxies = ["127.0.0.0/8"]\n')
proc = subprocess.Popen([binary, "front-door", str(work / "fd.toml")], stdout=subprocess.DEVNULL,
                        stderr=open(work / "front-door.stderr", "w"))
for _ in range(100):
    try:
        socket.create_connection(("127.0.0.1", port), timeout=0.1).close(); break
    except OSError:
        time.sleep(0.1)

failures = []
BUDGETS_MIB = 3 * (256 + 3 * 256) + 512 + 256


def show(ok=True, **kw):
    print(json.dumps({"ok": ok, **kw}), flush=True)
    if not ok:
        failures.append(kw.get("probe"))

def rss_mib():
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(proc.pid)], capture_output=True, text=True).stdout.strip()
    return int(out) / 1024 if out else None

def request(path, body, headers=(), timeout=10):
    t = time.monotonic()
    try:
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
        c.request("POST", path, body=body, headers={"Content-Type": "application/json", "X-Forwarded-For": "10.0.0.2", **dict(headers)})
        r = c.getresponse(); r.read()
        return {"http": r.status, "seconds": round(time.monotonic() - t, 2)}
    except Exception as e:
        return {"error": type(e).__name__, "seconds": round(time.monotonic() - t, 2)}

def statement(label, timeout=10):
    body = json.dumps({"sqlText": f"select '{label}'", "sequenceId": 1}).encode()
    answered(label, request(f"/queries/v1/query-request?requestId={uuid.uuid4()}", body,
                                [("Authorization", 'Snowflake Token="victim"')], timeout))


def answered(label, result):
    show(result.get("http") == 200, probe=label, **result)

def login(label, timeout=10):
    body = json.dumps({"data": {"LOGIN_NAME": "VICTIM"}}).encode()
    answered(label, request(f"/session/v1/login-request?requestId={uuid.uuid4()}", body, (), timeout))

def holder(kind):
    s = socket.create_connection(("127.0.0.1", port))
    head = "POST /queries/v1/query-request HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 10.0.0.1\r\n"
    head += "Transfer-Encoding: chunked\r\n\r\n" if kind == "chunked" else f"Content-Length: {256 << 20}\r\n\r\n"
    s.sendall(head.encode())
    return s

try:
    if mode == "stall":
        n = int(args[0]) if args else 4
        statement("before-holders")
        held = []
        for i in range(n):
            held.append(holder("chunked" if i % 2 else "declared"))
            time.sleep(0.2)
            statement(f"with-{i + 1}-holders", timeout=5)
        login(f"login-with-{n}-holders", timeout=5)
        time.sleep(60)
        statement(f"after-60s-with-{n}-holders", timeout=5)
        for s in held: s.close()
        time.sleep(0.5)
        statement("after-holders-closed")
    elif mode == "gzip":
        k, mib = int(args[0]), int(args[1]) if len(args) > 1 else 250
        sql = "select '" + "x" * (mib << 20) + "'"
        body = gzip.compress(json.dumps({"sqlText": sql, "sequenceId": 1}).encode(), 9)
        del sql
        show(probe="gzip-body", wire_bytes=len(body), decoded_mib=mib, concurrent=k, rss_before_mib=rss_mib())
        peak = [0.0]; done = threading.Event()
        def sample():
            while not done.is_set():
                r = rss_mib(); peak[0] = max(peak[0], r or 0); time.sleep(0.02)
        threading.Thread(target=sample, daemon=True).start()
        results = [None] * k
        def go(i):
            results[i] = request(f"/queries/v1/query-request?requestId={uuid.uuid4()}", body,
                                 [("Authorization", 'Snowflake Token="victim"'), ("Content-Encoding", "gzip")], 120)
        ts = [threading.Thread(target=go, args=(i,)) for i in range(k)]
        for t in ts: t.start()
        for t in ts: t.join()
        done.set(); time.sleep(0.1)
        ok = all(r.get("http") in (200, 503) for r in results) and any(r.get("http") == 200 for r in results)
        show(ok and peak[0] <= BUDGETS_MIB, probe=f"gzip-x{k}", results=results, peak_rss_mib=round(peak[0]))
    elif mode == "plain":
        mib = int(args[0])
        body = json.dumps({"sqlText": "select '" + "x" * (mib << 20) + "'", "sequenceId": 1}).encode()
        show(probe="plain-body", wire_mib=round(len(body) / (1 << 20), 1), rss_before_mib=rss_mib())
        peak = [0.0]; done = threading.Event()
        def sample():
            while not done.is_set():
                r = rss_mib(); peak[0] = max(peak[0], r or 0); time.sleep(0.02)
        threading.Thread(target=sample, daemon=True).start()
        r = request(f"/queries/v1/query-request?requestId={uuid.uuid4()}", body, [("Authorization", 'Snowflake Token="victim"')], 120)
        done.set(); time.sleep(0.1)
        show(r.get("http") == 200 and peak[0] <= BUDGETS_MIB, probe=f"plain-{mib}", **r, peak_rss_mib=round(peak[0]))
    elif mode == "fill":
        statement("before-fill")
        held, sizes = [], []
        def open_holder(size):
            sk = socket.create_connection(("127.0.0.1", port))
            sk.sendall(b"POST /queries/v1/query-request HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 10.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n")
            try:
                sk.sendall(b"%x\r\n" % size + b"x" * size + b"\r\n")
                time.sleep(0.05)
                sk.sendall(b"1\r\nx\r\n")
            except OSError:
                return False
            sk.settimeout(0.3)
            try:
                if sk.recv(64):
                    sk.close(); return False
            except socket.timeout:
                pass
            except OSError:
                return False
            held.append(sk); sizes.append(size); return True
        size = 256 << 20
        while size >= 16:
            while open_holder(size):
                pass
            size //= 2
        show(probe="filled", holders=len(held), sent_mib=round(sum(sizes) / (1 << 20), 1), rss_mib=rss_mib())
        def keepalive():
            for sk in held:
                try:
                    sk.sendall(b"1\r\nx\r\n")
                except OSError:
                    pass
        keepalive()
        start = time.monotonic(); last = start; probe = start - 10
        while time.monotonic() - start < 120:
            if time.monotonic() - last >= 8:
                keepalive(); last = time.monotonic()
            if time.monotonic() - probe >= 10:
                statement(f"victim-at-{int(time.monotonic() - start)}s", timeout=5)
                login(f"login-at-{int(time.monotonic() - start)}s", timeout=5)
                probe = time.monotonic()
            time.sleep(1)
        for sk in held: sk.close()
        time.sleep(0.5)
        statement("after-holders-closed")
    elif mode == "fill-ips":
        attackers = args or ["2001:db8::a1", "2001:db8::a2", "2001:db8::a3", "2001:db8::a4"]
        statement("before-fill")
        held = []
        size = (256 << 20) - 4096
        chunk = b"x" * (1 << 20)
        for ip in attackers:
            sk = socket.create_connection(("127.0.0.1", port))
            sk.sendall(f"POST /queries/v1/query-request HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: {ip}\r\nTransfer-Encoding: chunked\r\n\r\n".encode())
            left = size
            try:
                while left:
                    n = min(left, len(chunk))
                    sk.sendall(b"%x\r\n" % n + chunk[:n] + b"\r\n")
                    left -= n
                held.append(sk)
                show(probe=f"holder-{ip}", sent_mib=round(size / (1 << 20), 2))
            except OSError:
                show(probe=f"holder-{ip}-refused", sent_mib=round((size - left) / (1 << 20), 2))
        show(probe="filled", holders=len(held), rss_mib=rss_mib())
        def keepalive():
            for sk in held:
                try:
                    sk.sendall(b"1\r\nx\r\n")
                except OSError:
                    pass
        keepalive()
        start = time.monotonic(); last = start; probe = start - 10
        while time.monotonic() - start < 120:
            if time.monotonic() - last >= 8:
                keepalive(); last = time.monotonic()
            if time.monotonic() - probe >= 10:
                statement(f"victim-at-{int(time.monotonic() - start)}s", timeout=5)
                login(f"login-at-{int(time.monotonic() - start)}s", timeout=5)
                probe = time.monotonic()
            time.sleep(1)
        for sk in held: sk.close()
        time.sleep(0.5)
        statement("after-holders-closed")
    elif mode == "pool-fill":
        keys = args or ["10.0.0.66", "10.0.0.67", "10.0.0.68", "10.0.0.69"]
        held = {}
        def open_holder(ip):
            sk = socket.create_connection(("127.0.0.1", port))
            sk.sendall(f"POST /queries/v1/query-request HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: {ip}\r\nContent-Length: {8 << 20}\r\n\r\n".encode())
            return sk
        def alive(sk):
            sk.setblocking(False)
            try:
                sk.recv(1, socket.MSG_PEEK)
                return False
            except BlockingIOError:
                return True
            except OSError:
                return False
            finally:
                sk.setblocking(True)
        statement("before-pool-fill")
        start = time.monotonic(); probe = start - 10
        while time.monotonic() - start < 90:
            for ip in keys:
                socks = [sk for sk in held.get(ip, []) if alive(sk)]
                while len(socks) < 16:
                    socks.append(open_holder(ip))
                held[ip] = socks
            if time.monotonic() - probe >= 10:
                statement(f"victim-at-{int(time.monotonic() - start)}s", timeout=5)
                login(f"login-at-{int(time.monotonic() - start)}s", timeout=5)
                probe = time.monotonic()
            time.sleep(0.5)
        for socks in held.values():
            for sk in socks: sk.close()
        time.sleep(0.5)
        statement("after-holders-closed")
finally:
    proc.terminate(); proc.wait(); up.shutdown()
print(f"{len(failures)} failed checks: {failures}")
sys.exit(1 if failures else 0)
