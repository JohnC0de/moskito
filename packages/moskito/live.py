"""Run python3 packages/moskito/live.py [--asan]. Test a disposable Blood fixture on every backend, with and without workers."""
import concurrent.futures
import email.utils
import os
import pathlib
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

FIXTURE = r'''
namespace fixture
/// Sends one event to every client at a time, from one thread.
fn hub(clients: std.sync.Channel<moskito.net.Exchange>) needs { std.tasks.Tasks } {
    let all = Vec.new_linear<moskito.net.Exchange>()
    for _ in 0..10 { match move (try clients.recv()) { .Ok(c) => all.push_linear(move c), .Err(_) => break } }
    for i in 0..3u64 { for c in mut all { let _ = try c.try_write("data: ${i}\n\n") } ; std.tasks.sleep(std.time.millis(20)) ?? () }
    for c in move all { c.finish() }
}
layer App(clients: std.sync.Channel<moskito.net.Exchange>): moskito.net.Handler needs { std.tasks.Tasks } {
    let gone: std.sync.Atomic<u64> = std.sync.Atomic.new(0u64)
    fn streams(_method: [u8], target: [u8], _head: [u8]) -> bool { target.len > 3 && std.bytes.eq(target[0..3], "/s/") }
    fn stream(_method: [u8], target: [u8], _head: [u8], move io: moskito.net.Exchange) {
        let name = target[3..target.len]
        if std.bytes.eq(name, "hub") {
            if clients.try_send(move io) is .Err(back) { match move back { .Full { item } | .Closed { item } => item.cancel() } }
            return
        }
        if std.bytes.eq(name, "deny") { io.reply(moskito.net.Response { status: 403, body: .Text("no") }) ; return }
        let b = std.bytes.Bytes.new()
        if std.bytes.eq(name, "echo") {
            loop {
                b.clear()
                match try io.read(mut b) {
                    .Ok(more) => { if !more { break } ; let _ = try io.write(b.view_of()) },
                    .Err(_) => { let _ = gone.fetch_add(1, .Relaxed) ; break },
                }
            }
        } else if std.bytes.eq(name, "count") {
            std.tasks.sleep(std.time.millis(300)) ?? ()
            let n = 0u64
            loop {
                b.clear()
                if !((try io.read(mut b)) is .Ok(true)) { break }
                n += b.len()
            }
            io.reply(moskito.net.Response { body: .Text("${n}") })
            return
        } else if std.bytes.eq(name, "big") {
            let _ = try io.start(moskito.net.Response {}, .Some(67108864))
            for i in 0..1024u64 { let _ = try io.write(Vec.filled(65536, (i % 251).to_u8())) }
        } else if std.bytes.eq(name, "short") || std.bytes.eq(name, "long") {
            let _ = try io.start(moskito.net.Response {}, .Some(4))
            let _ = try io.write(if name.len == 4 { "12345" } else { "123" })
        } else if std.bytes.eq(name, "cancel") {
            let _ = try io.write("abc")
            io.cancel()
            return
        } else {
            let _ = try io.start(moskito.net.Response { content_type: "text/event-stream", body: .Text("data: first\n\n") })
            for i in 0..std.u64.MAX {
                if i == 12 && std.bytes.eq(name, "events") { break }
                std.tasks.sleep(std.time.millis(100)) ?? ()
                if (try io.write("data: ${i}\n\n")) is .Err(_) { let _ = gone.fetch_add(1, .Relaxed) ; break }
            }
        }
        io.finish()
    }
    let first: std.sync.WaitFlag = std.sync.WaitFlag.new()
    let second: std.sync.WaitFlag = std.sync.WaitFlag.new()
    fn handle(_method: [u8], target: [u8], _head: [u8], body: [u8]) -> moskito.net.Response {
        if std.bytes.eq(target, "/large") {
            return moskito.net.Response { body: .Bytes(Vec.zeroed_u8(8388608)) }
        }
        if std.bytes.eq(target, "/gone") { return moskito.net.Response { body: .Text("${gone.load(.Relaxed)}") } }
        if std.bytes.eq(target, "/inject") { return moskito.net.Response { content_type: "a\r\nX: bad" } }
        if std.bytes.eq(target, "/slow") { std.tasks.sleep(std.time.millis(300)) ?? () }
        // Each of these two can finish only while the other one runs.
        if std.bytes.eq(target, "/first") {
            first.notify_all()
            if !second.wait_timeout(3000000000) { return moskito.net.Response { status: 500 } }
        }
        if std.bytes.eq(target, "/second") {
            second.notify_all()
            if !first.wait_timeout(3000000000) { return moskito.net.Response { status: 500 } }
        }
        let out = std.bytes.Bytes.new()
        out.push_bytes(target)
        out.push_bytes(body)
        moskito.net.Response { body: .Bytes(out.into_vec()) }
    }
}
@derive(http.Api)
service Typed {
    @http.get(path: "/")
    fn root() -> str
    @http.get(path: "/slow")
    fn slow() -> str
    @http.get(path: "/spin")
    fn spin() -> str
    @http.get(path: "/cooperate")
    fn cooperate() -> str
    @http.get(path: "/sized")
    fn sized() -> http.Response
    @http.get(path: "/close")
    fn close() -> http.Response
    @http.post(path: "/small", max_body: 4)
    @http.body(n)
    fn small(n: u64) -> u64
    @http.post(path: "/big", max_body: 2000000)
    @http.body(text)
    fn big(text: str) -> u64
}
layer Typed.Live: Typed needs { std.tasks.Tasks, std.sys.Clock } {
    fn spin() -> str {
        let end = std.sys.Clock.now() + 1500000000
        while std.sys.Clock.now() < end {}
        "done"
    }
    fn cooperate() -> str {
        while !std.tasks.scope_cancelled() {}
        "done"
    }
    fn root() -> str { "/" }
    fn slow() -> str { std.tasks.sleep(std.time.millis(600)) ?? () ; "/slow" }
    fn sized() -> http.Response { http.Response { status: 200, content_type: "", headers: "", body: .SizedEmpty(5) } }
    fn close() -> http.Response {
        http.Response { status: 200, content_type: "", headers: "Date: never\r\nX-A: 1\r\nConnection: close\r\n", body: .Text("bye") }
    }
    fn small(n: u64) -> u64 { n }
    fn big(text: str) -> u64 { text.len() }
}
pub fn main() fails { std.sys.IoError, std.Malformed, std.Overflow, http.RouteConflict } {
    let clients = std.sync.Channel.unbounded<moskito.net.Exchange>()
    defer clients.close_drain(|move c: moskito.net.Exchange| { c.cancel() })
    provide { std.sys.Host, std.tasks.PoolTasks } {
        let a = std.os.args()
        if a.len() == 5 {
            provide { Typed.Live, Typed.Http.App } {
                moskito.serve(std.num.parse_u64(a[0])?.to_u16(), .{
                    drain_ms: if a[4] == "drain" { 50 } else { 5000 },
                    queue: if a[4] == "drain" { 1 } else { 1024 },
                    io_threads: std.num.parse_u64(a[2])?, workers: std.num.parse_u64(a[3])?,
                })?
            }
            return
        }
        let options = moskito.net.Options {
            idle_ms: 350, read_ms: 450, write_ms: 900, drain_ms: 1000,
            threads: std.num.parse_u64(a[2])?, workers: std.num.parse_u64(a[3])?,
            queue: 16, connections: 64,
        }
        let port = std.num.parse_u64(a[0])?.to_u16()
        let result: Result<(), std.sys.IoError> = .Ok(())
        scope {
            // As in moskito.work, so that signals reach the thread that serves.
            let mask = std.sys.Signals.open([.Int, .Term])?
            let h = fork { hub(clients) }
            mask.close() ?? ()
            provide { App(clients) } { result = try moskito.net.serve(std.sys.SocketAddr.localhost(port), options) }
            clients.close()
            h.join_ok()
        }
        result?
    }
}
'''

GET = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n"
LARGE = GET.replace(b"/", b"/large", 1)
POST = b"POST / HTTP/1.1\r\nHost: h\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n"
CHUNKED = GET[:-2] + b"Transfer-Encoding: chunked\r\n\r\n"
REFUSED = [(b"GET / HTTP/1.1\nHost: h\n\n", 400), (b"GET / HTTP/1.1\r\n\r\n", 400), (b"GET / HTTP/2.0\r\nHost: h\r\n\r\n", 400),
           (GET[:-2] + b"X: a\0b\r\n\r\n", 400), (GET[:-2] + b"Content-Length: 0x1\r\n\r\n", 400),
           (GET[:-2] + b"Transfer-Encoding: \x0bchunked\r\n\r\n", 400), (GET[:-2] + b"Transfer-Encoding: identity\r\n\r\n", 400),
           (CHUNKED + b"3 \r\nabc\r\n0\r\n\r\n", 400), (CHUNKED + b"0x3\r\nabc\r\n0\r\n\r\n", 400), (CHUNKED + b"3\nabc\n0\n\n", 400),
           (CHUNKED + b"3;a\nb\r\nabc\r\n0\r\n\r\n", 400), (CHUNKED + b"f" * 17 + b"\r\n", 413),
           (b"GET /" + b"a" * 9000 + b" HTTP/1.1\r\nHost: h\r\n\r\n", 414), (GET[:-2] + b"X: " + b"a" * 20000, 431)]


LINUX = sys.platform == "linux"


def ps(pid, what):
    return subprocess.run(["ps", "-o", f"{what}=", "-p", str(pid)], capture_output=True, text=True, check=True).stdout.strip()


def cpu(pid):
    if not LINUX:
        minutes, seconds = ps(pid, "time").rsplit(":", 1)
        return int(minutes.replace(":", "")) * 60 + float(seconds)
    with open(f"/proc/{pid}/stat") as f:
        return sum(map(int, f.read().split()[13:15])) / os.sysconf("SC_CLK_TCK")


def reply(stream, head=False, code=200):
    line = stream.readline()
    assert line.startswith((b"HTTP/1.1 ", b"HTTP/1.0 ")), line
    assert line.split()[1] == str(code).encode(), line
    fields = {}
    while (line := stream.readline()) != b"\r\n":
        name, value = line.split(b":", 1)
        assert name not in fields
        fields[name] = value.strip()
    date = email.utils.parsedate_to_datetime(fields[b"Date"].decode())
    assert abs(date.timestamp() - time.time()) < 5
    size = int(fields[b"Content-Length"])
    if head:
        assert size == 1
        return
    body = stream.read(size)
    assert len(body) == size
    return body


def blocking(connect, proc, workers):
    """Handlers that wait for each other, a full queue, and a client that leaves early."""
    with connect() as a, connect() as b, a.makefile("rb") as f, b.makefile("rb") as g:
        a.sendall(GET.replace(b"/", b"/first", 1) + GET)
        time.sleep(.05)
        b.sendall(GET.replace(b"/", b"/second", 1))
        assert reply(g) == b"/second" and reply(f) == b"/first" and reply(f) == b"/"
    slow = GET.replace(b"/", b"/slow", 1)
    many = [connect() for _ in range(workers + 16 + 5)]
    for s in many[:workers]:
        s.sendall(slow)
    time.sleep(.05)
    for s in many[workers:]:
        s.sendall(slow + GET)
    codes = []
    for s in many:
        with s, s.makefile("rb") as f:
            codes.append(int(f.readline().split()[1]))
            while f.readline() != b"\r\n":
                pass
    assert codes.count(200) == workers + 16 and codes.count(503) == 5, codes
    for _ in range(workers):
        with connect() as s:
            s.sendall(slow)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\1\0\0\0\0\0\0\0")
    time.sleep(.05)
    with connect() as s, s.makefile("rb") as f:
        before = cpu(proc.pid)
        s.sendall(slow * 2)
        assert reply(f) == b"/slow" and reply(f) == b"/slow"
        assert cpu(proc.pid) - before < .15


def pieces(f):
    """Read the head of a chunked reply, then its chunks."""
    assert f.readline() == b"HTTP/1.1 200 OK\r\n"
    fields = set()
    while (line := f.readline()) != b"\r\n":
        fields.add(line.lower())
    assert b"transfer-encoding: chunked\r\n" in fields and not any(x.startswith(b"content-length") for x in fields)
    while size := int(f.readline(), 16):
        data = f.read(size)
        assert f.read(2) == b"\r\n"
        yield data
    assert f.read(2) == b"\r\n"


def streaming(connect, proc):
    def req(name, method=b"GET", more=b""):
        return method + b" /s/" + name + b" HTTP/1.1\r\nHost: h\r\n" + more + b"\r\n"

    def gone():
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET.replace(b"/", b"/gone", 1))
            return int(reply(f))

    def peak(reset=False):
        if not LINUX:
            return int(ps(proc.pid, "rss")) / 1024
        if reset:
            pathlib.Path(f"/proc/{proc.pid}/clear_refs").write_text("5")
        text = pathlib.Path(f"/proc/{proc.pid}/status").read_text()
        return int(text.split("VmHWM:")[1].split()[0]) / 1024

    # Both directions at once, then the next request on the same connection.
    with connect() as s, s.makefile("rb") as f:
        s.sendall(req(b"echo", b"POST", b"Transfer-Encoding: chunked\r\nExpect: 100-continue\r\n"))
        assert f.readline() + f.readline() == b"HTTP/1.1 100 Continue\r\n\r\n"
        s.sendall(b"1\r\n0\r\n")
        echo = pieces(f)
        for i in range(8):
            assert next(echo) == b"%d" % i
            time.sleep(.08)
            s.sendall(b"1\r\n%d\r\n" % (i + 1))
        s.sendall(b"0\r\n\r\n" + GET + req(b"deny") + req(b"echo", b"HEAD") + req(b"echo") + GET)
        assert list(echo) == [b"8"] and reply(f) == b"/" and reply(f, code=403) == b"no"
        assert reply(f) == reply(f) == b"" and reply(f) == b"/"
    # Bodies far over the limit, with a slow reader on either side, need little memory.
    base = peak(reset=True)
    with connect() as s, s.makefile("rb") as f:
        s.sendall(req(b"count", b"POST", b"Content-Length: 67108864\r\n"))
        for _ in range(1024):
            s.sendall(bytes(65536))
        assert reply(f) == b"67108864"
    with connect() as s, s.makefile("rb") as f:
        s.sendall(req(b"big"))
        assert f.readline() == b"HTTP/1.1 200 OK\r\n"
        while (line := f.readline()) != b"\r\n":
            assert not line.startswith(b"Content-Length") or int(line.split()[1]) == 67108864
        time.sleep(.3)
        waiting = peak()
        for i in range(1024):
            assert f.read(65536) == bytes([i % 251]) * 65536
    assert max(waiting, peak()) - base < 16 or "--asan" in sys.argv, (base, waiting, peak())  # ASan keeps freed memory
    # Events arrive when they are sent, and outlast every deadline.
    with connect() as s, s.makefile("rb") as f:
        s.sendall(req(b"events"))
        before, last = cpu(proc.pid), time.time()
        for i, event in enumerate(pieces(f)):
            assert event == b"data: %s\n\n" % (b"%d" % (i - 1) if i else b"first")
            assert time.time() - last < .25
            last = time.time()
        assert i == 12 and cpu(proc.pid) - before < .15
    many = [connect() for _ in range(10)]
    for s in many:
        s.sendall(req(b"hub"))
    for s in many:
        with s, s.makefile("rb") as f:
            assert b"".join(pieces(f)) == b"data: 0\n\ndata: 1\n\ndata: 2\n\n"
    with connect() as s, s.makefile("rb") as f:
        s.sendall(b"GET /s/echo HTTP/1.0\r\nConnection: keep-alive\r\nContent-Length: 3\r\n\r\nabc" + GET)
        text = f.read()
        assert b"Connection: close" in text and b"chunked" not in text and text.endswith(b"\r\n\r\nabc")
    # A refusal arrives although the client is still sending.
    with connect() as s, s.makefile("rb") as f:
        s.sendall(req(b"deny", b"POST", b"Content-Length: 9000000\r\n") + bytes(300000))
        assert reply(f, code=403) == b"no" and not f.read()
    # The client can tell that a reply is not complete.
    for name in (b"short", b"long", b"cancel"):
        with connect() as s, s.makefile("rb") as f:
            s.sendall(req(name))
            try:
                text = f.read()
            except ConnectionResetError:
                continue
            assert not text.endswith((b"0\r\n\r\n", b"1234", b"12345")), text
    # The handler learns that the client left, stopped sending or sent nonsense.
    count = gone()
    for i, more in enumerate((b"forever", b"echo", b"echo")):
        with connect() as s, s.makefile("rb") as f:
            s.sendall(req(more, b"POST", b"Transfer-Encoding: chunked\r\n") + b"3\r\nabc\r\n" + (b"zz\r\n" if i == 1 else b""))
            try:
                assert f.readline() if i == 0 else True
                assert i == 0 or not f.read().endswith(b"0\r\n\r\n")
            except ConnectionResetError:
                pass
        time.sleep(.3)
    assert gone() == count + 3, gone()


def suite(exe, port, backend, threads, workers, signum):
    def connect():
        return socket.create_connection(("127.0.0.1", port), timeout=4)

    proc = subprocess.Popen([exe, str(port), backend, str(threads), str(workers)])
    try:
        for _ in range(200):
            try:
                connect().close()
                break
            except ConnectionRefusedError:
                assert proc.poll() is None
                time.sleep(.01)
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET + GET.replace(b"GET", b"HEAD") +
                      b"POST /2 HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n"
                      b"3\r\nabc\r\n0\r\n\r\nGET /3 HTTP/1.0\r\n\r\n" + GET)
            assert reply(f) == b"/"
            reply(f, head=True)
            assert reply(f) == b"/2abc"
            assert reply(f) == b"/3" and f.read() == b""
        with connect() as s, s.makefile("rb") as f:
            s.sendall(b"GET /old HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"
                      b"GET /new HTTP/1.1\r\nHost: h\r\nConnection: keep-alive, Close\r\n\r\n" + GET)
            assert reply(f) == b"/old" and reply(f) == b"/new" and not f.read()
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET * 3 + GET[:-2] + b"Content-Length: 0\r\nContent-Length: 0\r\n\r\n" + GET)
            for _ in range(3):
                assert reply(f) == b"/"
            assert reply(f, code=400) == b"" and not f.read()
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET.replace(b"/", b"/inject", 1))
            assert reply(f, code=500) == b"" and not f.read()
        with connect() as s, s.makefile("rb") as f:
            data = b"x" * 131072
            s.sendall(LARGE + b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 131072\r\n\r\n" + data + GET)
            time.sleep(.05)
            assert reply(f) == bytes(8388608)
            assert reply(f) == b"/" + data and reply(f) == b"/"
        for msg in (b"", b"GET /", LARGE):
            with connect() as s:
                s.sendall(msg)
                if msg == LARGE:
                    time.sleep(1.2)
                total = 0
                try:
                    while data := s.recv(65536):
                        total += len(data)
                except ConnectionResetError:
                    pass
                assert 0 < total < 8388608 if msg == LARGE else total == 0
        for msg, code in REFUSED:
            with connect() as s, s.makefile("rb") as f:
                s.sendall(msg)
                assert reply(f, code=code) == b"" and not f.read(), msg
        # A refused client that keeps sending is not reset before it can read why.
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET[:-2] + b"Content-Length: 9000000\r\n\r\n")
            for _ in range(4):
                time.sleep(.05)
                s.sendall(bytes(50000))
            assert reply(f, code=413) == b"" and not f.read()
        # Slow but steady transfers outlast every deadline above. A trickled head does not.
        with connect() as s:
            s.sendall(LARGE[:-2] + b"Connection: close\r\n\r\n")
            total = 0
            while data := s.recv(32768):
                total += len(data)
                time.sleep(.006)
            assert total > 8388608
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET.replace(b"GET", b"POST")[:-2] + b"Content-Length: 8\r\n\r\n")
            for _ in range(8):
                s.sendall(b"x")
                time.sleep(.1)
            assert reply(f) == b"/xxxxxxxx"
        with connect() as s:
            start = time.time()
            try:
                while time.time() - start < 2:
                    s.sendall(b"G")
                    time.sleep(.03)
            except OSError:
                pass
            assert time.time() - start < 1.5
        # Out of descriptors: wait instead of spinning, then recover.
        if LINUX:
            limit = resource.prlimit(proc.pid, resource.RLIMIT_NOFILE)
            resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, (len(os.listdir(f"/proc/{proc.pid}/fd")) + 5, limit[1]))
            held = [connect() for _ in range(30)]
            time.sleep(.1)
            before = cpu(proc.pid)
            time.sleep(.25)
            assert cpu(proc.pid) - before < .12
            for s in held:
                s.close()
            resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, limit)
            time.sleep(.2)
        for i in range(300):
            with connect() as s:
                s.sendall(LARGE if i % 30 == 0 else GET)
                if i % 7 == 1 and i % 30:
                    with s.makefile("rb") as f:
                        assert reply(f) == b"/"
        # The limit counts all reactors together. Clients beyond it are told so and may be sending.
        held = [connect() for _ in range(64)]
        time.sleep(.1)
        with connect() as s, s.makefile("rb") as f:
            s.sendall(GET + b"x" * 100000)
            assert reply(f, code=503) == b"" and not f.read()
        for s in held:
            s.close()
        time.sleep(.2)
        # More input at once than the ring has buffers for. Everybody gets a turn.
        held = [connect() for _ in range(16 if workers else 48)]
        for s in held:
            s.sendall(b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 200000\r\n\r\n" + b"y" * 200000)
        for s in held:
            with s, s.makefile("rb") as f:
                assert reply(f) == b"/" + b"y" * 200000
        with connect() as s, s.makefile("rb") as f:
            s.sendall(b"\r\n" + GET + b"\r\n" + GET + b"\r\n\r\n" + GET)
            assert reply(f) == b"/" and reply(f) == b"/" and reply(f, code=400) == b"" and not f.read()
        if workers:
            blocking(connect, proc, workers)
            streaming(connect, proc)
        else:
            with connect() as s, s.makefile("rb") as f:
                s.sendall(GET.replace(b"/", b"/s/echo", 1))
                assert reply(f, code=501) == b"" and not f.read()
        with connect() as s, s.makefile("rb") as f:
            s.sendall(POST)
            assert f.readline() == b"HTTP/1.1 100 Continue\r\n" and f.readline() == b"\r\n"
            proc.send_signal(signum)
            time.sleep(.12)
            s.sendall(b"abc")
            assert reply(f) == b"/abc" and not f.read()
        assert proc.wait(4) == 0
        if workers:
            # A signal must not lose a request that a worker is running.
            proc = subprocess.Popen(proc.args)
            time.sleep(.3)
            with connect() as s, s.makefile("rb") as f:
                s.sendall(GET.replace(b"/", b"/slow", 1))
                endless = connect()
                endless.sendall(GET.replace(b"/", b"/s/forever", 1))
                time.sleep(.05)
                proc.send_signal(signum)
                assert reply(f) == b"/slow" and not f.read()
            # A stream goes on for as long as the drain allows, and is then cut.
            with endless, endless.makefile("rb") as f:
                assert 5 < f.read().count(b"data: ") < 13
            assert proc.wait(4) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def fields(f):
    """Read the head of a reply: its status and its header lines."""
    code, lines = int(f.readline().split()[1]), []
    while (line := f.readline().strip().lower()):
        lines.append(line)
    return code, lines


def typed(exe, port, backend, threads, workers, signum):
    """What moskito.serve adds: routes with their own limits and replies."""
    def connect():
        return socket.create_connection(("127.0.0.1", port), timeout=4)

    def ask(text, f=None):
        with connect() as s, s.makefile("rb") as f:
            s.sendall(text)
            code, lines = fields(f)
            size = [int(x.split()[1]) for x in lines if x.startswith(b"content-length:")]
            assert sum(x.startswith(b"date:") for x in lines) == 1, lines
            return code, lines, b"" if text.startswith(b"HEAD") or not size else f.read(size[0])

    def post(path, body, more=b""):
        return b"POST %s HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\n%sContent-Length: %d\r\n\r\n" % (path, more, len(body)) + body

    proc = subprocess.Popen([exe, str(port), backend, str(threads), str(workers), "typed"])
    try:
        for _ in range(200):
            try:
                connect().close()
                break
            except ConnectionRefusedError:
                assert proc.poll() is None
                time.sleep(.01)
        slow = GET.replace(b"/", b"/slow", 1)
        assert ask(GET)[2] == b"/" and ask(GET.replace(b" /", b" http://h:1/", 1))[2] == b"/" and ask(GET.replace(b"/", b"http://h", 1))[2] == b"/"
        for path in (b"/%", b"/%4", b"/x%zz"):
            assert ask(GET.replace(b"/", path, 1))[0] == 400
        code, lines, _ = ask(b"OPTIONS * HTTP/1.1\r\nHost: h\r\n\r\n")
        assert code == 204 and any(x.startswith(b"allow: ") and b"get" in x for x in lines), lines
        # A route's limit counts before the body has arrived, and may exceed the general one.
        assert ask(post(b"/small", b"1234"))[2] == b"1234" and ask(post(b"/small", b"12345"))[0] == 413
        assert ask(post(b"/small", b"", b"Expect: 100-continue\r\n").replace(b"Length: 0", b"Length: 5"))[0] == 413
        chunked = b"POST /small HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n"
        assert ask(chunked + b"2\r\n12\r\n2\r\n34\r\n0\r\n\r\n")[2] == b"1234" and ask(chunked + b"2\r\n12\r\n3\r\n")[0] == 413
        assert ask(post(b"/big", b'"' + b"x" * 1500000 + b'"'))[2] == b"1500000" and ask(post(b"/", b"x" * 1100000))[0] == 413
        # Many on one connection, which share its buffer.
        with connect() as s, s.makefile("rb") as f:
            s.sendall((GET + post(b"/small", b"12") + chunked + b"1\r\n7\r\n0\r\n\r\n" + b"HEAD" + GET[3:].replace(b"/", b"/sized", 1)) * 50 + GET.replace(b"/", b"/close", 1) + GET)
            for _ in range(50):
                assert reply(f) == b"/" and reply(f) == b"12" and reply(f) == b"7"
                code, lines = fields(f)
                assert code == 200 and b"content-length: 5" in lines, lines
            code, lines = fields(f)
            assert b"connection: close" in lines and b"x-a: 1" in lines and b"date: never" not in lines
            assert b"content-type: text/plain; charset=utf-8" in lines and f.read() == b"bye"
        assert ask(GET.replace(b"/", b"/sized", 1))[0] == 500
        # Clients that leave before they are accepted delay nobody.
        with connect() as s, s.makefile("rb") as f:
            s.sendall(slow)
            time.sleep(.1)
            start = time.time()
            good = []
            for i in range(100):
                with connect() as gone:
                    gone.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\1\0\0\0\0\0\0\0")
                if i % 10 == 9:
                    good.append(connect())
                    good[-1].sendall(GET)
            for c in good:
                with c, c.makefile("rb") as g:
                    assert reply(g) == b"/"
            assert reply(f) == b"/slow" and time.time() - start < 1, time.time() - start
        # At a signal new clients are refused at once, while open requests finish on every reactor.
        many = [connect() for _ in range(max(workers, 1))]
        for s in many:
            s.sendall(slow)
        time.sleep(.05)
        proc.send_signal(signum)
        if workers:
            time.sleep(.2)
            try:
                connect().close()
                raise AssertionError("still listening")
            except ConnectionRefusedError:
                pass
        for s in many:
            with s, s.makefile("rb") as f:
                assert reply(f) == b"/slow" and not f.read()
        assert proc.wait(2) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def drain(exe, port, backend, threads, workers, signum):
    def connect():
        return socket.create_connection(("127.0.0.1", port), timeout=2)

    for path in (b"/cooperate", b"/spin"):
        proc = subprocess.Popen([exe, str(port), backend, str(threads), str(workers), "drain"])
        try:
            for _ in range(200):
                try:
                    connect().close()
                    break
                except ConnectionRefusedError:
                    assert proc.poll() is None
                    time.sleep(.01)
            with connect() as active, connect() as queued, connect() as probe:
                active.sendall(GET.replace(b"/", path, 1))
                time.sleep(.05)
                queued.sendall(GET.replace(b"/", b"/spin", 1))
                time.sleep(.05)
                # One running handler and one queued spin fill the server.
                probe.sendall(GET)
                with probe.makefile("rb") as f:
                    reply(f, code=503)
                start = time.monotonic()
                proc.send_signal(signum)
                assert not active.recv(1) and not queued.recv(1)
                closed = time.monotonic() - start
                assert .04 <= closed < .6, closed
                assert proc.wait(.6 if path == b"/cooperate" else 2) == 0
                elapsed = time.monotonic() - start
                print(path.decode(), f"sockets closed {closed:.3f}s, exited {elapsed:.3f}s")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        here = pathlib.Path(__file__).resolve().parent
        shutil.copytree(here, root / "moskito")
        (root / "workspace.blood").write_text('Workspace { toolchain: "0.0.25", members: ["moskito", "fixture"], grants: ['
            'Grant { via: ["http", "schedule"], caps: [.Clock] }, Grant { via: ["http", "tls"], caps: [.Fs] }, '
            'Grant { via: ["http", "tls.io"], caps: [.Fs, .Net] }] }')
        app = root / "fixture"
        app.mkdir()
        caps = "caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler]"
        (app / "package.blood").write_text('Package { name: "fixture", entry: "fixture.main", deps: ['
            f'Dep {{ name: "moskito", {caps} }}, Dep {{ name: "http", source: .Blood, {caps} }}] }}')
        (app / "main.blood").write_text(FIXTURE)
        exe = root / "live"
        subprocess.run(["blood", "pkg", "lock"], cwd=root, check=True)
        subprocess.run(["blood", "build", "fixture.main", "-o", exe, *sys.argv[1:]], cwd=root, check=True)
        backend = "ring" if LINUX else "kqueue"
        modes = [(suite, backend, 2, 0, signal.SIGTERM), (suite, backend, 1, 0, signal.SIGINT),
                 (suite, backend, 2, 3, signal.SIGINT), (suite, backend, 1, 3, signal.SIGTERM),
                 (typed, backend, 1, 0, signal.SIGTERM), (typed, backend, 2, 4, signal.SIGINT),
                 (suite, backend, 1, 16, signal.SIGTERM), (drain, backend, 1, 1, signal.SIGTERM)]
        with concurrent.futures.ThreadPoolExecutor() as pool:
            runs = [(m, pool.submit(m[0], exe, int(os.getenv("MOSKITO_TEST_PORT", "9221")) + i, *m[1:])) for i, m in enumerate(modes)]
        for mode, run in runs:
            print("passed" if run.exception() is None else "FAILED", mode[0].__name__, *mode[1:4])
        for _, run in runs:
            run.result()


if __name__ == "__main__":
    main()
