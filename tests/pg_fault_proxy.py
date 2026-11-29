"""tests/pg_fault_proxy.py: a TEST-ONLY TCP proxy that breaks a Postgres connection at a chosen protocol point.

Navigation:
  PgFaultProxy        listens on 127.0.0.1; forwards to the real server; faults are armed one at a time
    .url_for(url)         rewrite a SQLAlchemy URL to go through the proxy
    .arm_cut_after_commit()    forward the next COMMIT, WAIT for the server's reply, then DROP the reply and reset the
                               client connection: the server committed, the client never hears (a real lost acknowledgement)
    .arm_cut_before_commit()   on the next COMMIT, close both sides WITHOUT forwarding it: the server never sees it
                               (a real rollback after a dropped connection)
    .arm_hold_commit()         on the next COMMIT, reset the CLIENT but keep the server connection open WITHOUT forwarding it
                               (a partition: the old backend still holds its locks and waits). Then either
                               .release_held_commit(forward=True)   the late COMMIT reaches the server and commits, or
                               .release_held_commit(forward=False)  the server side is closed and the transaction aborts
    .blackhole(True)           stop forwarding in both directions (accepted connections hang): for timeout tests
    .fired                     an Event set when an armed fault has been applied

This exists because a simulated acknowledgement loss (a wrapper that commits and then raises) does not exercise the
driver's real exception path. It recognises a commit by the simple-query message psycopg sends: 'Q' + length +
'COMMIT\\0', found by PARSING the client's message framing (a message split across TCP reads is reassembled, so a
commit is never missed because of how the bytes happened to arrive). Cleartext connections only (the local test cluster
has no TLS). If the driver ever frames COMMIT differently, arm_* will never fire and tests using it fail loudly
(`fired.wait` times out; `diagnostics()` shows what the proxy saw) rather than pass vacuously. Not for production, not
imported by the application.
"""
import collections
import socket
import struct
import threading

from sqlalchemy.engine import make_url

COMMIT_MSG = b"Q" + struct.pack("!I", 4 + len(b"COMMIT\0")) + b"COMMIT\0"


class _Ctl:
    """Per-connection signals. ONE thread reads each socket: the server-side pump is the only reader of the server's
    replies, and it swallows the next reply when `swallow` is set, announcing it with `reply`. (An earlier version had the
    client-side pump also read the server socket; the two threads then raced for the reply, and when the server-side pump
    won it relayed the COMMIT's acknowledgement to the client, so the fault silently did not happen.)"""
    def __init__(self) -> None:
        self.swallow = threading.Event()
        self.reply = threading.Event()


class PgFaultProxy:
    def __init__(self, target_host: str, target_port: int) -> None:
        self._target = (target_host, target_port)
        self._srv = socket.socket()
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(64)
        self.port = self._srv.getsockname()[1]
        self._mode: str | None = None              # None | "after" | "before" | "hold"
        self._held: tuple[socket.socket, bytes, "_Ctl"] | None = None
        self._blackhole = threading.Event()
        self._lock = threading.Lock()
        self.fired = threading.Event()
        self.connections = 0
        self._socks: set[socket.socket] = set()
        self._trace: collections.deque = collections.deque(maxlen=40)    # (event, detail) for failure messages
        self._closed = False
        threading.Thread(target=self._accept_loop, name="pg-fault-proxy", daemon=True).start()

    # --- control -----------------------------------------------------------------------------
    def url_for(self, url: str) -> str:
        u = make_url(url)
        return u.set(host="127.0.0.1", port=self.port).render_as_string(hide_password=False)

    def arm_cut_after_commit(self) -> None:
        self.fired.clear()
        with self._lock:
            self._mode = "after"

    def arm_cut_before_commit(self) -> None:
        self.fired.clear()
        with self._lock:
            self._mode = "before"

    def arm_hold_commit(self) -> None:
        self.fired.clear()
        with self._lock:
            self._mode = "hold"

    def release_held_commit(self, forward: bool) -> None:
        with self._lock:
            held, self._held = self._held, None
        if held is None:
            raise RuntimeError("no commit is being held")
        server, data, ctl = held
        if forward:
            try:
                ctl.swallow.set()
                server.sendall(data)
                ctl.reply.wait(10)                 # the server has now executed the late COMMIT
            except OSError:
                pass
        self._reset(server)

    def blackhole(self, on: bool = True) -> None:
        (self._blackhole.set if on else self._blackhole.clear)()

    def diagnostics(self) -> str:
        with self._lock:
            return f"connections={self.connections} fired={self.fired.is_set()} mode={self._mode} trace={list(self._trace)}"

    def _note(self, *event) -> None:
        with self._lock:
            self._trace.append(event)

    def drop_all(self) -> None:
        with self._lock:
            socks = list(self._socks)
        for s in socks:
            self._reset(s)

    def close(self) -> None:
        self._closed = True
        try:
            self._srv.close()
        except OSError:
            pass
        self.drop_all()

    # --- plumbing ----------------------------------------------------------------------------
    @staticmethod
    def _reset(s: socket.socket) -> None:
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))   # RST, not FIN
        except OSError:
            pass
        try:
            s.close()
        except OSError:
            pass

    def _accept_loop(self) -> None:
        while not self._closed:
            try:
                client, _ = self._srv.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        if self._blackhole.is_set():                           # accept, then say nothing at all
            with self._lock:
                self._socks.add(client)
            return
        try:
            server = socket.create_connection(self._target, timeout=10)
        except OSError:
            self._reset(client)
            return
        with self._lock:
            self._socks.update((client, server))
        ctl = _Ctl()
        threading.Thread(target=self._pump_server_to_client, args=(server, client, ctl), daemon=True).start()
        self._pump_client_to_server(client, server, ctl)

    def _pump_server_to_client(self, server: socket.socket, client: socket.socket, ctl: _Ctl) -> None:
        try:
            while True:
                data = server.recv(65536)
                if not data:
                    break
                if ctl.swallow.is_set():
                    ctl.reply.set()                             # the server answered the COMMIT: it has executed it
                    continue                                    # ...and the client never hears of it
                if self._blackhole.is_set():
                    continue                                    # swallow replies
                client.sendall(data)
        except OSError:
            pass
        finally:
            self._reset(client)

    @staticmethod
    def _messages(buf: bytearray, startup: list):
        """Yield complete wire messages from `buf` (removing them). Before the protocol-3.0 startup packet the
        client sends untyped packets (SSLRequest, StartupMessage): [int32 length][payload]. After it: [type][int32 length][payload]."""
        while True:
            if startup[0]:
                if len(buf) < 8:
                    return
                n = struct.unpack("!I", buf[:4])[0]
                if len(buf) < n:
                    return
                code = struct.unpack("!I", buf[4:8])[0]
                msg = bytes(buf[:n])
                del buf[:n]
                if code == 196608:                      # protocol 3.0 startup: typed messages follow
                    startup[0] = False
                yield "startup", msg
            else:
                if len(buf) < 5:
                    return
                n = struct.unpack("!I", buf[1:5])[0]
                if len(buf) < 1 + n:
                    return
                msg = bytes(buf[:1 + n])
                del buf[:1 + n]
                yield chr(msg[0]), msg

    def _pump_client_to_server(self, client: socket.socket, server: socket.socket, ctl: _Ctl) -> None:
        buf, startup = bytearray(), [True]
        try:
            while True:
                data = client.recv(65536)
                if not data:
                    break
                if self._blackhole.is_set():
                    continue                                    # swallow requests
                buf += data
                for kind, msg in self._messages(buf, startup):
                    is_commit = kind == "Q" and msg == COMMIT_MSG
                    if kind == "Q":
                        self._note("Q", msg[5:25])
                    mode = None
                    if is_commit:
                        with self._lock:
                            mode, self._mode = self._mode, None
                    if mode == "before":
                        self.fired.set()
                        self._reset(server)
                        self._reset(client)
                        return
                    if mode == "hold":
                        with self._lock:
                            self._held = (server, msg, ctl)
                        self.fired.set()
                        self._reset(client)             # the client's connection dies; the server's stays open, un-committed
                        return                          # (the server socket is deliberately NOT closed here)
                    if mode == "after":
                        ctl.swallow.set()                   # drop the server's answer to this COMMIT (see _Ctl)
                    server.sendall(msg)
                    if mode == "after":
                        # wait until the server has executed the COMMIT and answered, THEN reset the client
                        ctl.reply.wait(10)
                        self.fired.set()
                        self._reset(client)
                        self._reset(server)
                        return
        except OSError:
            pass
        finally:
            with self._lock:
                held = self._held is not None and self._held[0] is server
            if not held:
                self._reset(server)
