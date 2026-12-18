from std.ffi import c_int, external_call
from std.memory import Layout, Pointer, alloc
from std.os import getenv
from std.pathlib import Path

from json import JsonWriter, ParserConfig, Value, deserialize_json, loads

from flare.dns import resolve, resolve_v4
from flare.grpc import GrpcCallContext, GrpcService, GrpcUnary, GrpcUnaryReply
from flare.grpc.proto import ProtoReader, ProtoWriter
from flare.http import (
    Compress,
    FileServer,
    Handler,
    HttpServer,
    Request,
    Response,
    Router,
    ServerConfig,
    Template,
    TemplateContext,
    WsUpgrade,
    ok,
    ok_json_of,
)
from flare.http.cancel import CancelReason
from flare.http.deferred import Park, Pending, Poll, defer
from flare.net import IpAddr, SocketAddr
from flare.pg import (
    PgCall,
    PgConfig,
    PgErrorKind,
    PgParams,
    PgPool,
    PgResult,
    PgStatement,
)
from flare.quic import QuicServerConfig
from flare.runtime import SharedCache
from flare.runtime._thread import ThreadHandle
from flare.runtime.timer_fd import TimerFd
from flare.tls import RustlsQuicConfig, TlsServerConfig, TLS_PROTOCOL_TLS13
from flare.ws.client import WsMessage
from flare.ws.server_reactor import WsReactorHandler, WsSession


def _int(s: String) -> Int:
    try:
        return Int(s)
    except:
        return 0


def _nonneg_int(s: String) -> Optional[Int]:
    var b = s.as_bytes()
    if len(b) == 0 or len(b) > 18:
        return None
    var v = 0
    for i in range(len(b)):
        if b[i] < UInt8(ord("0")) or b[i] > UInt8(ord("9")):
            return None
        v = v * 10 + Int(b[i] - UInt8(ord("0")))
    return v


def _text(body: String) -> Response:
    var r = ok(body)
    try:
        r.headers.set("Content-Type", "text/plain")
    except:
        pass
    return r^


def _is_valid_utf8(data: Span[UInt8, _]) -> Bool:
    """Strict RFC 3629 UTF-8 validation (rejects overlongs, surrogates, >U+10FFFF).
    """
    var n = len(data)
    var i = 0
    while i < n:
        var b0 = Int(data[i])
        if b0 < 0x80:
            i += 1
        elif b0 >= 0xC2 and b0 <= 0xDF:
            if i + 1 >= n or (Int(data[i + 1]) & 0xC0) != 0x80:
                return False
            i += 2
        elif b0 >= 0xE0 and b0 <= 0xEF:
            if i + 2 >= n:
                return False
            var b1 = Int(data[i + 1])
            var b2 = Int(data[i + 2])
            if (b1 & 0xC0) != 0x80 or (b2 & 0xC0) != 0x80:
                return False
            if b0 == 0xE0 and b1 < 0xA0:
                return False
            if b0 == 0xED and b1 >= 0xA0:
                return False
            i += 3
        elif b0 >= 0xF0 and b0 <= 0xF4:
            if i + 3 >= n:
                return False
            var b1 = Int(data[i + 1])
            var b2 = Int(data[i + 2])
            var b3 = Int(data[i + 3])
            if (
                (b1 & 0xC0) != 0x80
                or (b2 & 0xC0) != 0x80
                or (b3 & 0xC0) != 0x80
            ):
                return False
            if b0 == 0xF0 and b1 < 0x90:
                return False
            if b0 == 0xF4 and b1 > 0x8F:
                return False
            i += 4
        else:
            return False
    return True


def _write_transformed(v: Value, k: Int, mut w: JsonWriter) raises:
    """Serialize ``v`` into ``w``, reversing every array and rotating right by ``k``.
    """
    if v.is_null():
        w.write_null()
    elif v.is_bool():
        w.write_bool(v.bool_value())
    elif v.is_int():
        w.write_int(v.int_value())
    elif v.is_uint():
        w.write_uint(v.uint_value())
    elif v.is_float():
        w.write_float(v.float_value())
    elif v.is_string():
        w.write_string(v.string_value())
    elif v.is_array():
        w.write_byte(UInt8(ord("[")))
        var n = len(v)
        if n > 0:
            var rot = k % n
            for out_i in range(n):
                if out_i > 0:
                    w.write_byte(UInt8(ord(",")))
                var orig_i = n - 1 - ((out_i - rot + n) % n)
                _write_transformed(v[orig_i], k, w)
        w.write_byte(UInt8(ord("]")))
    elif v.is_object():
        w.write_byte(UInt8(ord("{")))
        var first = True
        for entry in v.items():
            if not first:
                w.write_byte(UInt8(ord(",")))
            first = False
            w.write_string(entry[0])
            w.write_byte(UInt8(ord(":")))
            _write_transformed(entry[1], k, w)
        w.write_byte(UInt8(ord("}")))


def _delay_ms(s: String) -> Int:
    """Decimal milliseconds in ``0..60000``, else ``-1`` (a 400)."""
    var b = s.as_bytes()
    if len(b) < 1 or len(b) > 5:
        return -1
    var v = 0
    for i in range(len(b)):
        if b[i] < UInt8(ord("0")) or b[i] > UInt8(ord("9")):
            return -1
        v = v * 10 + Int(b[i] - UInt8(ord("0")))
    if v > 60_000:
        return -1
    return v


struct DelayPending(Pending):
    """One ``/delay/{ms}`` request: park on a one-shot timer, then echo the
    delay. The timer is an fd, so the worker keeps serving other requests."""

    var timer: TimerFd
    var ms: Int
    var armed: Bool

    def __init__(out self, ms: Int) raises:
        self.timer = TimerFd()
        self.ms = ms
        self.armed = False

    def poll(mut self, mut park: Park) raises -> Poll:
        if not self.armed:
            self.armed = True
            self.timer.arm(self.ms)
            return Poll.readable(self.timer.fd())
        return Poll.ready(_text(String(self.ms)))

    def release(mut self, reason: Int):
        self.timer.disarm()


def baseline(req: Request) raises -> Response:
    var sum = _int(req.query_param("a")) + _int(req.query_param("b"))
    if len(req.body) > 0:
        sum += _int(String(StringSpan(unsafe_from_utf8=Span(req.body))))
    return _text(String(sum))


def pipeline(req: Request) raises -> Response:
    return _text("ok")


def echo(req: Request) raises -> Response:
    var r = Response(status=200, body=req.body.copy())
    r.headers.set("Content-Type", "application/octet-stream")
    return r^


def dynamic_json(req: Request) raises -> Response:
    if req.method != "POST":
        return _status(405, "Method Not Allowed")
    var kp = req.query_param("k")
    var k = 0
    if kp.byte_length() > 0:
        var parsed_k = _nonneg_int(kp)
        if not parsed_k:
            return _status(400, "Bad Request")
        k = parsed_k.value()
    if len(req.body) == 0 or not _is_valid_utf8(Span(req.body)):
        return _status(400, "Bad Request")
    var text = String(StringSpan(unsafe_from_utf8=Span(req.body)))
    try:
        var doc = loads(text, ParserConfig(max_depth=512))
        var w = JsonWriter(capacity=len(req.body) + 64)
        _write_transformed(doc, k, w)
        var r = Response(status=200, body=w^.finish())
        r.headers.set("Content-Type", "application/json")
        return r^
    except:
        return _status(400, "Bad Request")


def spec_route(req: Request) raises -> Response:
    if req.method == "GET":
        return _text("flare-spec")
    if req.method == "HEAD":
        var r = Response(status=200, body=List[UInt8]())
        r.headers.set("Content-Type", "text/plain")
        return r^
    if req.method == "OPTIONS":
        var r = Response(status=200, body=List[UInt8]())
        r.headers.set("Allow", "GET, HEAD, POST, OPTIONS")
        return r^
    if req.method == "POST":
        var r = Response(status=200, body=req.body.copy())
        r.headers.set("Content-Type", "application/octet-stream")
        return r^
    return _status(405, "Method Not Allowed")


def spec_headers_route(req: Request) raises -> Response:
    if req.method != "GET" and req.method != "POST":
        return _status(405, "Method Not Allowed")
    var out = String(capacity_bytes=512)
    for i in range(req.headers.len()):
        out += req.headers.name_at(i)
        out += ": "
        out += req.headers.value_at(i)
        out += "\r\n"
    return _text(out)


@fieldwise_init
struct Rating(Copyable):
    var score: Int
    var count: Int


@fieldwise_init
struct Item(Copyable):
    var id: Int
    var name: String
    var category: String
    var price: Int
    var quantity: Int
    var active: Bool
    var tags: List[String]
    var rating: Rating


@fieldwise_init
struct ItemOut(Copyable):
    var id: Int
    var name: String
    var category: String
    var price: Int
    var quantity: Int
    var active: Bool
    var tags: List[String]
    var rating: Rating
    var total: Int


@fieldwise_init
struct JsonBody(Movable):
    var items: List[ItemOut]
    var count: Int


@fieldwise_init
struct Json(Copyable, Handler):
    var items: List[Item]

    def serve(self, req: Request) raises -> Response:
        var q = req.url.find("?")
        var end = q.value() if q else req.url.byte_length()
        var jp = req.url.find("/json/")
        if not jp:
            return Response(status=400, reason="Bad Request")
        var start = jp.value() + 6
        var count = _int(String(req.url[byte=start:end]))
        if count < 1 or count > len(self.items):
            return Response(status=400, reason="Bad Request")
        var mp = req.query_param("m")
        var m = _int(mp) if mp.byte_length() > 0 else 1
        var out = List[ItemOut](capacity=count)
        for i in range(count):
            ref it = self.items[i]
            out.append(
                ItemOut(
                    it.id,
                    it.name,
                    it.category,
                    it.price,
                    it.quantity,
                    it.active,
                    it.tags.copy(),
                    it.rating.copy(),
                    it.price * it.quantity * m,
                )
            )
        return ok_json_of(JsonBody(out^, count))


@fieldwise_init
struct GetSum(Copyable, GrpcUnary):
    var unused: Int

    def serve_unary(
        mut self, ctx: GrpcCallContext, request_bytes: Span[UInt8, _]
    ) raises -> GrpcUnaryReply:
        var rd = ProtoReader(request_bytes)
        var a: Int64 = 0
        var b: Int64 = 0
        while rd.has_more():
            var tag = rd.read_tag()
            if tag[0] == 1:
                a = rd.read_int64()
            elif tag[0] == 2:
                b = rd.read_int64()
            else:
                rd.skip(tag[1])
        var w = ProtoWriter()
        w.write_int64(1, a + b)
        return GrpcUnaryReply.ok(w.take())


# ── Postgres-backed routes: /async-db, /fortunes and /api/* ───────────────────

comptime ITEM_TTL_MS = 1_000
comptime USER_TTL_MS = 30_000

comptime Q_RANGE = 0
comptime Q_ITEM = 1
comptime Q_UPDATE = 2
comptime Q_USER = 3
comptime Q_FORTUNES = 4

comptime RUNTIME_FORTUNE = "Additional fortune added at request time."


def _str_lt(a: String, b: String) -> Bool:
    """Byte-ordinal ``a < b`` for fortune ordering."""
    var x = a.as_bytes()
    var y = b.as_bytes()
    var n = min(len(x), len(y))
    for i in range(n):
        if x[i] != y[i]:
            return x[i] < y[i]
    return len(x) < len(y)


@fieldwise_init
struct _Fortunes(Copyable):
    var layout: Template
    var row: Template


def _make_fortunes() raises -> Int:
    var p = alloc(Layout[_Fortunes](length=1)).unsafe_leak()
    p.unsafe_write(
        _Fortunes(
            Template.compile(
                "<!DOCTYPE html><html><head><title>Fortunes</title></head>"
                "<body><table><tr><th>id</th><th>message</th></tr>"
                "{{ rows | safe }}</table></body></html>"
            ),
            Template.compile(
                "<tr><td>{{ id }}</td><td>{{ message }}</td></tr>"
            ),
        )
    )
    return Int(p)


def _render_fortunes(
    tpl: Int, ids: List[Int], msgs: List[String]
) raises -> String:
    var n = len(msgs)
    var at = n
    for i in range(n):
        if _str_lt(RUNTIME_FORTUNE, msgs[i]):
            at = i
            break
    ref f = Pointer[_Fortunes, MutUntrackedOrigin](unsafe_from_address=tpl)[]
    var ctx = TemplateContext()
    var rows = String(capacity_bytes=32_768)
    for i in range(n + 1):
        if i == at:
            ctx.set("id", "0")
            ctx.set("message", RUNTIME_FORTUNE)
        elif i < at:
            ctx.set("id", String(ids[i]))
            ctx.set("message", msgs[i])
        else:
            ctx.set("id", String(ids[i - 1]))
            ctx.set("message", msgs[i - 1])
        rows += f.row.render(ctx)
    ctx.set("rows", rows)
    return f.layout.render(ctx)


def _int4(s: String) -> Optional[Int]:
    """`[-]digits` in the PostgreSQL integer range, else None."""
    var b = s.as_bytes()
    var i = 0
    if len(b) > 0 and b[0] == UInt8(ord("-")):
        i = 1
    if len(b) - i < 1 or len(b) - i > 10:
        return None
    var v = 0
    for j in range(i, len(b)):
        if b[j] < UInt8(ord("0")) or b[j] > UInt8(ord("9")):
            return None
        v = v * 10 + Int(b[j] - UInt8(ord("0")))
    if i == 1:
        v = -v
    if v < -2147483648 or v > 2147483647:
        return None
    return v


def _status(code: Int, reason: String) -> Response:
    return Response(status=code, reason=reason)


def _hit(var body: List[UInt8]) raises -> Response:
    var r = Response(status=200, body=body^)
    r.headers.set("Content-Type", "application/json")
    r.headers.set("X-Cache", "HIT")
    return r^


def _has_nul(s: String) -> Bool:
    for b in s.as_bytes():
        if b == 0:
            return True
    return False


@fieldwise_init
struct DbItems(Movable):
    var items: List[Item]
    var count: Int


@fieldwise_init
struct User(Movable):
    var id: Int
    var name: String
    var email: String
    var plan: String


def _row_item(res: PgResult, r: Int) raises -> Item:
    var active = String(res.text(r, 5))
    if active != "t" and active != "f":
        raise Error("items.active: not a boolean")
    return Item(
        res.int(r, 0),
        String(res.text(r, 1)),
        String(res.text(r, 2)),
        res.int(r, 3),
        res.int(r, 4),
        active == "t",
        deserialize_json[List[String]](String(res.text(r, 6))),
        Rating(res.int(r, 7), res.int(r, 8)),
    )


struct DbCall(Pending):
    var call: PgCall
    var kind: Int
    var cache: SharedCache
    var key: String
    var tpl: Int

    def __init__(
        out self,
        var call: PgCall,
        kind: Int,
        cache: SharedCache,
        key: String,
        tpl: Int = 0,
    ):
        self.call = call^
        self.kind = kind
        self.cache = cache.copy()
        self.key = key
        self.tpl = tpl

    def poll(mut self, mut park: Park) raises -> Poll:
        var done = False
        var ek = 0
        var etext = String()
        try:
            done = self.call.poll(park)
        except e:
            ek = e.kind
            etext = String(e)
        if self.kind == Q_UPDATE and (done or ek != 0):
            _ = self.cache.invalidate(self.key)
        if ek == PgErrorKind.UNAVAILABLE or ek == PgErrorKind.LIMIT:
            return Poll.ready(_status(503, "Service Unavailable"))
        if ek == PgErrorKind.PROTOCOL:
            return Poll.ready(_status(502, "Bad Gateway"))
        if ek != 0:
            raise Error("pg failed: " + etext)
        if not done:
            return self.call.wait()
        var res = self.call.take_result()
        if self.kind == Q_FORTUNES:
            var ids = List[Int](capacity=res.rows())
            var msgs = List[String](capacity=res.rows())
            for r in range(res.rows()):
                ids.append(res.int(r, 0))
                msgs.append(String(res.text(r, 1)))
            var resp = ok(_render_fortunes(self.tpl, ids, msgs))
            resp.headers.set("Content-Type", "text/html; charset=UTF-8")
            return Poll.ready(resp^)
        if self.kind == Q_RANGE:
            var items = List[Item](capacity=res.rows())
            for r in range(res.rows()):
                items.append(_row_item(res, r))
            var n = len(items)
            return Poll.ready(ok_json_of(DbItems(items^, n)))
        if self.kind == Q_UPDATE:
            if res.rows_affected() == 0:
                return Poll.ready(_status(404, "Not Found"))
            return Poll.ready(_status(204, "No Content"))
        if res.rows() == 0:
            return Poll.ready(_status(404, "Not Found"))
        var resp: Response
        var ttl: Int
        if self.kind == Q_ITEM:
            resp = ok_json_of(_row_item(res, 0))
            ttl = ITEM_TTL_MS
        else:
            resp = ok_json_of(
                User(
                    res.int(0, 0),
                    String(res.text(0, 1)),
                    String(res.text(0, 2)),
                    String(res.text(0, 3)),
                )
            )
            ttl = USER_TTL_MS
        _ = self.cache.put(self.key, resp.body, ttl)
        resp.headers.set("X-Cache", "MISS")
        return Poll.ready(resp^)

    def release(mut self, reason: Int):
        if self.kind == Q_UPDATE and reason != CancelReason.NONE:
            _ = self.cache.invalidate(self.key)


@fieldwise_init
struct Db(Copyable):
    var pool: PgPool
    var by_price: PgStatement
    var item: PgStatement
    var update: PgStatement
    var user: PgStatement
    var fortunes: PgStatement


def _db(var pool: PgPool) raises -> Db:
    var rng = pool.prepare(
        "SELECT id, name, category, price, quantity, active, tags,"
        " rating_score, rating_count FROM items WHERE price BETWEEN $1 AND"
        " $2 LIMIT $3"
    )
    var item = pool.prepare(
        "SELECT id, name, category, price, quantity, active, tags,"
        " rating_score, rating_count FROM items WHERE id = $1"
    )
    var upd = pool.prepare(
        "UPDATE items SET name = $2, price = $3, quantity = $4 WHERE id = $1"
    )
    var user = pool.prepare(
        "SELECT id, name, email, plan FROM users WHERE id = $1"
    )
    var fortunes = pool.prepare(
        'SELECT id, message FROM fortune ORDER BY message COLLATE "C"'
    )
    return Db(pool^, rng, item, upd, user, fortunes)


def _resolve(host: String) raises -> IpAddr:
    try:
        return IpAddr.parse(host)
    except:
        pass
    var ips: List[IpAddr]
    try:
        ips = resolve_v4(host)
    except:
        ips = resolve(host)
    if len(ips) == 0:
        raise Error("DATABASE_URL: host does not resolve")
    return ips[0].copy()


def pg_config(url: String, per_worker: Int) raises -> PgConfig:
    var bad = String(
        "DATABASE_URL: expected postgres://user:password@host[:port]/database"
    )
    var rest: String
    if url.startswith("postgres://"):
        rest = String(url[byte=11:])
    elif url.startswith("postgresql://"):
        rest = String(url[byte=13:])
    else:
        raise Error(bad)
    if "%" in rest or "?" in rest or "[" in rest:
        raise Error(bad)
    var at_opt = rest.rfind("@")
    if not at_opt or at_opt.value() <= 0:
        raise Error(bad)
    var at = at_opt.value()
    var cred = String(rest[byte=:at])
    var tail = String(rest[byte = at + 1 :])
    var slash_opt = tail.find("/")
    if not slash_opt or slash_opt.value() <= 0:
        raise Error(bad)
    var slash = slash_opt.value()
    var colon_opt = cred.find(":")
    var user = cred
    var password = String()
    if colon_opt:
        var colon = colon_opt.value()
        user = String(cred[byte=:colon])
        password = String(cred[byte = colon + 1 :])
    var host = String(tail[byte=:slash])
    var port = 5432
    var pc_opt = host.find(":")
    if pc_opt:
        var pc = pc_opt.value()
        var p = _int4(String(host[byte = pc + 1 :]))
        if not p or p.value() < 1 or p.value() > 65535:
            raise Error(bad)
        port = p.value()
        var name = String(host[byte=:pc])
        host = name^
    var ip = _resolve(host)
    return PgConfig(
        addr=SocketAddr(ip, UInt16(port)),
        user=user,
        password=password,
        database=String(tail[byte = slash + 1 :]),
        max_connections=per_worker,
        allow_trust=ip.is_loopback(),
    )


struct App(Copyable, Handler):
    var router: Router
    var json: Compress[Json]
    var files: FileServer
    var grpc: GrpcService[GetSum]
    var db: Optional[Db]
    var cache: SharedCache
    var fortunes_tpl: Int

    def __init__(out self, var items: List[Item], var db: Optional[Db]) raises:
        self.router = Router()
        self.router.get("/baseline11", baseline)
        self.router.post("/baseline11", baseline)
        self.router.get("/baseline2", baseline)
        self.router.get("/public/baseline", baseline)
        self.router.get("/pipeline", pipeline)
        self.router.post("/echo", echo)
        self.json = Compress(Json(items^), brotli_quality=1, gzip_level=1)
        self.files = FileServer.new("/data", precompressed=True)
        self.grpc = GrpcService(GetSum(0))
        self.db = db^
        self.cache = SharedCache(max_entries=32_768, max_bytes=32 << 20)
        self.fortunes_tpl = _make_fortunes()

    def serve(self, req: Request) raises -> Response:
        var q = req.url.find("?")
        var path = String(req.url[byte = : q.value()]) if q else req.url
        if path == "/json":
            return dynamic_json(req)
        if req.url.startswith("/json/") or req.url.startswith("/public/json/"):
            return self.json.serve(req)
        if req.url.startswith("/static/"):
            return self.files.serve(req)
        if req.url.startswith("/benchmark.BenchmarkService/"):
            return self.grpc.serve(req)
        if req.url.startswith("/delay/"):
            return self.serve_delay(req)
        if path == "/spec":
            return spec_route(req)
        if path == "/spec/headers":
            return spec_headers_route(req)
        if (
            req.url.startswith("/async-db")
            or req.url.startswith("/api/")
            or req.url.startswith("/fortunes")
        ):
            return self.serve_db(req)
        return self.router.serve(req)

    def serve_delay(self, req: Request) raises -> Response:
        if req.method != "GET":
            return _status(405, "Method Not Allowed")
        var q = req.url.find("?")
        var path = String(req.url[byte = : q.value()]) if q else req.url
        var ms = _delay_ms(String(path[byte=7:]))
        if ms < 0:
            return _status(400, "Bad Request")
        return defer(DelayPending(ms))

    def _defer(
        self,
        stmt: PgStatement,
        var p: PgParams,
        kind: Int,
        key: String,
        tpl: Int = 0,
    ) raises -> Response:
        return defer(
            DbCall(
                self.db.value().pool.call(stmt, p^), kind, self.cache, key, tpl
            )
        )

    def serve_db(self, req: Request) raises -> Response:
        var q = req.url.find("?")
        var path = String(req.url[byte = : q.value()]) if q else req.url
        var p = PgParams()
        if path == "/fortunes":
            if req.method != "GET":
                return _status(405, "Method Not Allowed")
            if not self.db:
                return _status(503, "Service Unavailable")
            var fp = PgParams()
            return self._defer(
                self.db.value().fortunes, fp^, Q_FORTUNES, "", self.fortunes_tpl
            )
        if path == "/async-db":
            if req.method != "GET":
                return _status(405, "Method Not Allowed")
            var lo = _int4(req.query_param_or("min", "10"))
            var hi = _int4(req.query_param_or("max", "50"))
            var lim = _int4(req.query_param_or("limit", "50"))
            if not lo or not hi or not lim:
                return _status(400, "Bad Request")
            if not self.db:
                return _status(503, "Service Unavailable")
            p.add(lo.value())
            p.add(hi.value())
            p.add(min(max(lim.value(), 1), 50))
            return self._defer(self.db.value().by_price, p^, Q_RANGE, "")
        if path == "/api/me":
            if req.method != "GET":
                return _status(405, "Method Not Allowed")
            var raw = req.headers.get("X-User-Id")
            if raw.byte_length() == 0:
                return _status(401, "Unauthorized")
            var uid = _int4(raw)
            if not uid:
                return _status(400, "Bad Request")
            var key = String("user:", uid.value())
            var body = List[UInt8]()
            if self.cache.get(key, body):
                return _hit(body^)
            if not self.db:
                return _status(503, "Service Unavailable")
            p.add(uid.value())
            return self._defer(self.db.value().user, p^, Q_USER, key)
        if not path.startswith("/api/items/"):
            return _status(404, "Not Found")
        var id = _int4(String(path[byte=11:]))
        if not id:
            return _status(400, "Bad Request")
        var key = String("item:", id.value())
        if req.method == "GET":
            var body = List[UInt8]()
            if self.cache.get(key, body):
                return _hit(body^)
            if not self.db:
                return _status(503, "Service Unavailable")
            p.add(id.value())
            return self._defer(self.db.value().item, p^, Q_ITEM, key)
        if req.method != "POST":
            return _status(405, "Method Not Allowed")
        var name: String
        var price: Optional[Int]
        var qty: Optional[Int]
        try:
            var v = req.json()
            if not v.is_object():
                return _status(400, "Bad Request")
            var n = v.get("name")
            var pr = v.get("price")
            var qu = v.get("quantity")
            if (
                not n
                or not pr
                or not qu
                or not n.value().is_string()
                or not pr.value().is_int()
                or not qu.value().is_int()
            ):
                return _status(400, "Bad Request")
            name = n.value().string_value()
            price = _int4(String(Int(pr.value().int_value())))
            qty = _int4(String(Int(qu.value().int_value())))
        except:
            return _status(400, "Bad Request")
        if not price or not qty or _has_nul(name):
            return _status(400, "Bad Request")
        if not self.db:
            return _status(503, "Service Unavailable")
        p.add(id.value())
        p.add(name)
        p.add(price.value())
        p.add(qty.value())
        return self._defer(self.db.value().update, p^, Q_UPDATE, key)


@fieldwise_init
struct WsEcho(Copyable, WsReactorHandler):
    def on_open(mut self, mut ws: WsSession) raises:
        pass

    def on_message(mut self, mut ws: WsSession, var msg: WsMessage) raises:
        if msg.is_text:
            ws.send_text(msg.as_text())
        else:
            ws.send_binary(msg.as_binary())

    def on_close(mut self, mut ws: WsSession, code: Int):
        pass


struct _CertWatchCtx(Movable):
    var srv_addr: Int
    var cert_path: String

    def __init__(out self, srv_addr: Int, cert_path: String):
        self.srv_addr = srv_addr
        self.cert_path = cert_path


def _cert_watch_entry(
    raw: Pointer[UInt8, MutUntrackedOrigin],
) -> Pointer[UInt8, MutUntrackedOrigin]:
    var ctx_ptr = raw.unsafe_bitcast[_CertWatchCtx]()
    var srv_addr = ctx_ptr[].srv_addr
    var cert_path = ctx_ptr[].cert_path
    var last = String()
    try:
        last = Path(cert_path).read_text()
    except:
        pass
    while True:
        _ = external_call["usleep", c_int](c_int(250_000))
        try:
            var cur = Path(cert_path).read_text()
            if cur != last and cur.byte_length() > 0:
                ref srv = Pointer[HttpServer, MutUntrackedOrigin](
                    unsafe_from_address=srv_addr
                )[]
                srv.reload_tls()
                last = cur^
        except:
            pass


def main() raises:
    var f = open(getenv("DATASET", "/data/dataset.json"), "r")
    var items = deserialize_json[List[Item]](f.read())
    f^.close()
    var workers = max(_int(getenv("WORKERS", "1")), 1)
    var db = Optional[Db]()
    var url = getenv("DATABASE_URL", "")
    if url.byte_length() > 0:
        var total = _int(getenv("DATABASE_MAX_CONN", "256"))
        if total < workers:
            raise Error("DATABASE_MAX_CONN must be at least WORKERS")
        db = Optional[Db](
            _db(PgPool(pg_config(url, min(total // workers, 1024))))
        )
    var app = App(items^, db^)
    var mode = getenv("MODE", "plain")
    var port = UInt16(_int(getenv("PORT", "8080")))
    var addr = SocketAddr(IpAddr.parse("0.0.0.0"), port)
    var cert_dir = getenv("CERT_DIR", "/certs")

    if mode == "tls":
        var alpn = List[String]()
        for p in getenv("ALPN", "h2,http/1.1").split(","):
            alpn.append(String(p))
        var cert_file = cert_dir + "/server.crt"
        var key_file = cert_dir + "/server.key"
        var tls_cfg = TlsServerConfig(
            cert_file=cert_file,
            key_file=key_file,
            alpn=alpn^,
            min_protocol=TLS_PROTOCOL_TLS13,
            enable_session_tickets=True,
        )
        var srv_cfg = ServerConfig()
        srv_cfg.max_body_size = 2 * 1024 * 1024
        var srv = HttpServer.bind_tls(addr, tls_cfg^, srv_cfg^)
        if getenv("RELOAD_CERTS", "0") == "1":
            var wctx = alloc(Layout[_CertWatchCtx](length=1)).unsafe_leak()
            wctx.unsafe_write(_CertWatchCtx(Int(Pointer(to=srv)), cert_file))
            var watcher = ThreadHandle.spawn[_cert_watch_entry](
                wctx.unsafe_bitcast[UInt8]()
            )
            watcher.detach()
        srv.serve(app^, num_workers=workers, pin_cores=False)
    elif mode == "h3":
        var tls = RustlsQuicConfig()
        tls.cert_chain_pem = Path(cert_dir + "/server.crt").read_text()
        tls.private_key_pem = Path(cert_dir + "/server.key").read_text()
        tls.alpn_protocols = List[String]()
        tls.alpn_protocols.append("h3")
        var udp = QuicServerConfig()
        udp.host = "::"
        udp.port = port
        udp.rustls_config = tls^
        udp.num_workers = workers
        var srv = HttpServer.bind_with_http3(
            SocketAddr(IpAddr.localhost(), UInt16(0)), udp^
        )
        srv.serve_http3[App](app^)
    else:
        var cfg = ServerConfig()
        cfg.max_body_size = 2 * 1024 * 1024
        cfg.idle_timeout_ms = 75_000
        cfg.max_keepalive_requests = 1_000_000
        cfg.ws = WsUpgrade.on_reactor(WsEcho())
        var srv = HttpServer.bind(addr, cfg^)
        srv.serve(app^, num_workers=workers, pin_cores=False)
