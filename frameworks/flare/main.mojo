from std.bit import byte_swap
from std.ffi import c_int, external_call
from std.memory import ArcPointer, Layout, Pointer, alloc
from std.os import getenv
from std.pathlib import Path

from json import (
    JsonSlice,
    JsonStr,
    JsonWriteable,
    JsonWriter,
    ParserConfig,
    Value,
    deserialize_json,
    loads,
    serialize_json_into,
)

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
    TemplateError,
    TemplateFieldWriter,
    TemplateRows,
    WsUpgrade,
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


@always_inline
def _parse_int_bytes(b: Span[UInt8, _]) -> Int:
    var n = len(b)
    if n == 0:
        return 0
    var i = 0
    var neg = False
    if b[0] == UInt8(45):  # '-'
        neg = True
        i = 1
    elif b[0] == UInt8(43):  # '+'
        i = 1
    if i >= n:
        return 0
    var acc = 0
    while i < n:
        var c = b[i]
        if c < UInt8(48) or c > UInt8(57):
            return 0
        acc = acc * 10 + Int(c - UInt8(48))
        i += 1
    return -acc if neg else acc


@always_inline
def _sum_ab_from_url(url: String) -> Int:
    var b = url.as_bytes()
    var n = len(b)
    var q = -1
    for i in range(n):
        if b[i] == UInt8(63):  # '?'
            q = i + 1
            break
    if q < 0 or q >= n:
        return 0
    var a_val = 0
    var b_val = 0
    var pos = q
    while pos < n:
        var amp = n
        for j in range(pos, n):
            if b[j] == UInt8(38):  # '&'
                amp = j
                break
        if pos + 2 <= amp and b[pos + 1] == UInt8(61):  # '='
            var key = b[pos]
            if key == UInt8(97):  # 'a'
                a_val = _parse_int_bytes(b[pos + 2 : amp])
            elif key == UInt8(98):  # 'b'
                b_val = _parse_int_bytes(b[pos + 2 : amp])
        pos = amp + 1
    return a_val + b_val


def _text(body: String) -> Response:
    return Response.ok_inline_bytes("text/plain", body.as_bytes())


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


@always_inline
def _parse_delay_ms_slice(b: Span[UInt8, _], start: Int, end: Int) -> Int:
    """Decimal milliseconds in ``0..60000``, else ``-1`` (a 400)."""
    var n = end - start
    if n < 1 or n > 5:
        return -1
    var v = 0
    for i in range(start, end):
        var c = b[i]
        if c < UInt8(48) or c > UInt8(57):
            return -1
        v = v * 10 + Int(c - UInt8(48))
    if v > 60_000:
        return -1
    return v


struct DelayPending(Pending):
    """Suspend the request for ``ms`` milliseconds on the worker timer wheel."""

    var ms: Int
    var waited: Bool

    def __init__(out self, ms: Int):
        self.ms = ms
        self.waited = False

    def poll(mut self, mut park: Park) raises -> Poll:
        if not self.waited:
            self.waited = True
            return Poll.after_ms(self.ms)
        return Poll.ready(Response.ok_inline_int(self.ms))

    def release(mut self, reason: Int):
        pass


def baseline(req: Request) raises -> Response:
    var sum = _sum_ab_from_url(req.url)
    if len(req.body) > 0:
        sum += _parse_int_bytes(Span[UInt8, _](req.body))
    return Response.ok_inline_int(sum)


def pipeline(req: Request) raises -> Response:
    return Response.ok_inline_bytes("text/plain", "ok".as_bytes())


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
struct ItemOutView[o1: ImmOrigin, o2: ImmOrigin, o3: ImmOrigin](Copyable):
    var id: Int
    var name: JsonStr[Self.o1]
    var category: JsonStr[Self.o2]
    var price: Int
    var quantity: Int
    var active: Bool
    var tags: JsonSlice[String, Self.o3]
    var rating: Rating
    var total: Int


struct JsonBodyView[o: ImmOrigin](JsonWriteable):
    var items: Span[Item, Self.o]
    var count: Int
    var m: Int

    @always_inline
    def __init__(out self, items: Span[Item, Self.o], count: Int, m: Int):
        self.items = items
        self.count = count
        self.m = m

    @always_inline
    def write_json(self, mut w: JsonWriter) raises:
        w.write_comptime_bytes['{"items":[']()
        var ptr = self.items.unsafe_ptr()
        for i in range(self.count):
            if i > 0:
                w.write_byte(UInt8(0x2C))
            ref it = ptr.unsafe_offset(i)[]
            var view = ItemOutView(
                it.id,
                JsonStr(it.name.as_bytes()),
                JsonStr(it.category.as_bytes()),
                it.price,
                it.quantity,
                it.active,
                JsonSlice(Span(it.tags)),
                it.rating.copy(),
                it.price * it.quantity * self.m,
            )
            serialize_json_into(w, view)
        w.write_comptime_bytes['],"count":']()
        w.write_int(Int64(self.count))
        w.write_byte(UInt8(0x7D))


@always_inline
def _parse_pos_int_slice(b: Span[UInt8, _], start: Int, end: Int) -> Int:
    if start >= end:
        return 0
    var acc = 0
    for i in range(start, end):
        var c = b[i]
        if c < UInt8(48) or c > UInt8(57):
            return 0
        acc = acc * 10 + Int(c) - 48
    return acc


@fieldwise_init
struct Json(Copyable, Handler):
    var items: List[Item]

    def serve(self, req: Request) raises -> Response:
        var b = req.url.as_bytes()
        var n = len(b)
        var end = n
        for i in range(n):
            if b[i] == UInt8(63):  # '?'
                end = i
                break
        # "/json/<count>" or "/public/json/<count>"
        var start = 6
        if n > 13 and b[1] == UInt8(112):  # 'p' in "/public/json/"
            start = 13
        var count = _parse_pos_int_slice(b, start, end)
        if count < 1 or count > len(self.items):
            return Response(status=400, reason="Bad Request")
        var m = 1
        if end < n:
            var mp = req.query_param("m")
            if mp.byte_length() > 0:
                m = _int(mp)
        return ok_json_of(
            JsonBodyView(Span(self.items), count, m),
            capacity=count * 208 + 32,
        )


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

comptime _EXTRA_FORTUNE = "Additional fortune added at request time."


@fieldwise_init
struct _FortuneRec(Copyable, ImplicitlyCopyable):
    var id: Int
    var off: Int
    var length: Int
    var prefix: UInt64


@always_inline
def _prefix_u64(b: Span[UInt8, _]) -> UInt64:
    var n = len(b)
    var p = b.unsafe_ptr()
    if n >= 8:
        return byte_swap(
            p.unsafe_bitcast[UInt64]().unsafe_load[alignment=1]()
        )
    var acc = UInt64(0)
    for i in range(n):
        acc |= UInt64(p[unsafe_offset=i]) << UInt64(56 - 8 * i)
    return acc


@always_inline
def _rec_bytes(
    buf: List[UInt8], rec: _FortuneRec
) -> Span[UInt8, ImmAnyOrigin]:
    if rec.off < 0:
        var eb = _EXTRA_FORTUNE.as_bytes()
        return Span[UInt8, ImmAnyOrigin](
            unsafe_ptr=eb.unsafe_ptr().unsafe_origin_cast[ImmAnyOrigin](),
            length=len(eb),
        )
    return Span[UInt8, ImmAnyOrigin](
        unsafe_ptr=buf.unsafe_ptr()
        .unsafe_offset(rec.off)
        .unsafe_origin_cast[ImmAnyOrigin](),
        length=rec.length,
    )


@always_inline
def _bytes_lt_tail(a: Span[UInt8, _], b: Span[UInt8, _]) -> Bool:
    var la = len(a)
    var lb = len(b)
    var m = la if la < lb else lb
    var pa = a.unsafe_ptr()
    var pb = b.unsafe_ptr()
    var i = 8
    while i + 8 <= m:
        var wa = byte_swap(
            pa.unsafe_offset(i)
            .unsafe_bitcast[UInt64]()
            .unsafe_load[alignment=1]()
        )
        var wb = byte_swap(
            pb.unsafe_offset(i)
            .unsafe_bitcast[UInt64]()
            .unsafe_load[alignment=1]()
        )
        if wa != wb:
            return wa < wb
        i += 8
    while i < m:
        var ca = pa[unsafe_offset=i]
        var cb = pb[unsafe_offset=i]
        if ca != cb:
            return ca < cb
        i += 1
    return la < lb


@always_inline
def _rec_lt(buf: List[UInt8], a: _FortuneRec, b: _FortuneRec) -> Bool:
    if a.prefix != b.prefix:
        return a.prefix < b.prefix
    if a.length <= 8 and b.length <= 8:
        return a.length < b.length
    return _bytes_lt_tail(_rec_bytes(buf, a), _rec_bytes(buf, b))


def _sort_fortune_recs(
    buf: List[UInt8], mut recs: List[_FortuneRec], lo: Int, hi: Int
):
    if hi - lo <= 16:
        for i in range(lo + 1, hi + 1):
            var key = recs[i]
            var j = i - 1
            while j >= lo and _rec_lt(buf, key, recs[j]):
                recs[j + 1] = recs[j]
                j -= 1
            recs[j + 1] = key
        return
    var mid = lo + ((hi - lo) >> 1)
    var pivot = recs[mid]
    var i = lo
    var j = hi
    while i <= j:
        while _rec_lt(buf, recs[i], pivot):
            i += 1
        while _rec_lt(buf, pivot, recs[j]):
            j -= 1
        if i <= j:
            var tmp = recs[i]
            recs[i] = recs[j]
            recs[j] = tmp
            i += 1
            j -= 1
    if lo < j:
        _sort_fortune_recs(buf, recs, lo, j)
    if i < hi:
        _sort_fortune_recs(buf, recs, i, hi)


struct FortuneRows(TemplateRows):
    var res: PgResult
    var recs: List[_FortuneRec]

    def __init__(out self, var res: PgResult) raises:
        var n_db = res.rows()
        var total = n_db + 1
        var recs = List[_FortuneRec](capacity=total)
        var base = Int(res._buf.unsafe_ptr())
        for i in range(n_db):
            var id = res.int(i, 0)
            var msg = res.text(i, 1).as_bytes()
            recs.append(
                _FortuneRec(
                    id, Int(msg.unsafe_ptr()) - base, len(msg), _prefix_u64(msg)
                )
            )
        var eb = _EXTRA_FORTUNE.as_bytes()
        recs.append(_FortuneRec(0, -1, len(eb), _prefix_u64(eb)))
        if total > 1:
            _sort_fortune_recs(res._buf, recs, 0, total - 1)
        self.res = res^
        self.recs = recs^

    @always_inline
    def row_count(self) -> Int:
        return len(self.recs)

    @always_inline
    def write_field[
        o: MutOrigin
    ](
        self,
        row: Int,
        field: String,
        mut writer: TemplateFieldWriter[o],
    ) raises TemplateError:
        var rec = self.recs[row]
        var fb = field.as_bytes()
        if len(fb) == 2 and fb[0] == UInt8(ord("i")):
            writer.write_int(rec.id)
        elif len(fb) == 7 and fb[0] == UInt8(ord("m")):
            writer.write_bytes(_rec_bytes(self.res._buf, rec))
        else:
            raise TemplateError(_variant=13, detail=field.copy())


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


@always_inline
def _hex_digit(c: UInt8) -> Int:
    if c >= UInt8(48) and c <= UInt8(57):
        return Int(c) - 48
    if c >= UInt8(65) and c <= UInt8(70):
        return Int(c) - 55
    if c >= UInt8(97) and c <= UInt8(102):
        return Int(c) - 87
    return -1


@always_inline
def _skip_ws(b: Span[UInt8, _], mut i: Int, n: Int):
    while i < n:
        var c = b[i]
        if (
            c == UInt8(32)
            or c == UInt8(9)
            or c == UInt8(10)
            or c == UInt8(13)
        ):
            i += 1
        else:
            break


def _write_validated_json_string_array(
    b: Span[UInt8, _], mut w: JsonWriter
) raises:
    """Validate RFC 8259 JSON string array without heap allocations and write
    normalized compact JSON into ``w``. Fails closed on any non-string element,
    invalid escape/surrogate, trailing comma, or trailing garbage."""
    var n = len(b)
    var i = 0
    _skip_ws(b, i, n)
    if i >= n or b[i] != UInt8(91):  # '['
        raise Error("items.tags: expected '['")
    i += 1
    w.write_byte(UInt8(91))
    _skip_ws(b, i, n)
    if i < n and b[i] == UInt8(93):  # ']'
        i += 1
        w.write_byte(UInt8(93))
        _skip_ws(b, i, n)
        if i != n:
            raise Error("items.tags: trailing data")
        return
    var first = True
    while True:
        _skip_ws(b, i, n)
        if i >= n or b[i] != UInt8(34):  # '"'
            raise Error("items.tags: expected string element")
        if not first:
            w.write_byte(UInt8(44))  # ','
        first = False
        var s_start = i
        i += 1
        var closed = False
        while i < n:
            var c = b[i]
            if c == UInt8(34):  # '"'
                i += 1
                closed = True
                break
            if c < UInt8(32):
                raise Error("items.tags: unescaped control character")
            if c == UInt8(92):  # '\\'
                i += 1
                if i >= n:
                    raise Error("items.tags: unterminated escape")
                var esc = b[i]
                if (
                    esc == UInt8(34)
                    or esc == UInt8(92)
                    or esc == UInt8(47)
                    or esc == UInt8(98)
                    or esc == UInt8(102)
                    or esc == UInt8(110)
                    or esc == UInt8(114)
                    or esc == UInt8(116)
                ):
                    i += 1
                elif esc == UInt8(117):  # 'u'
                    if i + 4 >= n:
                        raise Error("items.tags: truncated \\u escape")
                    var h0 = _hex_digit(b[i + 1])
                    var h1 = _hex_digit(b[i + 2])
                    var h2 = _hex_digit(b[i + 3])
                    var h3 = _hex_digit(b[i + 4])
                    if h0 < 0 or h1 < 0 or h2 < 0 or h3 < 0:
                        raise Error("items.tags: invalid \\u hex")
                    var cp = (h0 << 12) | (h1 << 8) | (h2 << 4) | h3
                    i += 5
                    if cp >= 0xDC00 and cp <= 0xDFFF:
                        raise Error("items.tags: lone low surrogate")
                    if cp >= 0xD800 and cp <= 0xDBFF:
                        if (
                            i + 5 >= n
                            or b[i] != UInt8(92)
                            or b[i + 1] != UInt8(117)
                        ):
                            raise Error("items.tags: unpaired high surrogate")
                        var l0 = _hex_digit(b[i + 2])
                        var l1 = _hex_digit(b[i + 3])
                        var l2 = _hex_digit(b[i + 4])
                        var l3 = _hex_digit(b[i + 5])
                        if l0 < 0 or l1 < 0 or l2 < 0 or l3 < 0:
                            raise Error("items.tags: invalid low surrogate hex")
                        var lcp = (l0 << 12) | (l1 << 8) | (l2 << 4) | l3
                        if lcp < 0xDC00 or lcp > 0xDFFF:
                            raise Error("items.tags: invalid low surrogate")
                        i += 6
                else:
                    raise Error("items.tags: invalid escape")
            else:
                i += 1
        if not closed:
            raise Error("items.tags: unterminated string")
        w.write_bytes(b[s_start:i])
        _skip_ws(b, i, n)
        if i >= n:
            raise Error("items.tags: unterminated array")
        if b[i] == UInt8(44):  # ','
            i += 1
            continue
        if b[i] == UInt8(93):  # ']'
            i += 1
            w.write_byte(UInt8(93))
            _skip_ws(b, i, n)
            if i != n:
                raise Error("items.tags: trailing data")
            return
        raise Error("items.tags: expected ',' or ']'")


def _write_pg_item(res: PgResult, r: Int, mut w: JsonWriter) raises:
    """Serialize one validated ``items`` row directly into ``w`` with zero
    intermediate String/List allocations. Preserves all NULL, integer, boolean,
    UTF-8, and JSON string-array validation (raises on any invalid cell)."""
    var id = res.int(r, 0)
    var name = res.text(r, 1).as_bytes()
    var category = res.text(r, 2).as_bytes()
    var price = res.int(r, 3)
    var quantity = res.int(r, 4)
    var act_b = res.text(r, 5).as_bytes()
    if len(act_b) != 1 or (
        act_b[0] != UInt8(116) and act_b[0] != UInt8(102)
    ):
        raise Error("items.active: not a boolean")
    var active = act_b[0] == UInt8(116)
    var tags_b = res.text(r, 6).as_bytes()
    var score = res.int(r, 7)
    var count = res.int(r, 8)
    w.write_comptime_bytes['{"id":']()
    w.write_int(Int64(id))
    w.write_comptime_bytes[',"name":']()
    w.write_string_span(name)
    w.write_comptime_bytes[',"category":']()
    w.write_string_span(category)
    w.write_comptime_bytes[',"price":']()
    w.write_int(Int64(price))
    w.write_comptime_bytes[',"quantity":']()
    w.write_int(Int64(quantity))
    w.write_comptime_bytes[',"active":']()
    w.write_bool(active)
    w.write_comptime_bytes[',"tags":']()
    _write_validated_json_string_array(tags_b, w)
    w.write_comptime_bytes[',"rating":{"score":']()
    w.write_int(Int64(score))
    w.write_comptime_bytes[',"count":']()
    w.write_int(Int64(count))
    w.write_comptime_bytes['}}']()


def _pg_range_response(res: PgResult) raises -> Response:
    var n = res.rows()
    var w = JsonWriter(capacity=n * 192 + 64)
    w.write_comptime_bytes['{"items":[']()
    for r in range(n):
        if r > 0:
            w.write_byte(UInt8(44))
        _write_pg_item(res, r, w)
    w.write_comptime_bytes['],"count":']()
    w.write_int(Int64(n))
    w.write_byte(UInt8(125))
    var resp = Response(status=200, body=w^.finish())
    resp.headers.set("Content-Type", "application/json")
    return resp^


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
    var tpl: Optional[ArcPointer[Template]]

    def __init__(
        out self,
        var call: PgCall,
        kind: Int,
        cache: SharedCache,
        key: String,
        var tpl: Optional[ArcPointer[Template]] = None,
    ):
        self.call = call^
        self.kind = kind
        self.cache = cache.copy()
        self.key = key
        self.tpl = tpl^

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
        if self.kind == Q_RANGE:
            return Poll.ready(_pg_range_response(res))
        if self.kind == Q_FORTUNES:
            var rows = FortuneRows(res^)
            var body = List[UInt8](capacity=32_768)
            self.tpl.value()[].render_rows_into("fortunes", rows, body)
            var r = Response(status=200, body=body^)
            r.headers.set("Content-Type", "text/html; charset=utf-8")
            return Poll.ready(r^)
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
    var fortunes = pool.prepare("SELECT id, message FROM fortune")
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
    var pipe_depth = _int(getenv("PG_PIPELINE_DEPTH", "48"))
    if pipe_depth < 1:
        pipe_depth = 1
    elif pipe_depth > 64:
        pipe_depth = 64
    return PgConfig(
        addr=SocketAddr(ip, UInt16(port)),
        user=user,
        password=password,
        database=String(tail[byte = slash + 1 :]),
        max_connections=per_worker,
        allow_trust=ip.is_loopback(),
        pipeline_depth=pipe_depth,
        max_waiters=16384,
    )


struct App(Copyable, Handler):
    var router: Router
    var json: Compress[Json]
    var files: FileServer
    var grpc: GrpcService[GetSum]
    var db: Optional[Db]
    var cache: SharedCache
    var fortunes_tpl: ArcPointer[Template]

    def __init__(
        out self,
        var items: List[Item],
        var db: Optional[Db],
        var fortunes_tpl: Template,
    ) raises:
        self.router = Router()
        self.router.get("/baseline11", baseline)
        self.router.post("/baseline11", baseline)
        self.router.get("/baseline2", baseline)
        self.router.get("/public/baseline", baseline)
        self.router.get("/pipeline", pipeline)
        self.router.post("/echo", echo)
        self.json = Compress(
            Json(items^), enable_brotli=False, gzip_level=1
        )
        self.files = FileServer.new("/data", precompressed=True)
        self.grpc = GrpcService(GetSum(0))
        self.db = db^
        self.cache = SharedCache(max_entries=32_768, max_bytes=32 << 20)
        self.fortunes_tpl = ArcPointer(fortunes_tpl^)

    def serve(self, req: Request) raises -> Response:
        var u = req.url.as_bytes()
        var n = len(u)
        if n >= 2:
            var c1 = u[1]
            if c1 == UInt8(ord("j")):
                if req.url.startswith("/json/"):
                    return self.json.serve(req)
                if n == 5 and req.url == "/json":
                    return dynamic_json(req)
                if n > 5 and u[5] == UInt8(63) and req.url.startswith("/json?"):
                    return dynamic_json(req)
            elif c1 == UInt8(ord("p")):
                if req.url.startswith("/public/json/"):
                    return self.json.serve(req)
            elif c1 == UInt8(ord("s")):
                if req.url.startswith("/static/"):
                    return self.files.serve(req)
                if req.url.startswith("/spec"):
                    if n == 5 or u[5] == UInt8(63):
                        return spec_route(req)
                    if req.url.startswith("/spec/headers") and (
                        n == 13 or u[13] == UInt8(63)
                    ):
                        return spec_headers_route(req)
            elif c1 == UInt8(ord("b")):
                if req.url.startswith("/benchmark.BenchmarkService/"):
                    return self.grpc.serve(req)
            elif c1 == UInt8(ord("d")):
                if req.url.startswith("/delay/"):
                    return self.serve_delay(req)
            elif c1 == UInt8(ord("f")):
                if req.url.startswith("/fortunes") and (
                    n == 9 or u[9] == UInt8(63)
                ):
                    return self.serve_fortunes(req)
            elif c1 == UInt8(ord("a")):
                if req.url.startswith("/async-db") or req.url.startswith(
                    "/api/"
                ):
                    return self.serve_db(req)
        return self.router.serve(req)

    def serve_delay(self, req: Request) raises -> Response:
        if req.method != "GET":
            return _status(405, "Method Not Allowed")
        var b = req.url.as_bytes()
        var n = len(b)
        var end = n
        for i in range(7, n):
            if b[i] == UInt8(63):  # '?'
                end = i
                break
        var ms = _parse_delay_ms_slice(b, 7, end)
        if ms < 0:
            return _status(400, "Bad Request")
        if ms == 0:
            return Response.ok_inline_int(0)
        return defer(DelayPending(ms))

    def serve_fortunes(self, req: Request) raises -> Response:
        if req.method != "GET":
            return _status(405, "Method Not Allowed")
        if not self.db:
            return _status(503, "Service Unavailable")
        return defer(
            DbCall(
                self.db.value().pool.call(self.db.value().fortunes, PgParams()),
                Q_FORTUNES,
                self.cache,
                "",
                Optional[ArcPointer[Template]](self.fortunes_tpl.copy()),
            )
        )

    def _defer(
        self, stmt: PgStatement, var p: PgParams, kind: Int, key: String
    ) raises -> Response:
        return defer(
            DbCall(self.db.value().pool.call(stmt, p^), kind, self.cache, key)
        )

    def serve_db(self, req: Request) raises -> Response:
        var q = req.url.find("?")
        var path = String(req.url[byte = : q.value()]) if q else req.url
        var p = PgParams()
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
            ws.send_text_bytes(msg.as_bytes())
        else:
            ws.send_binary_bytes(msg.as_bytes())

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
        var usable = max(total - 3, workers)
        var max_per_w = max(usable // workers, 1)
        var per_w = max(min(usable, 64) // workers, 1)
        var per_w_env = getenv("PG_CONNS_PER_WORKER", "")
        if per_w_env.byte_length() > 0:
            per_w = max(min(max_per_w, _int(per_w_env)), 1)
        db = Optional[Db](_db(PgPool(pg_config(url, per_w))))
    var tpl_path = getenv("FORTUNES_TEMPLATE", "/app/fortunes.html")
    var tpl_src = Path(tpl_path).read_text()
    var tpl_fields = List[String]()
    tpl_fields.append("id")
    tpl_fields.append("message")
    var fortunes_tpl = Template.compile(tpl_src, tpl_fields)
    var app = App(items^, db^, fortunes_tpl^)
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
        srv_cfg.idle_timeout_ms = 320_000
        srv_cfg.max_keepalive_requests = 1_000_000
        srv_cfg.use_uring_unified = True
        var srv = HttpServer.bind_tls(addr, tls_cfg^, srv_cfg^)
        var reload_certs = getenv("RELOAD_CERTS", "0") == "1"
        if reload_certs:
            var wctx = alloc(Layout[_CertWatchCtx](length=1)).unsafe_leak()
            wctx.unsafe_write(_CertWatchCtx(Int(Pointer(to=srv)), cert_file))
            var watcher = ThreadHandle.spawn[_cert_watch_entry](
                wctx.unsafe_bitcast[UInt8]()
            )
            watcher.detach()
        srv.serve(app^, num_workers=workers, pin_cores=not reload_certs)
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
        cfg.idle_timeout_ms = 320_000
        cfg.max_keepalive_requests = 1_000_000
        cfg.use_uring_unified = True
        cfg.ws = WsUpgrade.on_reactor(WsEcho())
        var srv = HttpServer.bind(addr, cfg^)
        srv.serve(app^, num_workers=workers, pin_cores=True)
