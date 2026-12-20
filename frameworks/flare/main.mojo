from std.os import getenv
from std.pathlib import Path

from json import (
    ArrayIndexMap,
    JsonIndexWriter,
    JsonIndexedArray,
    JsonItemWriter,
    JsonMappedSlice,
    JsonSlice,
    JsonStr,
    JsonWriter,
    ParserConfig,
    ValidatedStringArray,
    deserialize_json,
    loads,
    serialize_json_into,
    write_value,
)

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
    defer_after,
    ok_json_of,
)
from flare.http.cancel import CancelReason
from flare.http.encoding import decode_content
from flare.http.form import parse_form_urlencoded
from flare.http.multipart import parse_multipart_form_data
from flare.net import IpAddr, SocketAddr
from flare.pg import (
    PgConfig,
    PgError,
    PgParams,
    PgPool,
    PgResult,
    PgResultHandler,
    PgStatement,
    defer_pg,
    pg_error_response,
)
from flare.quic import QuicServerConfig
from flare.runtime import SharedCache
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


def _int4(s: String) -> Optional[Int]:
    """``[-]digits`` in the PostgreSQL 32-bit integer range, else ``None``."""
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


def _has_nul(s: String) -> Bool:
    for b in s.as_bytes():
        if b == 0:
            return True
    return False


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


@fieldwise_init
struct ReverseRotate(ArrayIndexMap, Copyable):
    """Reverse every JSON array and rotate right by ``k`` during serialization."""

    var k: Int

    @always_inline
    def map_index(self, out_index: Int, length: Int) -> Int:
        var rot = self.k % length
        return length - 1 - ((out_index - rot + length) % length)


# ── Core HTTP routes ────────────────────────────────────────────────────────


def baseline(req: Request) raises -> Response:
    var sum = req.query_int_or("a", 0) + req.query_int_or("b", 0)
    if len(req.body) > 0:
        sum += _parse_int_bytes(req.body_span())
    return Response.ok_inline_int(sum)


def pipeline(req: Request) raises -> Response:
    return Response.ok_inline_bytes("text/plain", "ok".as_bytes())


def echo(req: Request) raises -> Response:
    return Response.bytes(req.body.copy(), "application/octet-stream")


comptime PARSE_MAX_DECOMPRESSED = 1024 * 1024


def parse_body(req: Request) raises -> Response:
    var raw_ct = req.headers.get("content-type")
    var ct = raw_ct.lower()
    var is_form = ct.startswith("application/x-www-form-urlencoded")
    var is_multipart = ct.startswith("multipart/form-data")
    var coding = req.headers.get("content-encoding").lower()
    var decoded = List[UInt8]()
    var has_decoded = False
    if coding.byte_length() > 0 and coding != "identity":
        var norm = "gzip" if coding == "x-gzip" else coding
        if (
            is_form
            or is_multipart
            or (norm != "gzip" and norm != "deflate")
        ):
            return Response.empty(415)
        try:
            decoded = decode_content(
                req.body_span(), norm, max_out=PARSE_MAX_DECOMPRESSED
            )
            has_decoded = True
        except e:
            var msg = String(e)
            if "exceeded" in msg:
                return Response.empty(413)
            return Response.empty(400)
    var body_span = Span[UInt8, _](decoded) if has_decoded else req.body_span()
    if ct.startswith("application/json"):
        try:
            var text = String(from_utf8=body_span)
            _ = loads(text, ParserConfig(max_depth=64))
        except:
            return Response.empty(400)
    elif is_form:
        try:
            var text = String(from_utf8=body_span)
            _ = parse_form_urlencoded(text, max_fields=1000)
        except:
            return Response.empty(400)
    elif is_multipart:
        try:
            _ = parse_multipart_form_data(req.body, raw_ct, max_parts=1000)
        except:
            return Response.empty(400)
    _ = decoded^
    return Response.ok_inline_bytes("text/plain", "ok".as_bytes())


def dynamic_json(req: Request) raises -> Response:
    var kp = req.query_param("k")
    var k = 0
    if kp.byte_length() > 0:
        var parsed_k = _nonneg_int(kp)
        if not parsed_k:
            return Response.empty(400)
        k = parsed_k.value()
    if len(req.body) == 0:
        return Response.empty(400)
    try:
        var text = String(req.body_utf8())
        var doc = loads(text, ParserConfig(max_depth=512))
        var w = JsonWriter(capacity=len(req.body) + 64)
        write_value(w, doc, ReverseRotate(k))
        return Response.json_bytes(w^.finish())
    except:
        return Response.empty(400)


def spec_get(req: Request) raises -> Response:
    return Response.ok_inline_bytes("text/plain", "flare-spec".as_bytes())


def spec_options(req: Request) raises -> Response:
    var r = Response.empty(200)
    r.headers.set("Allow", "GET, HEAD, POST, OPTIONS")
    return r^


def spec_headers_route(req: Request) raises -> Response:
    var out = String(capacity_bytes=512)
    for i in range(req.headers.len()):
        out += req.headers.name_at(i)
        out += ": "
        out += req.headers.value_at(i)
        out += "\r\n"
    return Response.ok_inline_bytes("text/plain", out.as_bytes())


def delay_route(req: Request) raises -> Response:
    var parsed = _nonneg_int(req.param_or("ms", ""))
    if not parsed or parsed.value() > 60_000:
        return Response.empty(400)
    var ms = parsed.value()
    if ms == 0:
        return Response.ok_inline_int(0)
    return defer_after(ms, Response.ok_inline_int(ms))


# ── JSON dataset route ──────────────────────────────────────────────────────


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


@fieldwise_init
struct ScaledItemWriter(Copyable, JsonItemWriter):
    comptime Item = Item
    var m: Int

    @always_inline
    def write_item(self, item: Item, mut w: JsonWriter) raises:
        var view = ItemOutView(
            item.id,
            JsonStr(item.name.as_bytes()),
            JsonStr(item.category.as_bytes()),
            item.price,
            item.quantity,
            item.active,
            JsonSlice(Span(item.tags)),
            item.rating.copy(),
            item.price * item.quantity * self.m,
        )
        serialize_json_into(w, view)


@fieldwise_init
struct ItemsResponse[o: ImmOrigin](Copyable):
    var items: JsonMappedSlice[ScaledItemWriter, Self.o]
    var count: Int


@fieldwise_init
struct Json(Copyable, Handler):
    var items: List[Item]

    def serve(self, req: Request) raises -> Response:
        var count_opt = _nonneg_int(req.param_or("count", ""))
        if (
            not count_opt
            or count_opt.value() < 1
            or count_opt.value() > len(self.items)
        ):
            return Response.empty(400)
        var count = count_opt.value()
        var m = req.query_int_or("m", 1)
        var slice = Span(self.items)[:count]
        return ok_json_of(
            ItemsResponse(JsonMappedSlice(slice, ScaledItemWriter(m)), count),
            capacity=count * 208 + 32,
        )


# ── gRPC service ────────────────────────────────────────────────────────────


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


# ── Postgres-backed routes: /async-db, /fortunes, /api/* ────────────────────

comptime ITEM_TTL_MS = 1_000
comptime USER_TTL_MS = 30_000
comptime EXTRA_FORTUNE = "Additional fortune added at request time."


struct FortuneRows(TemplateRows):
    """Safe fortune row adapter using ``PgResult.sorted_row_indices``."""

    var res: PgResult
    var order: List[Int]
    var ids: List[Int]

    def __init__(out self, var res: PgResult) raises:
        var n_db = res.rows()
        var ids = List[Int](capacity=n_db)
        for i in range(n_db):
            ids.append(res.int(i, 0))
        var sorted_db = res.sorted_row_indices(1)
        var order = List[Int](capacity=n_db + 1)
        var extra_bytes = EXTRA_FORTUNE.as_bytes()
        var inserted = False
        for i in range(n_db):
            var idx = sorted_db[i]
            if (
                not inserted
                and PgResult.compare_bytes(extra_bytes, res.cell_bytes(idx, 1))
                < 0
            ):
                order.append(-1)
                inserted = True
            order.append(idx)
        if not inserted:
            order.append(-1)
        self.res = res^
        self.order = order^
        self.ids = ids^

    @always_inline
    def row_count(self) -> Int:
        return len(self.order)

    @always_inline
    def write_field[
        o: MutOrigin
    ](
        self,
        row: Int,
        field: String,
        mut writer: TemplateFieldWriter[o],
    ) raises TemplateError:
        var idx = self.order[row]
        if field == "id":
            writer.write_int(0 if idx < 0 else self.ids[idx])
        elif field == "message":
            if idx < 0:
                writer.write_str(EXTRA_FORTUNE)
            else:
                writer.write_bytes(self.res.cell_bytes(idx, 1))
        else:
            raise TemplateError.unknown_field(field)


@fieldwise_init
struct User(Movable):
    var id: Int
    var name: String
    var email: String
    var plan: String


def _hit(var body: List[UInt8]) raises -> Response:
    var r = Response.json_bytes(body^)
    r.headers.set("X-Cache", "HIT")
    return r^


@fieldwise_init
struct PgItemView[o1: ImmOrigin, o2: ImmOrigin, o3: ImmOrigin](Copyable):
    var id: Int
    var name: JsonStr[Self.o1]
    var category: JsonStr[Self.o2]
    var price: Int
    var quantity: Int
    var active: Bool
    var tags: ValidatedStringArray[Self.o3, strict_surrogates=True]
    var rating: Rating


struct PgRowItemWriter[o: ImmOrigin](Copyable, JsonIndexWriter):
    var res: Pointer[PgResult, Self.o]

    @always_inline
    def __init__(out self, res: Pointer[PgResult, Self.o]):
        self.res = res

    @always_inline
    def write_at(self, index: Int, mut w: JsonWriter) raises:
        ref res = self.res[]
        var view = PgItemView(
            res.int(index, 0),
            JsonStr(res.text(index, 1).as_bytes()),
            JsonStr(res.text(index, 2).as_bytes()),
            res.int(index, 3),
            res.int(index, 4),
            res.bool(index, 5),
            ValidatedStringArray[strict_surrogates=True](
                res.text(index, 6).as_bytes()
            ),
            Rating(res.int(index, 7), res.int(index, 8)),
        )
        serialize_json_into(w, view)


@fieldwise_init
struct PgItemsResponse[o: ImmOrigin](Copyable):
    var items: JsonIndexedArray[PgRowItemWriter[Self.o]]
    var count: Int


def _row_item(res: PgResult, r: Int) raises -> Item:
    return Item(
        res.int(r, 0),
        String(res.text(r, 1)),
        String(res.text(r, 2)),
        res.int(r, 3),
        res.int(r, 4),
        res.bool(r, 5),
        deserialize_json[List[String]](String(res.text(r, 6))),
        Rating(res.int(r, 7), res.int(r, 8)),
    )


struct RangeResultHandler(PgResultHandler):
    def __init__(out self):
        pass

    def on_result(mut self, var res: PgResult) raises -> Response:
        var n = res.rows()
        return ok_json_of(
            PgItemsResponse(
                JsonIndexedArray(n, PgRowItemWriter(Pointer(to=res))),
                n,
            ),
            capacity=n * 192 + 64,
        )


struct FortunesResultHandler(PgResultHandler):
    var tpl: Template

    def __init__(out self, var tpl: Template):
        self.tpl = tpl^

    def on_result(mut self, var res: PgResult) raises -> Response:
        var rows = FortuneRows(res^)
        var body = List[UInt8](capacity=32_768)
        self.tpl.render_rows_into("fortunes", rows, body)
        return Response.html_bytes(body^)


struct CachedItemResultHandler(PgResultHandler):
    var cache: SharedCache
    var key: String

    def __init__(out self, cache: SharedCache, key: String):
        self.cache = cache.copy()
        self.key = key

    def on_result(mut self, var res: PgResult) raises -> Response:
        if res.rows() == 0:
            return Response.empty(404)
        var resp = ok_json_of(_row_item(res, 0))
        _ = self.cache.put(self.key, resp.body, ITEM_TTL_MS)
        resp.headers.set("X-Cache", "MISS")
        return resp^


struct CachedUserResultHandler(PgResultHandler):
    var cache: SharedCache
    var key: String

    def __init__(out self, cache: SharedCache, key: String):
        self.cache = cache.copy()
        self.key = key

    def on_result(mut self, var res: PgResult) raises -> Response:
        if res.rows() == 0:
            return Response.empty(404)
        var resp = ok_json_of(
            User(
                res.int(0, 0),
                String(res.text(0, 1)),
                String(res.text(0, 2)),
                String(res.text(0, 3)),
            )
        )
        _ = self.cache.put(self.key, resp.body, USER_TTL_MS)
        resp.headers.set("X-Cache", "MISS")
        return resp^


struct UpdateItemResultHandler(PgResultHandler):
    var cache: SharedCache
    var key: String

    def __init__(out self, cache: SharedCache, key: String):
        self.cache = cache.copy()
        self.key = key

    def on_result(mut self, var res: PgResult) raises -> Response:
        _ = self.cache.invalidate(self.key)
        if res.rows_affected() == 0:
            return Response.empty(404)
        return Response.no_content()

    def on_error(mut self, err: PgError) raises -> Response:
        _ = self.cache.invalidate(self.key)
        return pg_error_response(err)

    def on_release(mut self, reason: Int):
        if reason != CancelReason.NONE:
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


@fieldwise_init
struct FortunesRoute(Copyable, Handler):
    var db: Optional[Db]
    var tpl: Template

    def serve(self, req: Request) raises -> Response:
        if not self.db:
            return Response.empty(503)
        return defer_pg(
            self.db.value().pool.call(self.db.value().fortunes),
            FortunesResultHandler(self.tpl.copy()),
        )


@fieldwise_init
struct AsyncDbRoute(Copyable, Handler):
    var db: Optional[Db]

    def serve(self, req: Request) raises -> Response:
        var lo = _int4(req.query_param_or("min", "10"))
        var hi = _int4(req.query_param_or("max", "50"))
        var lim = _int4(req.query_param_or("limit", "50"))
        if not lo or not hi or not lim:
            return Response.empty(400)
        if not self.db:
            return Response.empty(503)
        var p = PgParams()
        p.add(lo.value())
        p.add(hi.value())
        p.add(min(max(lim.value(), 1), 50))
        return defer_pg(
            self.db.value().pool.call(self.db.value().by_price, p^),
            RangeResultHandler(),
        )


@fieldwise_init
struct ApiMeRoute(Copyable, Handler):
    var db: Optional[Db]
    var cache: SharedCache

    def serve(self, req: Request) raises -> Response:
        var raw = req.headers.get("X-User-Id")
        if raw.byte_length() == 0:
            return Response.empty(401)
        var uid = _int4(raw)
        if not uid:
            return Response.empty(400)
        var key = String("user:", uid.value())
        var cached = self.cache.get_bytes(key)
        if cached:
            return _hit(cached.take())
        if not self.db:
            return Response.empty(503)
        var p = PgParams()
        p.add(uid.value())
        return defer_pg(
            self.db.value().pool.call(self.db.value().user, p^),
            CachedUserResultHandler(self.cache, key),
        )


@fieldwise_init
struct ApiItemGetRoute(Copyable, Handler):
    var db: Optional[Db]
    var cache: SharedCache

    def serve(self, req: Request) raises -> Response:
        var id = _int4(req.param_or("id", ""))
        if not id:
            return Response.empty(400)
        var key = String("item:", id.value())
        var cached = self.cache.get_bytes(key)
        if cached:
            return _hit(cached.take())
        if not self.db:
            return Response.empty(503)
        var p = PgParams()
        p.add(id.value())
        return defer_pg(
            self.db.value().pool.call(self.db.value().item, p^),
            CachedItemResultHandler(self.cache, key),
        )


@fieldwise_init
struct ItemUpdateBody(Copyable):
    var name: String
    var price: Int32
    var quantity: Int32


@fieldwise_init
struct ApiItemUpdateRoute(Copyable, Handler):
    var db: Optional[Db]
    var cache: SharedCache

    def serve(self, req: Request) raises -> Response:
        var id = _int4(req.param_or("id", ""))
        if not id:
            return Response.empty(400)
        var body: ItemUpdateBody
        try:
            body = deserialize_json[ItemUpdateBody](req.body_span())
        except:
            return Response.empty(400)
        if _has_nul(body.name):
            return Response.empty(400)
        if not self.db:
            return Response.empty(503)
        var key = String("item:", id.value())
        var p = PgParams()
        p.add(id.value())
        p.add(body.name)
        p.add(Int(body.price))
        p.add(Int(body.quantity))
        return defer_pg(
            self.db.value().pool.call(self.db.value().update, p^),
            UpdateItemResultHandler(self.cache, key),
        )


# ── WebSocket echo ──────────────────────────────────────────────────────────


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


# ── App assembly & server bootstrap ─────────────────────────────────────────


def build_app(
    var items: List[Item],
    var db: Optional[Db],
    var fortunes_tpl: Template,
) raises -> Router:
    var cache = SharedCache(max_entries=32_768, max_bytes=32 << 20)
    var json_comp = Compress(Json(items^))

    var router = Router()
    router.get("/baseline11", baseline)
    router.post("/baseline11", baseline)
    router.get("/baseline2", baseline)
    router.get("/public/baseline", baseline)
    router.get("/pipeline", pipeline)
    router.post("/echo", echo)
    router.post("/parse", parse_body)

    router.post("/json", dynamic_json)
    router.get("/json/:count", json_comp.copy())
    router.get("/public/json/:count", json_comp^)

    router.get("/spec", spec_get)
    router.post("/spec", echo)
    router.options("/spec", spec_options)
    router.get("/spec/headers", spec_headers_route)
    router.post("/spec/headers", spec_headers_route)

    router.get("/delay/:ms", delay_route)
    router.get("/fortunes", FortunesRoute(db.copy(), fortunes_tpl^))
    router.get("/async-db", AsyncDbRoute(db.copy()))
    router.get("/api/me", ApiMeRoute(db.copy(), cache.copy()))
    router.get("/api/items/:id", ApiItemGetRoute(db.copy(), cache.copy()))
    router.post("/api/items/:id", ApiItemUpdateRoute(db^, cache^))

    router.mount_handler(
        "/static",
        FileServer.new("/data", precompressed=True),
        strip_prefix=False,
    )
    router.mount_handler(
        "/benchmark.BenchmarkService",
        GrpcService(GetSum(0)),
        strip_prefix=False,
    )
    return router^


def _base_server_config() -> ServerConfig:
    var cfg = ServerConfig()
    cfg.max_body_size = 2 * 1024 * 1024
    cfg.idle_timeout_ms = 320_000
    cfg.max_keepalive_requests = 1_000_000
    cfg.use_uring_unified = True
    return cfg^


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
        var pg_cfg = PgConfig.from_url(
            url,
            max_connections=per_w,
            max_waiters=16384,
        )
        var pipe_depth_env = getenv("PG_PIPELINE_DEPTH", "")
        if pipe_depth_env.byte_length() > 0:
            pg_cfg.pipeline_depth = min(max(_int(pipe_depth_env), 1), 64)
        db = Optional[Db](_db(PgPool(pg_cfg^)))

    var tpl_src = Path(
        getenv("FORTUNES_TEMPLATE", "/app/fortunes.html")
    ).read_text()
    var tpl_fields = List[String]()
    tpl_fields.append("id")
    tpl_fields.append("message")
    var fortunes_tpl = Template.compile(tpl_src, tpl_fields)

    var app = build_app(items^, db^, fortunes_tpl^)
    var mode = getenv("MODE", "plain")
    var port = UInt16(_int(getenv("PORT", "8080")))
    var addr = SocketAddr(IpAddr.parse("0.0.0.0"), port)
    var cert_dir = getenv("CERT_DIR", "/certs")

    if mode == "tls":
        var alpn = List[String]()
        for p in getenv("ALPN", "h2,http/1.1").split(","):
            alpn.append(String(p))
        var reload_certs = getenv("RELOAD_CERTS", "0") == "1"
        var tls_cfg = TlsServerConfig(
            cert_file=cert_dir + "/server.crt",
            key_file=cert_dir + "/server.key",
            alpn=alpn^,
            min_protocol=TLS_PROTOCOL_TLS13,
            enable_session_tickets=True,
            watch_interval_ms=250 if reload_certs else 0,
        )
        var srv = HttpServer.bind_tls(addr, tls_cfg^, _base_server_config())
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
        srv.serve_http3[Router](app^)
    elif mode == "h2c":
        var cfg = _base_server_config()
        cfg.h2c_only = True
        var srv = HttpServer.bind(addr, cfg^)
        srv.serve(app^, num_workers=workers, pin_cores=True)
    else:
        var cfg = _base_server_config()
        cfg.ws = WsUpgrade.on_reactor(WsEcho())
        var srv = HttpServer.bind(addr, cfg^)
        srv.serve(app^, num_workers=workers, pin_cores=True)
