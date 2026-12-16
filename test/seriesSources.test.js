// utils/tableSources.js: Prometheus and Loki (fake HTTP APIs answering as theirs do) and SingleStore (the mysql2
// client) through utils/sqlClients.js
require("./helpers/env")
const { test, describe, before, after } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const sqlClients = require("../utils/sqlClients")
const tableSources = require("../utils/tableSources")
const { sqlOrigin } = require("../utils/sourceOrigins")

// A fake server: handler(req, url, body) -> [status, json]; the requests kept
function fakeServer(handler) {
    const requests = []
    const server = http.createServer((req, res) => {
        let body = ""
        req.on("data", chunk => body += chunk)
        req.on("end", () => {
            const url = new URL(req.url, "http://localhost")
            requests.push({ method: req.method, path: url.pathname, params: Object.fromEntries(url.searchParams), form: Object.fromEntries(new URLSearchParams(body)), headers: req.headers })
            const [status, json] = handler(req, url, body)
            res.writeHead(status, { "content-type": "application/json" })
            res.end(JSON.stringify(json))
        })
    })
    return {
        requests,
        start: () => new Promise(resolve => server.listen(0, "127.0.0.1", () => resolve(server.address().port))),
        stop: () => new Promise(resolve => server.close(resolve))
    }
}

async function pagesOf(client, entry, size = 1000) {
    const session = await sqlClients.open(client, entry.connection)
    const pages = []
    for await (const page of session.pages(entry, size))
        pages.push(page)
    await session.close()
    return pages
}

describe("durations", () => {
    test("seconds: numbers, Prometheus durations, combined; NaN when not a duration; the fallback when absent", () => {
        assert.equal(tableSources.seconds("1h"), 3600)
        assert.equal(tableSources.seconds("1h30m"), 5400)
        assert.equal(tableSources.seconds("90"), 90)
        assert.equal(tableSources.seconds(120), 120)
        assert.equal(tableSources.seconds("250ms"), 0.25)
        assert.equal(tableSources.seconds(undefined, 3600), 3600)
        for (const bad of ["x", "1hm", "-5m", 0, -1, "0s"])
            assert.ok(Number.isNaN(tableSources.seconds(bad)), JSON.stringify(bad))
    })
})

describe("Prometheus", () => {
    const api = fakeServer((req, url, body) => {
        const query = new URLSearchParams(body).get("query")
        if (url.pathname != "/prom/api/v1/query_range")
            return [404, { status: "error", error: "not found" }]
        if (query == "bad(")
            return [400, { status: "error", errorType: "bad_data", error: "parse error at char 5: unclosed left parenthesis" }]
        return [200, {
            status: "success", data: {
                resultType: "matrix", result: [
                    { metric: { __name__: "up", job: "api", value: "a label named value" }, values: [[1797400000, "1"], [1797400060, "0"]] },
                    { metric: { job: "db" }, values: [[1797400000, "NaN"], [1797400060, "+Inf"]] },
                    { metric: { job: "hist" }, histograms: [[1797400000, { count: "3", sum: "1.5", buckets: [[0, "0", "1", "3"]] }]] }
                ]
            }
        }]
    })
    let port
    before(async () => { port = await api.start() })
    after(() => api.stop())

    test("a row per point: the labels, timestamp a date, value a number (NaN / Inf as text), native histograms; the last range, step from the range", async () => {
        const connection = { host: `http://127.0.0.1:${port}/prom`, user: "reader", password: "pw", tenant: "team-a" }
        const now = Date.now() / 1000
        const [rows] = await pagesOf("prometheus", { client: "prometheus", name: "up", connection, query: "up", range: "2h" })
        assert.deepEqual(rows[0], { __name__: "up", job: "api", label_value: "a label named value", timestamp: new Date(1797400000 * 1000), value: 1 })
        assert.equal(rows[1].value, 0)
        assert.deepEqual(rows.slice(2, 4).map(r => r.value), ["NaN", "+Inf"])
        assert.deepEqual(rows[4], { job: "hist", timestamp: new Date(1797400000 * 1000), histogram: { count: "3", sum: "1.5", buckets: [[0, "0", "1", "3"]] } })
        const request = api.requests.at(-1)
        assert.equal(request.method, "POST")
        assert.equal(request.form.query, "up")
        assert.ok(Math.abs(Number(request.form.end) - now) < 5)
        assert.ok(Math.abs(Number(request.form.end) - Number(request.form.start) - 7200) < 0.01)
        assert.equal(request.form.step, "15")
        assert.equal(request.headers.authorization, "Basic " + Buffer.from("reader:pw").toString("base64"))
        assert.equal(request.headers["x-scope-orgid"], "team-a")
    })

    test("step and a bearer token; pages of the size asked", async () => {
        const connection = { host: `http://127.0.0.1:${port}/prom`, token: "t0k" }
        const pages = await pagesOf("prometheus", { client: "prometheus", name: "up", connection, query: "up", range: "30d", step: "5m" }, 2)
        assert.deepEqual(pages.map(p => p.length), [2, 2, 1])
        assert.equal(api.requests.at(-1).form.step, "300")
        assert.equal(api.requests.at(-1).headers.authorization, "Bearer t0k")
        // no step: range / 1000 (30 days: 2592 s)
        await pagesOf("prometheus", { client: "prometheus", name: "up", connection, query: "up", range: "30d" })
        assert.equal(api.requests.at(-1).form.step, "2592")
    })

    test("an error of the API: its message", async () => {
        const connection = { host: `http://127.0.0.1:${port}/prom` }
        await assert.rejects(pagesOf("prometheus", { client: "prometheus", name: "x", connection, query: "bad(" }), /Prometheus: parse error at char 5/)
    })
})

describe("Loki", () => {
    // 5 lines of two streams, two of them in the same nanosecond; a metric query answers a matrix
    const T = BigInt(Date.now() - 3600 * 1000) * 1000000n // an hour ago
    const lines = [
        [{ app: "api", level: "info" }, T + 1n, "started"],
        [{ app: "db" }, T + 2n, "ready"],
        [{ app: "api", level: "info" }, T + 3n, "request a"],
        [{ app: "db", line: "a label named line" }, T + 3n, "request b"],
        [{ app: "api", level: "error" }, T + 4n, "failed", { structuredMetadata: { trace_id: "abc" } }]
    ]
    const api = fakeServer((req, url) => {
        const p = Object.fromEntries(url.searchParams)
        if (url.pathname != "/loki/api/v1/query_range")
            return [404, { status: "error", error: "not found" }]
        if (p.query.startsWith("rate("))
            return [200, { status: "success", data: { resultType: "matrix", result: [{ metric: { app: "api" }, values: [[1797400000, "0.5"]] }] } }]
        const chosen = lines.filter(([, ns]) => ns >= BigInt(p.start) && ns < BigInt(p.end)).slice(0, Number(p.limit))
        // as Loki: grouped by stream
        const streams = new Map()
        for (const [labels, ns, line, meta] of chosen) {
            const key = JSON.stringify(labels)
            if (!streams.has(key))
                streams.set(key, { stream: labels, values: [] })
            streams.get(key).values.push(meta ? [String(ns), line, meta] : [String(ns), line])
        }
        return [200, { status: "success", data: { resultType: "streams", result: [...streams.values()] } }]
    })
    let port
    before(async () => { port = await api.start() })
    after(() => api.stop())

    test("a row per line, oldest first: the labels of its stream, timestamp, timestampNs, line, metadata; requests of `limit` lines from the last nanosecond, none twice", async () => {
        const connection = { host: "127.0.0.1", port, tenant: "t1" }
        const pages = await pagesOf("loki", { client: "loki", name: "api", connection, query: '{app=~".+"}', range: "2h", limit: 2 })
        const rows = pages.flat()
        assert.deepEqual(rows.map(r => r.line), ["started", "ready", "request a", "request b", "failed"])
        assert.deepEqual(rows[0], { app: "api", level: "info", timestamp: new Date(Number(T / 1000000n)), timestampNs: String(T + 1n), line: "started" })
        assert.equal(rows[3].label_line, "a label named line")
        assert.deepEqual(rows[4].metadata, { structuredMetadata: { trace_id: "abc" } })
        const requests = api.requests.filter(r => r.params.query.startsWith("{"))
        assert.deepEqual(requests.map(r => r.params.limit), ["2", "2", "2", "2"])
        assert.ok(requests.every(r => r.params.direction == "forward" && r.headers["x-scope-orgid"] == "t1"))
        // the second request from the nanosecond of the last line of the first one
        assert.equal(requests[1].params.start, String(T + 2n))
    })

    test("a metric query: its series, as Prometheus", async () => {
        const [rows] = await pagesOf("loki", { client: "loki", name: "rate", connection: { host: "127.0.0.1", port }, query: 'rate({app="api"}[5m])', step: "1m" })
        assert.deepEqual(rows, [{ app: "api", timestamp: new Date(1797400000 * 1000), value: 0.5 }])
        assert.equal(api.requests.at(-1).params.step, "60")
    })
})

describe("configuration", () => {
    test("checkTable: Prometheus / Loki need a query and a name, no table, no incremental column; range and step durations, limit a positive integer", () => {
        const ok = { client: "prometheus", name: "up", connection: { host: "prom" }, query: "up", range: "1h", step: "30s" }
        assert.deepEqual(sqlClients.checkTable(ok), [])
        assert.deepEqual(sqlClients.checkTable({ client: "loki", name: "logs", connection: { host: "loki" }, query: '{app="api"}', limit: 500 }), [])
        const errors = sqlClients.checkTable({ client: "loki", connection: {}, table: "x", incrementalColumn: "ts", range: "soon", step: 0, limit: 1.5 })
        assert.deepEqual(errors, [
            "connection.host is needed", "query is needed (LogQL)", "a query needs a name (it is part of the source of its rows)",
            "loki: no table, only query (LogQL)", "loki: no incrementalColumn, the last range is read at every poll",
            'range must be a duration (e.g. 1h, 15m, 30s): "soon"', "step must be a duration (e.g. 1h, 15m, 30s): 0",
            "limit must be a positive integer: 1.5"
        ])
    })

    test("the sources: <client>://host:port/query/<name>, no database", () => {
        assert.equal(sqlOrigin({ client: "prometheus", name: "up", connection: { host: "prom.example", port: 9090 }, query: "up" }), "prometheus://prom.example:9090/query/up")
        assert.equal(sqlOrigin({ client: "loki", name: "api logs", connection: { host: "https://logs.example/loki" }, query: "{}" }), "loki://logs.example/loki/query/api%20logs")
        assert.equal(sqlOrigin({ client: "singlestore", table: "events", connection: { host: "s2.example", database: "db" } }), "singlestore://s2.example/db/events")
    })

    test("SingleStore: the mysql2 client, port 3306, MySQL quoting", async () => {
        const client = sqlClients.clientOf("singlestore")
        assert.equal(client.driver, "mysql2")
        assert.equal(client.defaultPort, 3306)
        assert.equal(sqlClients.selectOf({ client: "singlestore", table: "db.events" }, { limit: 10, offset: 20 }), "SELECT * FROM db.events LIMIT 10 OFFSET 20")
        const opened = []
        sqlClients.setDriver("mysql2/promise", { createConnection: async options => { opened.push(options); return { query: async () => [[{ a: 1 }], [{ name: "a" }]], end: async () => { } } } })
        try {
            const session = await sqlClients.open("singlestore", { host: "s2.example", database: "db", user: "u", password: "p", ssl: true })
            assert.deepEqual(await session.query("SELECT 1"), [{ a: 1 }])
            assert.equal(opened[0].port, 3306)
            assert.deepEqual(opened[0].ssl, {})
        }
        finally {
            sqlClients.setDriver("mysql2/promise")
        }
    })
})
