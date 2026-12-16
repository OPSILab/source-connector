// utils/sqlClients.js: Druid and Pinot (their SQL APIs over HTTP: fake servers), DuckDB (the real driver, when
// installed: npm install @duckdb/node-api, else skipped), Exasol and Ignite (fake drivers); the checks and the SQL
require("./helpers/env")
const { test, describe, after } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const os = require("os")
const fs = require("fs")
const path = require("path")
const sqlClients = require("../utils/sqlClients")

function fakeServer(handler) {
    const requests = []
    const server = http.createServer((req, res) => {
        let body = ""
        req.on("data", c => body += c)
        req.on("end", () => {
            const request = { url: req.url, headers: req.headers, body: body ? JSON.parse(body) : undefined }
            requests.push(request)
            res.setHeader("Content-Type", "application/json")
            res.end(JSON.stringify(handler(request)))
        })
    })
    return new Promise(resolve => server.listen(0, "127.0.0.1", () => resolve({ server, requests, port: server.address().port })))
}

describe("Druid", () => {
    let fake
    after(() => fake?.server.close())
    test("query: typed params, objects; columns: the header row; basic auth", async () => {
        fake = await fakeServer(({ body }) => body.header ? [{ __time: null, page: null }] : [{ __time: "2026-01-01T00:00:00.000Z", page: "Rome" }])
        const session = await sqlClients.open("druid", { host: "127.0.0.1", port: fake.port, user: "u", password: "p" })
        assert.deepEqual(await session.columns("SELECT * FROM wiki WHERE 1 = 0"), ["__time", "page"])
        const rows = await session.query('SELECT * FROM wiki WHERE "__time" >= ? AND n > ? AND page = ?', [new Date("2026-01-01T00:00:00Z"), 3, "Rome"])
        assert.deepEqual(rows, [{ __time: "2026-01-01T00:00:00.000Z", page: "Rome" }])
        const request = fake.requests.pop()
        assert.equal(request.url, "/druid/v2/sql")
        assert.equal(request.headers.authorization, "Basic " + Buffer.from("u:p").toString("base64"))
        assert.deepEqual(request.body.parameters, [{ type: "TIMESTAMP", value: "2026-01-01 00:00:00.000" }, { type: "BIGINT", value: 3 }, { type: "VARCHAR", value: "Rome" }])
        assert.equal(request.body.resultFormat, "object")
    })
})

describe("Pinot", () => {
    let fake
    after(() => fake?.server.close())
    test("the params written in the SQL (quotes kept), the multi-stage engine, the rows of resultTable", async () => {
        fake = await fakeServer(() => ({ resultTable: { dataSchema: { columnNames: ["city", "n"] }, rows: [["Rome", 1], ["Milan", 2]] }, exceptions: [] }))
        const session = await sqlClients.open("pinot", { host: `http://127.0.0.1:${fake.port}` })
        const rows = await session.query("SELECT * FROM t WHERE note = 'is it?' AND city = ? AND ts >= ? AND n > ?", ["O'Hara", new Date(1000), 2])
        assert.deepEqual(rows, [{ city: "Rome", n: 1 }, { city: "Milan", n: 2 }])
        const request = fake.requests.pop()
        assert.equal(request.url, "/query/sql")
        assert.equal(request.body.sql, "SELECT * FROM t WHERE note = 'is it?' AND city = 'O''Hara' AND ts >= 1000 AND n > 2")
        assert.equal(request.body.queryOptions, "useMultistageEngine=true")
        assert.deepEqual(await session.columns("SELECT * FROM t WHERE 1 = 0"), ["city", "n"])
    })
    test("an exception of Pinot: an error", async () => {
        const bad = await fakeServer(() => ({ exceptions: [{ message: "table not found" }] }))
        const session = await sqlClients.open("pinot", { host: "127.0.0.1", port: bad.port, options: { multistage: false } })
        await assert.rejects(session.query("SELECT * FROM x"), /table not found/)
        assert.equal(bad.requests[0].body.queryOptions, undefined)
        bad.server.close()
    })
})

let duckdb
try { duckdb = require("@duckdb/node-api") } catch { }
describe("DuckDB", () => {
    test("a database file, read only: rows, columns, $1 params, big integers", { skip: !duckdb && "npm install @duckdb/node-api to run it" }, async () => {
        const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "qes-duck-")), "city.duckdb")
        const instance = await duckdb.DuckDBInstance.create(file)
        const conn = await instance.connect()
        await conn.run("CREATE TABLE events (id INTEGER, name VARCHAR, big BIGINT, ts TIMESTAMP)")
        await conn.run("INSERT INTO events VALUES (1, 'a', 9007199254740993, TIMESTAMP '2026-01-01 10:00:00'), (2, 'b', 5, TIMESTAMP '2026-01-02 10:00:00')")
        conn.closeSync(); instance.closeSync()
        const entry = { client: "duckdb", connection: { database: file }, table: "events" }
        assert.deepEqual(sqlClients.checkTable(entry), [])
        const session = await sqlClients.open("duckdb", entry.connection)
        assert.deepEqual(await session.columns(sqlClients.columnsSelect(entry)), ["id", "name", "big", "ts"])
        const rows = await session.query(sqlClients.selectOf(entry, { where: ["id > $1"], orderBy: "id" }), [0])
        assert.deepEqual(rows.map(r => [r.id, r.name, r.big]), [[1, "a", "9007199254740993"], [2, "b", 5]])
        assert.ok(rows[0].ts instanceof Date)
        const { sql, params } = sqlClients.searchSelect(entry, ["id", "name"], "B", 10)
        assert.deepEqual((await session.query(sql, params)).map(r => r.id), [2])
        await assert.rejects(session.query("INSERT INTO events VALUES (3, 'c', 1, NULL)"), /read-only|read only/i)
        await session.close()
    })
})

describe("Exasol (a fake driver)", () => {
    test("OPEN SCHEMA, query without params, prepared statement with params (its result by column)", async () => {
        const calls = []
        class ExasolDriver {
            constructor(factory, config) { calls.push(["config", config.host, config.port, config.user]) }
            async connect() { calls.push(["connect"]) }
            async execute(sql) { calls.push(["execute", sql]) }
            async query(sql) { calls.push(["query", sql]); return { getColumns: () => [{ name: "ID" }, { name: "NAME" }], getRows: () => [] } }
            async prepare(sql) {
                calls.push(["prepare", sql])
                return { execute: async (...args) => { calls.push(["args", ...args]); return { status: "ok", responseData: { results: [{ resultSet: { numRows: 2, columns: [{ name: "ID" }, { name: "NAME" }], data: [[1, 2], ["a", "b"]] } }] } } }, close: async () => calls.push(["close statement"]) }
            }
            async close() { }
        }
        sqlClients.setDriver("@exasol/exasol-driver-ts", { ExasolDriver })
        sqlClients.setDriver("ws", { WebSocket: class { } })
        try {
            const session = await sqlClients.open("exasol", { host: "exa1..3", user: "r", password: "p", database: "city" })
            assert.deepEqual(await session.columns("SELECT * FROM t WHERE 1 = 0"), ["ID", "NAME"])
            assert.deepEqual(await session.query("SELECT * FROM t WHERE at >= ?", [new Date("2026-01-01T00:00:00Z")]), [{ ID: 1, NAME: "a" }, { ID: 2, NAME: "b" }])
            assert.deepEqual(calls.slice(0, 3), [["config", "exa1..3", 8563, "r"], ["connect"], ["execute", 'OPEN SCHEMA "city"']])
            assert.deepEqual(calls.find(c => c[0] == "args"), ["args", "2026-01-01 00:00:00.000"])
            assert.ok(calls.some(c => c[0] == "close statement"))
        }
        finally {
            sqlClients.setDriver("@exasol/exasol-driver-ts"); sqlClients.setDriver("ws")
        }
    })
})

describe("Ignite (a fake driver)", () => {
    test("SQL fields queries in the schema, through the cache of the table (or options.cache)", async () => {
        const seen = []
        class SqlFieldsQuery {
            constructor(sql) { this.sql = sql; this.args = [] }
            setSchema(s) { this.schema = s; return this }
            setIncludeFieldNames() { return this }
            setArgs(...args) { this.args = args; return this }
        }
        class IgniteClientConfiguration { constructor(...endpoints) { this.endpoints = endpoints } setUserName() { return this } setPassword() { return this } }
        class IgniteClient {
            async connect(c) { seen.push(c.endpoints) }
            getCache(name) { return { query: async q => { seen.push([name, q.schema, q.sql, q.args]); return { getAll: async () => [[1, 9007199254740993n]], getFieldNames: () => ["ID", "BIG"] } } } }
            disconnect() { }
        }
        Object.assign(IgniteClient, { IgniteClientConfiguration, SqlFieldsQuery })
        sqlClients.setDriver("apache-ignite-client", IgniteClient)
        try {
            const session = await sqlClients.open("ignite", { host: "ig1,ig2:10801" })
            assert.deepEqual(await session.query("SELECT * FROM city WHERE id > ?", [0]), [{ ID: 1, BIG: "9007199254740993" }])
            assert.deepEqual(seen[0], ["ig1:10800", "ig2:10801"])
            assert.deepEqual(seen[1], ["SQL_PUBLIC_CITY", "PUBLIC", "SELECT * FROM city WHERE id > ?", [0]])
            const other = await sqlClients.open("ignite", { host: "ig", database: "geo", options: { cache: "MyCache" } })
            await other.columns("SELECT * FROM (SELECT 1) q")
            assert.deepEqual(seen.pop().slice(0, 2), ["MyCache", "geo"])
        }
        finally {
            sqlClients.setDriver("apache-ignite-client")
        }
    })
})

test("checkTable: Druid and Pinot without database, DuckDB without host; the origin of their rows", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "druid", connection: { host: "druid" }, table: "wiki" }), [])
    assert.deepEqual(sqlClients.checkTable({ client: "pinot", connection: { host: "pinot" }, query: "SELECT * FROM t", name: "q" }), [])
    assert.deepEqual(sqlClients.checkTable({ client: "duckdb", connection: { database: "/data/c.duckdb" }, table: "main.events" }), [])
    assert.deepEqual(sqlClients.checkTable({ client: "duckdb", connection: {}, table: "t" }), ["connection.database is needed (the database file)"])
    assert.equal(sqlClients.originOf({ client: "druid", connection: { host: "https://druid:8888" }, table: "wiki" }), "druid://druid:8888/wiki")
    assert.equal(sqlClients.originOf({ client: "googlesheets", connection: { database: "1AbC" }, table: "Sheet1" }), "googlesheets:///1AbC/Sheet1")
    assert.equal(sqlClients.originOf({ client: "postgres", connection: { host: "db", port: 5432, database: "city" }, table: "public.events" }), "postgres://db:5432/city/public.events")
})
