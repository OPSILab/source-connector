// utils/sqlClients.js: Vertica, SAP HANA and IBM Db2 (fake drivers: the calls of their APIs) and InfluxDB 3 (its SQL
// API over HTTP: a fake server); the SQL of each, the origins of their rows
require("./helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const sqlClients = require("../utils/sqlClients")
const { sqlOrigin } = require("../utils/sourceOrigins")

async function withDriver(name, module, run) {
    sqlClients.setDriver(name, module)
    try {
        return await run()
    }
    finally {
        sqlClients.setDriver(name)
    }
}

describe("Vertica (a fake vertica-nodejs)", () => {
    test("Client options (port 5433, tls_mode), query with ? params, columns from the fields", async () => {
        const made = [], sent = []
        class Client {
            constructor(options) { made.push(options) }
            async connect() { }
            async query(sql, params) { sent.push([sql, params]); return { rows: [{ id: 1, city: "Rome" }], fields: [{ name: "id" }, { name: "city" }] } }
            async end() { this.ended = true }
        }
        await withDriver("vertica-nodejs", { Client }, async () => {
            const session = await sqlClients.open("vertica", { host: "vertica.example", database: "dwh", user: "reader", password: "pw", ssl: "verify-full" })
            assert.deepEqual(await session.query("SELECT * FROM public.t WHERE id > ?", [0]), [{ id: 1, city: "Rome" }])
            assert.deepEqual(await session.columns("SELECT * FROM public.t WHERE 1 = 0"), ["id", "city"])
            await session.close()
        })
        assert.deepEqual(made[0], { host: "vertica.example", port: 5433, database: "dwh", user: "reader", password: "pw", tls_mode: "verify-full" })
        assert.deepEqual(sent[0], ["SELECT * FROM public.t WHERE id > ?", [0]])
        assert.equal(sqlClients.selectOf({ client: "vertica", table: "public.t" }, { limit: 10, offset: 20 }), "SELECT * FROM public.t LIMIT 10 OFFSET 20")
    })
})

describe("SAP HANA (a fake hdb)", () => {
    test("createClient (tenant, TLS), prepare + exec with ? params, columns from resultSetMetadata, statements dropped", async () => {
        const made = [], prepared = [], dropped = []
        const hdb = {
            createClient(options) {
                made.push(options)
                return {
                    connect: cb => cb(null),
                    prepare(sql, cb) {
                        prepared.push(sql)
                        cb(null, {
                            resultSetMetadata: [{ columnDisplayName: "ID" }, { columnDisplayName: "CITY" }],
                            exec: (params, done) => done(null, sql.includes("1 = 0") ? [] : [{ ID: 1, CITY: params[0] }]),
                            drop: done => { dropped.push(sql); done(null) }
                        })
                    },
                    end() { }
                }
            }
        }
        await withDriver("hdb", hdb, async () => {
            const session = await sqlClients.open("hana", { host: "hana.example", port: 443, database: "H00", user: "READER", password: "pw", ssl: true })
            assert.deepEqual(await session.query('SELECT * FROM SALES.ORDERS WHERE "CITY" = ?', ["Rome"]), [{ ID: 1, CITY: "Rome" }])
            assert.deepEqual(await session.columns("SELECT * FROM SALES.ORDERS WHERE 1 = 0"), ["ID", "CITY"])
            await session.close()
        })
        assert.deepEqual(made[0], { host: "hana.example", port: 443, user: "READER", password: "pw", databaseName: "H00", useTLS: true })
        assert.equal(dropped.length, 2)
        assert.equal(sqlClients.selectOf({ client: "hana", table: "SALES.ORDERS" }, { limit: 5 }), "SELECT * FROM SALES.ORDERS LIMIT 5")
    })

    test("an error of exec: rejected, the statement dropped all the same", async () => {
        const dropped = []
        const hdb = { createClient: () => ({ connect: cb => cb(null), prepare: (sql, cb) => cb(null, { exec: (p, done) => done(new Error("invalid table name")), drop: done => { dropped.push(1); done() } }), end() { } }) }
        await withDriver("hdb", hdb, async () => {
            const session = await sqlClients.open("hana", { host: "h" })
            await assert.rejects(session.query("SELECT * FROM X"), /invalid table name/)
        })
        assert.equal(dropped.length, 1)
    })
})

describe("IBM Db2 (a fake ibm_db)", () => {
    test("the connection string (values in braces when needed, SSL, more keywords), query with ? params, columns from queryResult", async () => {
        const opened = [], closed = []
        const ibmdb = {
            async open(connectionString) {
                opened.push(connectionString)
                return {
                    async query(sql, params) { return [{ ID: 1, CITY: params[0] }] },
                    async queryResult() { return [{ getColumnNamesSync: () => ["ID", "CITY"], closeSync: () => closed.push("result") }] },
                    async close() { closed.push("conn") }
                }
            }
        }
        await withDriver("ibm_db", ibmdb, async () => {
            const session = await sqlClients.open("db2", { host: "db2.example", database: "SAMPLE", user: "reader", password: "p;w", ssl: true, options: { CurrentSchema: "APP" } })
            assert.deepEqual(await session.query('SELECT * FROM APP.T WHERE "CITY" = ?', ["Rome"]), [{ ID: 1, CITY: "Rome" }])
            assert.deepEqual(await session.columns("SELECT * FROM APP.T WHERE 1 = 0"), ["ID", "CITY"])
            await session.close()
        })
        assert.equal(opened[0], "DATABASE=SAMPLE;HOSTNAME=db2.example;PORT=50000;PROTOCOL=TCPIP;UID=reader;PWD={p;w};Security=SSL;CurrentSchema=APP;")
        assert.deepEqual(closed, ["result", "conn"])
        assert.equal(sqlClients.selectOf({ client: "db2", table: "APP.T" }, { limit: 10, offset: 20 }), "SELECT * FROM APP.T OFFSET 20 ROWS FETCH NEXT 10 ROWS ONLY")
    })
})

describe("InfluxDB 3 (a fake SQL API)", () => {
    test("POST /api/v3/query_sql: db, q, format jsonl, named params ($p1: dates as ISO text); the time column as a date; a Bearer token; columns from the first rows; errors with its message", async () => {
        const requests = []
        const server = http.createServer((req, res) => {
            let body = ""
            req.on("data", c => body += c)
            req.on("end", () => {
                const json = JSON.parse(body)
                requests.push({ url: req.url, headers: req.headers, body: json })
                if (json.q.includes("nope")) {
                    res.writeHead(400)
                    return res.end("error while planning query: table 'nope' not found")
                }
                res.setHeader("Content-Type", "application/jsonl")
                res.end('{"room":"Kitchen","temp":22.5,"time":"2026-12-16T10:00:00.123456789"}\n{"room":"Living","time":"2026-12-16T10:01:00"}\n')
            })
        })
        await new Promise(r => server.listen(0, "127.0.0.1", r))
        try {
            const connection = { host: "127.0.0.1", port: server.address().port, database: "sensors", token: "tok" }
            const session = await sqlClients.open("influxdb", connection)
            const entry = { client: "influxdb", table: "home", incrementalColumn: "time" }
            const rows = await session.query(sqlClients.selectOf(entry, { where: ['"time" > $p1'], orderBy: '"time"', limit: 2 }), [new Date("2026-12-16T09:00:00Z")])
            assert.deepEqual(rows, [{ room: "Kitchen", temp: 22.5, time: new Date("2026-12-16T10:00:00.123Z") }, { room: "Living", time: new Date("2026-12-16T10:01:00Z") }])
            assert.equal(requests[0].url, "/api/v3/query_sql")
            assert.deepEqual(requests[0].body, { db: "sensors", q: 'SELECT * FROM home WHERE "time" > $p1 ORDER BY "time" LIMIT 2', format: "jsonl", params: { p1: "2026-12-16T09:00:00.000Z" } })
            assert.equal(requests[0].headers.authorization, "Bearer tok")
            assert.deepEqual(await session.columns(sqlClients.columnsSelect(entry)), ["room", "temp", "time"])
            assert.equal(requests[1].body.q, "SELECT * FROM home LIMIT 100")
            const search = sqlClients.searchSelect(entry, ["room"], "kit", 10)
            assert.equal(search.sql, `SELECT * FROM home WHERE (LOWER(CAST("room" AS VARCHAR)) LIKE $p1 ESCAPE '!') LIMIT 10`)
            await assert.rejects(session.query("SELECT * FROM nope"), /InfluxDB: error while planning query: table 'nope' not found/)
        }
        finally {
            server.close()
        }
    })
})

test("checkTable and origins: SAP HANA without database (the tenant, optional); Vertica, Db2, InfluxDB with it", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "hana", connection: { host: "h" }, table: "SALES.ORDERS" }), [])
    for (const client of ["vertica", "db2", "influxdb"])
        assert.deepEqual(sqlClients.checkTable({ client, connection: { host: "h" }, table: "t" }), ["connection.database is needed"], client)
    assert.equal(sqlOrigin({ client: "hana", connection: { host: "hana.example", port: 443 }, table: "SALES.ORDERS" }), "hana://hana.example:443/SALES.ORDERS")
    assert.equal(sqlOrigin({ client: "influxdb", connection: { host: "influx", database: "sensors" }, table: "home" }), "influxdb://influx/sensors/home")
    assert.deepEqual(Object.keys(sqlClients.DRIVERS).filter(k => ["vertica", "hana", "db2"].includes(k)), ["vertica", "hana", "db2"])
})
