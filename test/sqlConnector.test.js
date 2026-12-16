// sqlConnector: the rows of external databases into the "sql" collection. Read from real databases: a PostgreSQL
// database created on the test server (helpers/db.js PG_URL) and, if reachable, MariaDB (MYSQL_TEST_URL, default the
// mariadb of docker-compose.test.yml) and ClickHouse (CLICKHOUSE_TEST_URL, default the clickhouse of
// docker-compose.test.yml). SQL Server and Oracle: the SQL sent (no server in the tests).
const { load, config } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const { needs } = require("./helpers/plugins")

const MYSQL_URL = process.env.MYSQL_TEST_URL || "mysql://root:test@127.0.0.1:3307"
const SOURCE_DB = "qes_sql_source"

let sql, Sql, Keys, pgSource, pgConnection, mysqlConnection

const pgEntry = (extra = {}) => ({ name: "Events", client: "postgres", connection: pgConnection, table: "public.events", idColumn: "id", batchSize: 2, ...extra })
const docs = async (filter = {}) => (await db.docs(Sql, filter)).sort((a, b) => String(a.sourceId ?? a.name).localeCompare(String(b.sourceId ?? b.name), undefined, { numeric: true }))
const ORIGIN = () => `postgres://${pgConnection.host}:${pgConnection.port}/${SOURCE_DB}/public.events`

async function pgAdmin(statement) {
    const { Client } = require("pg")
    const admin = new Client({ connectionString: db.PG_URL })
    await admin.connect()
    try {
        await admin.query(statement)
    }
    finally {
        await admin.end()
    }
}

before(async () => {
    await db.setup(__filename)
    sql = load("inputConnectors/sqlConnector.js")
    Sql = load("utils/collections.js").collectionModel("sql")
    Keys = require("mongoose").connection.db.collection("keys")
    await pgAdmin(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`)
    await pgAdmin(`CREATE DATABASE ${SOURCE_DB}`)
    const url = new URL(db.PG_URL)
    pgConnection = { host: url.hostname, port: Number(url.port), database: SOURCE_DB, user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) }
    const { Client } = require("pg")
    pgSource = new Client(pgConnection)
    await pgSource.connect()
    // MariaDB, when there is one
    const mysql = require("mysql2/promise")
    const murl = new URL(MYSQL_URL)
    const base = { host: murl.hostname, port: Number(murl.port || 3306), user: decodeURIComponent(murl.username), password: decodeURIComponent(murl.password) }
    try {
        const conn = await mysql.createConnection({ ...base, connectTimeout: 3000 })
        await conn.query("DROP DATABASE IF EXISTS qes_sql_source")
        await conn.query("CREATE DATABASE qes_sql_source")
        await conn.end()
        mysqlConnection = { ...base, database: "qes_sql_source" }
    }
    catch {
        mysqlConnection = undefined
    }
})
after(async () => {
    await pgSource?.end().catch(() => { })
    await pgAdmin(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`).catch(() => { })
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    await db.query("DROP TABLE IF EXISTS sql_records")
    await pgSource.query("DROP TABLE IF EXISTS events")
    await pgSource.query(`CREATE TABLE events (id INTEGER PRIMARY KEY, name TEXT, city TEXT, updated_at TIMESTAMPTZ, payload JSONB, raw BYTEA, big BIGINT, source TEXT)`)
})

async function insertEvents(rows) {
    for (const r of rows)
        await pgSource.query("INSERT INTO events (id, name, city, updated_at, payload, raw, big, source) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [r.id, r.name, r.city ?? null, r.updated_at ?? null, r.payload ?? null, r.raw ?? null, r.big ?? null, r.source ?? null])
}

describe("the whole table (no incrementalColumn)", () => {
    test("every row a document: the columns, source (without credentials), sourceId, datePolled; read again: replaced", async () => {
        await insertEvents([1, 2, 3, 4, 5].map(id => ({ id, name: "Event " + id, city: id % 2 ? "Rome" : "Sofia" })))
        await insertEvents([{ id: 6, name: "Event 6", payload: { tags: ["a"] }, raw: Buffer.from("hi"), big: "9007199254740993", source: "their own" }])
        await sql.pollTable(pgEntry())
        const stored = await docs()
        assert.equal(stored.length, 6)
        assert.equal(stored[0].source, ORIGIN())
        assert.ok(!stored[0].source.includes("@")) // no user / password in the source
        assert.deepEqual([stored[0].sourceId, stored[0].id, stored[0].name, stored[0].city], [1, 1, "Event 1", "Rome"])
        assert.ok(stored[0].datePolled instanceof Date)
        // jsonb an object, bytea as base64, a bigint too big for a number as text, a column `source` kept aside
        assert.deepEqual([stored[5].payload, stored[5].raw, stored[5].big, stored[5].source_original], [{ tags: ["a"] }, "aGk=", "9007199254740993", "their own"])
        // the suggestions, with the connector sql
        const key = await Keys.findOne({ key: "city" })
        assert.deepEqual(key.connectors, ["sql"])

        await pgSource.query("DELETE FROM events WHERE id IN (1, 2)")
        await pgSource.query("UPDATE events SET city = 'Plovdiv' WHERE id = 3")
        await sql.pollTable(pgEntry())
        const again = await docs()
        assert.deepEqual(again.map(d => [d.sourceId, d.city]), [[3, "Plovdiv"], [4, "Sofia"], [5, "Rome"], [6, null]])
    })

    test("a query (with its name in the source); a database that does not answer: the stored rows stay", async () => {
        await insertEvents([1, 2, 3].map(id => ({ id, name: "Event " + id, city: id == 2 ? "Rome" : "Sofia" })))
        const entry = { name: "Rome events", client: "postgres", connection: pgConnection, query: "SELECT id, name FROM events WHERE city = 'Rome'", idColumn: "id" }
        await sql.pollTable(entry)
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.name, d.city, d.source]), [[2, "Event 2", undefined, `postgres://${pgConnection.host}:${pgConnection.port}/${SOURCE_DB}/query/Rome%20events`]])
        await assert.rejects(sql.pollTable({ ...entry, connection: { ...pgConnection, port: 1 } }, sql.originOf(entry)))
        assert.equal((await docs()).length, 1)
    })

    test("in PostgreSQL too (collections.sql.toPostgres): the rows of the table replaced", async () => {
        config.collections.sql.toPostgres = true
        await insertEvents([{ id: 1, name: "A" }, { id: 2, name: "B" }])
        await sql.pollTable(pgEntry())
        await pgSource.query("DELETE FROM events WHERE id = 1")
        await sql.pollTable(pgEntry())
        const rows = await db.query("SELECT data, record FROM sql_records ORDER BY id")
        assert.deepEqual(rows.map(r => [r.data.sourceId, r.data.name, r.record.from]), [[2, "B", ORIGIN()]])
    })
})

describe("incremental (incrementalColumn)", () => {
    const at = iso => new Date(iso)

    test("only the new rows at each poll; the rows of the same value never split between pages", async () => {
        // batch 2: the 2nd page would cut the three rows of 10:00 (with microseconds: the same millisecond)
        await insertEvents([
            { id: 1, name: "a", updated_at: "2026-11-01T09:00:00Z" },
            { id: 2, name: "b", updated_at: "2026-11-01T10:00:00.000100Z" },
            { id: 3, name: "c", updated_at: "2026-11-01T10:00:00.000200Z" },
            { id: 4, name: "d", updated_at: "2026-11-01T10:00:00.000300Z" },
            { id: 5, name: "e", updated_at: "2026-11-01T11:00:00Z" },
            { id: 6, name: "f", updated_at: null }
        ])
        const entry = pgEntry({ incrementalColumn: "updated_at" })
        await sql.pollTable(entry)
        assert.deepEqual((await docs()).map(d => d.sourceId), [1, 2, 3, 4, 5]) // NULL not read
        const state = await require("mongoose").connection.db.collection("incrementalstate").findOne({ _id: ORIGIN() })
        assert.deepEqual(state.sqlLastValue, at("2026-11-01T11:00:00Z"))

        await sql.pollTable(entry) // nothing new
        assert.equal((await docs()).length, 5)

        await insertEvents([{ id: 7, name: "g", updated_at: "2026-11-02T08:00:00Z" }])
        await pgSource.query("UPDATE events SET name = 'b2', updated_at = '2026-11-02T09:00:00Z' WHERE id = 2")
        await sql.pollTable(entry)
        const stored = await docs()
        // the row read again replaces its document (idColumn)
        assert.deepEqual(stored.map(d => [d.sourceId, d.name]), [[1, "a"], [2, "b2"], [3, "c"], [4, "d"], [5, "e"], [7, "g"]])
    })

    test("startValue: the first poll from it (included); without idColumn a row read again is added again", async () => {
        await insertEvents([
            { id: 1, name: "old", updated_at: "2025-12-31T23:00:00Z" },
            { id: 2, name: "new", updated_at: "2026-01-01T00:00:00Z" }
        ])
        const entry = pgEntry({ incrementalColumn: "updated_at", startValue: "2026-01-01T00:00:00Z", idColumn: undefined })
        await sql.pollTable(entry)
        assert.deepEqual((await docs()).map(d => d.name), ["new"])
        await pgSource.query("UPDATE events SET updated_at = '2026-02-01T00:00:00Z' WHERE id = 2")
        await sql.pollTable(entry)
        assert.deepEqual((await docs()).map(d => d.name), ["new", "new"])
    })

    test("a numeric column (an id growing)", async () => {
        await insertEvents([1, 2, 3, 4, 5].map(id => ({ id, name: "n" + id })))
        const entry = pgEntry({ incrementalColumn: "id", batchSize: 2 })
        await sql.pollTable(entry)
        await insertEvents([{ id: 6, name: "n6" }])
        await sql.pollTable(entry)
        assert.deepEqual((await docs()).map(d => d.sourceId), [1, 2, 3, 4, 5, 6])
    })
})

describe("MariaDB / MySQL", needs("mysql"), () => {
    test("the whole table and incremental", async t => {
        if (!mysqlConnection)
            return t.skip(`no MariaDB at ${MYSQL_URL.replace(/\/\/[^@/]*@/, "//***@")} (npm run test:db, or MYSQL_TEST_URL)`)
        const mysql = require("mysql2/promise")
        const conn = await mysql.createConnection(mysqlConnection)
        await conn.query("DROP TABLE IF EXISTS orders")
        await conn.query("CREATE TABLE orders (id INT PRIMARY KEY, item VARCHAR(50), price DECIMAL(8,2), created DATETIME(6))")
        await conn.query("INSERT INTO orders VALUES (1, 'tent', 120.50, '2026-11-01 10:00:00.000100'), (2, 'map', 9.90, '2026-11-01 10:00:00.000200'), (3, 'boots', 80, '2026-11-02 10:00:00')")
        const entry = { name: "Orders", client: "mariadb", connection: mysqlConnection, table: "orders", idColumn: "id", batchSize: 1 }
        await sql.pollTable(entry)
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.item, d.price]), [[1, "tent", "120.50"], [2, "map", "9.90"], [3, "boots", "80.00"]])
        await db.clean()
        const incremental = { ...entry, incrementalColumn: "created" }
        await sql.pollTable(incremental)
        await conn.query("INSERT INTO orders VALUES (4, 'stove', 45, '2026-11-03 10:00:00')")
        await sql.pollTable(incremental)
        assert.deepEqual((await docs()).map(d => d.sourceId), [1, 2, 3, 4])
        assert.equal((await docs())[0].source, `mariadb://${mysqlConnection.host}:${mysqlConnection.port}/qes_sql_source/orders`)
        await conn.end()
    })
})

describe("ClickHouse", needs("clickhouse"), () => {
    const CLICKHOUSE_URL = process.env.CLICKHOUSE_TEST_URL || "http://default:@127.0.0.1:8124"
    const u = new URL(CLICKHOUSE_URL)
    const connection = { host: u.hostname, port: Number(u.port), user: decodeURIComponent(u.username) || "default", password: decodeURIComponent(u.password), database: "qes_sql_source" }
    async function clickhouse(statement) {
        const client = require("@clickhouse/client").createClient({ url: `http://${u.host}`, username: connection.user, password: connection.password })
        try {
            await client.command({ query: statement })
        }
        finally {
            await client.close()
        }
    }

    test("the whole table and incremental: dates as dates, 64-bit integers as numbers when exact; typed params", async t => {
        try {
            await clickhouse("DROP DATABASE IF EXISTS qes_sql_source")
        }
        catch {
            return t.skip(`no ClickHouse at ${u.host} (npm run test:db, or CLICKHOUSE_TEST_URL)`)
        }
        await clickhouse("CREATE DATABASE qes_sql_source")
        await clickhouse("CREATE TABLE qes_sql_source.readings (id UInt64, sensor String, value Float64, at DateTime64(3, 'UTC'), day Nullable(Date), big UInt64) ENGINE = MergeTree ORDER BY id")
        await clickhouse(`INSERT INTO qes_sql_source.readings VALUES (1, 'S1', 21.5, '2026-11-01 10:00:00.100', '2026-11-01', 18446744073709551615), (2, 'S2', 19, '2026-11-01 10:00:00.200', NULL, 7), (3, 'S3', 18.25, '2026-11-02 10:00:00', '2026-11-02', 8)`)
        const entry = { name: "Readings", client: "clickhouse", connection, table: "readings", idColumn: "id", batchSize: 2 }
        await sql.pollTable(entry)
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.sensor, d.value, d.big]), [[1, "S1", 21.5, "18446744073709551615"], [2, "S2", 19, 7], [3, "S3", 18.25, 8]])
        assert.ok(stored[0].at instanceof Date && stored[0].day instanceof Date)
        assert.equal(stored[0].at.toISOString(), "2026-11-01T10:00:00.100Z")
        assert.equal(stored[0].source, `clickhouse://${connection.host}:${connection.port}/qes_sql_source/readings`)

        await db.clean()
        const incremental = { ...entry, incrementalColumn: "at" }
        await sql.pollTable(incremental)
        await clickhouse("INSERT INTO qes_sql_source.readings VALUES (4, 'S4', 17, '2026-11-03 10:00:00', NULL, 9)")
        await sql.pollTable(incremental)
        assert.deepEqual((await docs()).map(d => d.sourceId), [1, 2, 3, 4])
        const byId = { ...entry, incrementalColumn: "id", startValue: 3 }
        await db.clean()
        await db.query("DROP TABLE IF EXISTS sql_records")
        await require("mongoose").connection.db.collection("incrementalstate").deleteMany({})
        await sql.pollTable(byId)
        assert.deepEqual((await docs()).map(d => d.sourceId), [3, 4])
        await clickhouse("DROP DATABASE IF EXISTS qes_sql_source")
    })
})

describe("Prometheus incremental (a fake API: a point every step of the time asked)", needs("prometheus"), () => {
    test("the first poll the last range; then only the points after the last one asked, added; a poll with nothing new", async () => {
        const http = require("http")
        const asked = []
        const server = http.createServer((req, res) => {
            let body = ""
            req.on("data", c => body += c)
            req.on("end", () => {
                const form = new URLSearchParams(body)
                const [start, end, step] = ["start", "end", "step"].map(k => Number(form.get(k)))
                asked.push({ start, end, step })
                const values = []
                for (let t = start; t <= end + 1e-9; t += step)
                    values.push([t, String(Math.round(t) % 7)])
                res.setHeader("Content-Type", "application/json")
                res.end(JSON.stringify({ status: "success", data: { resultType: "matrix", result: [{ metric: { job: "api" }, values }] } }))
            })
        })
        await new Promise(r => server.listen(0, "127.0.0.1", r))
        try {
            const entry = { name: "Up", client: "prometheus", connection: { host: "127.0.0.1", port: server.address().port }, query: "up", range: "10m", step: "1m", incremental: true }
            const origin = sql.originOf(entry)
            const State = require("mongoose").connection.db.collection("incrementalstate")
            assert.equal(await sql.pollTable(entry), 11)
            const state = await State.findOne({ _id: origin })
            assert.equal(Number(state.seriesPosition), asked[0].end)
            // nothing new yet: no request
            assert.equal(await sql.pollTable(entry), 0)
            assert.equal(asked.length, 1)
            // three minutes later: the three points after the last one
            const now = Date.now
            Date.now = () => now() + 180 * 1000
            try {
                assert.equal(await sql.pollTable(entry), 3)
            }
            finally {
                Date.now = now
            }
            assert.equal(asked[1].start, Number(state.seriesPosition) + 60)
            const stored = await docs({ source: origin })
            assert.equal(stored.length, 14)
            assert.ok(stored.every(d => d.job == "api" && d.timestamp instanceof Date && typeof d.value == "number"))
            assert.equal(new Set(stored.map(d => d.timestamp.getTime())).size, 14)
        }
        finally {
            server.close()
        }
    })
})

describe("configuration and SQL", () => {
    test("checkTable: client, connection, table or query (one SELECT, named), plain names", () => {
        assert.deepEqual(sql.checkTable(pgEntry()), [])
        assert.match(sql.checkTable(pgEntry({ client: "access" })).join(), /client must be one of/)
        assert.match(sql.checkTable(pgEntry({ table: "events; DROP TABLE x" })).join(), /table must be a name/)
        assert.match(sql.checkTable(pgEntry({ table: undefined })).join(), /one of table or query/)
        assert.match(sql.checkTable(pgEntry({ table: undefined, query: "DELETE FROM events" })).join(), /one SELECT/)
        assert.match(sql.checkTable(pgEntry({ table: undefined, query: "SELECT 1; DROP TABLE x" })).join(), /one SELECT/)
        assert.match(sql.checkTable({ ...pgEntry({ table: undefined, query: "SELECT 1" }), name: undefined }).join(), /needs a name/)
        assert.match(sql.checkTable(pgEntry({ incrementalColumn: "updated_at desc" })).join(), /incrementalColumn must be a column/)
        assert.match(sql.checkTable(pgEntry({ startValue: "2026" })).join(), /startValue needs incrementalColumn/)
    })

    test("the SQL of each database: placeholders and pages", needs("mysql", "mssql", "oracle", "clickhouse"), () => {
        const where = ["updated_at IS NOT NULL", "updated_at > ?"]
        assert.equal(sql.selectOf(pgEntry(), { where: ["x > $1"], orderBy: "x", limit: 10, offset: 20 }), "SELECT * FROM public.events WHERE x > $1 ORDER BY x LIMIT 10 OFFSET 20")
        assert.equal(sql.selectOf({ client: "mysql", table: "orders" }, { where, orderBy: "updated_at", limit: 5 }), "SELECT * FROM orders WHERE updated_at IS NOT NULL AND updated_at > ? ORDER BY updated_at LIMIT 5")
        assert.equal(sql.selectOf({ client: "mssql", table: "dbo.orders" }, { limit: 5, offset: 10 }), "SELECT * FROM dbo.orders ORDER BY (SELECT NULL) OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY")
        assert.equal(sql.selectOf({ client: "mssql", table: "dbo.orders" }, { orderBy: "id", limit: 5 }), "SELECT * FROM dbo.orders ORDER BY id OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
        assert.equal(sql.selectOf({ client: "oracle", query: "SELECT * FROM orders WHERE x = 1", name: "q" }, { orderBy: "ID", limit: 5 }), "SELECT * FROM (SELECT * FROM orders WHERE x = 1) q ORDER BY ID OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
        const { CLIENTS } = load("utils/sqlClients.js")
        assert.deepEqual(["postgres", "mysql", "mssql", "oracle", "clickhouse"].map(c => CLIENTS[c].placeholder(2)), ["$2", "?", "@p2", ":2", "{p2:?}"])
        // ClickHouse: no ESCAPE, the wildcards escaped with a backslash
        const { searchSelect } = load("utils/sqlClients.js")
        assert.deepEqual(searchSelect({ client: "clickhouse", table: "t" }, ["a"], "50%_A\\", 5), { sql: 'SELECT * FROM t WHERE (LOWER(toString("a")) LIKE {p1:?}) LIMIT 5', params: ["%50\\%\\_a\\\\%"] })
    })

    test("pollSQL: a table with a bad configuration or a database that fails does not stop the others", async () => {
        await insertEvents([{ id: 1, name: "A" }])
        config.sqlConnectorConfig.tables = [
            pgEntry({ name: "Broken", table: "no such table" }),
            pgEntry({ name: "Unreachable", connection: { ...pgConnection, port: 1 } }),
            pgEntry({ name: "Missing table", table: "public.nothing_here" }),
            pgEntry()
        ]
        await sql.pollSQL()
        assert.deepEqual((await docs()).map(d => d.name), ["A"])
    })
})
