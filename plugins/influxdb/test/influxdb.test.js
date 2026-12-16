// Plugin influxdb: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe, after } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const sqlClients = require("../../../utils/sqlClients")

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

test("checkTable and origin: the database is needed", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "influxdb", connection: { host: "h" }, table: "t" }), ["connection.database is needed"])
    assert.equal(sqlClients.originOf({ client: "influxdb", connection: { host: "influx", database: "sensors" }, table: "home" }), "influxdb://influx/sensors/home")
})
