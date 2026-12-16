// Plugin pinot: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe, after } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const sqlClients = require("../../../utils/sqlClients")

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

test("checkTable: no database", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "pinot", connection: { host: "pinot" }, query: "SELECT * FROM t", name: "q" }), [])
})
