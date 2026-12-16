// Plugin druid: its tests (run by npm test of the Source-Connector)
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

test("checkTable: no database; the origin of its rows", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "druid", connection: { host: "druid" }, table: "wiki" }), [])
    assert.equal(sqlClients.originOf({ client: "druid", connection: { host: "https://druid:8888" }, table: "wiki" }), "druid://druid:8888/wiki")
})
