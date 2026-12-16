// Plugin duckdb: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const os = require("os")
const fs = require("fs")
const path = require("path")
const sqlClients = require("../../../utils/sqlClients")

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

test("checkTable: the database file, no host", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "duckdb", connection: { database: "/data/c.duckdb" }, table: "main.events" }), [])
    assert.deepEqual(sqlClients.checkTable({ client: "duckdb", connection: {}, table: "t" }), ["connection.database is needed (the database file)"])
})
