// Plugin db2: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const sqlClients = require("../../../utils/sqlClients")

async function withDriver(name, module, run) {
    sqlClients.setDriver(name, module)
    try {
        return await run()
    }
    finally {
        sqlClients.setDriver(name)
    }
}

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

test("checkTable: the database is needed", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "db2", connection: { host: "h" }, table: "t" }), ["connection.database is needed"])
    assert.equal(sqlClients.DRIVERS.db2, "ibm_db") // an optional driver (the wizard installs it)
})
