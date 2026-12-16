// Plugin vertica: its tests (run by npm test of the Source-Connector)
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

test("checkTable: the database is needed", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "vertica", connection: { host: "h" }, table: "t" }), ["connection.database is needed"])
    assert.equal(sqlClients.DRIVERS.vertica, "vertica-nodejs") // an optional driver (the wizard installs it)
})
