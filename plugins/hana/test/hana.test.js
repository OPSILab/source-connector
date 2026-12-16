// Plugin hana: its tests (run by npm test of the Source-Connector)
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

test("checkTable and origin: no database (the tenant, optional)", () => {
    assert.deepEqual(sqlClients.checkTable({ client: "hana", connection: { host: "h" }, table: "SALES.ORDERS" }), [])
    assert.equal(sqlClients.originOf({ client: "hana", connection: { host: "hana.example", port: 443 }, table: "SALES.ORDERS" }), "hana://hana.example:443/SALES.ORDERS")
    assert.equal(sqlClients.DRIVERS.hana, "hdb") // an optional driver (the wizard installs it)
})
