// Plugin ignite: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const sqlClients = require("../../../utils/sqlClients")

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
