// Plugin postgres: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test } = require("node:test")
const assert = require("node:assert/strict")
const sqlClients = require("../../../utils/sqlClients")

test("the SQL and the origin of PostgreSQL and Redshift", () => {
    assert.equal(sqlClients.originOf({ client: "postgres", connection: { host: "db", port: 5432, database: "city" }, table: "public.events" }), "postgres://db:5432/city/public.events")
    assert.equal(sqlClients.selectOf({ client: "redshift", table: "public.events" }, { limit: 10, offset: 20 }), "SELECT * FROM public.events LIMIT 10 OFFSET 20")
    assert.equal(sqlClients.clientOf("redshift").defaultPort, 5439)
})
