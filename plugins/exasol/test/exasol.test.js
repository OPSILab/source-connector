// Plugin exasol: its tests (run by npm test of the Source-Connector)
require("../../../test/helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const sqlClients = require("../../../utils/sqlClients")

describe("Exasol (a fake driver)", () => {
    test("OPEN SCHEMA, query without params, prepared statement with params (its result by column)", async () => {
        const calls = []
        class ExasolDriver {
            constructor(factory, config) { calls.push(["config", config.host, config.port, config.user]) }
            async connect() { calls.push(["connect"]) }
            async execute(sql) { calls.push(["execute", sql]) }
            async query(sql) { calls.push(["query", sql]); return { getColumns: () => [{ name: "ID" }, { name: "NAME" }], getRows: () => [] } }
            async prepare(sql) {
                calls.push(["prepare", sql])
                return { execute: async (...args) => { calls.push(["args", ...args]); return { status: "ok", responseData: { results: [{ resultSet: { numRows: 2, columns: [{ name: "ID" }, { name: "NAME" }], data: [[1, 2], ["a", "b"]] } }] } } }, close: async () => calls.push(["close statement"]) }
            }
            async close() { }
        }
        sqlClients.setDriver("@exasol/exasol-driver-ts", { ExasolDriver })
        sqlClients.setDriver("ws", { WebSocket: class { } })
        try {
            const session = await sqlClients.open("exasol", { host: "exa1..3", user: "r", password: "p", database: "city" })
            assert.deepEqual(await session.columns("SELECT * FROM t WHERE 1 = 0"), ["ID", "NAME"])
            assert.deepEqual(await session.query("SELECT * FROM t WHERE at >= ?", [new Date("2026-01-01T00:00:00Z")]), [{ ID: 1, NAME: "a" }, { ID: 2, NAME: "b" }])
            assert.deepEqual(calls.slice(0, 3), [["config", "exa1..3", 8563, "r"], ["connect"], ["execute", 'OPEN SCHEMA "city"']])
            assert.deepEqual(calls.find(c => c[0] == "args"), ["args", "2026-01-01 00:00:00.000"])
            assert.ok(calls.some(c => c[0] == "close statement"))
        }
        finally {
            sqlClients.setDriver("@exasol/exasol-driver-ts"); sqlClients.setDriver("ws")
        }
    })
})
