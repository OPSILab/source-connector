// Plugin duckdb: A DuckDB database file, read only, with @duckdb/node-api (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/duckdb in both.

const { doubleQuoted, offsetLimit, driver, plainBigint } = require("../../utils/sqlCommon")

// ---- DuckDB (@duckdb/node-api): a database file, read only

function duckdbValue(value) {
    if (value === null || typeof value != "object")
        return plainBigint(value)
    if (value instanceof Date || Buffer.isBuffer(value) || value instanceof Uint8Array)
        return value
    if (Array.isArray(value))
        return value.map(duckdbValue)
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, duckdbValue(v)]))
}

async function openDuckdb(connection) {
    const { DuckDBInstance } = driver("@duckdb/node-api")
    const instance = await DuckDBInstance.create(connection.database, { access_mode: "READ_ONLY", ...(connection.options || {}) })
    const conn = await instance.connect()
    const run = (sql, params) => params.length ? conn.runAndReadAll(sql, params) : conn.runAndReadAll(sql)
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).getRowObjectsJS().map(row => duckdbValue({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).columnNames()
        },
        close: async () => { conn.closeSync?.(); instance.closeSync?.() }
    }
}

const sqlClients = {
    duckdb: { driver: "@duckdb/node-api", open: openDuckdb, placeholder: i => "$" + i, page: offsetLimit, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["database"], optionalDriver: true, databaseHint: "the database file" }
}

module.exports = {
    apiVersion: 1,
    id: "duckdb",
    name: "DuckDB",
    description: "A DuckDB database file, read only, with @duckdb/node-api (not installed with the suite).",
    sqlClients
}
