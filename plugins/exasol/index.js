// Plugin exasol: Exasol over WebSocket, with @exasol/exasol-driver-ts (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/exasol in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- Exasol (@exasol/exasol-driver-ts, over WebSocket: the ws package)

// the rows of a result set of Exasol (its data by column)
function exasolRows(resultSet) {
    const names = (resultSet?.columns || []).map(column => column.name)
    const data = resultSet?.data || []
    const count = resultSet?.numRowsInMessage ?? resultSet?.numRows ?? (data[0] || []).length
    return { names, rows: Array.from({ length: count }, (_, r) => Object.fromEntries(names.map((name, c) => [name, data[c]?.[r]]))) }
}

async function openExasol(connection, kind) {
    const { ExasolDriver } = driver("@exasol/exasol-driver-ts")
    const { WebSocket } = driver("ws")
    const { host, port, database, user, password, options = {} } = connection
    const exasol = new ExasolDriver(url => new WebSocket(url), { host, port: port || sqlClients[kind].defaultPort, user, password, autocommit: true, ...options })
    await exasol.connect()
    if (database)
        await exasol.execute(`OPEN SCHEMA ${doubleQuoted(database)}`)
    const run = async (sql, params) => {
        if (!params.length) {
            const result = await exasol.query(sql)
            return { names: result.getColumns().map(column => column.name), rows: result.getRows() }
        }
        const statement = await exasol.prepare(sql)
        try {
            const response = await statement.execute(...params.map(value => value instanceof Date ? value.toISOString().replace("T", " ").replace("Z", "") : value))
            if (response?.status === "error")
                throw new Error(response.exception?.text || "Exasol error")
            return exasolRows(response?.responseData?.results?.[0]?.resultSet)
        }
        finally {
            await statement.close().catch(() => { })
        }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).names
        },
        close: () => exasol.close()
    }
}

const sqlClients = {
    exasol: { driver: "@exasol/exasol-driver-ts", open: openExasol, placeholder: () => "?", page: offsetLimit, defaultPort: 8563, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(2000000))`, needs: ["host"], optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "exasol",
    name: "Exasol",
    description: "Exasol over WebSocket, with @exasol/exasol-driver-ts (not installed with the suite).",
    sqlClients
}
