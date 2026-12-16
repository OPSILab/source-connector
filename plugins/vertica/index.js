// Plugin vertica: Vertica, with vertica-nodejs (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/vertica in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- Vertica (vertica-nodejs, its own fork of pg)

async function openVertica(connection, kind) {
    const { Client } = driver("vertica-nodejs")
    const { host, port, database, user, password, ssl, options } = connection
    const client = new Client({
        host, port: port || sqlClients[kind].defaultPort, database, user, password,
        ...(ssl ? { tls_mode: ssl === true ? "require" : String(ssl) } : {}), ...(options || {})
    })
    await client.connect()
    return {
        async query(sql, params = []) {
            return (await client.query(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return (await client.query(sql)).fields.map(field => field.name)
        },
        close: () => client.end()
    }
}

const sqlClients = {
    vertica: { driver: "vertica-nodejs", open: openVertica, placeholder: () => "?", page: offsetLimit, defaultPort: 5433, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(65000))`, optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "vertica",
    name: "Vertica",
    description: "Vertica, with vertica-nodejs (not installed with the suite).",
    sqlClients
}
