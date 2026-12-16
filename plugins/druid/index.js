// Plugin druid: Apache Druid through its SQL API over HTTP (no driver).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/druid in both.

const { doubleQuoted, offsetLimit, httpBase, basicAuth } = require("../../utils/sqlCommon")

// ---- Apache Druid (its SQL API over HTTP)

function druidParam(value) {
    if (value instanceof Date)
        return { type: "TIMESTAMP", value: value.toISOString().replace("T", " ").replace("Z", "") }
    if (typeof value == "number")
        return { type: Number.isInteger(value) ? "BIGINT" : "DOUBLE", value }
    if (typeof value == "boolean")
        return { type: "BOOLEAN", value }
    return { type: "VARCHAR", value: value === null || value === undefined ? null : String(value) }
}

async function openDruid(connection, kind) {
    const httpClient = require("../../utils/httpClient")
    const url = httpBase(connection, sqlClients[kind].defaultPort) + "/druid/v2/sql"
    const headers = { ...basicAuth(connection), ...(connection.options?.headers || {}) }
    const run = async (sql, params, header) => (await httpClient.post(url, {
        query: sql, parameters: params.map(druidParam), resultFormat: "object", header,
        context: { sqlTimeZone: "UTC", ...(connection.options?.context || {}) }
    }, { headers })).data
    return {
        async query(sql, params = []) {
            return (await run(sql, params, false)) || []
        },
        async columns(sql) {
            // header: the first row holds the names of the columns, also when there is no row
            const rows = await run(sql, [], true)
            return Object.keys(rows?.[0] || {})
        },
        close: async () => { }
    }
}

const sqlClients = {
    druid: { open: openDruid, placeholder: () => "?", page: offsetLimit, defaultPort: 8888, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"] }
}

module.exports = {
    apiVersion: 1,
    id: "druid",
    name: "Apache Druid",
    description: "Apache Druid through its SQL API over HTTP (no driver).",
    sqlClients,
    helpers: { druidParam }
}
