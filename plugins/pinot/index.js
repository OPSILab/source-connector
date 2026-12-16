// Plugin pinot: Apache Pinot through the SQL API of its broker (no driver).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/pinot in both.

const { doubleQuoted, offsetLimit, httpBase, basicAuth, inlineParams } = require("../../utils/sqlCommon")

// ---- Apache Pinot (the SQL API of its broker)

async function openPinot(connection, kind) {
    const httpClient = require("../../utils/httpClient")
    const url = httpBase(connection, sqlClients[kind].defaultPort) + "/query/sql"
    const headers = { ...basicAuth(connection), ...(connection.options?.headers || {}) }
    const multistage = connection.options?.multistage !== false
    const run = async sql => {
        const data = (await httpClient.post(url, { sql, ...(multistage ? { queryOptions: "useMultistageEngine=true" } : {}) }, { headers })).data
        if (data?.exceptions?.length)
            throw new Error(data.exceptions.map(e => e.message).join("; "))
        const table = data?.resultTable || { dataSchema: { columnNames: [] }, rows: [] }
        return { names: table.dataSchema?.columnNames || [], rows: table.rows || [] }
    }
    return {
        async query(sql, params = []) {
            const { names, rows } = await run(inlineParams(sql, params))
            return rows.map(row => Object.fromEntries(names.map((name, i) => [name, row[i]])))
        },
        async columns(sql) {
            return (await run(sql)).names
        },
        close: async () => { }
    }
}

const sqlClients = {
    pinot: { open: openPinot, placeholder: () => "?", page: offsetLimit, defaultPort: 8099, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"] }
}

module.exports = {
    apiVersion: 1,
    id: "pinot",
    name: "Apache Pinot",
    description: "Apache Pinot through the SQL API of its broker (no driver).",
    sqlClients
}
