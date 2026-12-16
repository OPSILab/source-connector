// Plugin hana: SAP HANA and SAP HANA Cloud, with hdb, pure JavaScript (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/hana in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- SAP HANA (hdb, pure JavaScript, callbacks)

async function openHana(connection, kind) {
    const hdb = driver("hdb")
    const { host, port, database, user, password, ssl, options } = connection
    const client = hdb.createClient({
        host, port: port || sqlClients[kind].defaultPort, user, password, ...(database ? { databaseName: database } : {}),
        ...(ssl ? { useTLS: true, ...(typeof ssl == "object" ? ssl : {}) } : {}), ...(options || {})
    })
    const call = (fn, ...args) => new Promise((resolve, reject) => fn(...args, (error, result) => error ? reject(error) : resolve(result)))
    await call(client.connect.bind(client))
    // a prepared statement: its rows (objects by column name) and the names of its columns
    async function run(sql, params) {
        const statement = await call(client.prepare.bind(client), sql)
        try {
            const rows = await call(statement.exec.bind(statement), params)
            return { rows: rows || [], names: (statement.resultSetMetadata || []).map(column => column.columnDisplayName) }
        }
        finally {
            await call(statement.drop.bind(statement)).catch(() => { })
        }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).names
        },
        close: () => client.end()
    }
}

const sqlClients = {
    hana: { driver: "hdb", open: openHana, placeholder: () => "?", page: offsetLimit, defaultPort: 30015, quote: doubleQuoted, text: c => `CAST(${c} AS NVARCHAR(5000))`, needs: ["host"], optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "hana",
    name: "SAP HANA",
    description: "SAP HANA and SAP HANA Cloud, with hdb, pure JavaScript (not installed with the suite).",
    sqlClients
}
