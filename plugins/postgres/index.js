// Plugin postgres: PostgreSQL and Amazon Redshift, with the pg driver of the suite.
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/postgres in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- PostgreSQL, Redshift (pg)

async function openPg(connection, kind) {
    const { Client } = driver("pg")
    const { host, port, database, user, password, ssl, options } = connection
    const client = new Client({ host, port: port || sqlClients[kind].defaultPort, database, user, password, ...(ssl !== undefined ? { ssl } : {}), ...(options || {}) })
    await client.connect()
    return {
        async query(sql, params = []) {
            return (await client.query(sql, params)).rows
        },
        async columns(sql) {
            return (await client.query(sql)).fields.map(field => field.name)
        },
        close: () => client.end()
    }
}

const sqlClients = {
    postgres: { driver: "pg", open: openPg, placeholder: i => "$" + i, page: offsetLimit, defaultPort: 5432, quote: doubleQuoted, text: c => `CAST(${c} AS TEXT)` },
    redshift: { driver: "pg", open: openPg, placeholder: i => "$" + i, page: offsetLimit, defaultPort: 5439, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(65535))` }
}

module.exports = {
    apiVersion: 1,
    id: "postgres",
    name: "PostgreSQL and Redshift",
    description: "PostgreSQL and Amazon Redshift, with the pg driver of the suite.",
    sqlClients
}
