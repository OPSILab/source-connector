// Plugin db2: IBM Db2 11.1 and later, with ibm_db (not installed with the suite; it downloads the Db2 CLI driver).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/db2 in both.

const { doubleQuoted, offsetFetch, driver } = require("../../utils/sqlCommon")

// ---- IBM Db2 (ibm_db: its CLI driver, downloaded when it is installed)

// A value of the connection string of Db2: in braces when it has ; { }
const db2Value = value => /[;{}]/.test(String(value)) ? "{" + String(value).replace(/}/g, "}}") + "}" : String(value)

function db2ConnectionString(connection, kind) {
    const { host, port, database, user, password, ssl, options } = connection
    const keys = {
        DATABASE: database, HOSTNAME: host, PORT: port || sqlClients[kind].defaultPort, PROTOCOL: "TCPIP", UID: user, PWD: password,
        ...(ssl ? { Security: "SSL" } : {}), ...(options || {})
    }
    return Object.entries(keys).filter(([, value]) => value !== undefined && value !== null && value !== "").map(([key, value]) => `${key}=${db2Value(value)};`).join("")
}

async function openDb2(connection, kind) {
    const ibmdb = driver("ibm_db")
    const conn = await ibmdb.open(db2ConnectionString(connection, kind))
    return {
        async query(sql, params = []) {
            return (await conn.query(sql, params)).map(row => ({ ...row }))
        },
        async columns(sql) {
            const [result] = await conn.queryResult(sql, [])
            try {
                return result.getColumnNamesSync()
            }
            finally {
                result.closeSync()
            }
        },
        close: () => conn.close()
    }
}

const sqlClients = {
    db2: { driver: "ibm_db", open: openDb2, placeholder: () => "?", page: offsetFetch, defaultPort: 50000, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(32000))`, optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "db2",
    name: "IBM Db2",
    description: "IBM Db2 11.1 and later, with ibm_db (not installed with the suite; it downloads the Db2 CLI driver).",
    sqlClients,
    helpers: { db2ConnectionString }
}
