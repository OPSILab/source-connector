// Plugin oracle: Oracle 12c and later, with the oracledb driver of the suite (thin mode, no Instant Client).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/oracle in both.

const { doubleQuoted, offsetFetch, driver } = require("../../utils/sqlCommon")

// ---- Oracle (oracledb, thin mode: no Instant Client)

async function openOracle(connection, kind) {
    const oracledb = driver("oracledb")
    const { host, port, database, user, password, options } = connection
    const conn = await oracledb.getConnection({ user, password, connectString: `${host}:${port || sqlClients[kind].defaultPort}/${database}`, ...(options || {}) })
    return {
        async query(sql, params = []) {
            const result = await conn.execute(sql, params, { outFormat: oracledb.OUT_FORMAT_OBJECT, fetchTypeHandler: metadata => metadata.dbType === oracledb.DB_TYPE_CLOB ? { type: oracledb.STRING } : undefined })
            return result.rows || []
        },
        async columns(sql) {
            return ((await conn.execute(sql, [], { outFormat: oracledb.OUT_FORMAT_OBJECT })).metaData || []).map(column => column.name)
        },
        close: () => conn.close()
    }
}

const sqlClients = {
    oracle: { driver: "oracledb", open: openOracle, placeholder: i => ":" + i, page: offsetFetch, defaultPort: 1521, quote: doubleQuoted, text: c => `TO_CHAR(${c})` }
}

module.exports = {
    apiVersion: 1,
    id: "oracle",
    name: "Oracle",
    description: "Oracle 12c and later, with the oracledb driver of the suite (thin mode, no Instant Client).",
    sqlClients
}
