// Plugin mysql: MySQL, MariaDB and SingleStore (its MySQL protocol), with the mysql2 driver of the suite.
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/mysql in both.

const { backquoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- MySQL, MariaDB, SingleStore (mysql2)

async function openMysql(connection, kind) {
    const mysql = driver("mysql2/promise")
    const { host, port, database, user, password, ssl, options } = connection
    const conn = await mysql.createConnection({ host, port: port || sqlClients[kind].defaultPort, database, user, password, ...(ssl ? { ssl: ssl === true ? {} : ssl } : {}), ...(options || {}) })
    return {
        async query(sql, params = []) {
            const [rows] = await conn.query(sql, params)
            return rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            const [, fields] = await conn.query(sql)
            return (fields || []).map(field => field.name)
        },
        close: () => conn.end()
    }
}

const sqlClients = {
    mysql: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: backquoted, text: c => `CAST(${c} AS CHAR)` },
    mariadb: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: backquoted, text: c => `CAST(${c} AS CHAR)` },
    singlestore: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: backquoted, text: c => `CAST(${c} AS CHAR)` }
}

module.exports = {
    apiVersion: 1,
    id: "mysql",
    name: "MySQL, MariaDB, SingleStore",
    description: "MySQL, MariaDB and SingleStore (its MySQL protocol), with the mysql2 driver of the suite.",
    sqlClients
}
