// Plugin mssql: Microsoft SQL Server, with the tedious driver of the suite.
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/mssql in both.

const { offsetFetch, driver } = require("../../utils/sqlCommon")

// ---- SQL Server (tedious)

function mssqlType(TYPES, value) {
    if (value instanceof Date)
        return TYPES.DateTime2
    if (typeof value == "number")
        return Number.isInteger(value) ? (Math.abs(value) <= 2147483647 ? TYPES.Int : TYPES.BigInt) : TYPES.Float
    if (typeof value == "bigint")
        return TYPES.BigInt
    if (typeof value == "boolean")
        return TYPES.Bit
    return TYPES.NVarChar
}

async function openMssql(connection, kind) {
    const { Connection, Request, TYPES } = driver("tedious")
    const { host, port, database, user, password, ssl, options } = connection
    const tls = ssl === undefined ? {} : ssl === false ? { encrypt: false } : { encrypt: true, ...(typeof ssl == "object" ? ssl : {}) }
    const conn = new Connection({
        server: host,
        authentication: { type: "default", options: { userName: user, password } },
        options: { port: port || sqlClients[kind].defaultPort, database, ...tls, ...(options || {}) }
    })
    await new Promise((resolve, reject) => {
        conn.on("connect", error => error ? reject(error) : resolve())
        conn.connect()
    })
    return {
        query(sql, params = []) {
            return new Promise((resolve, reject) => {
                const rows = []
                const request = new Request(sql, error => error ? reject(error) : resolve(rows))
                params.forEach((value, i) => request.addParameter("p" + (i + 1), mssqlType(TYPES, value), value))
                request.on("row", columns => {
                    const row = {}
                    for (const column of columns)
                        row[column.metadata.colName] = column.value
                    rows.push(row)
                })
                conn.execSql(request)
            })
        },
        columns(sql) {
            return new Promise((resolve, reject) => {
                let names = []
                const request = new Request(sql, error => error ? reject(error) : resolve(names))
                request.on("columnMetadata", columns => {
                    names = (Array.isArray(columns) ? columns : Object.values(columns)).map(column => column.colName)
                })
                conn.execSql(request)
            })
        },
        close: () => new Promise(resolve => {
            conn.on("end", resolve)
            conn.close()
        })
    }
}

const sqlClients = {
    mssql: { driver: "tedious", open: openMssql, placeholder: i => "@p" + i, page: offsetFetch, orderRequired: true, defaultPort: 1433, quote: n => "[" + String(n).replace(/]/g, "]]") + "]", text: c => `CAST(${c} AS NVARCHAR(MAX))` }
}

module.exports = {
    apiVersion: 1,
    id: "mssql",
    name: "SQL Server",
    description: "Microsoft SQL Server, with the tedious driver of the suite.",
    sqlClients
}
