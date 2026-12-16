// Plugin snowflake: Snowflake, with the snowflake-sdk driver (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/snowflake in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- Snowflake (snowflake-sdk)

async function openSnowflake(connection) {
    const snowflake = driver("snowflake-sdk")
    snowflake.configure?.({ logLevel: "ERROR" })
    const { host, database, user, password, options } = connection
    const conn = snowflake.createConnection({
        account: String(host).replace(/\.snowflakecomputing\.com$/i, ""),
        username: user, password, database, application: "query-engine-suite",
        ...(options || {})
    })
    await new Promise((resolve, reject) => conn.connect(error => error ? reject(error) : resolve()))
    // the dates of the params as ISO text (compared with TIMESTAMP columns by Snowflake)
    const binds = params => params.map(value => value instanceof Date ? value.toISOString() : value)
    const execute = (sqlText, params) => new Promise((resolve, reject) => conn.execute({
        sqlText, binds: binds(params),
        complete: (error, statement, rows) => error ? reject(error) : resolve({ statement, rows: rows || [] })
    }))
    return {
        async query(sql, params = []) {
            return (await execute(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return ((await execute(sql, [])).statement.getColumns() || []).map(column => column.getName())
        },
        close: () => new Promise(resolve => conn.destroy(() => resolve()))
    }
}

const sqlClients = {
    snowflake: { driver: "snowflake-sdk", open: openSnowflake, placeholder: () => "?", page: offsetLimit, quote: doubleQuoted, text: c => `TO_VARCHAR(${c})`, optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "snowflake",
    name: "Snowflake",
    description: "Snowflake, with the snowflake-sdk driver (not installed with the suite).",
    sqlClients
}
