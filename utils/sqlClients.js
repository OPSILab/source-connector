// The databases the sqlConnector reads (inputConnectors/sqlConnector.js, it copies the rows) and the Simple search of
// the Query-Engine searches live: one adapter per kind of database, on its own driver, required only when a database
// of that kind is configured; the checks of the configuration of a table and the SELECTs sent. The same file is in the
// Source-Connector and the Query-Engine (utils/sqlClients.js), with utils/sourceOrigins.js and utils/nosqlClients.js.
//
//   client                 driver     placeholders   a page of rows
//   postgres, redshift     pg         $1, $2         LIMIT n OFFSET k
//   mysql, mariadb         mysql2     ?              LIMIT n OFFSET k
//   mssql (SQL Server)     tedious    @p1, @p2       OFFSET k ROWS FETCH NEXT n ROWS ONLY (needs an ORDER BY)
//   oracle                 oracledb   :1, :2         OFFSET k ROWS FETCH NEXT n ROWS ONLY (12c and later), thin mode
//   clickhouse             @clickhouse/client (HTTP)  {p1:<type>}   LIMIT n OFFSET k
//   snowflake              snowflake-sdk              ?              LIMIT n OFFSET k
//   bigquery               @google-cloud/bigquery     ?              LIMIT n OFFSET k
// snowflake-sdk and @google-cloud/bigquery are not installed with the suite (they are large): npm install them where
// those databases are read.
//
// The connection of every kind is written the same way in the config:
//   { host, port, database, user, password, ssl, options }
// Snowflake: host the account (xy12345.eu-central-1, or its whole host name ...snowflakecomputing.com), options the
// warehouse, schema, role, authenticator / privateKey... BigQuery: host the project, database the dataset (the default
// one of the queries), options the credentials (keyFilename, or credentials: { client_email, private_key }), location.
// database: the database (Oracle: the service name); ssl: true / an object of TLS options (SQL Server: encrypt, by
// default true; ClickHouse: https, port 8443 instead of 8123); options: anything else, given to the driver as it is
// (pg / mysql2 options, tedious `options`, oracledb getConnection attributes, @clickhouse/client options).
//
// open(connection) -> { query(sql, params) -> rows (plain objects, column name -> value), columns(sql) -> the names of
// the columns of a SELECT, close() }
// quote(name): a column name as the database knows it (the names read with columns()); text(column): its value as
// text, for the LIKE of the Simple search. backslashLike: LIKE without ESCAPE, the wildcards escaped with \ (ClickHouse).

const doubleQuoted = name => '"' + String(name).replace(/"/g, '""') + '"'
const CLIENTS = {
    postgres: { driver: "pg", open: openPg, placeholder: i => "$" + i, page: offsetLimit, defaultPort: 5432, quote: doubleQuoted, text: c => `CAST(${c} AS TEXT)` },
    redshift: { driver: "pg", open: openPg, placeholder: i => "$" + i, page: offsetLimit, defaultPort: 5439, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(65535))` },
    mysql: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: n => "`" + String(n).replace(/`/g, "``") + "`", text: c => `CAST(${c} AS CHAR)` },
    mariadb: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: n => "`" + String(n).replace(/`/g, "``") + "`", text: c => `CAST(${c} AS CHAR)` },
    mssql: { driver: "tedious", open: openMssql, placeholder: i => "@p" + i, page: offsetFetch, orderRequired: true, defaultPort: 1433, quote: n => "[" + String(n).replace(/]/g, "]]") + "]", text: c => `CAST(${c} AS NVARCHAR(MAX))` },
    oracle: { driver: "oracledb", open: openOracle, placeholder: i => ":" + i, page: offsetFetch, defaultPort: 1521, quote: doubleQuoted, text: c => `TO_CHAR(${c})` },
    // the type of each param is written by query(), from its value
    clickhouse: { driver: "@clickhouse/client", open: openClickhouse, placeholder: i => `{p${i}:?}`, page: offsetLimit, defaultPort: 8123, quote: doubleQuoted, text: c => `toString(${c})`, backslashLike: true },
    snowflake: { driver: "snowflake-sdk", open: openSnowflake, placeholder: () => "?", page: offsetLimit, quote: doubleQuoted, text: c => `TO_VARCHAR(${c})` },
    bigquery: { driver: "@google-cloud/bigquery", open: openBigquery, placeholder: () => "?", page: offsetLimit, quote: n => "`" + String(n).replace(/`/g, "\\`") + "`", text: c => `CAST(${c} AS STRING)`, backslashLike: true }
}

function offsetLimit(limit, offset) {
    return `LIMIT ${limit}` + (offset ? ` OFFSET ${offset}` : "")
}

function offsetFetch(limit, offset) {
    return `OFFSET ${offset || 0} ROWS FETCH NEXT ${limit} ROWS ONLY`
}

function clientOf(name) {
    const client = CLIENTS[String(name || "").toLowerCase()]
    if (!client)
        throw new Error(`client must be one of ${Object.keys(CLIENTS).join(", ")} (${JSON.stringify(name)})`)
    return client
}

// The driver of a kind of database: a clear error when it is not installed
const drivers = {} // tests: other drivers (setDriver)
function driver(name) {
    if (drivers[name])
        return drivers[name]
    try {
        return require(name)
    }
    catch (error) {
        if (error?.code === "MODULE_NOT_FOUND")
            throw new Error(`the ${name} package is needed for this database: npm install ${name}`)
        throw error
    }
}

// ---- PostgreSQL, Redshift (pg)

async function openPg(connection, kind) {
    const { Client } = driver("pg")
    const { host, port, database, user, password, ssl, options } = connection
    const client = new Client({ host, port: port || CLIENTS[kind].defaultPort, database, user, password, ...(ssl !== undefined ? { ssl } : {}), ...(options || {}) })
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

// ---- MySQL, MariaDB (mysql2)

async function openMysql(connection, kind) {
    const mysql = driver("mysql2/promise")
    const { host, port, database, user, password, ssl, options } = connection
    const conn = await mysql.createConnection({ host, port: port || CLIENTS[kind].defaultPort, database, user, password, ...(ssl ? { ssl: ssl === true ? {} : ssl } : {}), ...(options || {}) })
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
        options: { port: port || CLIENTS[kind].defaultPort, database, ...tls, ...(options || {}) }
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

// ---- Oracle (oracledb, thin mode: no Instant Client)

async function openOracle(connection, kind) {
    const oracledb = driver("oracledb")
    const { host, port, database, user, password, options } = connection
    const conn = await oracledb.getConnection({ user, password, connectString: `${host}:${port || CLIENTS[kind].defaultPort}/${database}`, ...(options || {}) })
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

// ---- ClickHouse (@clickhouse/client: its HTTP interface)

// The type of a param, from its value
function clickhouseType(value) {
    if (value instanceof Date)
        return "DateTime64(3)"
    if (typeof value == "bigint")
        return "Int64"
    if (typeof value == "number")
        return Number.isInteger(value) ? "Int64" : "Float64"
    if (typeof value == "boolean")
        return "Bool"
    return "String"
}

// A value of the answer (JSON format, dates in ISO, UTC) by the type of its column: dates as dates, 64-bit integers
// (text in JSON) as numbers when exact, else text
function clickhouseValue(value, type) {
    if (value === null || value === undefined)
        return value
    const base = String(type).replace(/^(?:(?:Nullable|LowCardinality)\()+/, "").replace(/\)+$/, "")
    if (/^Date(Time)?(32|64)?\b/.test(base) && typeof value == "string") {
        const date = new Date(/^\d{4}-\d{2}-\d{2}$/.test(value) ? value + "T00:00:00Z" : value)
        return Number.isNaN(date.getTime()) ? value : date
    }
    if (/^U?Int(64|128|256)$/.test(base) && typeof value == "string" && /^-?\d+$/.test(value)) {
        const number = Number(value)
        return Number.isSafeInteger(number) ? number : value
    }
    return value
}

async function openClickhouse(connection, kind) {
    const { createClient } = driver("@clickhouse/client")
    const { host, port, database, user, password, ssl, options } = connection
    const client = createClient({
        url: `${ssl ? "https" : "http"}://${host}:${port || (ssl ? 8443 : CLIENTS[kind].defaultPort)}`,
        username: user || "default", password: password || "", database,
        clickhouse_settings: { date_time_output_format: "iso", output_format_json_quote_64bit_integers: 1 },
        ...(options || {})
    })
    const run = async (sql, params) => {
        const query_params = {}
        const query = sql.replace(/\{p(\d+):\?\}/g, (_, n) => {
            const value = params[Number(n) - 1]
            query_params["p" + n] = value
            return `{p${n}:${clickhouseType(value)}}`
        })
        return (await client.query({ query, query_params, format: "JSON" })).json()
    }
    return {
        async query(sql, params = []) {
            const { meta = [], data = [] } = await run(sql, params)
            const types = Object.fromEntries(meta.map(column => [column.name, column.type]))
            return data.map(row => Object.fromEntries(Object.entries(row).map(([name, value]) => [name, clickhouseValue(value, types[name])])))
        },
        async columns(sql) {
            return ((await run(sql, [])).meta || []).map(column => column.name)
        },
        close: () => client.close()
    }
}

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

// ---- BigQuery (@google-cloud/bigquery)

// A value of BigQuery: TIMESTAMP a date; DATE / DATETIME / TIME their text (no time zone); INT64 (wrapped, exact) a
// number when exact, else text; NUMERIC its text
function bigqueryValue(value) {
    if (value === null || typeof value != "object" || value instanceof Date || Buffer.isBuffer(value))
        return value
    if (Array.isArray(value))
        return value.map(bigqueryValue)
    const kind = value.constructor?.name
    if (kind == "BigQueryTimestamp")
        return new Date(value.value)
    if (["BigQueryDate", "BigQueryDatetime", "BigQueryTime"].includes(kind))
        return value.value
    if (kind == "BigQueryInt") {
        const number = Number(value.value)
        return Number.isSafeInteger(number) ? number : String(value.value)
    }
    if (kind == "Big" || kind == "BigQueryRange" || kind == "Geography")
        return typeof value.value == "string" ? value.value : String(value)
    if (kind == "Object")
        return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, bigqueryValue(v)]))
    return value
}

async function openBigquery(connection) {
    const { BigQuery } = driver("@google-cloud/bigquery")
    const { host, database, options = {} } = connection
    const { location, ...clientOptions } = options
    const bigquery = new BigQuery({ projectId: host, ...clientOptions })
    const run = async (query, params) => {
        const [job] = await bigquery.createQueryJob({
            query, ...(params.length ? { params } : {}), location,
            defaultDataset: { projectId: host, datasetId: database }, useLegacySql: false
        })
        const [rows, , response] = await job.getQueryResults({ autoPaginate: true, wrapIntegers: true })
        return { rows, fields: response?.schema?.fields || (await job.getMetadata())[0]?.statistics?.query?.schema?.fields || [] }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows.map(row => bigqueryValue({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).fields.map(field => field.name)
        },
        close: async () => { }
    }
}

// The origin of the rows of a table (the `source` of its documents): utils/sourceOrigins.js
const { sqlOrigin: originOf } = require("./sourceOrigins")

// ---- a table of sqlConnectorConfig.tables

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_$#]*(\.[A-Za-z_][A-Za-z0-9_$#]*){0,2}$/
const COLUMN = /^[A-Za-z_][A-Za-z0-9_$#]*$/

// The errors of the configuration of a table ([] when fine)
function checkTable(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    try {
        clientOf(entry.client)
    }
    catch (error) {
        errors.push(error.message)
    }
    if (!entry.connection || typeof entry.connection != "object" || !entry.connection.host)
        errors.push("connection.host is needed")
    if (!entry.connection?.database)
        errors.push("connection.database is needed")
    if (!!entry.table === !!entry.query)
        errors.push("one of table or query is needed")
    if (entry.table && !IDENTIFIER.test(entry.table))
        errors.push(`table must be a name (schema.table), anything else in query: ${JSON.stringify(entry.table)}`)
    if (entry.query && (typeof entry.query != "string" || !/^\s*(select|with)\b/i.test(entry.query) || entry.query.includes(";")))
        errors.push("query must be one SELECT (or WITH ... SELECT), without ;")
    if (entry.query && !(typeof entry.name == "string" && entry.name))
        errors.push("a query needs a name (it is part of the source of its rows)")
    for (const key of ["idColumn", "incrementalColumn"])
        if (entry[key] !== undefined && !(typeof entry[key] == "string" && COLUMN.test(entry[key])))
            errors.push(`${key} must be a column name: ${JSON.stringify(entry[key])}`)
    if (entry.startValue !== undefined && !entry.incrementalColumn)
        errors.push("startValue needs incrementalColumn")
    return errors
}

// SELECT * of the table or of the query (as a subquery), with the conditions, the order and a page
function selectOf(entry, { where = [], orderBy, limit, offset } = {}) {
    const client = clientOf(entry.client)
    const from = entry.table ? entry.table : `(${entry.query}) q`
    const order = orderBy ? ` ORDER BY ${orderBy}` : client.orderRequired && limit ? " ORDER BY (SELECT NULL)" : ""
    const page = limit ? " " + client.page(limit, offset) : ""
    return `SELECT * FROM ${from}${where.length ? " WHERE " + where.join(" AND ") : ""}${order}${page}`
}

// The SELECT of no row whose answer gives the names of the columns (columns())
const columnsSelect = entry => selectOf(entry, { where: ["1 = 0"] })

// The SELECT of the Simple search: the rows with `value` in one of `columns` (any case, as text: LIKE %value%, the
// wildcards of the value escaped), at most `limit`; no value: the first `limit` rows. -> { sql, params }
function searchSelect(entry, columns, value, limit) {
    const client = clientOf(entry.client)
    if (!value || !columns.length)
        return { sql: selectOf(entry, { limit }), params: [] }
    const lower = String(value).toLowerCase()
    const pattern = "%" + (client.backslashLike ? lower.replace(/[\\%_]/g, "\\$&") : lower.replace(/[!%_[]/g, "!$&")) + "%"
    const params = columns.map(() => pattern)
    const escape = client.backslashLike ? "" : " ESCAPE '!'"
    const anyColumn = columns.map((column, i) => `LOWER(${client.text(client.quote(column))}) LIKE ${client.placeholder(i + 1)}${escape}`)
    return { sql: selectOf(entry, { where: ["(" + anyColumn.join(" OR ") + ")"], limit }), params }
}

// The value of a column in a row, whatever the case of the name (Oracle answers the names in capitals)
function columnValue(row, column) {
    if (column in row)
        return row[column]
    const key = Object.keys(row).find(k => k.toLowerCase() === column.toLowerCase())
    return key === undefined ? undefined : row[key]
}

async function open(kind, connection) {
    const client = clientOf(kind)
    return client.open(connection || {}, String(kind).toLowerCase())
}

module.exports = { CLIENTS, clientOf, originOf, open, clickhouseType, clickhouseValue, bigqueryValue, setDriver: (name, module) => { if (module) drivers[name] = module; else delete drivers[name] }, checkTable, selectOf, columnsSelect, searchSelect, columnValue }
