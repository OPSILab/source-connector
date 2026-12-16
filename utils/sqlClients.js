// The databases the sqlConnector reads (inputConnectors/sqlConnector.js, it copies the rows) and the Simple search of
// the Query-Engine searches live: one adapter per kind of database, on its own driver, required only when a database
// of that kind is configured; the checks of the configuration of a table and the SELECTs sent. The same file is in the
// Source-Connector and the Query-Engine (utils/sqlClients.js), with utils/sourceOrigins.js and utils/nosqlClients.js.
//
//   client                 driver     placeholders   a page of rows
//   postgres, redshift     pg         $1, $2         LIMIT n OFFSET k
//   mysql, mariadb         mysql2     ?              LIMIT n OFFSET k
//   singlestore            mysql2     ?              LIMIT n OFFSET k (its MySQL protocol)
//   mssql (SQL Server)     tedious    @p1, @p2       OFFSET k ROWS FETCH NEXT n ROWS ONLY (needs an ORDER BY)
//   oracle                 oracledb   :1, :2         OFFSET k ROWS FETCH NEXT n ROWS ONLY (12c and later), thin mode
//   clickhouse             @clickhouse/client (HTTP)  {p1:<type>}   LIMIT n OFFSET k
//   snowflake              snowflake-sdk              ?              LIMIT n OFFSET k
//   bigquery               @google-cloud/bigquery     ?              LIMIT n OFFSET k
//   druid                  - (its SQL API over HTTP)  ?              LIMIT n OFFSET k
//   pinot                  - (the SQL API of the broker, multi-stage engine)  values written in the SQL   LIMIT n OFFSET k
//   duckdb                 @duckdb/node-api           $1, $2         LIMIT n OFFSET k (a database file, read only)
//   exasol                 @exasol/exasol-driver-ts   ?              LIMIT n OFFSET k
//   ignite                 apache-ignite-client       ?              LIMIT n OFFSET k
//   vertica                vertica-nodejs             ?              LIMIT n OFFSET k
//   hana (SAP HANA)        hdb (pure JavaScript)      ?              LIMIT n OFFSET k
//   db2 (IBM Db2)          ibm_db                     ?              OFFSET k ROWS FETCH NEXT n ROWS ONLY (Db2 11.1 and later)
//   influxdb (InfluxDB 3)  - (its SQL API over HTTP)  $p1, $p2       LIMIT n OFFSET k
// snowflake-sdk, @google-cloud/bigquery, @duckdb/node-api, @exasol/exasol-driver-ts, apache-ignite-client,
// vertica-nodejs, hdb and ibm_db are not installed with the suite: npm install them where those databases are read
// (DRIVERS below).
//
// Not SQL (utils/tableSources.js): googlesheets (a sheet of a Google spreadsheet), deltalake, iceberg, hudi (the tables
// of those formats on MinIO / S3) and hive (the partitioned folders of Parquet files); prometheus and loki (the series
// or the log lines of a PromQL / LogQL query over the last range of time: query, range, step, limit; no table).
// Their adapters have pages(entry, size) instead of query(): the rows of the table, page by page (no SQL, no
// incremental column); the Simple search reads them and compares the values here.
//
// The connection of every kind is written the same way in the config:
//   { host, port, database, user, password, ssl, options }
// Snowflake: host the account (xy12345.eu-central-1, or its whole host name ...snowflakecomputing.com), options the
// warehouse, schema, role, authenticator / privateKey... BigQuery: host the project, database the dataset (the default
// one of the queries), options the credentials (keyFilename, or credentials: { client_email, private_key }), location.
// Druid: host the router (or broker), port 8888 by default (ssl: https), no database; user / password: basic auth.
// Pinot: host the broker, port 8099 by default, no database; options.multistage false: the single-stage engine (no
// subquery: tables only). DuckDB: database the file (opened read only), no host. Exasol: host (or a connection string,
// e.g. exa1..3:8563), port 8563, database the schema (optional), options of the driver (e.g. validateServerCertificate).
// Ignite: host (port 10800), database the schema (default PUBLIC), options.cache the name of a cache the queries are
// sent through (any existing one, e.g. SQL_PUBLIC_CITY for the table PUBLIC.CITY; default: the one of the table).
// SingleStore: as MySQL (port 3306; its cloud wants ssl). Prometheus / Loki: host the server (or its whole address),
// port 9090 / 3100, no database; user / password basic auth, token a bearer token, tenant the X-Scope-OrgID header;
// incremental: true (instead of incrementalColumn) reads only the new points / lines.
// Vertica: port 5433; ssl: true (tls_mode require) or the tls_mode ("verify-full"...). SAP HANA: host, port (30015 by
// default; HANA Cloud 443 with ssl), database the tenant (optional, with the port of the system database), tables as
// SCHEMA.TABLE; ssl: true (useTLS) or TLS options (ca...). Db2: host, port 50000, database; ssl: Security=SSL;
// options: more keywords of its connection string ({ CurrentSchema: "APP" }). InfluxDB 3: host (port 8181, ssl
// https), database the database, token (Bearer); its time column read as a date.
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
    singlestore: { driver: "mysql2", open: openMysql, placeholder: () => "?", page: offsetLimit, defaultPort: 3306, quote: n => "`" + String(n).replace(/`/g, "``") + "`", text: c => `CAST(${c} AS CHAR)` },
    mssql: { driver: "tedious", open: openMssql, placeholder: i => "@p" + i, page: offsetFetch, orderRequired: true, defaultPort: 1433, quote: n => "[" + String(n).replace(/]/g, "]]") + "]", text: c => `CAST(${c} AS NVARCHAR(MAX))` },
    oracle: { driver: "oracledb", open: openOracle, placeholder: i => ":" + i, page: offsetFetch, defaultPort: 1521, quote: doubleQuoted, text: c => `TO_CHAR(${c})` },
    // the type of each param is written by query(), from its value
    clickhouse: { driver: "@clickhouse/client", open: openClickhouse, placeholder: i => `{p${i}:?}`, page: offsetLimit, defaultPort: 8123, quote: doubleQuoted, text: c => `toString(${c})`, backslashLike: true },
    snowflake: { driver: "snowflake-sdk", open: openSnowflake, placeholder: () => "?", page: offsetLimit, quote: doubleQuoted, text: c => `TO_VARCHAR(${c})` },
    bigquery: { driver: "@google-cloud/bigquery", open: openBigquery, placeholder: () => "?", page: offsetLimit, quote: n => "`" + String(n).replace(/`/g, "\\`") + "`", text: c => `CAST(${c} AS STRING)`, backslashLike: true },
    druid: { open: openDruid, placeholder: () => "?", page: offsetLimit, defaultPort: 8888, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"] },
    pinot: { open: openPinot, placeholder: () => "?", page: offsetLimit, defaultPort: 8099, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"] },
    duckdb: { driver: "@duckdb/node-api", open: openDuckdb, placeholder: i => "$" + i, page: offsetLimit, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["database"] },
    exasol: { driver: "@exasol/exasol-driver-ts", open: openExasol, placeholder: () => "?", page: offsetLimit, defaultPort: 8563, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(2000000))`, needs: ["host"] },
    ignite: { driver: "apache-ignite-client", open: openIgnite, placeholder: () => "?", page: offsetLimit, defaultPort: 10800, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"] },
    vertica: { driver: "vertica-nodejs", open: openVertica, placeholder: () => "?", page: offsetLimit, defaultPort: 5433, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(65000))` },
    hana: { driver: "hdb", open: openHana, placeholder: () => "?", page: offsetLimit, defaultPort: 30015, quote: doubleQuoted, text: c => `CAST(${c} AS NVARCHAR(5000))`, needs: ["host"] },
    db2: { driver: "ibm_db", open: openDb2, placeholder: () => "?", page: offsetFetch, defaultPort: 50000, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR(32000))` },
    // its API takes named params only ($p1...), in the WHERE (the only place they are used here)
    influxdb: { open: openInflux, placeholder: i => "$p" + i, page: offsetLimit, defaultPort: 8181, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)` },
    // not SQL: utils/tableSources.js
    googlesheets: { open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, needs: ["database"] },
    deltalake: { driver: "minio", open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, needs: ["host", "database"] },
    iceberg: { driver: "minio", open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, needs: ["host", "database"] },
    hive: { driver: "minio", open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, needs: ["host", "database"] },
    hudi: { driver: "minio", open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, needs: ["host", "database"] },
    // a query over the last range of time (series: query and name, no table)
    prometheus: { open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, series: true, defaultPort: 9090, needs: ["host"] },
    loki: { open: (connection, kind) => tableSources().open(kind, connection, driver), rows: true, series: true, defaultPort: 3100, needs: ["host"] }
}
// the packages of the clients not installed with the suite (setup/lib/drivers.js installs them from the wizard)
const DRIVERS = {
    snowflake: "snowflake-sdk", bigquery: "@google-cloud/bigquery", duckdb: "@duckdb/node-api", exasol: "@exasol/exasol-driver-ts", ignite: "apache-ignite-client",
    vertica: "vertica-nodejs", hana: "hdb", db2: "ibm_db"
}
const tableSources = () => require("./tableSources")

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

// ---- MySQL, MariaDB, SingleStore (mysql2)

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

// ---- Druid, Pinot: their SQL APIs over HTTP (no driver)

const httpBase = (connection, kind) => {
    const host = String(connection.host || "")
    if (/^https?:\/\//i.test(host))
        return host.replace(/\/+$/, "")
    return `${connection.ssl ? "https" : "http"}://${host}:${connection.port || CLIENTS[kind].defaultPort}`
}
const basicAuth = ({ user, password }) => user ? { Authorization: "Basic " + Buffer.from(`${user}:${password || ""}`).toString("base64") } : {}

// A value as a SQL literal (Pinot: its API takes no params): text quoted, dates as milliseconds
function literal(value) {
    if (value === null || value === undefined)
        return "NULL"
    if (value instanceof Date)
        return String(value.getTime())
    if (typeof value == "number" || typeof value == "bigint")
        return String(value)
    if (typeof value == "boolean")
        return value ? "TRUE" : "FALSE"
    return "'" + String(value).replace(/'/g, "''") + "'"
}
// the ? of a SELECT replaced by the literals of the params (not those inside quotes)
function inlineParams(sql, params) {
    let i = 0
    return sql.replace(/'(?:[^']|'')*'|"(?:[^"]|"")*"|\?/g, token => token == "?" ? literal(params[i++]) : token)
}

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
    const httpClient = require("./httpClient")
    const url = httpBase(connection, kind) + "/druid/v2/sql"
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

async function openPinot(connection, kind) {
    const httpClient = require("./httpClient")
    const url = httpBase(connection, kind) + "/query/sql"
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

// ---- DuckDB (@duckdb/node-api): a database file, read only

const plainBigint = value => typeof value == "bigint" ? (Number.isSafeInteger(Number(value)) ? Number(value) : String(value)) : value
function duckdbValue(value) {
    if (value === null || typeof value != "object")
        return plainBigint(value)
    if (value instanceof Date || Buffer.isBuffer(value) || value instanceof Uint8Array)
        return value
    if (Array.isArray(value))
        return value.map(duckdbValue)
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, duckdbValue(v)]))
}

async function openDuckdb(connection) {
    const { DuckDBInstance } = driver("@duckdb/node-api")
    const instance = await DuckDBInstance.create(connection.database, { access_mode: "READ_ONLY", ...(connection.options || {}) })
    const conn = await instance.connect()
    const run = (sql, params) => params.length ? conn.runAndReadAll(sql, params) : conn.runAndReadAll(sql)
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).getRowObjectsJS().map(row => duckdbValue({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).columnNames()
        },
        close: async () => { conn.closeSync?.(); instance.closeSync?.() }
    }
}

// ---- Exasol (@exasol/exasol-driver-ts, over WebSocket: the ws package)

// the rows of a result set of Exasol (its data by column)
function exasolRows(resultSet) {
    const names = (resultSet?.columns || []).map(column => column.name)
    const data = resultSet?.data || []
    const count = resultSet?.numRowsInMessage ?? resultSet?.numRows ?? (data[0] || []).length
    return { names, rows: Array.from({ length: count }, (_, r) => Object.fromEntries(names.map((name, c) => [name, data[c]?.[r]]))) }
}

async function openExasol(connection, kind) {
    const { ExasolDriver } = driver("@exasol/exasol-driver-ts")
    const { WebSocket } = driver("ws")
    const { host, port, database, user, password, options = {} } = connection
    const exasol = new ExasolDriver(url => new WebSocket(url), { host, port: port || CLIENTS[kind].defaultPort, user, password, autocommit: true, ...options })
    await exasol.connect()
    if (database)
        await exasol.execute(`OPEN SCHEMA ${doubleQuoted(database)}`)
    const run = async (sql, params) => {
        if (!params.length) {
            const result = await exasol.query(sql)
            return { names: result.getColumns().map(column => column.name), rows: result.getRows() }
        }
        const statement = await exasol.prepare(sql)
        try {
            const response = await statement.execute(...params.map(value => value instanceof Date ? value.toISOString().replace("T", " ").replace("Z", "") : value))
            if (response?.status === "error")
                throw new Error(response.exception?.text || "Exasol error")
            return exasolRows(response?.responseData?.results?.[0]?.resultSet)
        }
        finally {
            await statement.close().catch(() => { })
        }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).names
        },
        close: () => exasol.close()
    }
}

// ---- Apache Ignite (apache-ignite-client, thin client)

async function openIgnite(connection, kind) {
    const IgniteClient = driver("apache-ignite-client")
    const { IgniteClientConfiguration, SqlFieldsQuery } = IgniteClient
    const { host, port, database, user, password, options = {} } = connection
    const client = new IgniteClient()
    const configuration = new IgniteClientConfiguration(...String(host).split(",").map(h => h.includes(":") ? h : `${h}:${port || CLIENTS[kind].defaultPort}`))
    if (user)
        configuration.setUserName(user).setPassword(password)
    await client.connect(configuration)
    const schema = database || "PUBLIC"
    // the cache the queries go through: options.cache, else that of the table of the query (SQL_<SCHEMA>_<TABLE>)
    const cacheOf = sql => {
        if (options.cache)
            return options.cache
        const table = /\bFROM\s+("?[\w$]+"?(?:\."?[\w$]+"?)?)/i.exec(sql)?.[1]
        if (!table)
            throw new Error("Ignite: options.cache is needed (the name of a cache the queries are sent through)")
        const parts = table.replace(/"/g, "").split(".")
        return `SQL_${(parts.length > 1 ? parts[0] : schema).toUpperCase()}_${parts[parts.length - 1].toUpperCase()}`
    }
    const run = async (sql, params) => {
        const query = new SqlFieldsQuery(sql).setSchema(schema).setIncludeFieldNames(true)
        if (params.length)
            query.setArgs(...params)
        const cursor = await client.getCache(cacheOf(sql)).query(query)
        const rows = await cursor.getAll()
        const names = cursor.getFieldNames()
        return { names, rows: rows.map(row => Object.fromEntries(names.map((name, i) => [name, plainBigint(row[i])]))) }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows
        },
        async columns(sql) {
            return (await run(sql, [])).names
        },
        close: async () => client.disconnect()
    }
}

// The origin of the rows of a table (the `source` of its documents): utils/sourceOrigins.js
const { sqlOrigin: originOf } = require("./sourceOrigins")

// ---- Vertica (vertica-nodejs, its own fork of pg)

async function openVertica(connection, kind) {
    const { Client } = driver("vertica-nodejs")
    const { host, port, database, user, password, ssl, options } = connection
    const client = new Client({
        host, port: port || CLIENTS[kind].defaultPort, database, user, password,
        ...(ssl ? { tls_mode: ssl === true ? "require" : String(ssl) } : {}), ...(options || {})
    })
    await client.connect()
    return {
        async query(sql, params = []) {
            return (await client.query(sql, params)).rows.map(row => ({ ...row }))
        },
        async columns(sql) {
            return (await client.query(sql)).fields.map(field => field.name)
        },
        close: () => client.end()
    }
}

// ---- SAP HANA (hdb, pure JavaScript, callbacks)

async function openHana(connection, kind) {
    const hdb = driver("hdb")
    const { host, port, database, user, password, ssl, options } = connection
    const client = hdb.createClient({
        host, port: port || CLIENTS[kind].defaultPort, user, password, ...(database ? { databaseName: database } : {}),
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

// ---- IBM Db2 (ibm_db: its CLI driver, downloaded when it is installed)

// A value of the connection string of Db2: in braces when it has ; { }
const db2Value = value => /[;{}]/.test(String(value)) ? "{" + String(value).replace(/}/g, "}}") + "}" : String(value)

function db2ConnectionString(connection, kind) {
    const { host, port, database, user, password, ssl, options } = connection
    const keys = {
        DATABASE: database, HOSTNAME: host, PORT: port || CLIENTS[kind].defaultPort, PROTOCOL: "TCPIP", UID: user, PWD: password,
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

// ---- InfluxDB 3 (its SQL API over HTTP: /api/v3/query_sql, rows as JSON lines)

// The ISO text of its timestamps (UTC, no zone, to the nanosecond) as dates
const influxTime = value => typeof value == "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?$/.test(value) ? new Date(value.slice(0, 23) + "Z") : value

async function openInflux(connection, kind) {
    const httpClient = require("./httpClient")
    const url = httpBase(connection, kind) + "/api/v3/query_sql"
    const headers = { ...(connection.token ? { Authorization: "Bearer " + connection.token } : {}), ...(connection.options?.headers || {}) }
    async function run(sql, params) {
        const named = Object.fromEntries(params.map((value, i) => ["p" + (i + 1), value instanceof Date ? value.toISOString() : value]))
        let text
        try {
            text = (await httpClient.post(url, { db: connection.database, q: sql, format: "jsonl", ...(params.length ? { params: named } : {}) },
                { headers, responseType: "text" })).data
        }
        catch (error) {
            const data = error.response?.data
            throw new Error(`InfluxDB: ${typeof data == "string" && data.trim() ? data.trim().slice(0, 300) : error.message}`)
        }
        return String(text || "").split("\n").filter(line => line.trim()).map(line => {
            const row = JSON.parse(line)
            if ("time" in row)
                row.time = influxTime(row.time)
            return row
        })
    }
    return {
        query: (sql, params = []) => run(sql, params),
        async columns(sql) {
            // no names without rows (and a null is left out of its row): those of the first 100 rows of the same SELECT
            const rows = await run(sql.replace(/ WHERE 1 = 0$/, " LIMIT 100"), [])
            return [...new Set(rows.flatMap(row => Object.keys(row)))]
        },
        close: async () => { }
    }
}

// ---- a table of sqlConnectorConfig.tables

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_$#]*(\.[A-Za-z_][A-Za-z0-9_$#]*){0,2}$/
const COLUMN = /^[A-Za-z_][A-Za-z0-9_$#]*$/

// The errors of the configuration of a table ([] when fine)
function checkTable(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    let client
    try {
        client = clientOf(entry.client)
    }
    catch (error) {
        errors.push(error.message)
    }
    const needs = client?.needs || ["host", "database"]
    const connection = entry.connection && typeof entry.connection == "object" ? entry.connection : {}
    if (needs.includes("host") && !connection.host)
        errors.push("connection.host is needed")
    if (needs.includes("database") && !connection.database)
        errors.push(`connection.database is needed${entry.client == "googlesheets" ? " (the id of the spreadsheet)" : entry.client == "duckdb" ? " (the database file)" : client?.rows ? " (the bucket)" : ""}`)
    if (client?.series) {
        // Prometheus, Loki: a query over the last range of time, read again at every poll
        const language = entry.client == "loki" ? "LogQL" : "PromQL"
        if (!(typeof entry.query == "string" && entry.query.trim()))
            errors.push(`query is needed (${language})`)
        if (!(typeof entry.name == "string" && entry.name))
            errors.push("a query needs a name (it is part of the source of its rows)")
        if (entry.table)
            errors.push(`${entry.client}: no table, only query (${language})`)
        if (entry.incrementalColumn)
            errors.push(`${entry.client}: no incrementalColumn (incremental: true reads only the new points)`)
        if (entry.incremental !== undefined && typeof entry.incremental != "boolean")
            errors.push(`incremental must be true or false: ${JSON.stringify(entry.incremental)}`)
        if (entry.startValue !== undefined && (entry.incremental !== true || Number.isNaN(new Date(entry.startValue).getTime())))
            errors.push(`startValue must be a date, with incremental: true: ${JSON.stringify(entry.startValue)}`)
        for (const key of ["range", "step", "lag"])
            if (entry[key] !== undefined && !(tableSources().seconds(entry[key]) > 0))
                errors.push(`${key} must be a duration (e.g. 1h, 15m, 30s): ${JSON.stringify(entry[key])}`)
        if (entry.limit !== undefined && !(Number.isInteger(entry.limit) && entry.limit > 0))
            errors.push(`limit must be a positive integer: ${JSON.stringify(entry.limit)}`)
        return errors
    }
    if (client?.rows) {
        // not SQL: the whole table, read again at every poll
        if (!(typeof entry.table == "string" && entry.table.trim()))
            errors.push(entry.client == "googlesheets" ? "table is needed (the name of the sheet, or a range: Sheet1!A1:F)" : "table is needed (the folder of the table in the bucket)")
        if (entry.query)
            errors.push(`${entry.client}: no query, only table`)
        if (entry.incrementalColumn)
            errors.push(`${entry.client}: no incrementalColumn, the whole table is read at every poll`)
        return errors
    }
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

module.exports = { CLIENTS, DRIVERS, clientOf, inlineParams, literal, db2ConnectionString, influxTime, originOf, open, clickhouseType, clickhouseValue, bigqueryValue, setDriver: (name, module) => { if (module) drivers[name] = module; else delete drivers[name] }, checkTable, selectOf, columnsSelect, searchSelect, columnValue }
