// The databases the sqlConnector reads (inputConnectors/sqlConnector.js, it copies the rows) and the Simple search of
// the Query-Engine searches live: the checks of the configuration of a table and the SELECTs sent, for every kind of
// database. Each SQL database is a plugin (plugins/<id>/index.js: its adapter, on its own driver, required only when a
// database of that kind is configured; the interface: utils/plugins.js), with what they share in utils/sqlCommon.js.
// The same file is in the Source-Connector and the Query-Engine, with utils/sourceOrigins.js and utils/nosqlClients.js.
//
//   plugin       clients                   driver                      placeholders   a page of rows
//   postgres     postgres, redshift        pg                          $1, $2         LIMIT n OFFSET k
//   mysql        mysql, mariadb, singlestore  mysql2                   ?              LIMIT n OFFSET k
//   mssql        mssql (SQL Server)        tedious                     @p1, @p2       OFFSET k ROWS FETCH NEXT n ROWS ONLY (needs an ORDER BY)
//   oracle       oracle                    oracledb (thin mode)        :1, :2         OFFSET k ROWS FETCH NEXT n ROWS ONLY (12c and later)
//   clickhouse   clickhouse                @clickhouse/client (HTTP)   {p1:<type>}    LIMIT n OFFSET k
//   snowflake    snowflake                 snowflake-sdk               ?              LIMIT n OFFSET k
//   bigquery     bigquery                  @google-cloud/bigquery      ?              LIMIT n OFFSET k
//   druid        druid                     - (its SQL API over HTTP)   ?              LIMIT n OFFSET k
//   pinot        pinot                     - (the SQL API of the broker)  values written in the SQL   LIMIT n OFFSET k
//   duckdb       duckdb                    @duckdb/node-api            $1, $2         LIMIT n OFFSET k (a database file, read only)
//   exasol       exasol                    @exasol/exasol-driver-ts    ?              LIMIT n OFFSET k
//   ignite       ignite                    apache-ignite-client        ?              LIMIT n OFFSET k
//   vertica      vertica                   vertica-nodejs              ?              LIMIT n OFFSET k
//   hana         hana (SAP HANA)           hdb (pure JavaScript)       ?              LIMIT n OFFSET k
//   db2          db2 (IBM Db2)             ibm_db                      ?              OFFSET k ROWS FETCH NEXT n ROWS ONLY (Db2 11.1 and later)
//   influxdb     influxdb (InfluxDB 3)     - (its SQL API over HTTP)   $p1, $p2       LIMIT n OFFSET k
// The drivers with optionalDriver (snowflake-sdk, @google-cloud/bigquery, @duckdb/node-api, @exasol/exasol-driver-ts,
// apache-ignite-client, vertica-nodejs, hdb, ibm_db) are not installed with the suite: npm install them where those
// databases are read (DRIVERS below).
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

const common = require("./sqlCommon")
const { driver } = common
const plugins = require("./plugins")
const tableSources = () => require("./tableSources")

// The databases: those of the plugins (plugins/<id>/index.js, sqlClients: one folder per database or family), then
// the tables that are not SQL (utils/tableSources.js)
const CLIENTS = {
    ...plugins.sqlClients(),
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
const DRIVERS = Object.fromEntries(Object.entries(CLIENTS).filter(([, client]) => client.optionalDriver && client.driver).map(([name, client]) => [name, client.driver]))

function clientOf(name) {
    const client = CLIENTS[String(name || "").toLowerCase()]
    if (!client)
        throw new Error(`client must be one of ${Object.keys(CLIENTS).join(", ")} (${JSON.stringify(name)})`)
    return client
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
        errors.push(`connection.database is needed${entry.client == "googlesheets" ? " (the id of the spreadsheet)" : client?.databaseHint ? ` (${client.databaseHint})` : client?.rows ? " (the bucket)" : ""}`)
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

module.exports = { CLIENTS, DRIVERS, clientOf, inlineParams: common.inlineParams, literal: common.literal, originOf, open, setDriver: common.setDriver, checkTable, selectOf, columnsSelect, searchSelect, columnValue }
