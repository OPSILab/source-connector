// The sqlConnector: the rows of tables (or queries) of external databases, read every sqlConnectorConfig.pollInterval
// ms into the "sql" collection (config.collections.sql), each row a document. Enabled by sourceConnectors.sqlConnector.
// The databases (utils/sqlClients.js): PostgreSQL, Redshift, MySQL, MariaDB, SQL Server, Oracle, ClickHouse, Snowflake,
// BigQuery, Druid, Pinot, DuckDB, Exasol, Ignite, SingleStore, Vertica, SAP HANA, IBM Db2, InfluxDB 3; and tables that are not SQL (utils/tableSources.js): Google
// Sheets, Delta Lake, Iceberg, Hudi and Hive folders on MinIO / S3 (the whole table at every poll); Prometheus and Loki
// (a PromQL / LogQL query over the last range of time, read again at every poll: see below).
//
//   sqlConnectorConfig.tables: [{
//     name: "Events",                          // for the log
//     client: "postgres",                      // postgres | redshift | mysql | mariadb | singlestore | mssql | oracle | clickhouse | snowflake
//                                              // | bigquery | druid | pinot | duckdb | exasol | ignite | vertica | hana | db2 | influxdb
//                                              // | googlesheets | deltalake | iceberg | hudi | hive | prometheus | loki
//     connection: { host, port, database, user, password, ssl, options },
//     table: "public.events",                  // or query: "SELECT ... FROM ... WHERE ..." (without ORDER BY)
//     idColumn: "id",                          // optional: the sourceId of the documents
//     incrementalColumn: "updated_at",         // optional: only the new rows at each poll (below)
//     startValue: "2026-01-01",                // optional, with incrementalColumn: the first poll from this value
//     batchSize: 1000                          // optional: rows per request (default sqlConnectorConfig.batchSize)
//   }]
//
// Every document (utils/rowDocuments.js): the columns of the row as they are, `source` (the database and the table,
// never the credentials: postgres://db.example:5432/city/public.events, or .../query/<name>), `sourceId` (the
// idColumn), `datePolled`. A column named source / sourceId / datePolled is kept as <name>_original. Binary values are
// stored as base64 text, big integers as numbers when exact, else as text.
//
// Prometheus / Loki: { name, client: "prometheus", connection: { host }, query: "rate(http_requests_total[5m])",
// range: "1h", step: "1m" } (Loki: query LogQL, limit the lines per request): every poll reads the last range (up to
// now) and replaces what was stored for it, a row per point (labels, timestamp, value) or per log line (labels,
// timestamp, timestampNs, line); no incrementalColumn. With incremental: true the rows are added instead: each poll
// reads from where the one before ended (the position in the incrementalstate collection, _id = source, saved after
// every request) up to now (minus lag), the first one from startValue (a date) or the last range.
//
// Without incrementalColumn every poll reads the whole table and replaces what was stored for it.
// With incrementalColumn the rows are read in its order, from the last value read (kept in the incrementalstate
// collection, _id = source): each poll asks only the rows with a greater value. A page ends with all the rows of its
// last value, so that rows with the same value are never split between two pages. Dates are compared to the
// millisecond (JavaScript dates): the rows of the same millisecond (timestamps with microseconds) go together. With
// idColumn too, a row read again (its incrementalColumn changed, e.g. updated_at) replaces its document; without it,
// it is added again. Rows whose incrementalColumn is NULL are not read.
//
// Only SELECTs are sent; the names (table, columns) must be plain identifiers (schema.table), anything else goes in
// `query`. Use a database user that can only read.

const logger = require("percocologger")
const config = require("../config")
const sqlClients = require("../utils/sqlClients")
const { storeRecords } = require("../utils/sourceRecords")
const { createCollector } = require("../utils/entriesStore")
const { documentOf, replaceByPages, removeIds, schedule, poller, writes } = require("../utils/rowDocuments")
const IncrementalState = require("../api/models/IncrementalState")

const CONNECTOR = "sql"
const DEFAULT_BATCH = 1000
const MAX_BATCH = 100000

const { originOf } = sqlClients

function batchOf(entry) {
    const size = Number(entry.batchSize ?? config.sqlConnectorConfig?.batchSize ?? DEFAULT_BATCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_BATCH) : DEFAULT_BATCH
}

// ---- the SQL sent (the checks of the configuration and the SELECTs: utils/sqlClients.js, shared with the Query-Engine)

const { checkTable, selectOf, columnValue } = sqlClients

const sameValue = (a, b) => a instanceof Date && b instanceof Date ? a.getTime() === b.getTime() : a === b

// The conditions on the incremental column, with their params: after `last` (a date: from the next millisecond, the
// database may keep microseconds), from `start` (included), equal to `value` (a date: within its millisecond)
function afterCondition(client, column, last, params) {
    params.push(last instanceof Date ? new Date(last.getTime() + 1) : last)
    return `${column} ${last instanceof Date ? ">=" : ">"} ${client.placeholder(params.length)}`
}
function fromCondition(client, column, start, params) {
    params.push(start)
    return `${column} >= ${client.placeholder(params.length)}`
}
function equalConditions(client, column, value, params) {
    if (!(value instanceof Date)) {
        params.push(value)
        return [`${column} = ${client.placeholder(params.length)}`]
    }
    params.push(value, new Date(value.getTime() + 1))
    return [`${column} >= ${client.placeholder(params.length - 1)}`, `${column} < ${client.placeholder(params.length)}`]
}

// ---- the documents

function toDocument(row, entry, origin, datePolled) {
    return documentOf(row, origin, entry.idColumn ? columnValue(row, entry.idColumn) : undefined, datePolled)
}

// ---- the polls

// The whole table: everything of the origin replaced, page by page (by idColumn if set, so that the pages are stable);
// the first page read before anything is deleted (a database that does not answer leaves the stored rows)
async function readAll(session, entry, origin) {
    const batch = batchOf(entry)
    const datePolled = new Date()
    async function* pages() {
        if (sqlClients.clientOf(entry.client).rows) {
            // not SQL (Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki: utils/tableSources.js): its pages of rows
            for await (const rows of session.pages(entry, batch))
                yield rows.map(row => toDocument(row, entry, origin, datePolled))
            return
        }
        for (let offset = 0; ; offset += batch) {
            const rows = await session.query(selectOf(entry, { orderBy: entry.idColumn, limit: batch, offset }))
            yield rows.map(row => toDocument(row, entry, origin, datePolled))
            if (rows.length < batch)
                return
        }
    }
    return replaceByPages(origin, CONNECTOR, pages(), entry.name)
}

// Only the rows after the last value read; the position saved after every page
async function readNew(session, entry, origin) {
    const client = sqlClients.clientOf(entry.client)
    const column = entry.incrementalColumn
    const batch = batchOf(entry)
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    const state = await IncrementalState.collection.findOne({ _id: origin })
    let last = state?.sqlLastValue
    let first = last === undefined || last === null
    let count = 0
    for (; ;) {
        const where = [`${column} IS NOT NULL`]
        const params = []
        if (!first)
            where.push(afterCondition(client, column, last, params))
        else if (entry.startValue !== undefined)
            where.push(fromCondition(client, column, entry.startValue, params))
        let rows = await session.query(selectOf(entry, { where, orderBy: column, limit: batch }), params)
        if (!rows.length)
            break
        const full = rows.length === batch
        const lastValue = columnValue(rows[rows.length - 1], column)
        if (full) {
            // the page may have cut the rows of its last value: all of them, from another request
            const tieParams = []
            const ties = await session.query(selectOf(entry, { where: equalConditions(client, column, lastValue, tieParams) }), tieParams)
            rows = rows.filter(row => !sameValue(columnValue(row, column), lastValue)).concat(ties)
        }
        const docs = rows.map(row => toDocument(row, entry, origin, datePolled))
        if (entry.idColumn)
            await removeIds(CONNECTOR, origin, docs.map(doc => doc.sourceId).filter(id => id !== undefined))
        await storeRecords(docs, origin, { connector: CONNECTOR, collector, logName: entry.name })
        await collector.flush()
        await IncrementalState.collection.updateOne({ _id: origin }, { $set: { sqlLastValue: lastValue, sqlPolled: new Date() } }, { upsert: true })
        count += docs.length
        last = lastValue
        first = false
        if (!full)
            break
    }
    logger.info(`${entry.name}: ${count} new rows (${origin})`)
    return count
}

// Prometheus, Loki incremental: the points / lines after the position reached by the poll before; the position saved
// with the pages that carry one (the end of a request)
async function readNewSeries(session, entry, origin) {
    const batch = batchOf(entry)
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    const state = await IncrementalState.collection.findOne({ _id: origin })
    let count = 0
    for await (const rows of session.pages(entry, batch, { incremental: true, after: state?.seriesPosition })) {
        const docs = rows.map(row => toDocument(row, entry, origin, datePolled))
        if (docs.length) {
            if (entry.idColumn)
                await removeIds(CONNECTOR, origin, docs.map(doc => doc.sourceId).filter(id => id !== undefined))
            await storeRecords(docs, origin, { connector: CONNECTOR, collector, logName: entry.name })
            await collector.flush()
        }
        if (rows.position !== undefined)
            await IncrementalState.collection.updateOne({ _id: origin }, { $set: { seriesPosition: rows.position, sqlPolled: new Date() } }, { upsert: true })
        count += docs.length
    }
    logger.info(`${entry.name}: ${count} new rows (${origin})`)
    return count
}

async function pollTable(entry, origin = originOf(entry)) {
    const session = await sqlClients.open(entry.client, entry.connection)
    try {
        if (sqlClients.clientOf(entry.client).series && entry.incremental === true)
            return await readNewSeries(session, entry, origin)
        return entry.incrementalColumn ? await readNew(session, entry, origin) : await readAll(session, entry, origin)
    }
    finally {
        await Promise.resolve(session.close()).catch(() => { })
    }
}

// One poll of every table (or of `tables`); a table that fails is logged, the others go on
const pollTables = poller("SQL table", {
    check: checkTable,
    originOf,
    enabled: writes(CONNECTOR),
    poll: entry => pollTable({ ...entry, name: entry.name || entry.table }, originOf(entry))
})
const pollSQL = (tables = config.sqlConnectorConfig?.tables) => pollTables(tables)

// Started by index.js when sourceConnectors.sqlConnector is on
const start = () => schedule(pollSQL, config.sqlConnectorConfig?.pollInterval)

module.exports = { pollSQL, pollTable, start, checkTable, originOf, selectOf, toDocument }
