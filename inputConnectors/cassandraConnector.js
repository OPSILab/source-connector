// The cassandraConnector: the rows of Cassandra tables (or of CQL queries), read every
// cassandraConnectorConfig.pollInterval ms into the "cassandra" collection (config.collections.cassandra). Enabled by
// sourceConnectors.cassandraConnector. With cassandra-driver (ScyllaDB and the other servers of the same protocol too).
//
//   cassandraConnectorConfig.tables: [{
//     name: "Readings",
//     connection: { host: "cassandra.example.org" (or a list), port: 9042, localDataCenter: "datacenter1",
//                   keyspace, user, password, ssl, options },
//     table: "iot.readings",                 // keyspace.table (or table, with connection.keyspace)
//     query: "SELECT ... FROM iot.readings WHERE ...",   // or a CQL SELECT (with its name)
//     idColumns: ["sensor", "time"],         // optional: the sourceId of the documents (several: joined by "|")
//     fetchSize: 1000                        // optional: rows per page
//   }]
//
// Every poll reads the whole table (or query) with the paging of the driver and replaces what was stored for it: in
// Cassandra a table cannot be read "after a value" without a full scan (no order across the partitions), so there is
// no incremental reading. Big tables: a query on a part of them (a WHERE on the partition key).
// Every document (utils/rowDocuments.js): the columns as they are (UUIDs, decimals, varints, inet, local dates and
// times as text; bigint / counter numbers when exact; maps objects, sets and lists arrays, tuples arrays; blobs base64),
// source: cassandra://host:port/keyspace/table (or .../query/<name>), never the user or the password.
// Only SELECTs are sent. Use a role that can only read.

const config = require("../config")
const { documentOf, replaceByPages, schedule, poller, writes } = require("../utils/rowDocuments")
const { cassandraOrigin: originOf } = require("../utils/sourceOrigins")
const { idColumnsOf, checkCassandraTable: checkTable, cassandraClient, cassandraPages } = require("../utils/nosqlClients")

const CONNECTOR = "cassandra"
const DEFAULT_FETCH = 1000
const MAX_FETCH = 10000

function fetchSizeOf(entry) {
    const size = Number(entry.fetchSize ?? config.cassandraConnectorConfig?.fetchSize ?? DEFAULT_FETCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_FETCH) : DEFAULT_FETCH
}

function sourceIdOf(fields, columns) {
    if (!columns.length)
        return undefined
    const values = columns.map(column => fields[column])
    if (values.some(value => value === undefined || value === null))
        return undefined
    return columns.length == 1 ? values[0] : values.map(value => value instanceof Date ? value.toISOString() : String(value)).join("|")
}

// ---- the polls

// The documents of the rows, page by page (the reading: utils/nosqlClients.js, shared with the Query-Engine)
async function* pages(client, entry, origin) {
    const columns = idColumnsOf(entry)
    const datePolled = new Date()
    for await (const rows of cassandraPages(client, entry, fetchSizeOf(entry)))
        yield rows.map(fields => documentOf(fields, origin, sourceIdOf(fields, columns), datePolled))
}

async function pollTable(entry, origin = originOf(entry)) {
    const client = createClient(entry.connection)
    try {
        await client.connect()
        return await replaceByPages(origin, CONNECTOR, pages(client, entry, origin), entry.name)
    }
    finally {
        await Promise.resolve(client.shutdown?.()).catch(() => { })
    }
}

const pollTables = poller("Cassandra table", {
    check: checkTable,
    originOf,
    enabled: writes(CONNECTOR),
    poll: entry => pollTable({ ...entry, name: entry.name || entry.table }, originOf(entry))
})
const pollCassandra = (tables = config.cassandraConnectorConfig?.tables) => pollTables(tables)

// Started by index.js when sourceConnectors.cassandraConnector is on
const start = () => schedule(pollCassandra, config.cassandraConnectorConfig?.pollInterval)

let createClient = cassandraClient
// tests: another client (none: the real one again)
const setClientFactory = (factory = cassandraClient) => { createClient = factory }

module.exports = { pollCassandra, pollTable, start, checkTable, originOf, setClientFactory }
