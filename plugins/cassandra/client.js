// Plugin cassandra: the client of Cassandra - the checks of the configuration, the connection, the reading of what it
// holds, the origin of its documents. Used by its connector (connector.js, Source-Connector) and by its Simple search
// (search.js, Query-Engine). Its driver is required only when used.

const { connectionOf, queryName, hostsOf } = require("../../utils/sourceOrigins")

// ---- Cassandra

const CQL_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/
const CQL_TABLE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/

const idColumnsOf = entry => entry.idColumns === undefined ? [] : Array.isArray(entry.idColumns) ? entry.idColumns : [entry.idColumns]

// A table of cassandraConnectorConfig.tables: the errors of its configuration ([] when fine)
function checkCassandraTable(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    if (!hostsOf(entry.connection).length)
        errors.push("connection.host is needed (a host or a list)")
    if (!entry.connection?.localDataCenter)
        errors.push("connection.localDataCenter is needed (e.g. datacenter1)")
    if (!!entry.table === !!entry.query)
        errors.push("one of table or query is needed")
    if (entry.table && !CQL_TABLE.test(entry.table))
        errors.push(`table must be keyspace.table (or table with connection.keyspace): ${JSON.stringify(entry.table)}`)
    if (entry.table && !entry.table.includes(".") && !entry.connection?.keyspace)
        errors.push("a table without its keyspace needs connection.keyspace")
    if (entry.query && (typeof entry.query != "string" || !/^\s*select\b/i.test(entry.query) || entry.query.includes(";")))
        errors.push("query must be one CQL SELECT, without ;")
    if (entry.query && !(typeof entry.name == "string" && entry.name))
        errors.push("a query needs a name (it is part of the source of its rows)")
    if (!idColumnsOf(entry).every(column => typeof column == "string" && CQL_NAME.test(column)))
        errors.push("idColumns must be column names")
    return errors
}

const cassandraCql = entry => entry.query || `SELECT * FROM ${entry.table}`

function cassandraClient(connection) {
    const cassandra = require("cassandra-driver")
    const { port, localDataCenter, keyspace, user, password, ssl, options } = connection
    return new cassandra.Client({
        contactPoints: hostsOf(connection),
        ...(port ? { protocolOptions: { port } } : {}),
        localDataCenter,
        ...(keyspace ? { keyspace } : {}),
        ...(user ? { credentials: { username: user, password } } : {}),
        ...(ssl ? { sslOptions: ssl === true ? {} : ssl } : {}),
        ...(options || {})
    })
}

// The columns of a row of the driver (a Row: row.keys()), or of a plain object
function rowFields(row) {
    const keys = typeof row?.keys == "function" ? row.keys() : Object.keys(row || {})
    return Object.fromEntries(keys.map(key => [key, row[key]]))
}

// The rows of a table (or query), page by page (the paging of the driver): arrays of their columns
async function* cassandraPages(client, entry, fetchSize) {
    let pageState
    do {
        const result = await client.execute(cassandraCql(entry), [], { prepare: true, fetchSize, ...(pageState ? { pageState } : {}) })
        yield (result.rows || []).map(rowFields)
        pageState = result.pageState
    } while (pageState)
}

function cassandraOrigin(entry) {
    const connection = connectionOf(entry)
    const [host] = hostsOf(connection)
    if (!host)
        return undefined
    const [hostName, hostPort] = host.split(":")
    const port = hostPort || connection.port || 9042
    const where = typeof entry.table == "string" && entry.table
        ? (entry.table.includes(".") ? entry.table.replace(".", "/") : `${connection.keyspace}/${entry.table}`)
        : `${connection.keyspace || "-"}/${queryName(entry)}`
    return `cassandra://${hostName}:${port}/${where}`
}

module.exports = { idColumnsOf, checkCassandraTable, cassandraCql, cassandraClient, rowFields, cassandraPages, cassandraOrigin }
