// The `source` of the documents of the connectors that read other databases (sqlConnector, cassandraConnector,
// redisConnector): where they come from, never the user or the password; and their values made plain (plainValue).
// No dependencies (sqlOrigin reads the needs of the kinds of utils/sqlClients.js when it is called): GET /api/config
// (utils/publicConfig.js) shows the sources too. undefined when the entry lacks what they need. The same file is in the Source-Connector and the Query-Engine (its Simple search reads these databases
// live), with utils/sqlClients.js and utils/nosqlClients.js.
//
//   sql        <client>://host[:port]/database/<table>        or .../query/<name>
//   cassandra  cassandra://host:port/keyspace/table           or .../<keyspace or ->/query/<name>
//   redis      redis://host:port/db/keys/<match>              or .../stream/<key>
//   mongodb    mongodb://host:port/database/collection        (the hosts of connection.uri, without the credentials)
//   elasticsearch / opensearch   elasticsearch://host:port/<index>   (the host of connection.url)
//   kafka      kafka://host:port[,host:port...]/<topic>        (connection.brokers)

const connectionOf = entry => entry?.connection && typeof entry.connection == "object" ? entry.connection : {}
const queryName = entry => "query/" + encodeURIComponent(typeof entry.name == "string" && entry.name ? entry.name : "query")

// The hosts of a connection: connection.host, a host or a list
const hostsOf = connection => (Array.isArray(connection?.host) ? connection.host : [connection?.host]).filter(host => typeof host == "string" && host)

// What a kind of database needs (its `needs`, utils/sqlClients.js and its plugin): host and database by default;
// without host a file or a Google spreadsheet, without database Druid, Pinot, Prometheus, Loki (Exasol and Ignite: the
// schema, optional; SAP HANA: the tenant, optional). Required when used: sqlClients requires this file.
function needsOf(kind) {
    const needs = require("./sqlClients").CLIENTS[kind]?.needs
    return Array.isArray(needs) ? needs : ["host", "database"]
}

function sqlOrigin(entry) {
    const connection = connectionOf(entry)
    if (typeof entry?.client != "string")
        return undefined
    const kind = entry.client.toLowerCase()
    const needs = needsOf(kind)
    const host = typeof connection.host == "string" ? connection.host.replace(/^https?:\/\//i, "").replace(/\/+$/, "") : ""
    if (needs.includes("host") && !host || needs.includes("database") && !connection.database)
        return undefined
    const where = typeof entry.table == "string" && entry.table ? entry.table : queryName(entry)
    const server = needs.includes("host") ? `${host}${connection.port ? ":" + connection.port : ""}` : ""
    return `${kind}://${server}/${connection.database ? connection.database + "/" : ""}${where}`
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

function redisOrigin(entry) {
    const connection = connectionOf(entry)
    if (typeof connection.host != "string" || !connection.host)
        return undefined
    const where = entry.stream ? "stream/" + entry.stream : "keys/" + entry.match
    return `redis://${connection.host}:${connection.port || 6379}/${connection.db || 0}/${where}`
}

// The hosts of a MongoDB connection: those of connection.uri (mongodb:// or mongodb+srv://, without the user and the
// password), else host:port; and the scheme
function mongoHosts(connection) {
    if (typeof connection.uri == "string" && connection.uri) {
        const match = connection.uri.match(/^(mongodb(?:\+srv)?):\/\/(?:[^@/]*@)?([^/?]+)/)
        return match ? { scheme: match[1], hosts: match[2] } : undefined
    }
    if (typeof connection.host != "string" || !connection.host)
        return undefined
    return { scheme: "mongodb", hosts: `${connection.host}:${connection.port || 27017}` }
}

function mongodbOrigin(entry) {
    const connection = connectionOf(entry)
    const where = mongoHosts(connection)
    if (!where || typeof entry.database != "string" || typeof entry.collection != "string")
        return undefined
    return `${where.scheme}://${where.hosts}/${entry.database}/${entry.collection}`
}

// An index (or a pattern) of Elasticsearch / OpenSearch: <client>://host:port/<index>, client elasticsearch (default)
// or opensearch
function searchOrigin(entry) {
    const connection = connectionOf(entry)
    let url
    try {
        url = new URL(connection.url)
    }
    catch {
        return undefined
    }
    if (typeof entry.index != "string" || !entry.index)
        return undefined
    const client = entry.client == "opensearch" ? "opensearch" : "elasticsearch"
    const port = url.port || (url.protocol == "https:" ? 443 : 9200)
    return `${client}://${url.hostname}:${port}/${entry.index}`
}

// ---- the values, made plain for MongoDB and JSON: dates stay dates; binary values become base64 text; big integers
// numbers when exact, else text; Map / Set objects / arrays; the types of the drivers (UUIDs, decimals, addresses,
// local dates...) their text

const isPlainObject = value => {
    const proto = Object.getPrototypeOf(value)
    return proto === Object.prototype || proto === null
}

function plainValue(value, depth = 0) {
    if (value === null || value === undefined || typeof value != "object" && typeof value != "bigint")
        return value
    if (typeof value == "bigint")
        return Number.isSafeInteger(Number(value)) ? Number(value) : value.toString()
    if (value instanceof Date)
        return value
    if (Buffer.isBuffer(value) || value instanceof Uint8Array)
        return Buffer.from(value).toString("base64")
    if (depth > 30)
        return String(value)
    if (Array.isArray(value))
        return value.map(item => plainValue(item, depth + 1))
    if (value instanceof Set)
        return [...value].map(item => plainValue(item, depth + 1))
    if (value instanceof Map)
        return Object.fromEntries([...value].map(([k, v]) => [String(k), plainValue(v, depth + 1)]))
    if (isPlainObject(value))
        return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, plainValue(v, depth + 1)]))
    // BSON (an external MongoDB): binary data base64, regular expressions /pattern/options; ObjectId, Decimal128,
    // Timestamp their text (below)
    if (value._bsontype == "Binary" && typeof value.toString == "function")
        return value.toString("base64")
    if (value._bsontype == "BSONRegExp")
        return `/${value.pattern}/${value.options || ""}`
    const kind = value.constructor?.name
    // 64-bit integers of the drivers (long.js: Cassandra bigint / counter)
    if (kind == "Long" && typeof value.toNumber == "function") {
        const text = value.toString()
        return Number.isSafeInteger(Number(text)) ? Number(text) : text
    }
    // Cassandra tuples: their values
    if (kind == "Tuple" && typeof value.values == "function")
        return plainValue(value.values(), depth + 1)
    // the other types of the drivers (Uuid, BigDecimal, InetAddress, LocalDate, Duration...): their text
    return typeof value.toString == "function" && value.toString !== Object.prototype.toString ? value.toString() : plainValue({ ...value }, depth + 1)
}

// The brokers of a Kafka connection: connection.brokers, a list or a text separated by commas (host:port each)
const kafkaBrokers = connection => (Array.isArray(connection?.brokers) ? connection.brokers : typeof connection?.brokers == "string" ? connection.brokers.split(",") : [])
    .filter(broker => typeof broker == "string").map(broker => broker.trim()).filter(Boolean)

// A topic of Kafka: kafka://<brokers>/<topic>
function kafkaOrigin(entry) {
    const brokers = kafkaBrokers(connectionOf(entry))
    if (!brokers.length || typeof entry?.topic != "string" || !entry.topic)
        return undefined
    // a user:password@ written in a broker: dropped
    return `kafka://${brokers.map(broker => broker.replace(/^.*@/, "")).join(",")}/${entry.topic}`
}

module.exports = { hostsOf, mongoHosts, kafkaBrokers, sqlOrigin, cassandraOrigin, redisOrigin, mongodbOrigin, searchOrigin, kafkaOrigin, plainValue }
