// The `source` of the documents of the connectors that read other databases: where they come from, never the user or
// the password; and their values made plain (plainValue). The origins of the other connectors are in their plugins
// (plugins/<id>/client.js: cassandra://host:port/keyspace/table, redis://host:port/db/keys/<match>,
// mongodb://host:port/database/collection, elasticsearch://host:port/<index>, kafka://brokers/<topic>), with the
// helpers here (connectionOf, queryName, hostsOf). No dependencies (sqlOrigin reads the needs of the kinds of
// utils/sqlClients.js when it is called): GET /api/config (utils/publicConfig.js) shows the sources too. undefined when
// the entry lacks what they need. The same file is in the Source-Connector and the Query-Engine.
//
//   sql        <client>://host[:port]/database/<table>        or .../query/<name>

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

module.exports = { connectionOf, queryName, hostsOf, sqlOrigin, plainValue }
