// Plugin mongodb: the client of MongoDB - the checks of the configuration, the connection, the reading of what it
// holds, the origin of its documents. Used by its connector (connector.js, Source-Connector) and by its Simple search
// (search.js, Query-Engine). Its driver is required only when used.

const { connectionOf } = require("../../utils/sourceOrigins")

// ---- MongoDB (another server: the suite's own is not read this way)

// The operators a filter may use: only reading ones (no $where, $function, $expr...)
const MONGO_OPERATORS = new Set([
    "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$type", "$regex", "$options", "$not",
    "$and", "$or", "$nor", "$elemMatch", "$all", "$size", "$mod"
])
const MONGO_NAME = /^[^$\0][^\0]*$/
const MONGO_FIELD = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/

function filterErrors(value, depth = 0) {
    if (depth > 12)
        return ["filter: too deeply nested"]
    if (Array.isArray(value))
        return value.flatMap(item => filterErrors(item, depth + 1))
    if (value === null || typeof value != "object" || value instanceof Date || value instanceof RegExp || value._bsontype)
        return []
    return Object.keys(value).flatMap(key => key.startsWith("$") && !MONGO_OPERATORS.has(key)
        ? [`filter: operator ${key} is not allowed (${[...MONGO_OPERATORS].join(", ")})`]
        : filterErrors(value[key], depth + 1))
}

// A source of mongodbConnectorConfig.sources: the errors of its configuration ([] when fine)
function checkMongoSource(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    if (!entry.connection || typeof entry.connection != "object" || !mongoHosts(entry.connection))
        errors.push("connection.uri (mongodb://... or mongodb+srv://...) or connection.host is needed")
    for (const key of ["database", "collection"])
        if (!(typeof entry[key] == "string" && MONGO_NAME.test(entry[key])))
            errors.push(`${key} is needed (a name)`)
    if (entry.filter !== undefined && (entry.filter === null || typeof entry.filter != "object" || Array.isArray(entry.filter)))
        errors.push("filter must be an object (a MongoDB query)")
    else if (entry.filter)
        errors.push(...filterErrors(entry.filter))
    for (const key of ["incrementalField", "idField"])
        if (entry[key] !== undefined && !(typeof entry[key] == "string" && MONGO_FIELD.test(entry[key])))
            errors.push(`${key} must be a field (a.b.c): ${JSON.stringify(entry[key])}`)
    if (entry.startValue !== undefined && !entry.incrementalField)
        errors.push("startValue needs incrementalField")
    if (entry.subscribe !== undefined && typeof entry.subscribe != "boolean")
        errors.push("subscribe must be true or false")
    if (entry.subscribe === true && entry.idField !== undefined && entry.idField != "_id")
        errors.push("subscribe needs idField _id (a delete says only the _id)")
    return errors
}

function mongoClient(connection) {
    const { MongoClient } = require("mongoose").mongo
    const { uri, host, port, user, password, authSource, tls, options } = connection
    const credentials = user ? `${encodeURIComponent(user)}:${encodeURIComponent(password || "")}@` : ""
    const url = uri || `mongodb://${credentials}${host}:${port || 27017}/`
    return new MongoClient(url, {
        serverSelectionTimeoutMS: 10000,
        ...(authSource ? { authSource } : {}),
        ...(tls ? { tls: true, ...(typeof tls == "object" ? tls : {}) } : {}),
        ...(options || {})
    })
}

// The documents of a source (its filter), in pages of `batch`, in the order of _id (stable pages): arrays of documents
async function* mongoPages(client, entry, batch, { limit } = {}) {
    const collection = client.db(entry.database).collection(entry.collection)
    let read = 0
    let after
    for (; ;) {
        const size = limit === undefined ? batch : Math.min(batch, limit - read)
        if (size <= 0)
            return
        const filter = after === undefined ? (entry.filter || {}) : { $and: [entry.filter || {}, { _id: { $gt: after } }] }
        const docs = await collection.find(filter, { sort: { _id: 1 }, limit: size }).toArray()
        if (!docs.length)
            return
        yield docs
        read += docs.length
        after = docs[docs.length - 1]._id
        if (docs.length < size)
            return
    }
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

module.exports = { checkMongoSource, mongoClient, mongoPages, mongoHosts, mongodbOrigin }
