// Cassandra, Redis, external MongoDB servers and Elasticsearch / OpenSearch for the connectors of the Source-Connector
// (cassandraConnector, redisConnector, mongodbConnector, elasticsearchConnector, kafkaConnector: they copy the data) and for the Simple search of the Query-Engine (it searches them
// live): the checks of the configuration, the clients, the reading of the rows / keys / entries / documents. The same
// file is in the Source-Connector and the Query-Engine (utils/nosqlClients.js), with utils/sqlClients.js and
// utils/sourceOrigins.js. The drivers (cassandra-driver, ioredis, the MongoDB driver of mongoose, kafkajs) are required only
// when used.

const { hostsOf, mongoHosts, kafkaBrokers } = require("./sourceOrigins")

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

// ---- Redis

const REDIS_TYPES = ["string", "hash", "list", "set", "zset", "ReJSON-RL"]

// A source of redisConnectorConfig.sources: the errors of its configuration ([] when fine)
function checkRedisSource(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    if (!entry.connection || typeof entry.connection != "object" || !entry.connection.host)
        errors.push("connection.host is needed")
    if (!!entry.match === !!entry.stream)
        errors.push("one of match (a pattern of keys) or stream (a key) is needed")
    for (const key of ["match", "stream"])
        if (entry[key] !== undefined && !(typeof entry[key] == "string" && entry[key]))
            errors.push(`${key} must be a text`)
    if (entry.types !== undefined && !(Array.isArray(entry.types) && entry.types.length && entry.types.every(type => REDIS_TYPES.includes(type))))
        errors.push(`types must be a list of ${REDIS_TYPES.join(", ")}`)
    const db = entry.connection?.db
    if (db !== undefined && !(Number.isInteger(db) && db >= 0))
        errors.push("connection.db must be a number")
    if (entry.subscribe !== undefined && typeof entry.subscribe != "boolean")
        errors.push("subscribe must be true or false")
    if (entry.subscribe === true && !entry.stream)
        errors.push("subscribe is only for a stream (the keys of a pattern are read by the polls)")
    return errors
}

function redisClient(connection) {
    const Redis = require("ioredis")
    const { host, port, db, user, password, tls, options } = connection
    const redis = new Redis({
        host, port: port || 6379, db: db || 0,
        ...(user ? { username: user } : {}), ...(password ? { password } : {}),
        ...(tls ? { tls: tls === true ? {} : tls } : {}),
        lazyConnect: true, maxRetriesPerRequest: 1, enableOfflineQueue: false, connectTimeout: 10000,
        retryStrategy: () => null,
        ...(options || {})
    })
    redis.on("error", () => { }) // reported by the command that fails
    return redis
}

// A text of Redis: what it is in JSON (numbers, true / false / null, objects, arrays), else the text
function parsed(text, parse) {
    if (!parse || typeof text != "string")
        return text
    const trimmed = text.trim()
    if (!trimmed || !/^[-\d{["tfn]/.test(trimmed))
        return text
    try {
        const value = JSON.parse(trimmed)
        return typeof value == "string" ? text : value
    }
    catch {
        return text
    }
}

const parseOf = entry => entry.parseValues !== false

// The fields of a hash, or of a stream entry ([field, value, field, value...]): parsed
function fieldsOf(pairsOrObject, parse) {
    const fields = {}
    if (Array.isArray(pairsOrObject))
        for (let i = 0; i + 1 < pairsOrObject.length; i += 2)
            fields[pairsOrObject[i]] = parsed(pairsOrObject[i + 1], parse)
    else
        for (const [k, v] of Object.entries(pairsOrObject || {}))
            fields[k] = parsed(v, parse)
    return fields
}

// A field of the data named like one the reader adds: kept as <name>_original
function keepAside(fields, names) {
    for (const name of names)
        if (name in fields) {
            fields[name + "_original"] = fields[name]
            delete fields[name]
        }
    return fields
}

// The fields of the document of a key, by its type, with `key` and `redisType`
function keyFields(key, type, raw, parse) {
    let fields
    switch (type) {
        case "string":
        case "ReJSON-RL": {
            const value = type == "ReJSON-RL" ? parsed(raw, true) : parsed(raw, parse)
            fields = value !== null && typeof value == "object" && !Array.isArray(value) ? { ...value } : { value }
            break
        }
        case "hash":
            fields = fieldsOf(raw, parse)
            break
        case "list":
        case "set":
            fields = { values: (raw || []).map(item => parsed(item, parse)) }
            break
        case "zset": {
            const members = []
            for (let i = 0; i + 1 < (raw || []).length; i += 2)
                members.push({ member: parsed(raw[i], parse), score: Number(raw[i + 1]) })
            fields = { members }
            break
        }
        default:
            fields = {}
    }
    return { ...keepAside(fields, ["key", "redisType"]), key, redisType: type }
}

// The fields of the document of a stream entry, with `streamId`
const entryFields = (id, pairs, parse) => ({ ...keepAside(fieldsOf(pairs, parse), ["streamId"]), streamId: id })

// The keys of a pattern, in pages of about `batch` keys (SCAN, never KEYS): their types, then their values, in one
// pipeline each. Each page: [{ key, fields }] (keyFields). Streams, and the types not in `types`, are left out.
async function* redisKeyPages(redis, { match, batch, types = REDIS_TYPES, parse = true }) {
    let cursor = "0"
    const seen = new Set()
    do {
        const [next, keys] = await redis.scan(cursor, "MATCH", match, "COUNT", batch)
        cursor = next
        const fresh = keys.filter(key => !seen.has(key)) // SCAN may return a key twice
        fresh.forEach(key => seen.add(key))
        if (!fresh.length)
            continue
        const kinds = (await redis.pipeline(fresh.map(key => ["type", key])).exec()).map(([error, type]) => error ? "none" : type)
        const picked = fresh.map((key, i) => ({ key, type: kinds[i] })).filter(k => types.includes(k.type))
        const reads = picked.map(({ key, type }) => ({
            string: ["get", key], hash: ["hgetall", key], list: ["lrange", key, 0, -1], set: ["smembers", key],
            zset: ["zrange", key, 0, -1, "WITHSCORES"], "ReJSON-RL": ["call", "JSON.GET", key]
        })[type])
        const values = reads.length ? await redis.pipeline(reads).exec() : []
        const page = []
        picked.forEach(({ key, type }, i) => {
            const [error, raw] = values[i]
            if (!error) // deleted meanwhile, or a module missing: left out
                page.push({ key, fields: keyFields(key, type, raw, parse) })
        })
        yield page
    } while (cursor !== "0")
}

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

// ---- Elasticsearch / OpenSearch (their REST API, with the HTTP client of the suite: no driver)

const SEARCH_FIELD = /^[A-Za-z_@][A-Za-z0-9_@.-]*$/

// An index of elasticsearchConnectorConfig.indices: the errors of its configuration ([] when fine)
function checkSearchIndex(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    let url
    try {
        url = new URL(entry.connection?.url)
    }
    catch { }
    if (!url || !["http:", "https:"].includes(url.protocol))
        errors.push("connection.url is needed (http://host:9200 or https://...)")
    if (!(typeof entry.index == "string" && entry.index && !/[\s/?#]/.test(entry.index)))
        errors.push("index is needed (a name, a pattern logs-*, or several separated by commas)")
    if (entry.client !== undefined && !["elasticsearch", "opensearch"].includes(entry.client))
        errors.push("client must be elasticsearch or opensearch")
    if (entry.query !== undefined && (entry.query === null || typeof entry.query != "object" || Array.isArray(entry.query)))
        errors.push("query must be an object (a query of the Query DSL)")
    if (entry.incrementalField !== undefined && !(typeof entry.incrementalField == "string" && SEARCH_FIELD.test(entry.incrementalField)))
        errors.push(`incrementalField must be a field: ${JSON.stringify(entry.incrementalField)}`)
    if (entry.startValue !== undefined && !entry.incrementalField)
        errors.push("startValue needs incrementalField")
    return errors
}

// The url of a path of the index: the patterns (*) and the lists (,) kept
function searchUrl(entry, path) {
    const base = entry.connection.url.replace(/\/+$/, "")
    const index = entry.index.split(",").map(part => encodeURIComponent(part.trim()).replace(/%2A/g, "*")).join(",")
    return path.startsWith("/_search/scroll") ? base + path : `${base}/${index}${path}`
}

// The headers of the requests: basic (user / password), apiKey (Elasticsearch: "ApiKey <base64>"), and connection.headers
function searchHeaders(connection) {
    const headers = { "Content-Type": "application/json", ...(connection.headers || {}) }
    if (connection.apiKey)
        headers.Authorization = "ApiKey " + connection.apiKey
    else if (connection.user)
        headers.Authorization = "Basic " + Buffer.from(`${connection.user}:${connection.password || ""}`).toString("base64")
    return headers
}

async function searchPost(entry, path, body, timeout) {
    const httpClient = require("./httpClient")
    const response = await httpClient.post(searchUrl(entry, path), body, { headers: searchHeaders(entry.connection), ...(timeout ? { timeout } : {}) })
    return response.data
}

// The query of the source (match_all without one) with other conditions
const searchQuery = (entry, ...conditions) => conditions.length
    ? { bool: { filter: [entry.query || { match_all: {} }, ...conditions] } }
    : (entry.query || { match_all: {} })

// The hits of a query, page by page (scroll: every hit once, whatever the shards); the scroll closed at the end
async function* searchScrollPages(entry, size, { query = searchQuery(entry), timeout, limit } = {}) {
    let answer = await searchPost(entry, "/_search?scroll=2m", { size, query, sort: ["_doc"] }, timeout)
    let scrollId = answer._scroll_id
    let read = 0
    try {
        for (; ;) {
            let hits = answer.hits?.hits || []
            if (limit !== undefined)
                hits = hits.slice(0, Math.max(0, limit - read))
            if (!hits.length)
                return
            yield hits
            read += hits.length
            if (limit !== undefined && read >= limit)
                return
            answer = await searchPost(entry, "/_search/scroll", { scroll: "2m", scroll_id: scrollId }, timeout)
            scrollId = answer._scroll_id || scrollId
        }
    }
    finally {
        if (scrollId) {
            const httpClient = require("./httpClient")
            await httpClient.delete(searchUrl(entry, "/_search/scroll"), { headers: searchHeaders(entry.connection), data: { scroll_id: scrollId }, ...(timeout ? { timeout } : {}) }).catch(() => { })
        }
    }
}

// The fields of the document of a hit: its _source, and the index it comes from (esIndex)
const hitFields = hit => ({ ...(hit._source || {}), esIndex: hit._index })

// ---- Kafka (kafkajs): the messages of a topic
//
// format  json (default): a JSON object -> its fields, any other value (or a text that is not JSON) -> `value`
//         text: `value`, the text of the message
//         debezium: the change events of Debezium (with or without the schema: { schema, payload }): c / r / u ->
//         the row after the change, d -> the row deleted, t -> the table truncated; the tombstones are skipped
// mode    append (default for json / text): every message a document
//         upsert: one document per key (the key of the message), the latest; a message without value (tombstone)
//         deletes it. The Debezium events are always by key (a table without primary key: appended)

const KAFKA_TOPIC = /^[A-Za-z0-9._-]{1,249}$/
const KAFKA_FORMATS = ["json", "text", "debezium"]
const KAFKA_MODES = ["append", "upsert"]
const KAFKA_SASL = ["plain", "scram-sha-256", "scram-sha-512"]

function checkKafkaTopic(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    if (!kafkaBrokers(entry.connection).length)
        errors.push("connection.brokers is needed (host:port, a list or separated by commas)")
    if (!(typeof entry.topic == "string" && KAFKA_TOPIC.test(entry.topic)))
        errors.push("topic is needed (letters, digits, . _ -)")
    if (entry.format !== undefined && !KAFKA_FORMATS.includes(entry.format))
        errors.push(`format must be ${KAFKA_FORMATS.join(" / ")}`)
    if (entry.mode !== undefined && !KAFKA_MODES.includes(entry.mode))
        errors.push(`mode must be ${KAFKA_MODES.join(" / ")}`)
    if (entry.groupId !== undefined && !(typeof entry.groupId == "string" && entry.groupId))
        errors.push("groupId must be a text")
    const sasl = entry.connection?.sasl
    if (sasl !== undefined && !(sasl && typeof sasl == "object" && KAFKA_SASL.includes(String(sasl.mechanism).toLowerCase()) && sasl.username))
        errors.push(`connection.sasl needs mechanism (${KAFKA_SASL.join(" / ")}), username and password`)
    return errors
}

// connection: { brokers, ssl (true or the options of tls.connect), sasl: { mechanism, username, password },
// connectionTimeout, requestTimeout, options (more options of kafkajs) }. logCreator: the logs of kafkajs (none without)
function kafkaClient(connection, { clientId = "query-engine-suite", logCreator } = {}) {
    const { Kafka, logLevel } = require("kafkajs")
    const { ssl, sasl, connectionTimeout, requestTimeout, options } = connection
    return new Kafka({
        clientId,
        brokers: kafkaBrokers(connection),
        ...(ssl ? { ssl: ssl === true ? true : ssl } : {}),
        ...(sasl ? { sasl: { ...sasl, mechanism: String(sasl.mechanism).toLowerCase() } } : {}),
        connectionTimeout: connectionTimeout || 10000,
        requestTimeout: requestTimeout || 30000,
        ...(logCreator ? { logLevel: logLevel.WARN, logCreator } : { logLevel: logLevel.NOTHING }),
        ...(options || {})
    })
}

const kafkaText = data => data === null || data === undefined ? null : Buffer.isBuffer(data) ? data.toString("utf8") : String(data)
function kafkaJson(text) {
    try {
        return JSON.parse(text)
    }
    catch {
        return undefined
    }
}
const isObject = value => value !== null && typeof value == "object" && !Array.isArray(value)
// the JSON converter with schemas: { schema, payload }
const unwrap = value => isObject(value) && "schema" in value && "payload" in value ? value.payload : value

// The key of a message as a text (the sourceId of its document): a JSON object of one field (Debezium: the primary
// key) -> that value, of more fields -> their JSON (sorted), anything else its text. null: no key
function kafkaKey(data) {
    const text = kafkaText(data)
    if (text === null)
        return null
    let value = kafkaJson(text)
    if (value === undefined)
        return text
    value = unwrap(value)
    if (isObject(value)) {
        const names = Object.keys(value).sort()
        if (names.length != 1)
            return JSON.stringify(Object.fromEntries(names.map(name => [name, value[name]])))
        value = value[names[0]]
    }
    return typeof value == "string" ? value : JSON.stringify(value)
}

// The fields of a message with kafkaKey, kafkaPartition, kafkaOffset, kafkaTimestamp (Debezium: debeziumOp,
// debeziumTable); a field of the message with one of these names is kept as <name>_original
function withMeta(fields, meta) {
    const copy = { ...fields }
    for (const name of Object.keys(meta))
        if (name in copy) {
            copy[name + "_original"] = copy[name]
            delete copy[name]
        }
    return { ...copy, ...meta }
}

// What a message means: { action, key, fields }
//   append   a new document (sourceId partition:offset)        upsert   the document of `key`, replaced
//   delete   the document of `key` removed                       truncate everything of the topic removed
//   skip     nothing (a tombstone, an event that is not of Debezium)
function kafkaRecord(message, partition, entry = {}) {
    const key = kafkaKey(message.key)
    const text = kafkaText(message.value)
    const timestamp = Number(message.timestamp)
    const meta = {
        kafkaKey: key, kafkaPartition: partition, kafkaOffset: Number(message.offset),
        ...(Number.isFinite(timestamp) ? { kafkaTimestamp: new Date(timestamp) } : {})
    }
    if (entry.format == "debezium") {
        const event = text === null ? undefined : unwrap(kafkaJson(text))
        if (!isObject(event) || typeof event.op != "string")
            return { action: "skip", key }
        if (event.op == "t")
            return { action: "truncate", key }
        const source = isObject(event.source) ? event.source : {}
        const table = [source.db, source.schema, source.table].filter(part => typeof part == "string" && part).join(".")
        const row = event.op == "d" ? event.before : event.after
        const fields = withMeta(isObject(row) ? row : {}, { ...meta, debeziumOp: event.op, ...(table ? { debeziumTable: table } : {}) })
        if (event.op == "d")
            return key === null ? { action: "skip", key, fields } : { action: "delete", key, fields }
        if (!["c", "r", "u"].includes(event.op))
            return { action: "skip", key }
        return { action: key === null ? "append" : "upsert", key, fields }
    }
    const upsert = entry.mode == "upsert" && key !== null
    if (text === null)
        return upsert ? { action: "delete", key } : { action: "skip", key }
    let fields
    if (entry.format == "text")
        fields = { value: text }
    else {
        const value = kafkaJson(text)
        fields = isObject(value) ? value : { value: value === undefined ? text : value }
    }
    return { action: upsert ? "upsert" : "append", key, fields: withMeta(fields, meta) }
}

// The sourceId of the document of a message
const kafkaSourceId = (record, partition, offset) => record.action == "append" ? `${partition}:${offset}` : record.key

// The latest `perPartition` messages of every partition of a topic: onMessage(message, partition) for each one (false:
// stop). A consumer of a group of its own (nothing committed: the topic is only read). At most `timeout` ms: then
// complete false, with what was read. older: a partition has older messages, not read. A topic without messages: no
// consumer at all.
async function kafkaLatestMessages(kafka, topic, perPartition, onMessage, { timeout = 30000, groupId } = {}) {
    const admin = kafka.admin()
    await admin.connect()
    let offsets
    try {
        offsets = await admin.fetchTopicOffsets(topic)
    }
    finally {
        await admin.disconnect().catch(() => { })
    }
    const targets = new Map()
    let older = false
    for (const { partition, low, high } of offsets) {
        const last = Number(high) - 1
        const from = Math.max(Number(low), last + 1 - perPartition)
        older ||= from > Number(low)
        if (last >= Number(low))
            targets.set(partition, { from, last })
    }
    if (!targets.size)
        return { complete: true, older }
    const consumer = kafka.consumer({ groupId: groupId || `query-engine-search-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`, allowAutoTopicCreation: false })
    let finish, fail
    const done = new Promise((resolve, reject) => { finish = resolve; fail = reject })
    const pending = new Set(targets.keys())
    let stopped = false
    // the time counts from here: a broker that does not answer ends the reading too
    const timer = setTimeout(() => finish({ complete: false, older }), timeout)
    try {
        const startup = (async () => {
            await consumer.connect()
            consumer.on(consumer.events.CRASH, event => fail(event.payload?.error || new Error("Kafka consumer crashed")))
            await consumer.subscribe({ topics: [topic], fromBeginning: false })
            await consumer.run({
                autoCommit: false,
                eachBatch: async ({ batch }) => {
                    const target = targets.get(batch.partition)
                    if (stopped || !target || !pending.has(batch.partition))
                        return
                    for (const message of batch.messages) {
                        const offset = Number(message.offset)
                        if (offset < target.from || offset > target.last)
                            continue
                        if (onMessage(message, batch.partition) === false) {
                            stopped = true
                            return finish({ complete: true, older })
                        }
                    }
                    const lastOffset = Number(typeof batch.lastOffset == "function" ? batch.lastOffset() : batch.messages.at(-1)?.offset)
                    if (lastOffset >= target.last)
                        pending.delete(batch.partition)
                    if (!pending.size)
                        finish({ complete: true, older })
                }
            })
            for (const [partition, { from }] of targets)
                consumer.seek({ topic, partition, offset: String(from) })
        })()
        startup.catch(fail)
        return await done
    }
    finally {
        stopped = true
        clearTimeout(timer)
        await consumer.disconnect().catch(() => { })
    }
}

module.exports = {
    checkKafkaTopic, kafkaClient, kafkaKey, kafkaRecord, kafkaSourceId, kafkaLatestMessages,
    checkSearchIndex, searchUrl, searchHeaders, searchPost, searchQuery, searchScrollPages, hitFields,
    checkMongoSource, mongoClient, mongoPages,
    idColumnsOf, checkCassandraTable, cassandraCql, cassandraClient, rowFields, cassandraPages,
    REDIS_TYPES, checkRedisSource, redisClient, parsed, parseOf, fieldsOf, keyFields, entryFields, redisKeyPages
}
