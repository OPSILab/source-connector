// Plugin redis: the client of Redis - the checks of the configuration, the connection, the reading of what it
// holds, the origin of its documents. Used by its connector (connector.js, Source-Connector) and by its Simple search
// (search.js, Query-Engine). Its driver is required only when used.

const { connectionOf } = require("../../utils/sourceOrigins")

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

function redisOrigin(entry) {
    const connection = connectionOf(entry)
    if (typeof connection.host != "string" || !connection.host)
        return undefined
    const where = entry.stream ? "stream/" + entry.stream : "keys/" + entry.match
    return `redis://${connection.host}:${connection.port || 6379}/${connection.db || 0}/${where}`
}

module.exports = { REDIS_TYPES, checkRedisSource, redisClient, parsed, parseOf, fieldsOf, keyFields, entryFields, redisKeyPages, redisOrigin }
