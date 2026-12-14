// The redisConnector: the keys and the streams of Redis servers, read every redisConnectorConfig.pollInterval ms into
// the "redis" collection (config.collections.redis). Enabled by sourceConnectors.redisConnector. With ioredis.
//
//   redisConnectorConfig.sources: [
//     { name: "Sensors", connection: { host, port, db, user, password, tls, options }, match: "sensor:*" },
//     { name: "Readings", connection: { ... }, stream: "readings" },
//     { name: "Live readings", connection: { ... }, stream: "live", subscribe: true }
//   ]
//   redisConnectorConfig.retryInterval: ms before following again a stream whose server did not answer (a minute)
//
// match: the keys matching the pattern (SCAN, never KEYS), one document each, read again at every poll: what was
// stored for the pattern is replaced (keys deleted in Redis disappear here too). The document of a key:
//   string        its value: the fields of a JSON object at the top level, anything else in `value`
//   hash          its fields at the top level
//   list / set    `values`: the elements
//   zset          `members`: [{ member, score }], by score
//   ReJSON-RL     (RedisJSON) as a string with a JSON value
// plus `key` (the key; a field named key is kept as key_original) and `redisType`; sourceId = the key. Streams are
// skipped here: they have their own entries (below). types: only these types (e.g. ["hash"]).
//
// stream: the entries of a stream, one document each (its fields, `streamId`), sourceId = the id of the entry. Only
// the new entries at each poll, after the last id read (kept in the incrementalstate collection, _id = source).
// subscribe: true (streams only): not polled, a connection of its own waits for the new entries (XREAD BLOCK) and
// stores them as they arrive, from the same position (the first time: the whole stream).
//
// The values are text in Redis: parseValues (default true) reads those that are JSON numbers, true / false / null,
// objects or arrays ("21.5" -> 21.5, "007" stays text); false: everything as text.
// source: redis://host:port/db/keys/<match> or redis://host:port/db/stream/<key>, never the user or the password.
// Not for Redis Cluster (one node only).

const logger = require("percocologger")
const config = require("../config")
const { storeRecords } = require("../utils/sourceRecords")
const { createCollector } = require("../utils/entriesStore")
const { documentOf, replaceByPages, removeIds, schedule, poller, writes } = require("../utils/rowDocuments")
const { redisOrigin: originOf } = require("../utils/sourceOrigins")
const { REDIS_TYPES, checkRedisSource: checkSource, redisClient, parsed, parseOf, keyFields, entryFields, redisKeyPages } = require("../utils/nosqlClients")
const IncrementalState = require("../api/models/IncrementalState")

const CONNECTOR = "redis"
const DEFAULT_BATCH = 500
const MAX_BATCH = 10000

function batchOf(entry) {
    const size = Number(entry.batchSize ?? config.redisConnectorConfig?.batchSize ?? DEFAULT_BATCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_BATCH) : DEFAULT_BATCH
}

// ---- the polls (the reading of the keys and of the entries: utils/nosqlClients.js, shared with the Query-Engine)

// The documents of the keys of a pattern, page by page
async function* keyPages(redis, entry, origin) {
    const datePolled = new Date()
    for await (const page of redisKeyPages(redis, { match: entry.match, batch: batchOf(entry), types: entry.types || REDIS_TYPES, parse: parseOf(entry) }))
        yield page.map(({ key, fields }) => documentOf(fields, origin, key, datePolled))
}

// The keys of a pattern: what was stored for it replaced
async function readKeys(redis, entry, origin) {
    return replaceByPages(origin, CONNECTOR, keyPages(redis, entry, origin), entry.name)
}

// The new entries of a stream, after the last id read; the position saved after every page
async function readStream(redis, entry, origin) {
    const batch = batchOf(entry)
    const parse = parseOf(entry)
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    const state = await IncrementalState.collection.findOne({ _id: origin })
    let after = state?.redisLastId
    let count = 0
    for (; ;) {
        // "(" + id: after that id (exclusive ranges, Redis 6.2 and later)
        const entries = await redis.xrange(entry.stream, after ? "(" + after : "-", "+", "COUNT", batch)
        if (!entries.length)
            break
        const docs = entries.map(([id, pairs]) => documentOf(entryFields(id, pairs, parse), origin, id, datePolled))
        // an entry stored before a failure, read again: its copy replaced
        await removeIds(CONNECTOR, origin, entries.map(([id]) => id))
        await storeRecords(docs, origin, { connector: CONNECTOR, collector, logName: entry.name })
        await collector.flush()
        after = entries[entries.length - 1][0]
        await IncrementalState.collection.updateOne({ _id: origin }, { $set: { redisLastId: after, redisPolled: new Date() } }, { upsert: true })
        count += docs.length
        if (entries.length < batch)
            break
    }
    logger.info(`${entry.name}: ${count} new entries (${origin})`)
    return count
}

// ---- subscribe: the new entries of a stream as they arrive

const BLOCK_MS = 5000
const followers = new Map() // origin -> { redis, timer, stopped }
const retryIntervalOf = () => Number(config.redisConnectorConfig?.retryInterval) > 0 ? Number(config.redisConnectorConfig.retryInterval) : 60000

async function followStream(entry, origin = originOf(entry)) {
    const follower = followers.get(origin) || { stopped: false }
    followers.set(origin, follower)
    let redis
    try {
        redis = createClient(entry.connection)
        follower.redis = redis
        await redis.connect()
        const batch = batchOf(entry)
        const parse = parseOf(entry)
        const state = await IncrementalState.collection.findOne({ _id: origin })
        let after = state?.redisLastId || "0"
        logger.info(`Redis source ${entry.name}: following its stream (${origin})`)
        while (!follower.stopped) {
            const answer = await redis.xread("COUNT", batch, "BLOCK", BLOCK_MS, "STREAMS", entry.stream, after)
            const entries = answer?.[0]?.[1] || []
            if (!entries.length)
                continue
            const datePolled = new Date()
            const collector = createCollector(origin, CONNECTOR)
            const docs = entries.map(([id, pairs]) => documentOf(entryFields(id, pairs, parse), origin, id, datePolled))
            await removeIds(CONNECTOR, origin, entries.map(([id]) => id))
            await storeRecords(docs, origin, { connector: CONNECTOR, collector, logName: entry.name })
            await collector.flush()
            after = entries[entries.length - 1][0]
            await IncrementalState.collection.updateOne({ _id: origin }, { $set: { redisLastId: after, redisPolled: new Date() } }, { upsert: true })
            logger.debug(`${entry.name}: ${docs.length} new entries (${origin})`)
        }
    }
    catch (error) {
        if (follower.stopped)
            return
        const interval = retryIntervalOf()
        logger.error(`Redis source ${entry.name} (${origin}): ${error?.message || error}, following again in ${Math.round(interval / 1000)} s`)
        follower.timer = setTimeout(() => {
            if (!follower.stopped)
                followStream(entry, origin)
        }, interval)
        follower.timer.unref?.()
    }
    finally {
        redis?.disconnect()
    }
}

// The streams with subscribe: followed (each one once)
function subscribeSources(sources = config.redisConnectorConfig?.sources) {
    for (const entry of (Array.isArray(sources) ? sources : []).filter(entry => entry?.subscribe === true)) {
        const name = entry.name || entry.stream
        const errors = checkSource(entry)
        if (errors.length) {
            logger.error(`Redis source ${name}: not followed, ${errors.join("; ")}`)
            continue
        }
        if (!writes(CONNECTOR)()) {
            logger.warn(`Redis source ${name}: its collection is written neither to MongoDB nor to PostgreSQL, not followed`)
            continue
        }
        const origin = originOf(entry)
        if (followers.has(origin)) {
            logger.error(`Redis source ${name}: ${origin} is followed already`)
            continue
        }
        followers.set(origin, { stopped: false })
        followStream({ ...entry, name }, origin)
    }
}

// The streams no longer followed
function stop() {
    for (const follower of followers.values()) {
        follower.stopped = true
        clearTimeout(follower.timer)
        follower.redis?.disconnect()
    }
    followers.clear()
}

async function pollSource(entry, origin = originOf(entry)) {
    const redis = createClient(entry.connection)
    try {
        await redis.connect()
        return entry.stream ? await readStream(redis, entry, origin) : await readKeys(redis, entry, origin)
    }
    finally {
        redis.disconnect()
    }
}

const pollSources = poller("Redis source", {
    check: checkSource,
    originOf,
    enabled: writes(CONNECTOR),
    poll: entry => pollSource({ ...entry, name: entry.name || entry.match || entry.stream }, originOf(entry))
})
// The polls: the sources without subscribe
const pollRedis = (sources = config.redisConnectorConfig?.sources) => pollSources((Array.isArray(sources) ? sources : []).filter(entry => entry?.subscribe !== true))

// Started by index.js when sourceConnectors.redisConnector is on
function start() {
    subscribeSources()
    return schedule(pollRedis, config.redisConnectorConfig?.pollInterval)
}

let createClient = redisClient
// tests: another client (none: the real one again)
const setClientFactory = (factory = redisClient) => { createClient = factory }

module.exports = { pollRedis, pollSource, subscribeSources, stop, start, checkSource, originOf, keyFields, parsed, setClientFactory }
