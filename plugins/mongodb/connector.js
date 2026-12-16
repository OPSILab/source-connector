// The mongodbConnector: the documents of collections of other MongoDB servers (of another body, another project),
// read every mongodbConnectorConfig.pollInterval ms into the "mongodb" collection (config.collections.mongodb).
// Enabled by sourceConnectors.mongodbConnector. With the MongoDB driver of mongoose.
//
//   mongodbConnectorConfig.sources: [{
//     name: "Events",
//     connection: { uri: "mongodb://reader:...@db.example.org:27017/?authSource=admin" }
//                 (or { host, port, user, password, authSource, tls, options }),
//     database: "city", collection: "events",
//     filter: { status: "published" },     // optional: a MongoDB query (reading operators only)
//     incrementalField: "updatedAt",       // optional: only the new documents at each poll (below)
//     startValue: new Date("2026-01-01"),  // optional, with incrementalField: the first poll from this value
//     idField: "_id",                      // the sourceId of the documents (default _id)
//     subscribe: false,                    // true: the changes as they happen (change streams), no polls (below)
//     batchSize: 1000
//   }]
//   mongodbConnectorConfig.retryInterval: ms before following again a subscription that stopped (default a minute)
//
// Every document (utils/rowDocuments.js): the fields as they are (ObjectId, Decimal128 their text, binary data
// base64), sourceId the idField (an ObjectId as text), `_id` of the source kept as _id_original when idField is
// another field; source: mongodb://host:port/database/collection, never the user or the password.
//
// Without incrementalField every poll reads the whole collection (its filter), page by page in the order of _id, and
// replaces what was stored for it. With incrementalField (a date of the last change, or a growing field such as _id)
// only the documents with a greater value, in its order; a page ends with all the documents of its last value. A
// document read again (its updatedAt changed) replaces its copy (by idField). The position is kept in the
// incrementalstate collection (_id = source). Documents without the field are not read.
// Only reads (find). Use a user that can only read.
//
// subscribe: true (a replica set or a sharded cluster: change streams; the user needs the changeStream and find
// actions, the read role has them): not polled. The first time the collection is read as above (whole, or from the
// incrementalField position), then every change is applied as it happens: an insert / update / replace -> the
// document (all of it, read again), a delete -> removed, the collection dropped or renamed -> everything removed and
// read again. With a filter a changed document that no longer matches is removed. The position (the resume token) is
// kept in incrementalstate: a restart goes on from there, or reads everything again when MongoDB no longer has that
// point of its oplog. With subscribe idField must be _id (a delete only says the _id).

const logger = require("percocologger")
const config = require("../../config")
const { storeRecords, clearOrigin } = require("../../utils/sourceRecords")
const { createCollector } = require("../../utils/entriesStore")
const { documentOf, replaceByPages, removeIds, schedule, poller, writes } = require("../../utils/rowDocuments")
const { mongodbOrigin: originOf } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { checkMongoSource: checkSource, mongoClient, mongoPages } = require("./client")
const IncrementalState = require("../../api/models/IncrementalState")

const CONNECTOR = "mongodb"
const DEFAULT_BATCH = 1000
const MAX_BATCH = 10000

function batchOf(entry) {
    const size = Number(entry.batchSize ?? config.mongodbConnectorConfig?.batchSize ?? DEFAULT_BATCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_BATCH) : DEFAULT_BATCH
}

// The value of a field (a.b.c)
const valueAt = (doc, path) => path.split(".").reduce((value, key) => value == null ? undefined : value[key], doc)

function sameValue(a, b) {
    if (a instanceof Date && b instanceof Date)
        return a.getTime() === b.getTime()
    if (a && typeof a.equals == "function")
        return a.equals(b)
    return a === b
}

function toDocument(doc, entry, origin, datePolled) {
    const idField = entry.idField || "_id"
    const { _id, ...fields } = doc
    if (idField != "_id" && _id !== undefined)
        fields._id_original = _id
    return documentOf(fields, origin, valueAt(doc, idField), datePolled)
}

// ---- the polls

// The whole collection: what was stored for it replaced, page by page (in the order of _id)
async function readAll(client, entry, origin) {
    const datePolled = new Date()
    async function* pages() {
        for await (const docs of mongoPages(client, entry, batchOf(entry)))
            yield docs.map(doc => toDocument(doc, entry, origin, datePolled))
    }
    return replaceByPages(origin, CONNECTOR, pages(), entry.name)
}

// Only the documents after the last value read; the position saved after every page
async function readNew(client, entry, origin) {
    const collection = client.db(entry.database).collection(entry.collection)
    const field = entry.incrementalField
    const batch = batchOf(entry)
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    const state = await IncrementalState.collection.findOne({ _id: origin })
    let last = state?.mongoLastValue
    let first = last === undefined || last === null
    let count = 0
    const filterWith = condition => ({ $and: [entry.filter || {}, condition] })
    for (; ;) {
        const condition = !first ? { [field]: { $gt: last } }
            : entry.startValue !== undefined ? { [field]: { $gte: entry.startValue } }
                : { [field]: { $exists: true, $ne: null } }
        let docs = await collection.find(filterWith(condition), { sort: { [field]: 1, _id: 1 }, limit: batch }).toArray()
        if (!docs.length)
            break
        const full = docs.length === batch
        const lastValue = valueAt(docs[docs.length - 1], field)
        if (full) {
            // the page may have cut the documents of its last value: all of them
            const ties = await collection.find(filterWith({ [field]: lastValue }), { sort: { _id: 1 } }).toArray()
            docs = docs.filter(doc => !sameValue(valueAt(doc, field), lastValue)).concat(ties)
        }
        const records = docs.map(doc => toDocument(doc, entry, origin, datePolled))
        await removeIds(CONNECTOR, origin, records.map(record => record.sourceId).filter(id => id !== undefined))
        await storeRecords(records, origin, { connector: CONNECTOR, collector, logName: entry.name })
        await collector.flush()
        // kept as it is (an ObjectId stays an ObjectId): the next query compares with the same type
        await IncrementalState.collection.updateOne({ _id: origin }, { $set: { mongoLastValue: lastValue, mongoPolled: new Date() } }, { upsert: true })
        count += records.length
        last = lastValue
        first = false
        if (!full)
            break
    }
    logger.info(`${entry.name}: ${count} new documents (${origin})`)
    return count
}

async function pollSource(entry, origin = originOf(entry)) {
    const client = createClient(entry.connection)
    try {
        await client.connect()
        return entry.incrementalField ? await readNew(client, entry, origin) : await readAll(client, entry, origin)
    }
    finally {
        await client.close().catch(() => { })
    }
}

// ---- subscribe: change streams

const OPERATIONS = ["insert", "update", "replace", "delete", "drop", "rename", "dropDatabase", "invalidate"]
// MongoDB no longer has the point of the resume token, or the token is not valid: read everything again
const LOST = new Set([260, 280, 286, 50811])
const subscriptions = new Map() // origin -> { stream, client, timer, stopped }

const retryIntervalOf = () => Number(config.mongodbConnectorConfig?.retryInterval) > 0 ? Number(config.mongodbConnectorConfig.retryInterval) : 60000

// The documents of the changes, by _id: the latest change of each one counts; with a filter, only those that match
async function applyChanges(collection, entry, origin, changes) {
    const latest = new Map() // _id as text -> document, or null: removed
    for (const change of changes) {
        const id = change.documentKey?._id
        if (id === undefined)
            continue
        const key = plainValue(id)
        latest.delete(key)
        latest.set(key, change.operationType == "delete" ? null : change.fullDocument || null)
    }
    if (entry.filter) {
        const ids = [...latest.values()].filter(Boolean).map(doc => doc._id)
        const matching = new Set((await collection.find({ $and: [{ _id: { $in: ids } }, entry.filter] }, { projection: { _id: 1 } }).toArray()).map(doc => plainValue(doc._id)))
        for (const [key, doc] of latest)
            if (doc && !matching.has(key))
                latest.set(key, null)
    }
    if (!latest.size)
        return { stored: 0, removed: 0 }
    const datePolled = new Date()
    const records = [...latest.values()].filter(Boolean).map(doc => toDocument(doc, entry, origin, datePolled))
    await removeIds(CONNECTOR, origin, [...latest.keys()])
    if (records.length) {
        const collector = createCollector(origin, CONNECTOR)
        await storeRecords(records, origin, { connector: CONNECTOR, collector, logName: entry.name })
        await collector.flush()
    }
    return { stored: records.length, removed: latest.size - records.length }
}

const saveToken = (origin, token) => IncrementalState.collection.updateOne({ _id: origin }, { $set: { mongoResumeToken: token, mongoSubscribed: new Date() } }, { upsert: true })

// Follows a source: from its resume token, else everything read first (the changes during the reading are applied
// after it: the stream starts at the point taken before it)
async function subscribeSource(entry, origin = originOf(entry)) {
    const subscription = subscriptions.get(origin) || { stopped: false }
    subscriptions.set(origin, subscription)
    let client, stream
    try {
        client = createClient(entry.connection)
        subscription.client = client
        await client.connect()
        const collection = client.db(entry.database).collection(entry.collection)
        const state = await IncrementalState.collection.findOne({ _id: origin })
        const pipeline = [{ $match: { operationType: { $in: OPERATIONS } } }]
        let start
        if (state?.mongoResumeToken)
            start = { resumeAfter: state.mongoResumeToken }
        else {
            // the point of now (a change already there is in the reading below too), then the reading
            const probe = collection.watch(pipeline, { maxAwaitTimeMS: 100 })
            try {
                await probe.tryNext()
                start = probe.resumeToken ? { resumeAfter: probe.resumeToken } : {}
            }
            finally {
                await probe.close().catch(() => { })
            }
            await (entry.incrementalField ? readNew(client, entry, origin) : readAll(client, entry, origin))
        }
        stream = collection.watch(pipeline, { fullDocument: "updateLookup", maxAwaitTimeMS: 1000, ...start })
        subscription.stream = stream
        logger.info(`MongoDB source ${entry.name}: following its changes (${origin})`)
        const batch = batchOf(entry)
        while (!subscription.stopped) {
            const first = await stream.next()
            const changes = [first]
            while (changes.length < batch && !subscription.stopped) {
                const next = await stream.tryNext()
                if (!next)
                    break
                changes.push(next)
            }
            const end = changes.findIndex(change => ["drop", "rename", "dropDatabase", "invalidate"].includes(change.operationType))
            const { stored, removed } = await applyChanges(collection, entry, origin, end < 0 ? changes : changes.slice(0, end))
            logger.debug(`${entry.name}: ${stored} documents changed, ${removed} removed (${origin})`)
            if (end >= 0) {
                // the collection is gone (or renamed): its documents removed, read again from the start
                await clearOrigin(origin, CONNECTOR)
                await IncrementalState.collection.deleteOne({ _id: origin })
                throw Object.assign(new Error(`the collection was ${changes[end].operationType == "rename" ? "renamed" : "dropped"}`), { restart: true })
            }
            await saveToken(origin, stream.resumeToken)
        }
    }
    catch (error) {
        if (subscription.stopped)
            return
        if (LOST.has(error?.code)) {
            await IncrementalState.collection.updateOne({ _id: origin }, { $unset: { mongoResumeToken: "" } }).catch(() => { })
            logger.warn(`MongoDB source ${entry.name}: its position is no longer in the oplog, read again from the start (${origin})`)
        }
        const interval = error?.restart ? 0 : retryIntervalOf()
        logger.error(`MongoDB source ${entry.name} (${origin}): ${error?.message || error}, following again in ${Math.round(interval / 1000)} s`)
        subscription.timer = setTimeout(() => {
            if (!subscription.stopped)
                subscribeSource(entry, origin)
        }, interval)
        subscription.timer.unref?.()
    }
    finally {
        await stream?.close().catch(() => { })
        await client?.close().catch(() => { })
    }
}

// The sources with subscribe: followed (each one once)
async function subscribeSources(sources = config.mongodbConnectorConfig?.sources) {
    for (const entry of (Array.isArray(sources) ? sources : []).filter(entry => entry?.subscribe === true)) {
        const name = entry.name || `${entry.database}.${entry.collection}`
        const errors = checkSource(entry)
        if (errors.length) {
            logger.error(`MongoDB source ${name}: not followed, ${errors.join("; ")}`)
            continue
        }
        if (!writes(CONNECTOR)()) {
            logger.warn(`MongoDB source ${name}: its collection is written neither to MongoDB nor to PostgreSQL, not followed`)
            continue
        }
        const origin = originOf(entry)
        if (subscriptions.has(origin)) {
            logger.error(`MongoDB source ${name}: ${origin} is followed already`)
            continue
        }
        subscriptions.set(origin, { stopped: false })
        subscribeSource({ ...entry, name }, origin)
    }
}

// The subscriptions stopped
async function stop() {
    const all = [...subscriptions.values()]
    subscriptions.clear()
    for (const subscription of all) {
        subscription.stopped = true
        clearTimeout(subscription.timer)
        await subscription.stream?.close().catch(() => { })
        await subscription.client?.close().catch(() => { })
    }
}

const pollSources = poller("MongoDB source", {
    check: checkSource,
    originOf,
    enabled: writes(CONNECTOR),
    poll: entry => pollSource({ ...entry, name: entry.name || `${entry.database}.${entry.collection}` }, originOf(entry))
})
// The polls: the sources without subscribe
const pollMongodb = (sources = config.mongodbConnectorConfig?.sources) => pollSources((Array.isArray(sources) ? sources : []).filter(entry => entry?.subscribe !== true))

// Started by index.js when sourceConnectors.mongodbConnector is on
function start() {
    subscribeSources()
    return schedule(pollMongodb, config.mongodbConnectorConfig?.pollInterval)
}

let createClient = mongoClient
// tests: another client (none: the real one again)
const setClientFactory = (factory = mongoClient) => { createClient = factory }

module.exports = { pollMongodb, pollSource, subscribeSources, stop, start, checkSource, originOf, toDocument, plainValue, setClientFactory }
