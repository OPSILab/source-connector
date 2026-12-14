// The documents of the connectors that read other databases (sqlConnector, cassandraConnector, redisConnector): each
// row / key / entry a document of the connector's collection (config.collections), with
//   source      where it comes from, never the credentials (e.g. postgres://db.example:5432/city/public.events)
//   sourceId    its id there, when it has one
//   datePolled  the poll
// A field of the data named source / sourceId / datePolled is kept as <name>_original (prepareBackupValues).
// The values are made plain for MongoDB: dates stay dates; binary values become base64 text; big integers numbers when
// exact, else text; Map / Set objects / arrays; the types of the drivers (UUIDs, decimals, addresses, local dates...)
// their text.

const logger = require("percocologger")
const { prepareBackupValues, storeRecords, clearOrigin, waitForPostgreInit, pgQuery, ensurePgTable } = require("./sourceRecords")
const { createCollector } = require("./entriesStore")
const { collectionSettings, collectionModel } = require("./collections")
const { plainValue } = require("./sourceOrigins")

// The document of a row (or of the fields of a key / entry): its fields made plain, then source, sourceId, datePolled
function documentOf(fields, origin, sourceId, datePolled) {
    const doc = {}
    for (const [key, value] of Object.entries(fields || {}))
        doc[key] = plainValue(value)
    for (const field of ["source", "sourceId", "datePolled"]) {
        prepareBackupValues(doc, field)
        delete doc[field]
    }
    const id = plainValue(sourceId)
    return { ...doc, source: origin, ...(id !== undefined && id !== null ? { sourceId: id } : {}), datePolled }
}

// Everything of `origin` replaced by the documents of `pages` (an async iterable of arrays of documents). The first
// page is read before anything is deleted: a database that does not answer leaves the stored documents as they were.
async function replaceByPages(origin, connector, pages, logName = origin) {
    const iterator = pages[Symbol.asyncIterator]()
    let next = await iterator.next()
    await clearOrigin(origin, connector)
    const collector = createCollector(origin, connector)
    let count = 0
    while (!next.done) {
        const docs = next.value
        if (docs.length)
            await storeRecords(docs, origin, { connector, collector, logName })
        count += docs.length
        next = await iterator.next()
    }
    await collector.flush()
    logger.info(`${logName}: ${count} documents (${origin})`)
    return count
}

// The documents (and PostgreSQL rows) of these sourceIds of an origin: what is read again replaces them
async function removeIds(connector, origin, ids) {
    if (!ids.length)
        return
    const settings = collectionSettings(connector)
    if (settings.toMongo)
        await collectionModel(connector).collection.deleteMany({ source: origin, sourceId: { $in: ids } })
    if (settings.toPostgres) {
        await waitForPostgreInit()
        await ensurePgTable(settings.postgres)
        await pgQuery(`DELETE FROM ${settings.postgres} WHERE record->>'from' = $1 AND data->>'sourceId' = ANY($2::text[])`, [origin, ids.map(String)])
    }
}

// A poll at once, then every `interval` ms (a missing or invalid one: a day); the timer does not keep the process alive
function schedule(poll, interval) {
    poll()
    const ms = Number(interval)
    const timer = setInterval(poll, Number.isFinite(ms) && ms > 0 ? ms : 24 * 3600 * 1000)
    timer.unref?.()
    return timer
}

// Polls the entries of a connector one at a time: an entry with a bad configuration or that fails is logged, the others
// go on; a poll still running skips the next one. check(entry) -> errors; poll(entry) -> what to log.
function poller(label, { check, poll, originOf, enabled }) {
    let running = false
    return async function pollEntries(entries) {
        if (running) {
            logger.info(`Previous ${label} poll still running, skipping this one`)
            return
        }
        running = true
        try {
            for (const entry of Array.isArray(entries) ? entries : []) {
                const name = entry?.name || "unnamed"
                const errors = check(entry)
                if (errors.length) {
                    logger.error(`${label} ${name}: not polled, ${errors.join("; ")}`)
                    continue
                }
                if (enabled && !enabled()) {
                    logger.warn(`${label} ${name}: its collection is written neither to MongoDB nor to PostgreSQL, not polled`)
                    continue
                }
                try {
                    logger.info(`Polling ${label} ${name} (${originOf(entry)})...`)
                    await poll(entry)
                }
                catch (error) {
                    logger.error(`Error polling ${label} ${name} (${originOf(entry)}):`, error?.message || error)
                }
            }
        }
        finally {
            running = false
        }
    }
}

// The collection of a connector is written somewhere
const writes = connector => () => collectionSettings(connector).toMongo || collectionSettings(connector).toPostgres

module.exports = { plainValue, documentOf, replaceByPages, removeIds, schedule, poller, writes }
