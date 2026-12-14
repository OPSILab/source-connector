// The elasticsearchConnector: the documents of Elasticsearch / OpenSearch indices, read every
// elasticsearchConnectorConfig.pollInterval ms into the "elasticsearch" collection (config.collections.elasticsearch).
// Enabled by sourceConnectors.elasticsearchConnector. Through their REST API, with the HTTP client of the suite.
//
//   elasticsearchConnectorConfig.indices: [{
//     name: "Logs",
//     client: "elasticsearch",                 // or opensearch (only the source changes: the API is the same)
//     connection: { url: "https://es.example.org:9200", user, password } (or apiKey, or headers),
//     index: "events",                         // a name, a pattern (logs-*) or several (a,b)
//     query: { term: { status: "published" } },  // optional: a query of the Query DSL
//     incrementalField: "@timestamp",          // optional: only the new documents at each poll (below)
//     startValue: "2026-01-01",                // optional, with incrementalField: the first poll from this value
//     batchSize: 1000
//   }]
//
// Every document (utils/rowDocuments.js): the _source of the hit, `esIndex` (its index), sourceId = its _id; source:
// elasticsearch://host:port/<index>, never the user, the password or the key.
//
// Without incrementalField every poll reads the whole index (scroll) and replaces what was stored for it. With
// incrementalField (a date, or a growing number) only the documents with a greater value, sorted by it; a page ends
// with all the documents of its last value. A document read again (its timestamp changed) replaces its copy (by _id).
// The position (the sort value of the last document: epoch milliseconds for dates) is kept in the incrementalstate
// collection (_id = source). Documents without the field are not read. Only searches are sent.

const logger = require("percocologger")
const config = require("../config")
const { storeRecords } = require("../utils/sourceRecords")
const { createCollector } = require("../utils/entriesStore")
const { documentOf, replaceByPages, removeIds, schedule, poller, writes } = require("../utils/rowDocuments")
const { searchOrigin: originOf } = require("../utils/sourceOrigins")
const { checkSearchIndex: checkIndex, searchPost, searchQuery, searchScrollPages, hitFields } = require("../utils/nosqlClients")
const IncrementalState = require("../api/models/IncrementalState")

const CONNECTOR = "elasticsearch"
const DEFAULT_BATCH = 1000
const MAX_BATCH = 10000 // the index.max_result_window of a default index

function batchOf(entry) {
    const size = Number(entry.batchSize ?? config.elasticsearchConnectorConfig?.batchSize ?? DEFAULT_BATCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_BATCH) : DEFAULT_BATCH
}

const toDocument = (hit, origin, datePolled) => documentOf(hitFields(hit), origin, hit._id, datePolled)

// ---- the polls

// The whole index: what was stored for it replaced, page by page (scroll)
async function readAll(entry, origin) {
    const datePolled = new Date()
    async function* pages() {
        for await (const hits of searchScrollPages(entry, batchOf(entry)))
            yield hits.map(hit => toDocument(hit, origin, datePolled))
    }
    return replaceByPages(origin, CONNECTOR, pages(), entry.name)
}

// Only the documents after the last value read; the position saved after every page
async function readNew(entry, origin) {
    const field = entry.incrementalField
    const batch = batchOf(entry)
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    const state = await IncrementalState.collection.findOne({ _id: origin })
    let last = state?.searchLastValue
    let first = last === undefined || last === null
    let count = 0
    for (; ;) {
        const range = !first ? { range: { [field]: { gt: last } } }
            : entry.startValue !== undefined ? { range: { [field]: { gte: entry.startValue } } }
                : { exists: { field } }
        const answer = await searchPost(entry, "/_search", { size: batch, query: searchQuery(entry, range), sort: [{ [field]: "asc" }] })
        let hits = answer.hits?.hits || []
        if (!hits.length)
            break
        const full = hits.length === batch
        const lastValue = hits[hits.length - 1].sort?.[0]
        if (lastValue === undefined || lastValue === null)
            throw new Error(`${entry.name}: the hits have no sort value for ${field}`)
        if (full) {
            // the page may have cut the documents of its last value: all of them (scroll)
            const ties = []
            for await (const page of searchScrollPages(entry, batch, { query: searchQuery(entry, { range: { [field]: { gte: lastValue, lte: lastValue } } }) }))
                ties.push(...page)
            hits = hits.filter(hit => hit.sort?.[0] !== lastValue).concat(ties)
        }
        const records = hits.map(hit => toDocument(hit, origin, datePolled))
        await removeIds(CONNECTOR, origin, records.map(record => record.sourceId))
        await storeRecords(records, origin, { connector: CONNECTOR, collector, logName: entry.name })
        await collector.flush()
        await IncrementalState.collection.updateOne({ _id: origin }, { $set: { searchLastValue: lastValue, searchPolled: new Date() } }, { upsert: true })
        count += records.length
        last = lastValue
        first = false
        if (!full)
            break
    }
    logger.info(`${entry.name}: ${count} new documents (${origin})`)
    return count
}

async function pollIndex(entry, origin = originOf(entry)) {
    return entry.incrementalField ? readNew(entry, origin) : readAll(entry, origin)
}

const pollIndices = poller("Elasticsearch index", {
    check: checkIndex,
    originOf,
    enabled: writes(CONNECTOR),
    poll: entry => pollIndex({ ...entry, name: entry.name || entry.index }, originOf(entry))
})
const pollElasticsearch = (indices = config.elasticsearchConnectorConfig?.indices) => pollIndices(indices)

// Started by index.js when sourceConnectors.elasticsearchConnector is on
const start = () => schedule(pollElasticsearch, config.elasticsearchConnectorConfig?.pollInterval)

module.exports = { pollElasticsearch, pollIndex, start, checkIndex, originOf }
