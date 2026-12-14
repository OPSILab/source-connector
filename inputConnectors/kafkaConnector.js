// The kafkaConnector: the messages of Kafka topics, read as they arrive into the "kafka" collection
// (config.collections.kafka). Enabled by sourceConnectors.kafkaConnector. With kafkajs.
//
//   kafkaConnectorConfig.topics: [{
//     name: "Orders",
//     connection: { brokers: ["kafka1:9092", "kafka2:9092"], ssl: true, sasl: { mechanism: "scram-sha-512", username, password } },
//     topic: "orders",
//     format: "json",          // json (default) / text / debezium
//     mode: "append",          // append (default) / upsert: one document per key (json / text)
//     groupId: "source-connector:Orders",   // default source-connector:<name>
//     fromBeginning: true,     // the first time (no position of the group yet): the whole topic; false: only the new messages
//     batchSize: 500
//   }]
//   kafkaConnectorConfig.retryInterval: ms before trying again a topic whose brokers did not answer at the start
//   (default a minute; once connected kafkajs reconnects by itself)
//
// Not polled: one consumer per topic, always connected, in the consumer group `groupId`. The position is the one the
// group commits in Kafka, after the messages are stored: a restart goes on from there (another groupId: the topic
// read again from the beginning, or from now with fromBeginning false). A message stored twice (a restart before the
// commit) replaces its copy: every document has its sourceId.
//
// Every message a document (utils/rowDocuments.js): its fields (utils/nosqlClients.js, kafkaRecord: a JSON object ->
// its fields, else `value`), kafkaKey, kafkaPartition, kafkaOffset, kafkaTimestamp; sourceId = partition:offset
// (append) or the key (upsert, debezium: the latest message of the key; a tombstone, a Debezium delete -> removed;
// a Debezium truncate -> everything of the topic removed). Debezium: the row after the change, debeziumOp (c / r / u),
// debeziumTable. source: kafka://<brokers>/<topic>, never the user or the password.

const logger = require("percocologger")
const config = require("../config")
const { storeRecords, clearOrigin } = require("../utils/sourceRecords")
const { createCollector } = require("../utils/entriesStore")
const { documentOf, removeIds, writes } = require("../utils/rowDocuments")
const { kafkaOrigin: originOf } = require("../utils/sourceOrigins")
const { checkKafkaTopic: checkTopic, kafkaClient, kafkaRecord, kafkaSourceId } = require("../utils/nosqlClients")

const CONNECTOR = "kafka"
const DEFAULT_BATCH = 500
const MAX_BATCH = 10000

function batchOf(entry) {
    const size = Number(entry.batchSize ?? config.kafkaConnectorConfig?.batchSize ?? DEFAULT_BATCH)
    return Number.isInteger(size) && size > 0 ? Math.min(size, MAX_BATCH) : DEFAULT_BATCH
}

const groupIdOf = entry => entry.groupId || `source-connector:${entry.name || entry.topic}`

// The logs of kafkajs (warnings and errors) in the log of the Source-Connector
const LEVELS = { 1: "error", 2: "warn" }
const logCreator = () => ({ level, log }) => {
    const method = LEVELS[level]
    if (method)
        logger[method](`kafkajs ${log.logger || ""}: ${log.message}${log.error ? " (" + log.error + ")" : ""}`)
}

// Messages of one partition, in their order: stored (append, upsert), removed (delete), everything of the topic
// removed (truncate). Per key only the last message counts.
async function applyMessages(entry, origin, partition, messages) {
    const datePolled = new Date()
    const collector = createCollector(origin, CONNECTOR)
    let latest = new Map() // sourceId -> document, or null: removed
    let counts = { stored: 0, removed: 0 }
    const write = async () => {
        if (!latest.size)
            return
        await removeIds(CONNECTOR, origin, [...latest.keys()])
        const docs = [...latest.values()].filter(Boolean)
        if (docs.length)
            await storeRecords(docs, origin, { connector: CONNECTOR, collector, logName: entry.name })
        counts.stored += docs.length
        counts.removed += latest.size - docs.length
        latest = new Map()
    }
    for (const message of messages) {
        const record = kafkaRecord(message, partition, entry)
        if (record.action == "skip")
            continue
        if (record.action == "truncate") {
            latest = new Map()
            await clearOrigin(origin, CONNECTOR)
            logger.info(`${entry.name}: truncated, its documents removed (${origin})`)
            continue
        }
        const sourceId = kafkaSourceId(record, partition, message.offset)
        // a key read again goes to the end (the order of the messages)
        latest.delete(sourceId)
        latest.set(sourceId, record.action == "delete" ? null : documentOf(record.fields, origin, sourceId, datePolled))
    }
    await write()
    await collector.flush()
    return counts
}

const consumers = new Map() // origin -> consumer
const retries = new Set()    // timers of the topics to try again

// The consumer of a topic: connected, in its group, storing the messages from the position of the group
async function consumeTopic(entry, origin = originOf(entry)) {
    const kafka = createClient(entry.connection, { clientId: config.kafkaConnectorConfig?.clientId || "source-connector", logCreator })
    const consumer = kafka.consumer({ groupId: groupIdOf(entry), allowAutoTopicCreation: false })
    consumers.set(origin, consumer)
    const size = batchOf(entry)
    consumer.on(consumer.events.CRASH, event => {
        const { error, restart } = event.payload || {}
        logger.error(`Kafka topic ${entry.name} (${origin}): ${error?.message || error}${restart ? ", restarting" : ", stopped"}`)
    })
    await consumer.connect()
    await consumer.subscribe({ topics: [entry.topic], fromBeginning: entry.fromBeginning !== false })
    await consumer.run({
        eachBatchAutoResolve: false,
        eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, isRunning, isStale }) => {
            for (let i = 0; i < batch.messages.length; i += size) {
                if (!isRunning() || isStale())
                    break
                const chunk = batch.messages.slice(i, i + size)
                const { stored, removed } = await applyMessages(entry, origin, batch.partition, chunk)
                // committed only once stored: a failure reads them again
                resolveOffset(chunk[chunk.length - 1].offset)
                await commitOffsetsIfNecessary()
                await heartbeat()
                logger.debug(`${entry.name}: partition ${batch.partition}, ${chunk.length} messages, ${stored} stored, ${removed} removed (${origin})`)
            }
        }
    })
    logger.info(`Kafka topic ${entry.name}: consuming ${origin} (group ${groupIdOf(entry)})`)
    return consumer
}

// The topics of the configuration, each one its consumer; a topic with a bad configuration, or twice, is logged
async function startTopics(topics = config.kafkaConnectorConfig?.topics) {
    const started = []
    for (const entry of Array.isArray(topics) ? topics : []) {
        const name = entry?.name || entry?.topic || "unnamed"
        const errors = checkTopic(entry)
        if (errors.length) {
            logger.error(`Kafka topic ${name}: not read, ${errors.join("; ")}`)
            continue
        }
        if (!writes(CONNECTOR)()) {
            logger.warn(`Kafka topic ${name}: its collection is written neither to MongoDB nor to PostgreSQL, not read`)
            continue
        }
        const origin = originOf(entry)
        if (consumers.has(origin)) {
            logger.error(`Kafka topic ${name}: ${origin} is read already, not read twice`)
            continue
        }
        started.push(startTopic({ ...entry, name }, origin))
    }
    return Promise.all(started)
}

// A topic whose brokers do not answer: tried again every retryInterval ms
async function startTopic(entry, origin) {
    try {
        await consumeTopic(entry, origin)
    }
    catch (error) {
        const consumer = consumers.get(origin)
        consumers.delete(origin)
        await consumer?.disconnect().catch(() => { })
        const interval = Number(config.kafkaConnectorConfig?.retryInterval) > 0 ? Number(config.kafkaConnectorConfig.retryInterval) : 60000
        logger.error(`Kafka topic ${entry.name} (${origin}) could not be read, trying again in ${Math.round(interval / 1000)} s:`, error?.message || error)
        const timer = setTimeout(() => {
            retries.delete(timer)
            if (!consumers.has(origin))
                startTopic(entry, origin)
        }, interval)
        timer.unref?.()
        retries.add(timer)
    }
}

// Started by index.js when sourceConnectors.kafkaConnector is on
const start = () => startTopics()

// The consumers disconnected (they leave their groups)
async function stop() {
    for (const timer of retries)
        clearTimeout(timer)
    retries.clear()
    const all = [...consumers.values()]
    consumers.clear()
    await Promise.all(all.map(consumer => consumer.disconnect().catch(() => { })))
}

let createClient = kafkaClient
// tests: another client (none: the real one again)
const setClientFactory = (factory = kafkaClient) => { createClient = factory }

module.exports = { start, startTopics, stop, applyMessages, checkTopic, originOf, groupIdOf, setClientFactory }
