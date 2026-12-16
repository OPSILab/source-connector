// Plugin kafka: the client of Kafka - the checks of the configuration, the connection, the reading of what it
// holds, the origin of its documents. Used by its connector (connector.js, Source-Connector) and by its Simple search
// (search.js, Query-Engine). Its driver is required only when used.

const { connectionOf } = require("../../utils/sourceOrigins")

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

module.exports = { checkKafkaTopic, kafkaClient, kafkaKey, kafkaRecord, kafkaSourceId, kafkaLatestMessages, kafkaBrokers, kafkaOrigin }
