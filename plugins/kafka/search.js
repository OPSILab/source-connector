// Plugin kafka: its Simple search (Query-Engine, api/services/simpleSearchDatabases.js calls it through the registry)

const nosql = require("./client")
const { kafkaOrigin } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { warning, withTimeout, errorText } = require("../../api/services/simpleSearchDatabases")

let kafkaClientFactory = nosql.kafkaClient

// ---- Kafka: the latest messages of the topic


async function searchKafka(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.topic
    const origin = kafkaOrigin(entry)
    const errors = nosql.checkKafkaTopic(entry)
    if (errors.length)
        return warnings.push(warning("config", "KAFKA_CONFIG", `Kafka topic "${name}" is not searched: ${errors.join("; ")}`, name))
    try {
        const kafka = kafkaClientFactory({ ...entry.connection, connectionTimeout: Math.min(options.timeout, entry.connection.connectionTimeout || 10000) }, { clientId: "query-engine-search" })
        // in their order; per key only the latest (a deleted key: none)
        const latest = new Map()
        const { complete, older } = await nosql.kafkaLatestMessages(kafka, entry.topic, options.maxKafkaMessages, (message, partition) => {
            const record = nosql.kafkaRecord(message, partition, entry)
            if (record.action == "truncate")
                return latest.clear()
            if (record.action == "skip")
                return
            const id = nosql.kafkaSourceId(record, partition, message.offset)
            latest.delete(id)
            if (record.action != "delete")
                latest.set(id, record.fields)
        }, { timeout: options.timeout })
        for (const fields of latest.values()) {
            if (full())
                break
            add(plainValue(fields), name, origin, { kafka: name })
        }
        if (!complete)
            warnings.push(warning("runtime", "KAFKA_TRUNCATED", `Kafka topic "${name}": not every message read in ${options.timeout} ms, only those read are searched (simpleSearchOptions.timeout)`, name))
        else if (older)
            warnings.push(warning("runtime", "KAFKA_TRUNCATED", `Kafka topic "${name}": only the latest ${options.maxKafkaMessages} messages of each partition are searched (simpleSearchOptions.maxKafkaMessages)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "KAFKA_ERROR", `Kafka topic "${name}" could not be searched (${errorText(error)})`, name))
    }
}

// tests: another client (none: the real one again)
const setClientFactory = (factory = nosql.kafkaClient) => { kafkaClientFactory = factory }

module.exports = { search: searchKafka, setClientFactory }
