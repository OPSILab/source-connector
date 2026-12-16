// Plugin kafka: The messages of Kafka topics (JSON, text, Debezium), with kafkajs.
// A connector of the Source-Connector (connector.js, started with sourceConnectors.kafkaConnector) with its Simple search in
// the Query-Engine (search.js) and its client (client.js); the interface of the plugins: utils/plugins.js. The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/kafka in both.

module.exports = {
    apiVersion: 1,
    id: "kafka",
    name: "Kafka",
    description: "The messages of Kafka topics (JSON, text, Debezium), with kafkajs.",
    connector: {
        key: "kafka",                              // its collection (config.collections.kafka) and its documents
        flag: "kafkaConnector",               // sourceConnectors.kafkaConnector: on / off
        configKey: "kafkaConnectorConfig",
        list: "topics",                          // kafkaConnectorConfig.topics: what it reads
        label: "Kafka topics",
        one: "Kafka topic",
        collection: { mongo: "kafka", toMongo: true, postgres: "kafka_records", toPostgres: false },
        publicKey: "kafkaTopics",                // GET /api/config,
        publicExtra: entry => ({ format: ["json", "text", "debezium"].includes(entry.format) ? entry.format : "json" }),
        searchByDefault: false,                 // simpleSearchOptions.kafka
        searchLimits: { maxKafkaMessages: 1000 },
        originOf: entry => require("./client").kafkaOrigin(entry),
        start: () => require("./connector").start(),
        search: (entry, value, context) => require("./search").search(entry, value, context)
    }
}
