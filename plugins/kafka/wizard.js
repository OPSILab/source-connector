// Plugin kafka: what the guided setup asks for it (setup/ui/fields.js; setup/server.js serves the wizard.js of every
// plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make gets the helpers of the wizard (L: a text in
// Italian and English; both(...path): the same path in both backends; simpleSearchEntry: the field "Searched by the
// Simple search"). connector: its checkbox in Data sources, the editor of its entries (shown when it is on), its
// intervals (tuning: [config, keys]), the checkbox of its Simple search when off by default, the limits of its Simple
// search (all shown only when it is on).

SETUP_PLUGIN("kafka", ({ L, both, simpleSearchEntry }) => {
    const ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "brokers", path: ["connection", "brokers"], type: "list", required: true, label: L("Broker (host:porta, separati da virgola)", "Brokers (host:port, comma separated)") },
        { id: "topic", path: ["topic"], type: "text", required: true, label: L("Topic", "Topic") },
        { id: "format", path: ["format"], type: "select", label: L("Formato dei messaggi", "Message format"), options: [{ value: undefined, label: L("JSON (predefinito)", "JSON (default)") }, { value: "text", label: L("Testo", "Text") }, { value: "debezium", label: L("Debezium (CDC)", "Debezium (CDC)") }] },
        { id: "mode", path: ["mode"], type: "select", label: L("Messaggi", "Messages"), options: [{ value: undefined, label: L("Uno per messaggio (predefinito)", "One per message (default)") }, { value: "upsert", label: L("Uno per chiave, l'ultimo", "One per key, the latest") }] },
        { id: "saslUser", path: ["connection", "sasl", "username"], type: "text", label: L("Utente SASL (facoltativo)", "SASL user (optional)") },
        { id: "saslPassword", path: ["connection", "sasl", "password"], type: "password", label: L("Password SASL", "SASL password") },
        simpleSearchEntry
    ]
    return {
        connector: {
            id: "kafka", flag: "kafkaConnector", rank: 50, short: "Kafka", defaultLabel: "Kafka",
            label: L("Kafka (anche Debezium)", "Kafka (Debezium too)"),
            entries: { id: "kafkaTopics", type: "entries", label: L("Topic Kafka", "Kafka topics"), targets: both("kafkaConnectorConfig", "topics"), entry: ENTRY, title: e => e.name || e.topic, add: L("Aggiungi un topic", "Add a topic") },
            tuning: ["kafkaConnectorConfig", ["clientId", "batchSize", "retryInterval"]],
            search: { id: "ssKafka", type: "checkbox", label: L("Nei topic Kafka, in diretta (gli ultimi messaggi di ogni partizione)", "In the Kafka topics, live (the latest messages of each partition)"), targets: [["qe", "simpleSearchOptions", "kafka"]] },
            limits: [{ id: "ssMaxKafkaMessages", type: "number", label: L("Ultimi messaggi letti per partizione Kafka", "Latest messages read per Kafka partition"), targets: [["qe", "simpleSearchOptions", "maxKafkaMessages"]], advanced: true }]
        }
    }
})
