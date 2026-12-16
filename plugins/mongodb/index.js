// Plugin mongodb: The documents of collections of other MongoDB servers (polls or change streams).
// A connector of the Source-Connector (connector.js, started with sourceConnectors.mongodbConnector) with its Simple search in
// the Query-Engine (search.js) and its client (client.js); the interface of the plugins: utils/plugins.js. The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/mongodb in both.

module.exports = {
    apiVersion: 1,
    id: "mongodb",
    name: "MongoDB",
    description: "The documents of collections of other MongoDB servers (polls or change streams).",
    connector: {
        key: "mongodb",                              // its collection (config.collections.mongodb) and its documents
        flag: "mongodbConnector",               // sourceConnectors.mongodbConnector: on / off
        configKey: "mongodbConnectorConfig",
        list: "sources",                          // mongodbConnectorConfig.sources: what it reads
        label: "MongoDB sources",
        one: "MongoDB source",
        collection: { mongo: "mongodb", toMongo: true, postgres: "mongodb_records", toPostgres: false },
        publicKey: "mongodbSources",                // GET /api/config,
        publicExtra: entry => ({ incremental: !!entry.incrementalField }),
        searchByDefault: false,                 // simpleSearchOptions.mongodb
        searchLimits: { maxMongoDocs: 10000 },
        originOf: entry => require("./client").mongodbOrigin(entry),
        start: () => require("./connector").start(),
        search: (entry, value, context) => require("./search").search(entry, value, context)
    }
}
