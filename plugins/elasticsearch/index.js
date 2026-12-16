// Plugin elasticsearch: The documents of Elasticsearch / OpenSearch indices, through their REST API (no driver).
// A connector of the Source-Connector (connector.js, started with sourceConnectors.elasticsearchConnector) with its Simple search in
// the Query-Engine (search.js) and its client (client.js); the interface of the plugins: utils/plugins.js. The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/elasticsearch in both.

module.exports = {
    apiVersion: 1,
    id: "elasticsearch",
    name: "Elasticsearch / OpenSearch",
    description: "The documents of Elasticsearch / OpenSearch indices, through their REST API (no driver).",
    connector: {
        key: "elasticsearch",                              // its collection (config.collections.elasticsearch) and its documents
        flag: "elasticsearchConnector",               // sourceConnectors.elasticsearchConnector: on / off
        configKey: "elasticsearchConnectorConfig",
        list: "indices",                          // elasticsearchConnectorConfig.indices: what it reads
        label: "Elasticsearch indices",
        one: "Elasticsearch index",
        collection: { mongo: "elasticsearch", toMongo: true, postgres: "elasticsearch_records", toPostgres: false },
        publicKey: "elasticsearchIndices",                // GET /api/config,
        publicExtra: entry => ({ incremental: !!entry.incrementalField }),
        searchByDefault: true,                 // simpleSearchOptions.elasticsearch
        searchLimits: {},
        originOf: entry => require("./client").searchOrigin(entry),
        start: () => require("./connector").start(),
        search: (entry, value, context) => require("./search").search(entry, value, context)
    }
}
