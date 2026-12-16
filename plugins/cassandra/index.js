// Plugin cassandra: The rows of Cassandra tables (or CQL queries), with cassandra-driver.
// A connector of the Source-Connector (connector.js, started with sourceConnectors.cassandraConnector) with its Simple search in
// the Query-Engine (search.js) and its client (client.js); the interface of the plugins: utils/plugins.js. The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/cassandra in both.

module.exports = {
    apiVersion: 1,
    id: "cassandra",
    name: "Cassandra",
    description: "The rows of Cassandra tables (or CQL queries), with cassandra-driver.",
    connector: {
        key: "cassandra",                              // its collection (config.collections.cassandra) and its documents
        flag: "cassandraConnector",               // sourceConnectors.cassandraConnector: on / off
        configKey: "cassandraConnectorConfig",
        list: "tables",                          // cassandraConnectorConfig.tables: what it reads
        label: "Cassandra tables",
        one: "Cassandra table",
        collection: { mongo: "cassandra", toMongo: true, postgres: "cassandra_records", toPostgres: false },
        publicKey: "cassandraTables",                // GET /api/config,
        searchByDefault: false,                 // simpleSearchOptions.cassandra
        searchLimits: { maxCassandraRows: 10000 },
        originOf: entry => require("./client").cassandraOrigin(entry),
        start: () => require("./connector").start(),
        search: (entry, value, context) => require("./search").search(entry, value, context)
    }
}
