// Plugin redis: The keys of a pattern and the entries of streams of Redis, with ioredis.
// A connector of the Source-Connector (connector.js, started with sourceConnectors.redisConnector) with its Simple search in
// the Query-Engine (search.js) and its client (client.js); the interface of the plugins: utils/plugins.js. The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/redis in both.

module.exports = {
    apiVersion: 1,
    id: "redis",
    name: "Redis",
    description: "The keys of a pattern and the entries of streams of Redis, with ioredis.",
    connector: {
        key: "redis",                              // its collection (config.collections.redis) and its documents
        flag: "redisConnector",               // sourceConnectors.redisConnector: on / off
        configKey: "redisConnectorConfig",
        list: "sources",                          // redisConnectorConfig.sources: what it reads
        label: "Redis sources",
        one: "Redis source",
        collection: { mongo: "redis", toMongo: true, postgres: "redis_records", toPostgres: false },
        publicKey: "redisSources",                // GET /api/config,
        publicExtra: entry => ({ stream: !!entry.stream }),
        searchByDefault: true,                 // simpleSearchOptions.redis
        searchLimits: { maxRedisKeys: 10000, maxStreamEntries: 1000 },
        originOf: entry => require("./client").redisOrigin(entry),
        start: () => require("./connector").start(),
        search: (entry, value, context) => require("./search").search(entry, value, context)
    }
}
