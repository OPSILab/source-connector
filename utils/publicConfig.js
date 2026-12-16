// GET /api/config: what anyone may see of the configuration (no authentication, read only): the connectors enabled
// and the APIs polled - name, url, method, paginated / batch, incremental with its start date and maxWindow - and the
// poll interval; the tables of the sqlConnector - name, kind of database, source (host, port, database and table),
// incremental -, of the cassandraConnector, the sources of the redisConnector and of the mongodbConnector, the indices
// of the elasticsearchConnector, the topics of the kafkaConnector - name, source. Only the fields listed
// here: never headers, credentials, tokens, query params, bodies, connections or queries. In the urls the user and password are dropped and the values of the query params that look like
// credentials are hidden.
const config = require("../config")
const { sqlOrigin: originOf, cassandraOrigin, redisOrigin, mongodbOrigin, searchOrigin, kafkaOrigin } = require("./sourceOrigins")

const SENSITIVE = /pass|secret|token|key|auth|credential|signature|session|cookie/i

function safeUrl(url) {
    if (typeof url != "string" || !url)
        return undefined
    let parsed
    try {
        parsed = new URL(url)
    }
    catch {
        return "<not a valid url>"
    }
    parsed.username = ""
    parsed.password = ""
    for (const name of [...new Set(parsed.searchParams.keys())])
        if (SENSITIVE.test(name))
            parsed.searchParams.set(name, "masked")
    // {batch} as written in the configuration
    return parsed.toString().replace(/%7B/gi, "{").replace(/%7D/gi, "}")
}

function publicApi(api) {
    const params = api.incrementalParams || {}
    return {
        name: typeof api.name == "string" ? api.name : undefined,
        url: safeUrl(api.url),
        method: typeof api.method == "string" ? api.method.toUpperCase() : "GET",
        paginated: !!api.pagination,
        ...(api.batch ? { batch: { from: safeUrl(api.batch.from) } } : {}),
        incremental: !!api.incremental,
        ...(api.incremental ? {
            startDateValue: params.startDateValue ?? null,
            maxWindow: Number.isFinite(params.maxWindow) && params.maxWindow > 0 ? params.maxWindow : null,
            // maxWindow needs an end date param to split the requests (see apiConnector.maxWindowOf)
            ...(Number.isFinite(params.maxWindow) && params.maxWindow > 0 && !params.endDateParam ? { maxWindowIgnored: true } : {})
        } : {})
    }
}

// A table of the sqlConnector: its source as stored in the documents (never the user, the password or the query)
function publicSqlTable(entry) {
    return {
        name: typeof entry.name == "string" ? entry.name : undefined,
        client: typeof entry.client == "string" ? entry.client.toLowerCase() : undefined,
        source: originOf(entry),
        incremental: typeof entry.incrementalColumn == "string" && !!entry.incrementalColumn || entry.incremental === true
    }
}

const listOf = list => (Array.isArray(list) ? list : []).filter(entry => entry && typeof entry == "object")

function publicEntry(entry, originOf, extra = {}) {
    return { name: typeof entry.name == "string" ? entry.name : undefined, source: originOf(entry), ...extra }
}

function publicConfig(cfg = config) {
    const sources = cfg.sourceConnectors || {}
    return {
        sources: {
            minio: !!sources.minioConnector,
            orion: !!sources.orionConnector,
            api: !!sources.apiConnector,
            sql: !!sources.sqlConnector,
            cassandra: !!sources.cassandraConnector,
            redis: !!sources.redisConnector,
            mongodb: !!sources.mongodbConnector,
            elasticsearch: !!sources.elasticsearchConnector,
            kafka: !!sources.kafkaConnector
        },
        pollInterval: Number.isFinite(cfg.apiConnectorConfig?.pollInterval) ? cfg.apiConnectorConfig.pollInterval : null,
        apis: (Array.isArray(cfg.apiConnectorConfig?.apiUrls) ? cfg.apiConnectorConfig.apiUrls : []).filter(api => api && typeof api == "object").map(publicApi),
        sqlTables: listOf(cfg.sqlConnectorConfig?.tables).map(publicSqlTable),
        cassandraTables: listOf(cfg.cassandraConnectorConfig?.tables).map(entry => publicEntry(entry, cassandraOrigin)),
        redisSources: listOf(cfg.redisConnectorConfig?.sources).map(entry => publicEntry(entry, redisOrigin, { stream: !!entry.stream })),
        mongodbSources: listOf(cfg.mongodbConnectorConfig?.sources).map(entry => publicEntry(entry, mongodbOrigin, { incremental: !!entry.incrementalField })),
        elasticsearchIndices: listOf(cfg.elasticsearchConnectorConfig?.indices).map(entry => publicEntry(entry, searchOrigin, { incremental: !!entry.incrementalField })),
        kafkaTopics: listOf(cfg.kafkaConnectorConfig?.topics).map(entry => publicEntry(entry, kafkaOrigin, { format: ["json", "text", "debezium"].includes(entry.format) ? entry.format : "json" }))
    }
}

module.exports = { publicConfig, safeUrl }
