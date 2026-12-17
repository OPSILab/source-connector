// GET /api/config (utils/publicConfig.js): what anyone may see of the configuration, without anything secret.
const { load } = require("./helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const { needs } = require("./helpers/plugins")
const { publicConfig, safeUrl } = load("utils/publicConfig.js")

const DAY = 24 * 3600 * 1000
// the answer without its list of plugins (tested below, it depends on the plugins installed)
const withoutPlugins = ({ plugins, ...rest }) => rest
const cfg = {
    sourceConnectors: { minioConnector: false, orionConnector: true, apiConnector: true },
    apiConnectorConfig: {
        pollInterval: DAY,
        apiUrls: [
            {
                name: "KPIs", url: "https://kpi.example/api/v1/kpis?lang=it&api_key=SECRET1", incremental: true,
                incrementalParams: { startDateParam: "date_from", endDateParam: "date_to", startDateValue: "2026-10-01", startDateFormat: "YYYY-MM-DD", maxWindow: DAY, pollDelay: 1 },
                headers: { "X-API-Key": { type: "bearerToken", authProfile: "hardcoded", value: "SECRET2" } }
            },
            {
                name: "Stations", url: "https://user:SECRET3@st.example/stations/{batch}/readings",
                batch: { from: "https://st.example/stations?token=SECRET4", param: "code" },
                headers: { Authorization: { type: "bearerToken", credentials: { client_id: "c", client_secret: "SECRET5" }, authUrl: { value: "https://auth.example/token" } } },
                upsertRecords: true, body: { password: "SECRET6" }
            },
            { name: "Paged", url: "https://paged.example/items", method: "post", pagination: { offsetParam: "offset", limitParam: "limit", limit: 10 }, incremental: true, incrementalParams: { startDateParam: "since", maxWindow: DAY } }
        ]
    },
    sqlConnectorConfig: {
        tables: [
            { name: "Events", client: "Postgres", connection: { host: "db.example", port: 5432, database: "city", user: "reader", password: "SECRET9" }, table: "public.events", incrementalColumn: "updated_at" },
            { name: "Big orders", client: "mysql", connection: { host: "shop.example", database: "shop", password: "SECRET10" }, query: "SELECT * FROM orders WHERE token = 'SECRET11'" }
        ]
    },
    cassandraConnectorConfig: { tables: [{ name: "Readings", connection: { host: ["c1:9142", "c2"], user: "u", password: "SECRET12", localDataCenter: "dc1" }, table: "iot.readings" }] },
    redisConnectorConfig: { sources: [{ name: "Sensors", connection: { host: "r", password: "SECRET13" }, match: "sensor:*" }, { name: "Readings", connection: { host: "r", port: 6380, db: 2 }, stream: "readings" }] },
    mongodbConnectorConfig: { sources: [{ name: "Events", connection: { uri: "mongodb://reader:SECRET14@db.example:27017/?authSource=admin" }, database: "city", collection: "events", incrementalField: "updatedAt", filter: { token: "SECRET15" } }] },
    elasticsearchConnectorConfig: { indices: [{ name: "Logs", client: "opensearch", connection: { url: "https://admin:SECRET16@os.example:9200", apiKey: "SECRET17" }, index: "logs-*" }] },
    kafkaConnectorConfig: { topics: [{ name: "Orders", connection: { brokers: ["admin:SECRET18@k1:9092", "k2:9092"], sasl: { mechanism: "plain", username: "u", password: "SECRET19" } }, topic: "orders", format: "debezium" }, { connection: { brokers: "k1:9092" }, topic: "raw", format: "avro" }] },
    authConfig: { secret: "SECRET7" }, managementSecret: "SECRET8"
}

describe("publicConfig", () => {
    test("the connectors, the poll interval and the APIs, nothing else", needs("cassandra", "redis", "mongodb", "elasticsearch", "kafka"), () => {
        assert.deepEqual(withoutPlugins(publicConfig(cfg)), {
            sources: { minio: false, orion: true, api: true, sql: false, cassandra: false, redis: false, mongodb: false, elasticsearch: false, kafka: false },
            pollInterval: DAY,
            apis: [
                { name: "KPIs", url: "https://kpi.example/api/v1/kpis?lang=it&api_key=masked", method: "GET", paginated: false, incremental: true, startDateValue: "2026-10-01", maxWindow: DAY },
                { name: "Stations", url: "https://st.example/stations/{batch}/readings", method: "GET", paginated: false, batch: { from: "https://st.example/stations?token=masked" }, incremental: false },
                { name: "Paged", url: "https://paged.example/items", method: "POST", paginated: true, incremental: true, startDateValue: null, maxWindow: DAY, maxWindowIgnored: true }
            ],
            sqlTables: [
                { name: "Events", client: "postgres", source: "postgres://db.example:5432/city/public.events", incremental: true },
                { name: "Big orders", client: "mysql", source: "mysql://shop.example/shop/query/Big%20orders", incremental: false }
            ],
            cassandraTables: [{ name: "Readings", source: "cassandra://c1:9142/iot/readings" }],
            redisSources: [
                { name: "Sensors", source: "redis://r:6379/0/keys/sensor:*", stream: false },
                { name: "Readings", source: "redis://r:6380/2/stream/readings", stream: true }
            ],
            mongodbSources: [{ name: "Events", source: "mongodb://db.example:27017/city/events", incremental: true }],
            elasticsearchIndices: [{ name: "Logs", source: "opensearch://os.example:9200/logs-*", incremental: false }],
            kafkaTopics: [
                { name: "Orders", source: "kafka://k1:9092,k2:9092/orders", format: "debezium" },
                { name: undefined, source: "kafka://k1:9092/raw", format: "json" }
            ]
        })
        assert.ok(!JSON.stringify(publicConfig(cfg)).includes("SECRET"))
    })

    test("no APIs, no connectors: empty, no error", needs("cassandra", "redis", "mongodb", "elasticsearch", "kafka"), () => {
        assert.deepEqual(withoutPlugins(publicConfig({})), { sources: { minio: false, orion: false, api: false, sql: false, cassandra: false, redis: false, mongodb: false, elasticsearch: false, kafka: false }, pollInterval: null, apis: [], sqlTables: [], cassandraTables: [], redisSources: [], mongodbSources: [], elasticsearchIndices: [], kafkaTopics: [] })
    })

    test("the plugins: one per folder, with its state and what it gives, no code", () => {
        const list = publicConfig({}).plugins
        assert.ok(Array.isArray(list))
        assert.deepEqual(list, JSON.parse(JSON.stringify(list)))
        assert.ok(list.every(p => typeof p.id == "string" && ["loaded", "disabled", "error"].includes(p.state) && Array.isArray(p.problems)))
    })

    test("safeUrl: user and password dropped, credential-like params hidden, a broken url not shown", () => {
        assert.equal(safeUrl("https://a:b@x.example/p?Token=1&page=2&AccessKey=3"), "https://x.example/p?Token=masked&page=2&AccessKey=masked")
        assert.equal(safeUrl("not a url"), "<not a valid url>")
        assert.equal(safeUrl(undefined), undefined)
    })
})
