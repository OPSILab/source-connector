// sqlConnector with Snowflake and BigQuery: their drivers (snowflake-sdk, @google-cloud/bigquery) are not installed
// with the suite and there is no server for the tests, so the drivers here are fakes with the same API that run the
// SQL on a PostgreSQL database of the test server (helpers/db.js PG_URL): the adapters of utils/sqlClients.js, the
// connection they open, the params and the values they convert, and the connector on them.
const { load } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const { needs } = require("./helpers/plugins")
const { Client } = require("pg")

const SOURCE_DB = "qes_sql_cloud"
let sql, Sql, sqlClients, pg
const calls = []

const docs = async () => (await db.docs(Sql)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId), undefined, { numeric: true }))
// ? -> $1, $2 for PostgreSQL
const numbered = text => { let i = 0; return text.replace(/\?/g, () => "$" + ++i) }

// snowflake-sdk: createConnection, connect, execute({ sqlText, binds, complete }), destroy
const fakeSnowflake = {
    configure: () => { },
    createConnection(options) {
        calls.push({ snowflake: options })
        return {
            connect: callback => callback(),
            execute({ sqlText, binds, complete }) {
                calls.push({ sql: sqlText, binds })
                pg.query(numbered(sqlText), binds).then(
                    result => complete(null, { getColumns: () => result.fields.map(field => ({ getName: () => field.name.toUpperCase() })) }, result.rows.map(row => Object.fromEntries(Object.entries(row).map(([k, v]) => [k.toUpperCase(), v])))),
                    error => complete(error))
            },
            destroy: callback => callback()
        }
    }
}

// @google-cloud/bigquery: new BigQuery(options).createQueryJob(...) -> job.getQueryResults(); its value classes
class BigQueryTimestamp { constructor(value) { this.value = value } }
class BigQueryDate { constructor(value) { this.value = value } }
class BigQueryInt { constructor(value) { this.value = value } }
const fakeBigquery = {
    BigQuery: class {
        constructor(options) {
            calls.push({ bigquery: options })
        }
        async createQueryJob(options) {
            calls.push({ job: options })
            await pg.query(`SET search_path TO ${options.defaultDataset.datasetId}`)
            const result = await pg.query(numbered(options.query), options.params || [])
            const wrap = (value, field) => value === null ? null
                : field.dataTypeID == 1184 ? new BigQueryTimestamp(value.toISOString())
                    // pg answers a DATE as a local midnight: back to its text, as BigQuery gives it
                    : field.dataTypeID == 1082 ? new BigQueryDate(`${value.getFullYear()}-${String(value.getMonth() + 1).padStart(2, "0")}-${String(value.getDate()).padStart(2, "0")}`)
                        : field.dataTypeID == 20 ? new BigQueryInt(value) : value
            const rows = result.rows.map(row => Object.fromEntries(result.fields.map(field => [field.name, wrap(row[field.name], field)])))
            return [{ getQueryResults: async () => [rows, null, { schema: { fields: result.fields.map(field => ({ name: field.name })) } }] }]
        }
    }
}

before(async () => {
    await db.setup(__filename)
    sql = load("inputConnectors/sqlConnector.js")
    sqlClients = load("utils/sqlClients.js")
    Sql = load("utils/collections.js").collectionModel("sql")
    sqlClients.setDriver("snowflake-sdk", fakeSnowflake)
    sqlClients.setDriver("@google-cloud/bigquery", fakeBigquery)
    const admin = new Client({ connectionString: db.PG_URL })
    await admin.connect()
    await admin.query(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`)
    await admin.query(`CREATE DATABASE ${SOURCE_DB}`)
    await admin.end()
    const url = new URL(db.PG_URL)
    pg = new Client({ host: url.hostname, port: Number(url.port), database: SOURCE_DB, user: decodeURIComponent(url.username), password: decodeURIComponent(url.password) })
    await pg.connect()
    await pg.query("CREATE SCHEMA city")
    await pg.query("CREATE TABLE city.events (id BIGINT PRIMARY KEY, name TEXT, at TIMESTAMPTZ, day DATE, big BIGINT)")
    await pg.query(`INSERT INTO city.events VALUES (1, 'Fair', '2026-11-01T10:00:00Z', '2026-11-01', 9007199254740993), (2, 'Market', '2026-11-02T10:00:00Z', NULL, 7), (3, 'Festival', '2026-11-03T10:00:00Z', '2026-11-03', 8)`)
})
after(async () => {
    sqlClients.setDriver("snowflake-sdk")
    sqlClients.setDriver("@google-cloud/bigquery")
    await pg?.end().catch(() => { })
    const admin = new Client({ connectionString: db.PG_URL })
    await admin.connect()
    await admin.query(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`).catch(() => { })
    await admin.end()
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    await require("mongoose").connection.db.collection("incrementalstate").deleteMany({})
    calls.length = 0
})

describe("Snowflake", needs("snowflake"), () => {
    test("the account from the host, the options to the driver; the whole table, then incremental (dates bound as ISO text)", async () => {
        const connection = { host: "xy12345.eu-central-1.snowflakecomputing.com", database: "CITY", user: "reader", password: "secret", options: { warehouse: "WH", schema: "PUBLIC", role: "READER" } }
        const entry = { name: "Events", client: "snowflake", connection, table: "city.events", idColumn: "ID", batchSize: 2 }
        await sql.pollTable(entry)
        assert.deepEqual(calls[0].snowflake, { account: "xy12345.eu-central-1", username: "reader", password: "secret", database: "CITY", application: "query-engine-suite", warehouse: "WH", schema: "PUBLIC", role: "READER" })
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.NAME]), [["1", "Fair"], ["2", "Market"], ["3", "Festival"]])
        assert.equal(stored[0].source, "snowflake://xy12345.eu-central-1.snowflakecomputing.com/CITY/city.events")
        assert.ok(stored[0].AT instanceof Date)

        await db.clean()
        const incremental = { ...entry, incrementalColumn: "AT" }
        await sql.pollTable(incremental)
        await pg.query("INSERT INTO city.events VALUES (4, 'Concert', '2026-11-04T10:00:00Z', NULL, 1)")
        calls.length = 0
        await sql.pollTable(incremental)
        assert.deepEqual((await docs()).map(d => d.sourceId), ["1", "2", "3", "4"])
        assert.ok(calls.some(call => call.binds?.includes("2026-11-03T10:00:00.001Z")))
        await pg.query("DELETE FROM city.events WHERE id = 4")
    })
})

describe("BigQuery", needs("bigquery"), () => {
    test("the project from the host, the dataset from the database; TIMESTAMP dates, DATE text, INT64 numbers when exact", async () => {
        const connection = { host: "my-project", database: "city", options: { keyFilename: "/keys/reader.json", location: "EU" } }
        const entry = { name: "Events", client: "bigquery", connection, table: "events", idColumn: "id", incrementalColumn: "at", startValue: new Date("2026-11-02T00:00:00Z"), batchSize: 1 }
        await sql.pollTable(entry)
        assert.deepEqual(calls[0].bigquery, { projectId: "my-project", keyFilename: "/keys/reader.json" })
        const job = calls.find(call => call.job).job
        assert.deepEqual([job.location, job.defaultDataset, job.useLegacySql], ["EU", { projectId: "my-project", datasetId: "city" }, false])
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.name, d.big]), [[2, "Market", 7], [3, "Festival", 8]])
        assert.ok(stored[0].at instanceof Date)
        assert.equal(stored[1].day, "2026-11-03")
        assert.equal(stored[0].source, "bigquery://my-project/city/events")
        assert.deepEqual(require("../plugins/bigquery").helpers.bigqueryValue({ n: new BigQueryInt("9007199254740993"), list: [new BigQueryInt("1")] }), { n: "9007199254740993", list: [1] })
    })

    test("the SQL: backquoted names, LIKE without ESCAPE (backslash); a driver not installed: a clear error", async () => {
        assert.deepEqual(sqlClients.searchSelect({ client: "bigquery", table: "events" }, ["name"], "a_b", 5), { sql: "SELECT * FROM events WHERE (LOWER(CAST(`name` AS STRING)) LIKE ?) LIMIT 5", params: ["%a\\_b%"] })
        assert.deepEqual(sqlClients.searchSelect({ client: "snowflake", table: "events" }, ["NAME"], "50%", 5), { sql: `SELECT * FROM events WHERE (LOWER(TO_VARCHAR("NAME")) LIKE ? ESCAPE '!') LIMIT 5`, params: ["%50!%%"] })
        sqlClients.setDriver("snowflake-sdk")
        try {
            await assert.rejects(sqlClients.open("snowflake", { host: "a" }), /the snowflake-sdk package is needed for this database: npm install snowflake-sdk/)
        }
        finally {
            sqlClients.setDriver("snowflake-sdk", fakeSnowflake)
        }
    })
})
