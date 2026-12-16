// cassandraConnector: the rows of Cassandra tables into the "cassandra" collection. The driver is replaced by a fake
// client answering pages of rows made with the driver's own types (Row, Uuid, Long, LocalDate, Tuple...). On a real
// Cassandra only with CASSANDRA_TEST_HOST (e.g. 127.0.0.1:9043: the cassandra of docker-compose.test-heavy.yml, npm run
// test:db:heavy; data center CASSANDRA_TEST_DC, default datacenter1).
const { load, config } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { test, describe, before, after, beforeEach, afterEach } = require("node:test")
const assert = require("node:assert/strict")
const { types } = require("cassandra-driver")

let cassandra, Cassandra

const connection = { host: "cass.example", port: 9042, localDataCenter: "dc1", user: "reader", password: "secret" }
const entry = (extra = {}) => ({ name: "Readings", connection, table: "iot.readings", idColumns: ["sensor", "time"], fetchSize: 2, ...extra })
const ORIGIN = "cassandra://cass.example:9042/iot/readings"
const docs = async () => (await db.docs(Cassandra)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId)))

function row(values) {
    const r = new types.Row(Object.keys(values).map(name => ({ name })))
    Object.assign(r, values)
    return r
}

// a client answering `rows` in pages of fetchSize (pageState = the offset); failAt: the page that fails
function fakeClient(rows, { failAt, connectError } = {}) {
    const client = { executed: [], shutdown: async () => { client.closed = true } }
    client.connect = async () => { if (connectError) throw new Error(connectError) }
    client.execute = async (cql, params, options) => {
        client.executed.push({ cql, options })
        const offset = Number(options.pageState || 0)
        if (failAt !== undefined && offset / options.fetchSize === failAt)
            throw new Error("read timeout")
        const page = rows.slice(offset, offset + options.fetchSize)
        const next = offset + options.fetchSize
        return { rows: page, pageState: next < rows.length ? String(next) : undefined }
    }
    return client
}

before(async () => {
    await db.setup(__filename)
    cassandra = load("plugins/cassandra/connector.js")
    Cassandra = load("utils/collections.js").collectionModel("cassandra")
})
after(db.teardown)
beforeEach(db.clean)
afterEach(() => cassandra.setClientFactory()) // the real client again

const T1 = new Date("2026-11-01T10:00:00Z"), T2 = new Date("2026-11-01T11:00:00Z")
const ROWS = () => [
    row({ sensor: "S1", time: T1, value: 21.5, id: types.Uuid.fromString("6b1af90b-44c9-4da5-a114-d2296aaa0001"), total: types.Long.fromString("9007199254740993"), small: types.Long.fromNumber(42), day: types.LocalDate.fromString("2026-11-01"), price: types.BigDecimal.fromString("1.50"), ip: types.InetAddress.fromString("10.0.0.1"), pair: new types.Tuple(1, "a"), tags: ["x", "y"], attrs: { unit: "C" }, raw: Buffer.from("hi"), source: "their own" }),
    row({ sensor: "S1", time: T2, value: 22 }),
    row({ sensor: "S2", time: T1, value: 9 })
]

describe("a table", () => {
    test("every row a document, the types of the driver made plain; read again: replaced", async () => {
        let client
        cassandra.setClientFactory(c => { client = fakeClient(ROWS()); client.connection = c; return client })
        await cassandra.pollTable(entry())
        assert.equal(client.executed[0].cql, "SELECT * FROM iot.readings")
        assert.deepEqual(client.executed.map(e => [e.options.fetchSize, e.options.pageState, e.options.prepare]), [[2, undefined, true], [2, "2", true]])
        assert.equal(client.closed, true)
        assert.deepEqual(client.connection, connection) // given to the factory as configured
        const stored = await docs()
        assert.equal(stored.length, 3)
        const [first] = stored
        assert.deepEqual([first.source, first.sourceId, first.sensor, first.value], [ORIGIN, "S1|2026-11-01T10:00:00.000Z", "S1", 21.5])
        assert.deepEqual(
            [first.id, first.total, first.small, first.day, first.price, first.ip, first.pair, first.tags, first.attrs, first.raw, first.source_original],
            ["6b1af90b-44c9-4da5-a114-d2296aaa0001", "9007199254740993", 42, "2026-11-01", "1.50", "10.0.0.1", [1, "a"], ["x", "y"], { unit: "C" }, "aGk=", "their own"])
        assert.ok(first.time instanceof Date && first.datePolled instanceof Date)

        cassandra.setClientFactory(() => fakeClient(ROWS().slice(1)))
        await cassandra.pollTable(entry())
        assert.deepEqual((await docs()).map(d => d.sourceId), ["S1|2026-11-01T11:00:00.000Z", "S2|2026-11-01T10:00:00.000Z"])
    })

    test("one idColumn: its value; a query (named); the stored rows stay when the first page fails", async () => {
        cassandra.setClientFactory(() => fakeClient(ROWS()))
        const query = entry({ table: undefined, query: "SELECT * FROM iot.readings WHERE sensor = 'S1'", name: "S1 readings", idColumns: "value" })
        await cassandra.pollTable(query)
        const stored = await docs()
        assert.deepEqual(stored.map(d => d.sourceId).sort(), [21.5, 22, 9].sort())
        assert.equal(stored[0].source, "cassandra://cass.example:9042/-/query/S1%20readings")

        cassandra.setClientFactory(() => fakeClient(ROWS(), { failAt: 0 }))
        await assert.rejects(cassandra.pollTable(query), /read timeout/)
        assert.equal((await docs()).length, 3)
        cassandra.setClientFactory(() => fakeClient(ROWS(), { connectError: "no host" }))
        await assert.rejects(cassandra.pollTable(query), /no host/)
        assert.equal((await docs()).length, 3)
    })

    test("checkTable, the source", () => {
        assert.deepEqual(cassandra.checkTable(entry()), [])
        assert.match(cassandra.checkTable(entry({ connection: { localDataCenter: "dc1" } })).join(), /connection.host/)
        assert.match(cassandra.checkTable(entry({ connection: { host: "h" } })).join(), /localDataCenter/)
        assert.match(cassandra.checkTable(entry({ table: "readings" })).join(), /needs connection.keyspace/)
        assert.deepEqual(cassandra.checkTable(entry({ table: "readings", connection: { ...connection, keyspace: "iot" } })), [])
        assert.match(cassandra.checkTable(entry({ table: "iot.readings; DROP" })).join(), /keyspace.table/)
        assert.match(cassandra.checkTable(entry({ table: undefined, query: "DELETE FROM iot.readings" })).join(), /one CQL SELECT/)
        assert.match(cassandra.checkTable(entry({ idColumns: ["a b"] })).join(), /idColumns/)
        assert.equal(cassandra.originOf(entry({ connection: { host: ["c1:9142", "c2"], localDataCenter: "dc1" } })), "cassandra://c1:9142/iot/readings")
        assert.equal(cassandra.originOf(entry({ table: "readings", connection: { host: "c1", keyspace: "iot", localDataCenter: "dc1" } })), "cassandra://c1:9042/iot/readings")
    })

    test("pollCassandra: a table with a bad configuration or that fails does not stop the others", async () => {
        cassandra.setClientFactory(c => c.host == "down" ? fakeClient([], { connectError: "no host" }) : fakeClient(ROWS()))
        config.cassandraConnectorConfig.tables = [
            entry({ name: "Broken", table: "no such" }),
            entry({ name: "Down", connection: { ...connection, host: "down" } }),
            entry()
        ]
        await cassandra.pollCassandra()
        assert.equal((await docs()).length, 3)
    })
})

describe("a real Cassandra (CASSANDRA_TEST_HOST)", () => {
    test("a table read, then replaced", async t => {
        if (!process.env.CASSANDRA_TEST_HOST)
            return t.skip("no CASSANDRA_TEST_HOST")
        const { Client } = require("cassandra-driver")
        const real = { host: process.env.CASSANDRA_TEST_HOST, localDataCenter: process.env.CASSANDRA_TEST_DC || "datacenter1" }
        const admin = new Client({ contactPoints: [real.host], localDataCenter: real.localDataCenter })
        await admin.connect()
        await admin.execute("CREATE KEYSPACE IF NOT EXISTS qes_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        await admin.execute("DROP TABLE IF EXISTS qes_test.readings")
        await admin.execute("CREATE TABLE qes_test.readings (sensor text, time timestamp, value double, PRIMARY KEY (sensor, time))")
        for (const [sensor, time, value] of [["S1", T1, 1], ["S1", T2, 2], ["S2", T1, 3]])
            await admin.execute("INSERT INTO qes_test.readings (sensor, time, value) VALUES (?, ?, ?)", [sensor, time, value], { prepare: true })
        const table = { name: "Real", connection: real, table: "qes_test.readings", idColumns: ["sensor", "time"], fetchSize: 2 }
        await cassandra.pollTable(table)
        assert.equal((await docs()).length, 3)
        await admin.execute("DELETE FROM qes_test.readings WHERE sensor = 'S2'")
        await cassandra.pollTable(table)
        assert.deepEqual((await docs()).map(d => d.sensor), ["S1", "S1"])
        await admin.shutdown()
    })
})
