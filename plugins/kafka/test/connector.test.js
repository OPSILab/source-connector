// kafkaConnector: the messages of Kafka topics into the "kafka" collection. The brokers are the fake of
// helpers/fakeKafka.js (the part of kafkajs the connector uses); the documents are stored in the real test MongoDB.
const { load, config, resetConfig } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { createFakeKafka } = require("../../../test/helpers/fakeKafka")
const { test, describe, before, after, beforeEach, afterEach } = require("node:test")
const assert = require("node:assert/strict")

let kafka, Kf, fake, nosql

const docs = async () => (await db.docs(Kf)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId), undefined, { numeric: true }))
const BROKERS = ["kafka1:9092", "kafka2:9092"]
const entry = (extra = {}) => ({ name: "Orders", connection: { brokers: BROKERS, sasl: { mechanism: "SCRAM-SHA-512", username: "reader", password: "secret" } }, topic: "orders", batchSize: 2, ...extra })
const ORIGIN = "kafka://kafka1:9092,kafka2:9092/orders"

before(async () => {
    await db.setup(__filename)
    kafka = load("plugins/kafka/connector.js")
    nosql = load("plugins/kafka/client.js")
    Kf = load("utils/collections.js").collectionModel("kafka")
})
after(async () => {
    await kafka.stop()
    kafka.setClientFactory()
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    fake = createFakeKafka()
    kafka.setClientFactory(fake.client)
})
afterEach(async () => {
    await kafka.stop()
    resetConfig()
})

const start = async topics => {
    await kafka.startTopics(topics)
    await fake.settled()
}

describe("the messages of a topic", () => {
    test("json (default), append: every message a document; the position committed in the group; credentials only in the client", async () => {
        fake.produce("orders", [
            { key: "o1", value: { id: 1, item: "Pecorino", source: "shop" } },
            { value: 42 },
            { value: "not json" },
            { key: "o2", value: { id: 2, item: "Prosciutto", kafkaOffset: "theirs" } },
            { value: [1, 2] }
        ])
        await start([entry()])
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.id, d.item, d.value]), [
            ["0:0", 1, "Pecorino", undefined], ["0:1", undefined, undefined, 42], ["0:2", undefined, undefined, "not json"],
            ["0:3", 2, "Prosciutto", undefined], ["0:4", undefined, undefined, [1, 2]]
        ])
        assert.deepEqual([stored[0].source, stored[0].source_original, stored[0].kafkaKey, stored[0].kafkaPartition, stored[0].kafkaOffset], [ORIGIN, "shop", "o1", 0, 0])
        assert.ok(stored[0].kafkaTimestamp instanceof Date)
        assert.equal(stored[1].kafkaKey, null)
        assert.deepEqual([stored[3].kafkaOffset, stored[3].kafkaOffset_original], [3, "theirs"])
        assert.deepEqual(fake.committed["source-connector:Orders"], { orders: { 0: 5 } })
        assert.deepEqual(fake.clients[0].connection.sasl, { mechanism: "SCRAM-SHA-512", username: "reader", password: "secret" })
        assert.equal(fake.clients[0].options.clientId, "source-connector")
        assert.ok(!JSON.stringify(stored).includes("secret"))

        // new messages while consuming
        fake.produce("orders", [{ value: { id: 3 } }])
        await fake.settled()
        assert.deepEqual((await docs()).map(d => d.sourceId), ["0:0", "0:1", "0:2", "0:3", "0:4", "0:5"])
    })

    test("read again (a restart before the commit): the copies replaced, never twice; another groupId reads it all again", async () => {
        fake.produce("orders", [{ value: { id: 1 } }, { value: { id: 2 } }, { value: { id: 3 } }])
        await start([entry()])
        await kafka.stop()
        fake.committed["source-connector:Orders"].orders[0] = 1
        await start([entry()])
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.id]), [["0:0", 1], ["0:1", 2], ["0:2", 3]])
        await kafka.stop()
        await start([entry({ groupId: "another" })])
        assert.equal((await docs()).length, 3)
        assert.deepEqual(fake.committed.another, { orders: { 0: 3 } })
    })

    test("text, partitions, fromBeginning false: only what arrives after the first start", async () => {
        fake.produce("orders", [{ value: "{\"old\":true}" }], { partition: 0 })
        fake.produce("orders", [{ value: "old too" }], { partition: 1 })
        await start([entry({ format: "text", fromBeginning: false })])
        assert.equal((await docs()).length, 0)
        fake.produce("orders", [{ value: "{\"new\":1}" }], { partition: 1 })
        await fake.settled()
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.value, d.kafkaPartition]), [["1:1", "{\"new\":1}", 1]])
    })

    test("upsert: one document per key, the latest; a tombstone removes it; a message without key appended", async () => {
        fake.produce("orders", [
            { key: "a", value: { qty: 1 } }, { key: "b", value: { qty: 2 } }, { key: "a", value: { qty: 3 } },
            { key: "b", value: null }, { value: { qty: 9 } }, { key: { id: 7 }, value: { qty: 7 } }
        ])
        await start([entry({ mode: "upsert" })])
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.qty]), [["0:4", 9], ["7", 7], ["a", 3]])
        fake.produce("orders", [{ key: "a", value: null }, { key: "c", value: { qty: 4 } }])
        await fake.settled()
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.qty]), [["0:4", 9], ["7", 7], ["c", 4]])
    })
})

describe("Debezium", () => {
    const key = id => ({ schema: { type: "struct" }, payload: { id } })
    const event = (op, before, after) => ({ schema: { type: "struct" }, payload: { op, before, after, source: { db: "shop", schema: "public", table: "orders" }, ts_ms: 1 } })

    test("c / r / u: the row after the change, by its key; d: removed; the tombstones skipped; t: everything removed", async () => {
        fake.produce("orders", [
            { key: key(1), value: event("r", null, { id: 1, item: "Pecorino" }) },
            { key: key(2), value: event("c", null, { id: 2, item: "Prosciutto" }) },
            { key: key(1), value: event("u", { id: 1, item: "Pecorino" }, { id: 1, item: "Pecorino romano" }) },
            { key: key(2), value: event("d", { id: 2, item: "Prosciutto" }, null) },
            { key: key(2), value: null },
            // without the schema (schemas.enable=false)
            { key: { id: 3 }, value: { op: "c", before: null, after: { id: 3, item: "Burrata" }, source: { db: "shop", table: "orders" } } },
            // a table without primary key: appended
            { key: null, value: event("c", null, { note: "no key" }) },
            { value: { not: "an event" } }
        ])
        await start([entry({ format: "debezium" })])
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.item ?? d.note, d.debeziumOp, d.debeziumTable]), [
            ["0:6", "no key", "c", "shop.public.orders"], ["1", "Pecorino romano", "u", "shop.public.orders"], ["3", "Burrata", "c", "shop.orders"]
        ])
        fake.produce("orders", [{ key: null, value: event("t", null, null) }, { key: key(4), value: event("c", null, { id: 4 }) }])
        await fake.settled()
        assert.deepEqual((await docs()).map(d => d.sourceId), ["4"])
    })
})

describe("failures and configuration", () => {
    test("a write that fails: nothing committed, the consumer stops (kafkajs restarts it), the messages read again later", async () => {
        fake.produce("orders", [{ value: { id: 1 } }])
        const insertMany = Kf.insertMany
        Kf.insertMany = async () => { throw new Error("MongoDB down") }
        try {
            await start([entry()])
        }
        finally {
            Kf.insertMany = insertMany
        }
        assert.equal(fake.committed["source-connector:Orders"], undefined)
        await kafka.stop()
        await start([entry()])
        assert.deepEqual((await docs()).map(d => d.id), [1])
    })

    test("brokers that do not answer at the start: tried again every retryInterval", async () => {
        fake.produce("orders", [{ value: { id: 1 } }])
        let attempts = 0
        kafka.setClientFactory((connection, options) => {
            const client = fake.client(connection, options)
            return { ...client, consumer: opts => Object.assign(client.consumer(opts), attempts++ < 2 ? { connect: async () => { throw new Error("ECONNREFUSED") } } : {}) }
        })
        config.kafkaConnectorConfig.retryInterval = 20
        await kafka.startTopics([entry()])
        for (let i = 0; i < 200 && (await docs()).length == 0; i++)
            await new Promise(resolve => setTimeout(resolve, 10))
        assert.deepEqual([attempts, (await docs()).map(d => d.id)], [3, [1]])
    })

    test("checks: a bad topic, a topic twice, a collection written nowhere: not read", async () => {
        assert.deepEqual(kafka.checkTopic({ connection: {}, topic: "a b", format: "avro", mode: "merge", sasl: 1, groupId: 3 }), [
            "connection.brokers is needed (host:port, a list or separated by commas)", "topic is needed (letters, digits, . _ -)",
            "format must be json / text / debezium", "mode must be append / upsert", "groupId must be a text"
        ])
        assert.match(kafka.checkTopic(entry({ connection: { brokers: "k:9092", sasl: { mechanism: "gssapi" } } }))[0], /connection.sasl/)
        assert.deepEqual(kafka.checkTopic(entry({ connection: { brokers: "k1:9092, k2:9092" } })), [])
        assert.equal(kafka.originOf({ connection: { brokers: "user:pw@k1:9092, k2:9092" }, topic: "t" }), "kafka://k1:9092,k2:9092/t")

        fake.produce("orders", [{ value: { id: 1 } }])
        await start([{ name: "Bad", connection: {}, topic: "orders" }, entry(), entry({ name: "Again" })])
        assert.equal(fake.clients.length, 1)
        await kafka.stop()
        await db.clean()
        config.collections.kafka = { ...config.collections.kafka, toMongo: false, toPostgres: false }
        await start([entry({ groupId: "g2" })])
        assert.equal(fake.clients.length, 1)
    })

    test("kafkaRecord, kafkaKey (shared with the Query-Engine)", () => {
        const m = (key, value, offset = 0) => ({ key: key === null ? null : Buffer.from(typeof key == "string" ? key : JSON.stringify(key)), value: value === null ? null : Buffer.from(typeof value == "string" ? value : JSON.stringify(value)), offset: String(offset), timestamp: "1000" })
        assert.equal(nosql.kafkaKey(Buffer.from(JSON.stringify({ b: 2, a: 1 }))), "{\"a\":1,\"b\":2}")
        assert.equal(nosql.kafkaKey(Buffer.from("plain")), "plain")
        assert.equal(nosql.kafkaKey(null), null)
        assert.deepEqual(nosql.kafkaRecord(m("k", { x: 1 }, 5), 2), { action: "append", key: "k", fields: { x: 1, kafkaKey: "k", kafkaPartition: 2, kafkaOffset: 5, kafkaTimestamp: new Date(1000) } })
        assert.equal(nosql.kafkaRecord(m(null, null), 0).action, "skip")
        assert.equal(nosql.kafkaRecord(m("k", null), 0, { mode: "upsert" }).action, "delete")
        assert.equal(nosql.kafkaSourceId({ action: "append" }, 1, "7"), "1:7")
    })
})

// A real Kafka only with KAFKA_TEST_BROKERS (e.g. 127.0.0.1:9094: the kafka of docker-compose.test-heavy.yml,
// npm run test:db:heavy)
describe("a real Kafka (KAFKA_TEST_BROKERS)", () => {
    test("the messages of a topic; after a restart only the new ones (the position committed in the group)", async t => {
        if (!process.env.KAFKA_TEST_BROKERS)
            return t.skip("no KAFKA_TEST_BROKERS")
        const brokers = process.env.KAFKA_TEST_BROKERS.split(",")
        const { Kafka, logLevel } = require("kafkajs")
        const client = new Kafka({ clientId: "qes-test", brokers, logLevel: logLevel.NOTHING })
        const topic = `qes-test-${Date.now()}`
        const admin = client.admin()
        const producer = client.producer()
        await admin.connect()
        await admin.createTopics({ topics: [{ topic, numPartitions: 1 }], waitForLeaders: true })
        await producer.connect()
        const send = (...items) => producer.send({ topic, messages: items.map(item => ({ key: String(item.id), value: JSON.stringify(item) })) })
        const waitForDocs = async n => {
            const end = Date.now() + 30000
            while ((await docs()).length < n && Date.now() < end)
                await new Promise(resolve => setTimeout(resolve, 200))
        }
        try {
            kafka.setClientFactory() // the real kafkajs
            const real = { name: "Real", connection: { brokers }, topic, groupId: topic + "-group" }
            await send({ id: 1, item: "Pecorino" }, { id: 2, item: "Prosciutto" })
            await kafka.startTopics([real])
            await waitForDocs(2)
            assert.deepEqual((await docs()).map(d => d.item).sort(), ["Pecorino", "Prosciutto"])
            await kafka.stop()
            await send({ id: 3, item: "Mozzarella" })
            await kafka.startTopics([real])
            await waitForDocs(3)
            await new Promise(resolve => setTimeout(resolve, 1000)) // nothing read twice
            assert.deepEqual((await docs()).map(d => d.item).sort(), ["Mozzarella", "Pecorino", "Prosciutto"])
        }
        finally {
            await kafka.stop()
            await producer.disconnect()
            await admin.deleteTopics({ topics: [topic] }).catch(() => { })
            await admin.disconnect()
        }
    })
})
