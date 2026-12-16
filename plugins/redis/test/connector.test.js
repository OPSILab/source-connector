// redisConnector: the keys and the streams of Redis into the "redis" collection. On a real Redis (REDIS_TEST_URL,
// default the redis of docker-compose.test.yml); without it the tests that need it are skipped.
const { load, config } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")

const REDIS_URL = process.env.REDIS_TEST_URL || "redis://127.0.0.1:6380"
const DB = 7 // a database of its own on the test server

let redisConnector, Redis, redis, connection, available

const docs = async (filter = {}) => (await db.docs(Redis, filter)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId), undefined, { numeric: true }))

before(async () => {
    await db.setup(__filename)
    redisConnector = load("plugins/redis/connector.js")
    Redis = load("utils/collections.js").collectionModel("redis")
    const url = new URL(REDIS_URL)
    connection = { host: url.hostname, port: Number(url.port || 6379), db: DB, ...(url.password ? { password: decodeURIComponent(url.password) } : {}) }
    const IORedis = require("ioredis")
    redis = new IORedis({ ...connection, lazyConnect: true, maxRetriesPerRequest: 1, retryStrategy: () => null })
    redis.on("error", () => { })
    try {
        await redis.connect()
        available = true
    }
    catch {
        available = false
    }
})
after(async () => {
    if (available) {
        await redis.flushdb()
        redis.disconnect()
    }
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    if (available)
        await redis.flushdb()
})

// true when skipped (t.skip only marks the test: the caller returns)
const skipWithout = t => !available && (t.skip(`no Redis at ${REDIS_URL} (npm run test:db, or REDIS_TEST_URL)`), true)

describe("keys (match)", () => {
    test("one document per key, by type; read again: replaced", async t => {
        if (skipWithout(t)) return
        await redis.hset("sensor:1", { city: "Rome", temperature: "21.5", code: "007", key: "own key", active: "true" })
        await redis.set("sensor:2", JSON.stringify({ city: "Sofia", temperature: 9 }))
        await redis.set("sensor:3", "just text")
        await redis.rpush("sensor:4", "a", "5", "{\"x\":1}")
        await redis.sadd("sensor:5", "red")
        await redis.zadd("sensor:6", 2, "b", 1, "a")
        await redis.xadd("sensor:7", "*", "t", "1") // a stream: not in the keys
        await redis.set("other:1", "not matched")
        const entry = { name: "Sensors", connection, match: "sensor:*", batchSize: 2 }
        await redisConnector.pollSource(entry)
        const stored = await docs()
        const origin = `redis://${connection.host}:${connection.port}/${DB}/keys/sensor:*`
        assert.deepEqual(stored.map(d => [d.sourceId, d.redisType]), [["sensor:1", "hash"], ["sensor:2", "string"], ["sensor:3", "string"], ["sensor:4", "list"], ["sensor:5", "set"], ["sensor:6", "zset"]])
        assert.ok(stored.every(d => d.source == origin && d.key == d.sourceId && d.datePolled instanceof Date))
        // values parsed when they are JSON; "007" stays text; a field `key` kept aside
        assert.deepEqual([stored[0].city, stored[0].temperature, stored[0].code, stored[0].active, stored[0].key_original], ["Rome", 21.5, "007", true, "own key"])
        assert.deepEqual([stored[1].city, stored[1].temperature], ["Sofia", 9])
        assert.equal(stored[2].value, "just text")
        assert.deepEqual(stored[3].values, ["a", 5, { x: 1 }])
        assert.deepEqual(stored[4].values, ["red"])
        assert.deepEqual(stored[5].members, [{ member: "a", score: 1 }, { member: "b", score: 2 }])

        await redis.del("sensor:3", "sensor:4", "sensor:5", "sensor:6")
        await redis.hset("sensor:1", "city", "Milan")
        await redisConnector.pollSource(entry)
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.city]), [["sensor:1", "Milan"], ["sensor:2", "Sofia"]])
    })

    test("types: only some; parseValues false: everything as text", async t => {
        if (skipWithout(t)) return
        await redis.hset("s:1", { n: "1" })
        await redis.set("s:2", "2")
        await redisConnector.pollSource({ name: "Hashes", connection, match: "s:*", types: ["hash"], parseValues: false })
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.n]), [["s:1", "1"]])
    })
})

describe("streams", () => {
    test("one document per entry, only the new ones at each poll", async t => {
        if (skipWithout(t)) return
        for (let i = 1; i <= 5; i++)
            await redis.xadd("readings", `1700000000000-${i}`, "sensor", "S" + i, "value", String(i * 1.5))
        const entry = { name: "Readings", connection, stream: "readings", batchSize: 2 }
        await redisConnector.pollSource(entry)
        let stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.streamId, d.sensor, d.value]), [1, 2, 3, 4, 5].map(i => [`1700000000000-${i}`, `1700000000000-${i}`, "S" + i, i * 1.5]))
        assert.equal(stored[0].source, `redis://${connection.host}:${connection.port}/${DB}/stream/readings`)

        await redisConnector.pollSource(entry) // nothing new
        assert.equal((await docs()).length, 5)
        await redis.xadd("readings", "1700000000001-0", "sensor", "S6", "value", "9")
        await redisConnector.pollSource(entry)
        stored = await docs()
        assert.deepEqual(stored.map(d => d.sensor), ["S1", "S2", "S3", "S4", "S5", "S6"])
    })
})

describe("configuration", () => {
    test("checkSource, the values read as JSON", () => {
        assert.deepEqual(redisConnector.checkSource({ connection: { host: "r" }, match: "a:*" }), [])
        assert.match(redisConnector.checkSource({ connection: { host: "r" } }).join(), /one of match/)
        assert.match(redisConnector.checkSource({ connection: { host: "r" }, match: "a", stream: "b" }).join(), /one of match/)
        assert.match(redisConnector.checkSource({ connection: {}, match: "a" }).join(), /connection.host/)
        assert.match(redisConnector.checkSource({ connection: { host: "r", db: "x" }, match: "a" }).join(), /db must be a number/)
        assert.match(redisConnector.checkSource({ connection: { host: "r" }, match: "a", types: ["stream"] }).join(), /types must be/)
        const p = text => redisConnector.parsed(text, true)
        assert.deepEqual([p("21.5"), p("-3"), p("007"), p("true"), p("null"), p("[1]"), p("{\"a\":1}"), p("\"q\""), p("hello"), p(" 4 ")], [21.5, -3, "007", true, null, [1], { a: 1 }, "\"q\"", "hello", 4])
        assert.equal(redisConnector.originOf({ connection: { host: "r", password: "secret" }, match: "a:*" }), "redis://r:6379/0/keys/a:*")
    })

    test("pollRedis: a source with a bad configuration, or a server that does not answer, does not stop the others", async t => {
        if (skipWithout(t)) return
        await redis.set("ok:1", "fine")
        config.redisConnectorConfig.sources = [
            { name: "Broken", connection, match: "ok:*", stream: "x" },
            { name: "Unreachable", connection: { ...connection, port: 1 }, match: "ok:*" },
            { name: "Good", connection, match: "ok:*" }
        ]
        await redisConnector.pollRedis()
        assert.deepEqual((await docs()).map(d => d.value), ["fine"])
    })
})

describe("streams followed (subscribe)", () => {
    const eventually = async (check, timeout = 8000) => {
        const end = Date.now() + timeout
        while (!(await check())) {
            if (Date.now() > end)
                throw new Error("not reached in time: " + JSON.stringify(await ids()))
            await new Promise(resolve => setTimeout(resolve, 30))
        }
    }
    const ids = async () => (await docs()).map(d => d.reading)

    test("the whole stream first, then the new entries as they arrive; a restart goes on from the last id", async t => {
        if (skipWithout(t)) return
        const source = { name: "Live", connection, stream: "live", subscribe: true }
        await redis.xadd("live", "*", "reading", "1")
        await redis.xadd("live", "*", "reading", "2")
        try {
            redisConnector.subscribeSources([source])
            await eventually(async () => (await ids()).join() == "1,2")
            await redis.xadd("live", "*", "reading", "3")
            await eventually(async () => (await ids()).join() == "1,2,3")
            redisConnector.stop()
            await redis.xadd("live", "*", "reading", "4")
            redisConnector.subscribeSources([source])
            await eventually(async () => (await ids()).join() == "1,2,3,4")
            assert.equal((await docs()).length, 4)
            // the polls leave it out
            await redisConnector.pollRedis([{ ...source, connection: { host: "127.0.0.1", port: 1 } }])
        }
        finally {
            redisConnector.stop()
        }
    })

    test("checks: subscribe only for streams, true or false", () => {
        assert.deepEqual(redisConnector.checkSource({ connection: { host: "r" }, match: "a:*", subscribe: true }), ["subscribe is only for a stream (the keys of a pattern are read by the polls)"])
        assert.deepEqual(redisConnector.checkSource({ connection: { host: "r" }, stream: "s", subscribe: 1 }), ["subscribe must be true or false"])
    })
})
