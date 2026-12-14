// Parquet files of MinIO (utils/parquetFiles.js, minioConnector.getObject): read as an array of rows. The files of
// test/fixtures/parquet were written by pyarrow, with snappy and zstd.
const { load, stub, setBaseConfig, config } = require("./helpers/env")
const { test, describe, before } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")
const { Readable } = require("stream")

const FIXTURES = path.join(__dirname, "fixtures", "parquet")
const files = {}
let parquet, minio

before(() => {
    // the MinIO client: the files of `files`, in chunks
    require("minio").Client.prototype.getObject = function (bucket, name, callback) {
        const content = files[name]
        if (content === undefined)
            return callback(new Error("NoSuchKey"))
        const chunks = []
        for (let i = 0; i < content.length; i += 500)
            chunks.push(content.subarray(i, i + 500))
        callback(null, Readable.from(chunks))
    }
    stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))
    // loading the connector: no bucket notifications, no sync
    setBaseConfig({ minioConfig: { ...config.minioConfig, subscribe: { all: false, buckets: [] } }, doNotSyncAtStart: true, syncInterval: 0 })
    parquet = load("utils/parquetFiles.js")
    minio = load("inputConnectors/minioConnector.js")
})

const EXPECTED = [
    { id: 1, sensor: "S1", city: "Rome", value: 21.5, at: new Date("2026-11-01T10:00:00.100Z"), big: "9007199254740993", tags: ["roof", "north"], raw: "aGk=" },
    { id: 2, sensor: "S2", city: "Sofia", value: 19, at: new Date("2026-11-01T10:00:01Z"), big: 7, tags: [], raw: null },
    { id: 3, sensor: "S3", city: null, value: 18.25, at: null, big: 8, tags: null, raw: "AAE=" }
]

describe("Parquet files", () => {
    test("snappy and zstd: one object per row; dates as dates, 64-bit integers numbers when exact, binary base64", async () => {
        for (const name of ["readings.snappy.parquet", "readings.zstd.parquet"])
            assert.deepEqual(await parquet.parquetRows(fs.readFileSync(path.join(FIXTURES, name))), EXPECTED)
        assert.deepEqual(["parquet", "PARQUET", "csv", undefined].map(parquet.isParquet), [true, true, false, false])
    })

    test("minioConnector.getObject: a .parquet file read whole (binary, in chunks) and parsed; a broken one: an error", async () => {
        files["readings.parquet"] = fs.readFileSync(path.join(FIXTURES, "readings.snappy.parquet"))
        files["broken.parquet"] = Buffer.from("PAR1 not really")
        const rows = await minio.getObject("bucket", "readings.parquet", "parquet")
        assert.deepEqual(rows, EXPECTED)
        assert.doesNotThrow(() => JSON.stringify(rows)) // no BigInt left
        await assert.rejects(minio.getObject("bucket", "broken.parquet", "parquet"))
        // the other files as before
        files["a.json"] = Buffer.from('[{"x":1}]')
        assert.deepEqual(await minio.getObject("bucket", "a.json", "json"), [{ x: 1 }])
    })
})
