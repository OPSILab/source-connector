// What the tables of the SQL connector that are not SQL share (the plugins with tableClients: googlesheets, deltalake,
// iceberg, hive, hudi, prometheus, loki; utils/plugins.js): their rows page by page, the files of MinIO / S3 (the
// minio package of the suite), the Avro files of Iceberg and Hudi, the HTTP APIs of Prometheus and Loki (durations,
// windows of time, series as rows). The same file is in the Source-Connector (the copy of the rows) and the
// Query-Engine (the Simple search reads them live).
//
// The adapter of a table (its plugin): open(connection) -> { pages(entry, size, options): async generator of arrays of
// rows (plain objects), close() }

const zlib = require("zlib")
const { parquetRows } = require("./parquetFiles")
const { plainValue } = require("./sourceOrigins")

// ---- pages of rows

async function* inPages(rowsOfParts, size) {
    let page = []
    for await (const rows of rowsOfParts) {
        for (const row of rows) {
            page.push(row)
            if (page.length >= size) {
                yield page
                page = []
            }
        }
    }
    if (page.length)
        yield page
}

// ---- MinIO / S3 (the minio package of the suite)

function objectStore(connection, driver) {
    const Minio = driver("minio")
    const { host, port, ssl, user, password, database: bucket, options = {} } = connection
    const client = new Minio.Client({
        endPoint: String(host).replace(/^https?:\/\//i, "").replace(/\/+$/, ""),
        ...(port ? { port: Number(port) } : {}), useSSL: !!ssl, accessKey: user, secretKey: password, ...options
    })
    return {
        list: prefix => new Promise((resolve, reject) => {
            const names = []
            const stream = client.listObjectsV2(bucket, prefix, true)
            stream.on("data", item => item.name && names.push(item.name))
            stream.on("error", reject)
            stream.on("end", () => resolve(names.sort()))
        }),
        async get(key) {
            const stream = await client.getObject(bucket, key)
            const chunks = []
            for await (const chunk of stream)
                chunks.push(chunk)
            return Buffer.concat(chunks)
        },
        // a location of the table files: s3://bucket/key (s3a, s3n, gs...: the same) -> key; another server or a
        // file:// location: what follows /<bucket>/; a relative path as it is
        keyOf(location) {
            const text = String(location)
            const uri = /^[a-z0-9]+:\/\/([^/]*)\/(.*)$/i.exec(text)
            if (uri && uri[1] === bucket)
                return uri[2]
            const inside = text.indexOf(`/${bucket}/`)
            if (inside >= 0)
                return text.slice(inside + bucket.length + 2)
            return uri ? uri[2] : text
        }
    }
}

const folderOf = table => String(table || "").trim().replace(/^\/+|\/+$/g, "")

// ---- Avro (the manifests of Iceberg): object container files, the types of their schema

function avroReader(buffer) {
    let pos = 0
    const reader = {
        get pos() { return pos },
        long() {
            let n = 0n, shift = 0n, byte
            do {
                byte = buffer[pos++]
                n |= BigInt(byte & 0x7f) << shift
                shift += 7n
            } while (byte & 0x80)
            const value = (n >> 1n) ^ -(n & 1n)
            return Number.isSafeInteger(Number(value)) ? Number(value) : String(value)
        },
        bytes() {
            const length = reader.long()
            const value = buffer.subarray(pos, pos + length)
            pos += length
            return value
        },
        fixed(size) {
            const value = buffer.subarray(pos, pos + size)
            pos += size
            return value
        },
        float() { const v = buffer.readFloatLE(pos); pos += 4; return v },
        double() { const v = buffer.readDoubleLE(pos); pos += 8; return v },
        boolean() { return buffer[pos++] === 1 },
        done: () => pos >= buffer.length
    }
    return reader
}

// A value of the type `schema` (named types known in `names`)
function avroValue(r, schema, names) {
    if (typeof schema == "string") {
        switch (schema) {
            case "null": return null
            case "boolean": return r.boolean()
            case "int": case "long": return r.long()
            case "float": return r.float()
            case "double": return r.double()
            case "bytes": return Buffer.from(r.bytes())
            case "string": return r.bytes().toString("utf8")
            default:
                if (!names[schema])
                    throw new Error(`Avro: unknown type ${schema}`)
                return avroValue(r, names[schema], names)
        }
    }
    if (Array.isArray(schema))
        return avroValue(r, schema[r.long()], names)
    const name = schema.name && (schema.namespace && !schema.name.includes(".") ? `${schema.namespace}.${schema.name}` : schema.name)
    switch (schema.type) {
        case "record": case "error": {
            if (name) { names[name] = schema; names[schema.name] = schema }
            const value = {}
            for (const field of schema.fields)
                value[field.name] = avroValue(r, field.type, names)
            return value
        }
        case "enum":
            if (name) { names[name] = schema; names[schema.name] = schema }
            return schema.symbols[r.long()]
        case "fixed":
            if (name) { names[name] = schema; names[schema.name] = schema }
            return Buffer.from(r.fixed(schema.size))
        case "array": case "map": {
            const out = schema.type == "array" ? [] : {}
            for (let count = r.long(); count !== 0; count = r.long()) {
                if (count < 0) { count = -count; r.long() } // the size of the block, not needed
                for (let i = 0; i < count; i++) {
                    if (schema.type == "array")
                        out.push(avroValue(r, schema.items, names))
                    else
                        out[r.bytes().toString("utf8")] = avroValue(r, schema.values, names)
                }
            }
            return out
        }
        default:
            return avroValue(r, schema.type, names)
    }
}

// The records of an Avro object container file
async function avroRecords(buffer) {
    const r = avroReader(buffer)
    if (buffer.subarray(0, 4).toString("latin1") !== "Obj\x01")
        throw new Error("Avro: not an object container file")
    r.fixed(4)
    const meta = avroValue(r, { type: "map", values: "bytes" }, {})
    const schema = JSON.parse(meta["avro.schema"].toString("utf8"))
    const codec = meta["avro.codec"] ? meta["avro.codec"].toString("utf8") : "null"
    const sync = r.fixed(16)
    const records = []
    const names = {}
    while (!r.done()) {
        const count = r.long()
        let block = Buffer.from(r.bytes())
        if (codec == "deflate")
            block = zlib.inflateRawSync(block)
        else if (codec == "snappy") {
            const { snappyUncompress } = await import("hysnappy")
            const input = block.subarray(0, block.length - 4) // the CRC32 at the end
            block = Buffer.from(snappyUncompress(input, uncompressedLength(input)))
        }
        else if (codec != "null")
            throw new Error(`Avro: codec ${codec} not supported`)
        const br = avroReader(block)
        for (let i = 0; i < count; i++)
            records.push(avroValue(br, schema, names))
        if (!r.fixed(16).equals(sync))
            throw new Error("Avro: wrong sync marker")
    }
    return records
}
// the length written at the beginning of a snappy block (an unsigned varint)
function uncompressedLength(input) {
    let n = 0, shift = 0, i = 0, byte
    do {
        byte = input[i++]
        n += (byte & 0x7f) * 2 ** shift
        shift += 7
    } while (byte & 0x80)
    return n
}

// ---- Prometheus, Loki (their HTTP APIs: query_range over the last entry.range)

const UNITS = { ms: 0.001, s: 1, m: 60, h: 3600, d: 86400, w: 604800, y: 31536000 }
// A duration in seconds: a number (of seconds) or a text as Prometheus writes it (30s, 5m, 1h, 7d, 1h30m); `fallback`
// when absent, NaN when it is not a duration
function seconds(value, fallback) {
    if (value === undefined || value === null || value === "")
        return fallback
    if (typeof value == "number")
        return value > 0 && Number.isFinite(value) ? value : NaN
    const text = String(value).trim()
    const parts = text.match(/\d+(?:\.\d+)?(?:ms|s|m|h|d|w|y)?/g)
    if (!parts || parts.join("") !== text)
        return NaN
    const total = parts.reduce((sum, part) => {
        const [, number, unit] = part.match(/^(\d+(?:\.\d+)?)(ms|s|m|h|d|w|y)?$/)
        return sum + Number(number) * UNITS[unit || "s"]
    }, 0)
    return total > 0 ? total : NaN
}

// The address of the server: connection.host a host (with port and ssl) or a whole address (with a path)
function serverUrl(connection, defaultPort) {
    const host = String(connection.host || "")
    if (/^https?:\/\//i.test(host))
        return host.replace(/\/+$/, "")
    return `${connection.ssl ? "https" : "http"}://${host}:${connection.port || defaultPort}`
}

function serverHeaders(connection) {
    const headers = {}
    if (connection.user)
        headers.Authorization = "Basic " + Buffer.from(`${connection.user}:${connection.password || ""}`).toString("base64")
    if (connection.token)
        headers.Authorization = "Bearer " + connection.token
    if (connection.tenant)
        headers["X-Scope-OrgID"] = String(connection.tenant)
    return { ...headers, ...(connection.options?.headers || {}) }
}

// A request to the API of Prometheus / Loki -> its data; its own error message when it answers with an error
async function seriesRequest(name, method, url, params, connection) {
    const httpClient = require("./httpClient")
    const config = { headers: serverHeaders(connection), ...(connection.options?.timeout ? { timeout: connection.options.timeout } : {}) }
    let answer
    try {
        answer = method == "post"
            ? (await httpClient.post(url, new URLSearchParams(Object.entries(params).map(([k, v]) => [k, String(v)])), config)).data
            : (await httpClient.get(url, { ...config, params })).data
    }
    catch (error) {
        const data = error.response?.data
        const message = typeof data == "object" && data ? data.error : typeof data == "string" ? data.trim().slice(0, 300) : ""
        throw new Error(`${name}: ${message || error.message}`)
    }
    if (!answer || typeof answer != "object" || answer.status !== "success")
        throw new Error(`${name}: ${answer?.error || "not an answer of its API"}`)
    return answer.data || {}
}

const SERIES_COLUMNS = ["timestamp", "timestampNs", "value", "histogram", "line", "metadata"]
// The labels of a series or a stream as columns (a label named as a column of the row: label_<name>)
const labelColumns = labels => Object.fromEntries(Object.entries(labels || {}).map(([k, v]) => [SERIES_COLUMNS.includes(k) ? "label_" + k : k, v]))
const pointValue = value => {
    const number = Number(value)
    return Number.isFinite(number) ? number : String(value)
}
const nanosDate = ns => new Date(Number(BigInt(ns) / 1000000n))

// The rows of a query_range answer: matrix (Prometheus, the metric queries of Loki), vector, scalar, streams (Loki)
function seriesRows(data) {
    const result = Array.isArray(data?.result) ? data.result : []
    switch (data?.resultType) {
        case "matrix":
            return result.flatMap(series => [
                ...(series.values || []).map(([time, value]) => ({ ...labelColumns(series.metric), timestamp: new Date(time * 1000), value: pointValue(value) })),
                ...(series.histograms || []).map(([time, histogram]) => ({ ...labelColumns(series.metric), timestamp: new Date(time * 1000), histogram }))
            ])
        case "vector":
            return result.map(series => series.histogram
                ? { ...labelColumns(series.metric), timestamp: new Date(series.histogram[0] * 1000), histogram: series.histogram[1] }
                : { ...labelColumns(series.metric), timestamp: new Date(series.value[0] * 1000), value: pointValue(series.value[1]) })
        case "scalar": case "string":
            return Array.isArray(data.result) && data.result.length == 2 ? [{ timestamp: new Date(data.result[0] * 1000), value: pointValue(data.result[1]) }] : []
        case "streams":
            return result.flatMap(stream => (stream.values || []).map(([ns, line, metadata]) => ({
                ...labelColumns(stream.stream), timestamp: nanosDate(ns), timestampNs: String(ns), line,
                ...(metadata && typeof metadata == "object" && Object.keys(metadata).length ? { metadata } : {})
            })))
    }
    return []
}

// The time read by a poll: [start, end] in seconds. end: now (minus entry.lag); start: after the position of the
// poll before (incremental), else entry.startValue (the first incremental poll), else end - entry.range
function timeWindow(entry, options) {
    const end = Date.now() / 1000 - seconds(entry.lag, 0)
    const range = seconds(entry.range, 3600)
    const step = seconds(entry.step, Math.max(15, Math.ceil(range / 1000)))
    const begin = options.incremental && entry.startValue !== undefined ? new Date(entry.startValue).getTime() / 1000 : end - range
    return { end, range, step, begin }
}
const LOKI_CHUNK = 86400 // a request of Loki covers at most a day (under its max_query_length, 721h by default) and
// MAX_POINTS steps (it checks the resolution of the log queries too)
const MAX_POINTS = 10000 // the points of a series in a request (Prometheus refuses more than 11000)

// A page with the position reached (incremental polls): page.position, saved by the sqlConnector
const withPosition = (rows, position) => Object.assign(rows, { position })


// The rows of a source (all of them, at most `max`) -> { rows, truncated }
async function readRows(session, entry, max, size = 1000) {
    const rows = []
    for await (const page of session.pages(entry, size)) {
        for (const row of page) {
            if (rows.length >= max)
                return { rows, truncated: true }
            rows.push(plainValue(row))
        }
    }
    return { rows, truncated: false }
}

module.exports = { inPages, objectStore, folderOf, avroRecords, uncompressedLength, readRows, seconds, serverUrl, serverHeaders, seriesRequest, seriesRows, timeWindow, LOKI_CHUNK, MAX_POINTS, withPosition }
