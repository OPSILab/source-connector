// The tables of the sqlConnector that are not SQL (utils/sqlClients.js: client googlesheets, deltalake, iceberg, hudi,
// hive, prometheus, loki): their rows read page by page, the whole table (Prometheus, Loki: the last range of time) at
// every poll. The same file is in the Source-Connector (the copy of the
// rows) and the Query-Engine (the Simple search reads them live).
//
//   googlesheets  a sheet of a Google spreadsheet (Google Sheets API v4): connection.database the id of the spreadsheet
//                 (in its url: /spreadsheets/d/<id>/), table the sheet ("Sheet1") or a range ("Sheet1!A1:F"); the first
//                 row holds the names of the columns, every other row is a document. Access: connection.apiKey (a sheet
//                 that anyone with the link can see), or a service account the sheet is shared with:
//                 connection.options.credentials ({ client_email, private_key }) or options.keyFilename (its JSON key).
//                 connection.host: another address of the API (default https://sheets.googleapis.com).
//   deltalake     a Delta Lake table on MinIO / S3: connection.host / port / ssl the server, user / password the access
//                 key and the secret key, database the bucket, table the folder of the table (the one with _delta_log).
//                 The Parquet files of the current version (its log: checkpoint and commits), with the values of the
//                 partition columns. Not supported (an error, not wrong rows): deletion vectors, column mapping.
//   iceberg       an Iceberg table on MinIO / S3, connected as deltalake; table the folder of the table (the one with
//                 metadata/). The Parquet data files of the current snapshot (metadata file -> manifest list ->
//                 manifests, Avro). Not supported: row-level deletes (delete files), data files other than Parquet.
//   hive          the Parquet files of a folder partitioned Hive style (year=2026/city=Rome/...), connected as
//                 deltalake, without a metastore: the values of the partition columns (text) from the folders;
//                 hidden files and folders (_SUCCESS, .crc...) left out. Not supported: ORC, text and other formats.
//   hudi          a Hudi table (copy-on-write; merge-on-read only when compacted, without log files), connected as
//                 deltalake; table the folder with .hoodie. The base file of the latest completed commit of each file
//                 group, the groups replaced (clustering, insert overwrite) left out; timeline of every table version
//                 (.hoodie/ and .hoodie/timeline/, metadata as JSON or Avro). The _hoodie_* columns are kept.
//   prometheus    the series of a PromQL query (entry.query) over the last entry.range (default 1h, up to now), one
//                 point every entry.step (default range / 1000, at least 15s: under the 11000 points of a series),
//                 through its HTTP API (/api/v1/query_range; Thanos, Mimir, VictoriaMetrics have the same). A row per
//                 point: the labels of the series (__name__ too), timestamp (a date), value (a number; NaN and +Inf /
//                 -Inf as text), or histogram for a native histogram.
//   loki          the lines of a LogQL query (entry.query) over the last entry.range (default 1h), oldest first, read
//                 in requests of entry.limit lines (default the page size; Loki allows 5000 by default,
//                 max_entries_limit_per_query) through /loki/api/v1/query_range: a row per line with the labels of
//                 its stream, timestamp (a date), timestampNs (the nanoseconds, text) and line (metadata: its
//                 structured metadata, when Loki sends it apart). A metric query (rate(...), count_over_time...): its
//                 series, as Prometheus (entry.step).
//                 Both: connection.host the server (port 9090 / 3100 by default, ssl: https) or its whole address with
//                 a path (https://monitor.example.org/prometheus); user / password: basic auth; token: a bearer token;
//                 tenant: the X-Scope-OrgID header (Loki, Mimir, Cortex with more tenants); options.headers: others.
//                 A label named as one of those columns is kept as label_<name>.
//                 entry.lag: the end of the time read is now minus lag (data that comes late). Incremental
//                 (entry.incremental, pages(entry, size, { incremental: true, after })): from the position of the poll
//                 before (`after`), else from entry.startValue, else the last range; the pages carry page.position
//                 (where the next poll starts: the last point asked, the end of the time of the log lines read; also
//                 on an empty page). Long times are read in more requests (Prometheus 10000 points, Loki a day).
//
// open(kind, connection, driver) -> { pages(entry, size, options): async generator of arrays of rows (plain objects),
// close() }

const zlib = require("zlib")
const crypto = require("crypto")
const fs = require("fs")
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

// ---- Google Sheets

const SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
const base64url = data => Buffer.from(data).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_")

// A token of a service account (OAuth 2.0 JWT bearer)
async function serviceAccountToken(credentials, tokenUrl) {
    const httpClient = require("./httpClient")
    const now = Math.floor(Date.now() / 1000)
    const unsigned = base64url(JSON.stringify({ alg: "RS256", typ: "JWT" })) + "." +
        base64url(JSON.stringify({ iss: credentials.client_email, scope: SHEETS_SCOPE, aud: tokenUrl, iat: now, exp: now + 3600 }))
    const signature = crypto.createSign("RSA-SHA256").update(unsigned).sign(credentials.private_key)
    const form = new URLSearchParams({ grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer", assertion: unsigned + "." + base64url(signature) })
    const token = (await httpClient.post(tokenUrl, form)).data?.access_token
    if (!token)
        throw new Error("Google Sheets: no token for the service account")
    return token
}

// The letters of a column (0 -> A, 26 -> AA): the name of a column without a header
const columnLetters = index => (index >= 26 ? columnLetters(Math.floor(index / 26) - 1) : "") + String.fromCharCode(65 + index % 26)

// The rows of the values of a sheet: the first row the names of the columns (empty: the letter, twice: name_2)
function sheetRows(values) {
    const [header = [], ...rows] = Array.isArray(values) ? values : []
    const names = []
    const width = Math.max(header.length, ...rows.map(row => row.length))
    for (let i = 0; i < width; i++) {
        let name = header[i] === undefined || header[i] === null || String(header[i]).trim() === "" ? columnLetters(i) : String(header[i]).trim()
        for (let n = 2; names.includes(name); n++)
            name = `${String(header[i] ?? columnLetters(i)).trim() || columnLetters(i)}_${n}`
        names.push(name)
    }
    return rows
        .filter(row => row.some(cell => cell !== "" && cell !== null && cell !== undefined))
        .map(row => Object.fromEntries(names.map((name, i) => [name, row[i]]).filter(([, value]) => value !== "" && value !== undefined)))
}

function openSheets(connection) {
    const httpClient = require("./httpClient")
    const options = connection.options || {}
    const base = String(connection.host || "https://sheets.googleapis.com").replace(/\/+$/, "")
    let credentials = options.credentials
    if (!credentials && options.keyFilename)
        credentials = JSON.parse(fs.readFileSync(options.keyFilename, "utf8"))
    let token
    async function values(spreadsheet, range) {
        const params = new URLSearchParams({ valueRenderOption: "UNFORMATTED_VALUE", dateTimeRenderOption: "FORMATTED_STRING", majorDimension: "ROWS" })
        const headers = {}
        if (credentials) {
            token = token || await serviceAccountToken(credentials, options.tokenUrl || "https://oauth2.googleapis.com/token")
            headers.Authorization = "Bearer " + token
        }
        else if (connection.apiKey)
            params.set("key", connection.apiKey)
        const url = `${base}/v4/spreadsheets/${encodeURIComponent(spreadsheet)}/values/${encodeURIComponent(range)}?${params}`
        return (await httpClient.get(url, { headers })).data?.values || []
    }
    return {
        async *pages(entry, size) {
            yield* inPages([sheetRows(await values(connection.database, entry.table))], size)
        },
        close: async () => { }
    }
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

// ---- Delta Lake

// The actions of the log, the checkpoint first: the files of the current version -> [{ path, partitionValues }]
async function deltaFiles(store, root) {
    const log = `${root}/_delta_log/`
    const names = await store.list(log)
    if (!names.length)
        throw new Error(`Delta Lake: no _delta_log in ${root}`)
    const version = name => Number(name.slice(log.length).split(".")[0])
    const commits = names.filter(name => /^\d{20}\.json$/.test(name.slice(log.length)))
    const checkpoints = names.filter(name => /^\d{20}\.checkpoint(\.\d+\.\d+)?\.parquet$/.test(name.slice(log.length)))
    // the last complete checkpoint (a multi-part one: all its parts)
    let checkpointVersion = -1, parts = []
    const byVersion = {}
    for (const name of checkpoints)
        (byVersion[version(name)] = byVersion[version(name)] || []).push(name)
    for (const [v, files] of Object.entries(byVersion).sort((a, b) => b[0] - a[0])) {
        const total = Number(/\.checkpoint\.\d+\.(\d+)\.parquet$/.exec(files[0])?.[1] || 1)
        if (files.length >= total) {
            checkpointVersion = Number(v)
            parts = files
            break
        }
    }
    const active = new Map()
    let metadata, protocol
    const apply = action => {
        if (action?.add?.path) {
            if (action.add.deletionVector)
                throw new Error("Delta Lake: deletion vectors are not supported (rows deleted in place)")
            active.set(action.add.path, action.add)
        }
        else if (action?.remove?.path)
            active.delete(action.remove.path)
        if (action?.metaData)
            metadata = action.metaData
        if (action?.protocol)
            protocol = action.protocol
    }
    for (const part of parts)
        for (const row of await parquetRows(await store.get(part)))
            apply(row)
    for (const name of commits.filter(name => version(name) > checkpointVersion).sort())
        for (const line of (await store.get(name)).toString("utf8").split("\n"))
            if (line.trim())
                apply(JSON.parse(line))
    const configuration = metadata?.configuration || {}
    if (configuration["delta.columnMapping.mode"] && configuration["delta.columnMapping.mode"] != "none")
        throw new Error("Delta Lake: column mapping is not supported")
    if ((protocol?.readerFeatures || []).includes("deletionVectors") && [...active.values()].some(add => add.deletionVector))
        throw new Error("Delta Lake: deletion vectors are not supported (rows deleted in place)")
    return [...active.values()].sort((a, b) => a.path < b.path ? -1 : 1).map(add => ({ path: add.path, partitionValues: add.partitionValues || {} }))
}

function openDelta(connection, driver) {
    const store = objectStore(connection, driver)
    return {
        async *pages(entry, size) {
            const root = folderOf(entry.table)
            const files = await deltaFiles(store, root)
            async function* rows() {
                for (const file of files) {
                    const path = decodeURIComponent(file.path)
                    const key = /^[a-z0-9]+:\/\//i.test(path) ? store.keyOf(path) : `${root}/${path}`
                    const partition = Object.fromEntries(Object.entries(file.partitionValues).map(([k, v]) => [k, v === undefined ? null : v]))
                    yield (await parquetRows(await store.get(key))).map(row => ({ ...row, ...partition }))
                }
            }
            yield* inPages(rows(), size)
        },
        close: async () => { }
    }
}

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

// ---- Iceberg

// The metadata file of the current version: version-hint.text, else the one with the greatest number
async function icebergMetadata(store, root) {
    const folder = `${root}/metadata/`
    const names = await store.list(folder)
    let file
    if (names.includes(folder + "version-hint.text")) {
        const hint = (await store.get(folder + "version-hint.text")).toString("utf8").trim()
        file = names.find(name => name == `${folder}v${hint}.metadata.json`) || names.find(name => name == `${folder}${hint}`)
    }
    if (!file) {
        const number = name => Number(/^v?(\d+)[-.]/.exec(name.slice(folder.length))?.[1] ?? -1)
        file = names.filter(name => name.endsWith(".metadata.json")).sort((a, b) => number(a) - number(b)).pop()
    }
    if (!file)
        throw new Error(`Iceberg: no metadata in ${root}`)
    return JSON.parse((await store.get(file)).toString("utf8"))
}

// The data files of the current snapshot -> [key]
async function icebergFiles(store, root) {
    const metadata = await icebergMetadata(store, root)
    const id = metadata["current-snapshot-id"]
    if (id === undefined || id === null || id === -1)
        return [] // no snapshot yet: an empty table
    const snapshot = (metadata.snapshots || []).find(s => String(s["snapshot-id"]) === String(id))
    if (!snapshot)
        throw new Error(`Iceberg: snapshot ${id} not in the metadata`)
    const manifests = snapshot["manifest-list"]
        ? (await avroRecords(await store.get(store.keyOf(snapshot["manifest-list"])))).map(m => ({ path: m.manifest_path, content: m.content || 0 }))
        : (snapshot.manifests || []).map(path => ({ path, content: 0 }))
    const files = []
    for (const manifest of manifests) {
        for (const entry of await avroRecords(await store.get(store.keyOf(manifest.path)))) {
            if (entry.status === 2)
                continue // deleted in this snapshot
            const file = entry.data_file || {}
            if ((file.content || 0) !== 0 || manifest.content !== 0)
                throw new Error("Iceberg: row-level deletes (delete files) are not supported")
            if (String(file.file_format || "PARQUET").toUpperCase() !== "PARQUET")
                throw new Error(`Iceberg: data files ${file.file_format} are not supported (only Parquet)`)
            files.push(store.keyOf(file.file_path))
        }
    }
    return files.sort()
}

function openIceberg(connection, driver) {
    const store = objectStore(connection, driver)
    return {
        async *pages(entry, size) {
            const files = await icebergFiles(store, folderOf(entry.table))
            async function* rows() {
                for (const key of files)
                    yield await parquetRows(await store.get(key))
            }
            yield* inPages(rows(), size)
        },
        close: async () => { }
    }
}

// ---- Hive: the Parquet files of the folders of a table, partitioned as key=value (no metastore)

const HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
// The data files of a folder -> [{ key, partition: { column: value } }]; hidden files and folders (_SUCCESS,
// _temporary, .crc...) left out; the partition values (text) from the key=value folders on the way
async function hiveFiles(store, root) {
    const names = await store.list(root + "/")
    const files = []
    for (const name of names) {
        const parts = name.slice(root.length + 1).split("/")
        if (parts.some(part => part.startsWith("_") || part.startsWith(".")))
            continue
        const partition = {}
        for (const folder of parts.slice(0, -1)) {
            const at = folder.indexOf("=")
            if (at > 0) {
                const value = decodeURIComponent(folder.slice(at + 1))
                partition[decodeURIComponent(folder.slice(0, at))] = value === HIVE_DEFAULT_PARTITION ? null : value
            }
        }
        files.push({ key: name, partition })
    }
    return files
}

function openHive(connection, driver) {
    const store = objectStore(connection, driver)
    return {
        async *pages(entry, size) {
            const root = folderOf(entry.table)
            const files = await hiveFiles(store, root)
            if (!files.length)
                throw new Error(`Hive: no data files in ${root}`)
            let parquet = 0
            async function* rows() {
                for (const file of files) {
                    const buffer = await store.get(file.key)
                    // only Parquet (its files begin with PAR1, with or without .parquet)
                    if (buffer.subarray(0, 4).toString("latin1") !== "PAR1")
                        continue
                    parquet++
                    yield (await parquetRows(buffer)).map(row => ({ ...row, ...file.partition }))
                }
                if (!parquet)
                    throw new Error(`Hive: no Parquet files in ${root} (ORC, text and the other formats are not supported)`)
            }
            yield* inPages(rows(), size)
        },
        close: async () => { }
    }
}

// ---- Hudi: copy-on-write tables (the base files of the latest completed commit of each file group)

// hoodie.properties -> { key: value }
const properties = text => Object.fromEntries(String(text).split(/\r?\n/).filter(line => line && !line.startsWith("#") && line.includes("="))
    .map(line => [line.slice(0, line.indexOf("=")).trim(), line.slice(line.indexOf("=") + 1).trim().replace(/\\(.)/g, "$1")]))

// The metadata of an instant: JSON (tables up to version 6), Avro (version 8 and later)
async function instantMetadata(buffer) {
    if (buffer.subarray(0, 4).toString("latin1") === "Obj\x01")
        return (await avroRecords(buffer))[0] || {}
    const text = buffer.toString("utf8").trim()
    return text ? JSON.parse(text) : {}
}

// The base files to read -> [key]
async function hudiFiles(store, root) {
    const hoodie = `${root}/.hoodie/`
    const names = await store.list(hoodie)
    if (!names.includes(hoodie + "hoodie.properties"))
        throw new Error(`Hudi: no .hoodie/hoodie.properties in ${root}`)
    const props = properties((await store.get(hoodie + "hoodie.properties")).toString("utf8"))
    // the active timeline: .hoodie/ (tables up to version 6) or .hoodie/timeline/ (version 8 and later)
    const timeline = names.map(name => name.slice(hoodie.length)).filter(name => /^(timeline\/)?[^/]+$/.test(name))
    const completed = new Map()
    let earliest
    for (const name of timeline) {
        const file = name.replace(/^timeline\//, "")
        const time = /^(\d{14,17})[._]/.exec(file)?.[1]
        if (!time)
            continue
        if (earliest === undefined || time < earliest)
            earliest = time
        const done = /^(\d{14,17})(?:_\d{14,17})?\.(commit|replacecommit|deltacommit)$/.exec(file)
        if (done)
            completed.set(done[1], { action: done[2], key: hoodie + name })
    }
    // the instants older than the active timeline are archived: completed
    const committed = time => completed.has(time) || (earliest !== undefined && time < earliest)
    // the file groups replaced (clustering, insert overwrite)
    const replaced = new Set()
    for (const { action, key } of completed.values())
        if (action == "replacecommit")
            for (const [partition, ids] of Object.entries((await instantMetadata(await store.get(key))).partitionToReplaceFileIds || {}))
                for (const id of ids || [])
                    replaced.add(`${partition}/${id}`)
    const latest = new Map()
    let logs = 0
    for (const name of await store.list(root + "/")) {
        const path = name.slice(root.length + 1)
        if (path.startsWith(".hoodie/"))
            continue
        const fileName = path.split("/").pop()
        if (/^\..+\.log\.\d+/.test(fileName)) {
            logs++
            continue
        }
        const base = /^(.+)_(\d+-\d+-\d+)_(\d{14,17})\.([a-z]+)$/.exec(fileName)
        if (!base)
            continue
        const [, fileId, , time, format] = base
        const partition = path.includes("/") ? path.slice(0, path.lastIndexOf("/")) : ""
        if (!committed(time) || replaced.has(`${partition}/${fileId}`))
            continue
        if (format !== "parquet")
            throw new Error(`Hudi: base files ${format} are not supported (only Parquet)`)
        const group = `${partition}/${fileId}`
        if (!latest.has(group) || latest.get(group).time < time)
            latest.set(group, { time, key: name })
    }
    if (String(props["hoodie.table.type"]).toUpperCase() == "MERGE_ON_READ" && logs)
        throw new Error("Hudi: merge-on-read tables with log files are not supported (only copy-on-write, or merge-on-read compacted)")
    return [...latest.values()].map(file => file.key).sort()
}

function openHudi(connection, driver) {
    const store = objectStore(connection, driver)
    return {
        async *pages(entry, size) {
            const files = await hudiFiles(store, folderOf(entry.table))
            async function* rows() {
                for (const key of files)
                    yield await parquetRows(await store.get(key))
            }
            yield* inPages(rows(), size)
        },
        close: async () => { }
    }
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

// Prometheus. Incremental: the points every `step` from the one after the last read; the position is the time of
// the last point asked (with or without data), in seconds
function openPrometheus(connection) {
    const base = serverUrl(connection, 9090)
    return {
        async *pages(entry, size, options = {}) {
            const { end, step, begin } = timeWindow(entry, options)
            let start = options.after !== undefined && options.after !== null ? Number(options.after) + step : begin
            while (start <= end) {
                const last = start + Math.min(Math.floor((end - start) / step), MAX_POINTS - 1) * step
                const data = await seriesRequest("Prometheus", "post", base + "/api/v1/query_range",
                    { query: entry.query, start: start.toFixed(3), end: last.toFixed(3), step }, connection)
                const rows = seriesRows(data)
                for (let i = 0; i < rows.length; i += size)
                    yield i + size >= rows.length && options.incremental ? withPosition(rows.slice(i, i + size), last.toFixed(3)) : rows.slice(i, i + size)
                if (!rows.length && options.incremental)
                    yield withPosition([], last.toFixed(3))
                start = last + step
            }
        },
        close: async () => { }
    }
}

// Loki. Log lines: oldest first, in requests of `limit` lines, a day at a time; incremental: from the nanosecond after
// the position (s:<ns>, the end of the time read). A metric query: as Prometheus (m:<seconds>, its last point)
function openLoki(connection) {
    const base = serverUrl(connection, 3100)
    return {
        async *pages(entry, size, options = {}) {
            const { end, step, begin } = timeWindow(entry, options)
            const limit = Number.isInteger(entry.limit) && entry.limit > 0 ? entry.limit : size
            const after = typeof options.after == "string" ? options.after : ""
            const endNs = BigInt(Math.round(end * 1000)) * 1000000n
            const request = (start, stop, extra) => seriesRequest("Loki", "get", base + "/loki/api/v1/query_range",
                { query: entry.query, start: start.toString(), end: stop.toString(), step, ...extra }, connection)
            if (after.startsWith("m:")) {
                yield* metricPages(Number(after.slice(2)) + step)
                return
            }
            const span = BigInt(Math.floor(Math.min(LOKI_CHUNK, step * MAX_POINTS))) * 1000000000n
            let chunk = after.startsWith("s:") ? BigInt(after.slice(2)) + 1n : BigInt(Math.round(begin * 1000)) * 1000000n
            while (chunk < endNs) {
                const chunkEnd = chunk + span < endNs ? chunk + span : endNs
                // the lines of the last nanosecond of a request, asked again from that nanosecond (more lines may have it)
                let start = chunk
                let seen = new Set()
                for (; ;) {
                    const data = await request(start, chunkEnd, { limit, direction: "forward" })
                    if (data.resultType != "streams") {
                        // a metric query: its series, MAX_POINTS points per request
                        yield* metricPages(Number(chunk / 1000000n) / 1000)
                        return
                    }
                    const rows = seriesRows(data).sort((a, b) => (BigInt(a.timestampNs) > BigInt(b.timestampNs)) - (BigInt(a.timestampNs) < BigInt(b.timestampNs)))
                    const key = row => JSON.stringify(row)
                    const fresh = rows.filter(row => !seen.has(key(row)))
                    const more = rows.length >= limit
                    const lastNs = rows.length ? BigInt(rows[rows.length - 1].timestampNs) : 0n
                    // the position: the end of the time read (chunkEnd excluded); mid-chunk the nanosecond before the
                    // last line (its nanosecond is read again: a line there is never lost)
                    const position = "s:" + (more ? lastNs - 1n : chunkEnd - 1n)
                    for (let i = 0; i < fresh.length; i += size)
                        yield i + size >= fresh.length && options.incremental ? withPosition(fresh.slice(i, i + size), position) : fresh.slice(i, i + size)
                    if (!fresh.length && options.incremental)
                        yield withPosition([], position)
                    if (!more)
                        break
                    if (!fresh.length || BigInt(rows[0].timestampNs) === lastNs) {
                        // a whole request of the same nanosecond: on to the next one
                        start = lastNs + 1n
                        seen = new Set()
                    }
                    else {
                        start = lastNs
                        seen = new Set(rows.filter(row => BigInt(row.timestampNs) === lastNs).map(key))
                    }
                }
                chunk = chunkEnd
            }

            // the series of a metric query from `from` (seconds), MAX_POINTS points per request
            async function* metricPages(from) {
                let start = from
                while (start <= end) {
                    const last = start + Math.min(Math.floor((end - start) / step), MAX_POINTS - 1) * step
                    const data = await request(BigInt(Math.round(start * 1000)) * 1000000n, BigInt(Math.round(last * 1000)) * 1000000n)
                    const rows = seriesRows(data)
                    for (let i = 0; i < rows.length; i += size)
                        yield i + size >= rows.length && options.incremental ? withPosition(rows.slice(i, i + size), "m:" + last.toFixed(3)) : rows.slice(i, i + size)
                    if (!rows.length && options.incremental)
                        yield withPosition([], "m:" + last.toFixed(3))
                    start = last + step
                }
            }
        },
        close: async () => { }
    }
}

// ---- the adapters

function open(kind, connection, driver) {
    switch (kind) {
        case "googlesheets": return openSheets(connection || {})
        case "deltalake": return openDelta(connection || {}, driver)
        case "iceberg": return openIceberg(connection || {}, driver)
        case "hive": return openHive(connection || {}, driver)
        case "hudi": return openHudi(connection || {}, driver)
        case "prometheus": return openPrometheus(connection || {})
        case "loki": return openLoki(connection || {})
    }
    throw new Error(`not a table source: ${kind}`)
}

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

module.exports = { open, readRows, seconds, seriesRows, sheetRows, columnLetters, deltaFiles, icebergFiles, hiveFiles, hudiFiles, avroRecords, objectStore }
