// Plugin hudi: A Hudi table on MinIO / S3 (copy-on-write: the latest committed base file of each file group).
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/hudi in both.
//
//   hudi          a Hudi table (copy-on-write; merge-on-read only when compacted, without log files), connected as
//                 deltalake; table the folder with .hoodie. The base file of the latest completed commit of each file
//                 group, the groups replaced (clustering, insert overwrite) left out; timeline of every table version
//                 (.hoodie/ and .hoodie/timeline/, metadata as JSON or Avro). The _hoodie_* columns are kept.

const { inPages, objectStore, folderOf, avroRecords } = require("../../utils/tableSources")
const { parquetRows } = require("../../utils/parquetFiles")
const { driver } = require("../../utils/sqlCommon")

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

const tableClients = {
    hudi: { driver: "minio", open: connection => openHudi(connection || {}, driver), needs: ["host", "database"], databaseHint: "the bucket", tableHint: "the folder of the table in the bucket" }
}

module.exports = {
    apiVersion: 1,
    id: "hudi",
    name: "Hudi",
    description: "A Hudi table on MinIO / S3 (copy-on-write: the latest committed base file of each file group).",
    tableClients,
    helpers: { hudiFiles }
}
