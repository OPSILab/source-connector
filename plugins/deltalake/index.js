// Plugin deltalake: A Delta Lake table on MinIO / S3 (the Parquet files of its current version).
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/deltalake in both.
//
//   deltalake     a Delta Lake table on MinIO / S3: connection.host / port / ssl the server, user / password the access
//                 key and the secret key, database the bucket, table the folder of the table (the one with _delta_log).
//                 The Parquet files of the current version (its log: checkpoint and commits), with the values of the
//                 partition columns. Not supported (an error, not wrong rows): deletion vectors, column mapping.

const { inPages, objectStore, folderOf } = require("../../utils/tableSources")
const { parquetRows } = require("../../utils/parquetFiles")
const { driver } = require("../../utils/sqlCommon")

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

const tableClients = {
    deltalake: { driver: "minio", open: connection => openDelta(connection || {}, driver), needs: ["host", "database"], databaseHint: "the bucket", tableHint: "the folder of the table in the bucket" }
}

module.exports = {
    apiVersion: 1,
    id: "deltalake",
    name: "Delta Lake",
    description: "A Delta Lake table on MinIO / S3 (the Parquet files of its current version).",
    tableClients,
    helpers: { deltaFiles }
}
