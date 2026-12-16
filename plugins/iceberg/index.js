// Plugin iceberg: An Iceberg table on MinIO / S3 (the Parquet data files of its current snapshot), without a catalog.
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/iceberg in both.
//
//   iceberg       an Iceberg table on MinIO / S3, connected as deltalake; table the folder of the table (the one with
//                 metadata/). The Parquet data files of the current snapshot (metadata file -> manifest list ->
//                 manifests, Avro). Not supported: row-level deletes (delete files), data files other than Parquet.

const { inPages, objectStore, folderOf, avroRecords } = require("../../utils/tableSources")
const { parquetRows } = require("../../utils/parquetFiles")
const { driver } = require("../../utils/sqlCommon")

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

const tableClients = {
    iceberg: { driver: "minio", open: connection => openIceberg(connection || {}, driver), needs: ["host", "database"], databaseHint: "the bucket", tableHint: "the folder of the table in the bucket" }
}

module.exports = {
    apiVersion: 1,
    id: "iceberg",
    name: "Iceberg",
    description: "An Iceberg table on MinIO / S3 (the Parquet data files of its current snapshot), without a catalog.",
    tableClients,
    helpers: { icebergFiles }
}
