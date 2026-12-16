// Plugin hive: The Parquet files of a folder partitioned Hive style (key=value), without a metastore.
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/hive in both.
//
//   hive          the Parquet files of a folder partitioned Hive style (year=2026/city=Rome/...), connected as
//                 deltalake, without a metastore: the values of the partition columns (text) from the folders;
//                 hidden files and folders (_SUCCESS, .crc...) left out. Not supported: ORC, text and other formats.

const { inPages, objectStore, folderOf } = require("../../utils/tableSources")
const { parquetRows } = require("../../utils/parquetFiles")
const { driver } = require("../../utils/sqlCommon")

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

const tableClients = {
    hive: { driver: "minio", open: connection => openHive(connection || {}, driver), needs: ["host", "database"], databaseHint: "the bucket", tableHint: "the folder of the table in the bucket" }
}

module.exports = {
    apiVersion: 1,
    id: "hive",
    name: "Hive folders",
    description: "The Parquet files of a folder partitioned Hive style (key=value), without a metastore.",
    tableClients,
    helpers: { hiveFiles }
}
