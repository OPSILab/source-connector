// Parquet files (columnar, from Spark, pandas, DuckDB, the lakehouse tools...) read as an array of rows: one object
// per row, column name -> value. With hyparquet (pure JavaScript, no native library) and hyparquet-compressors
// (snappy, gzip, zstd, brotli, lz4). The values made plain as those of the other connectors (utils/sourceOrigins.js
// plainValue): dates stay dates, 64-bit integers numbers when exact else text, binary values base64. The same file is
// in the Source-Connector (minioConnector: the files stored) and the Query-Engine (the Simple search on MinIO).

const { plainValue } = require("./sourceOrigins")

const PARQUET_EXTENSIONS = ["parquet"]
const isParquet = extension => PARQUET_EXTENSIONS.includes(String(extension || "").toLowerCase())

// The rows of a Parquet file (a Buffer with all of it)
async function parquetRows(buffer) {
    const { parquetReadObjects } = await import("hyparquet")
    const { compressors } = await import("hyparquet-compressors")
    const file = buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength)
    // utf8 false: only the text columns as text, the binary ones (no UTF8 annotation) as bytes, base64 below
    const rows = await parquetReadObjects({ file, compressors, utf8: false })
    return rows.map(row => plainValue(row))
}

module.exports = { PARQUET_EXTENSIONS, isParquet, parquetRows }
