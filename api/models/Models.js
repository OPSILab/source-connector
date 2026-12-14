// One model per collection, on the collection named in config.collections (see utils/collections.js). Created at
// the first use of each name, so a different name in the config gets its own model.
const mongoose = require("mongoose")
const { datapointSchema } = require("./Datapoint")

function modelOn(kind, schema, collection) {
    const name = kind + ":" + collection
    return mongoose.models[name] || mongoose.model(name, schema, collection)
}

const schemaless = (options = {}) => new mongoose.Schema({}, { strict: false, versionKey: false, ...options })
const recordSchema = schemaless()
const minioSchema = schemaless()
// the rows of the databases keep a column named `id` (mongoose's id virtual would drop it)
const rowSchema = schemaless({ id: false })

module.exports = {
    // apiConnector records (and, for the old code, the Source model)
    recordModel: collection => modelOn("record", recordSchema, collection),
    // Orion datasets: datapoints (legacy schema, upsertMany by dupl_hash) and records
    datapointModel: collection => modelOn("datapoint", datapointSchema, collection),
    // MinIO files
    minioModel: collection => modelOn("minio", minioSchema, collection),
    // sqlConnector: the rows of external databases
    rowModel: collection => modelOn("row", rowSchema, collection)
}
