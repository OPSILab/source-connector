// Plugin mongodb: its Simple search (Query-Engine, api/services/simpleSearchDatabases.js calls it through the registry)

const nosql = require("./client")
const { mongodbOrigin } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { warning, withTimeout, errorText } = require("../../api/services/simpleSearchDatabases")

// ---- MongoDB: the documents read and compared here

async function searchMongodb(entry, value, { add, full, warnings, options }) {
    const name = entry.name || `${entry.database}.${entry.collection}`
    const origin = mongodbOrigin(entry)
    const errors = nosql.checkMongoSource(entry)
    if (errors.length)
        return warnings.push(warning("config", "MONGODB_CONFIG", `MongoDB source "${name}" is not searched: ${errors.join("; ")}`, name))
    const client = nosql.mongoClient({ ...entry.connection, options: { serverSelectionTimeoutMS: options.timeout, ...(entry.connection.options || {}) } })
    try {
        await withTimeout(client.connect(), options.timeout, "connection")
        const max = options.maxMongoDocs
        let read = 0
        const pages = nosql.mongoPages(client, entry, Math.min(1000, max), { limit: max })
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "documents")
            if (next.done)
                break
            for (const doc of next.value)
                add(plainValue(doc), name, origin, { mongodb: name })
            read += next.value.length
            if (full())
                break
        }
        if (read >= max && !full())
            warnings.push(warning("runtime", "MONGODB_TRUNCATED", `MongoDB source "${name}": only its first ${read} documents are searched (simpleSearchOptions.maxMongoDocs)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "MONGODB_ERROR", `MongoDB source "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        client.close().catch(() => { })
    }
}

module.exports = { search: searchMongodb }
