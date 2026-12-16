// Plugin cassandra: its Simple search (Query-Engine, api/services/simpleSearchDatabases.js calls it through the registry)

const nosql = require("./client")
const { cassandraOrigin } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { warning, withTimeout, errorText } = require("../../api/services/simpleSearchDatabases")

let cassandraClientFactory = nosql.cassandraClient

// ---- Cassandra: the rows read and compared here

async function searchCassandra(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.table
    const origin = cassandraOrigin(entry)
    const errors = nosql.checkCassandraTable(entry)
    if (errors.length)
        return warnings.push(warning("config", "CASSANDRA_CONFIG", `Cassandra table "${name}" is not searched: ${errors.join("; ")}`, name))
    const client = cassandraClientFactory(entry.connection)
    try {
        await withTimeout(client.connect(), options.timeout, "connection")
        const max = options.maxCassandraRows
        let read = 0
        const pages = nosql.cassandraPages(client, entry, Math.min(1000, max))
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "rows")
            if (next.done)
                break
            for (const fields of next.value)
                add(plainValue(fields), name, origin, { cassandra: name })
            read += next.value.length
            if (full())
                break
            if (read >= max) {
                warnings.push(warning("runtime", "CASSANDRA_TRUNCATED", `Cassandra table "${name}": only its first ${read} rows are searched (simpleSearchOptions.maxCassandraRows)`, name))
                break
            }
        }
    }
    catch (error) {
        warnings.push(warning("runtime", "CASSANDRA_ERROR", `Cassandra table "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        Promise.resolve(client.shutdown?.()).catch(() => { })
    }
}



// tests: another client (none: the real one again)
const setClientFactory = (factory = nosql.cassandraClient) => { cassandraClientFactory = factory }

module.exports = { search: searchCassandra, setClientFactory }
