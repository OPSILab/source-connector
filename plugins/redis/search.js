// Plugin redis: its Simple search (Query-Engine, api/services/simpleSearchDatabases.js calls it through the registry)

const nosql = require("./client")
const { redisOrigin } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { warning, withTimeout, errorText } = require("../../api/services/simpleSearchDatabases")

// ---- Redis: the keys of a pattern, the latest entries of a stream

async function searchRedis(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.match || entry.stream
    const origin = redisOrigin(entry)
    const errors = nosql.checkRedisSource(entry)
    if (errors.length)
        return warnings.push(warning("config", "REDIS_CONFIG", `Redis source "${name}" is not searched: ${errors.join("; ")}`, name))
    const redis = nosql.redisClient(entry.connection)
    const parse = nosql.parseOf(entry)
    try {
        await withTimeout(redis.connect(), options.timeout, "connection")
        if (entry.stream) {
            const max = options.maxStreamEntries
            const entries = await withTimeout(redis.xrevrange(entry.stream, "+", "-", "COUNT", max), options.timeout, "stream")
            for (const [id, pairs] of entries) {
                if (full())
                    break
                add(plainValue(nosql.entryFields(id, pairs, parse)), name, origin, { redis: name })
            }
            if (entries.length >= max)
                warnings.push(warning("runtime", "REDIS_TRUNCATED", `Redis stream "${name}": only its latest ${max} entries are searched (simpleSearchOptions.maxStreamEntries)`, name))
            return
        }
        const max = options.maxRedisKeys
        let read = 0
        const pages = nosql.redisKeyPages(redis, { match: entry.match, batch: Math.min(500, max), types: entry.types || nosql.REDIS_TYPES, parse })
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "keys")
            if (next.done)
                break
            for (const { fields } of next.value)
                add(plainValue(fields), name, origin, { redis: name })
            read += next.value.length
            if (full())
                break
            if (read >= max) {
                warnings.push(warning("runtime", "REDIS_TRUNCATED", `Redis source "${name}": only ${read} keys are searched (simpleSearchOptions.maxRedisKeys)`, name))
                break
            }
        }
    }
    catch (error) {
        warnings.push(warning("runtime", "REDIS_ERROR", `Redis source "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        redis.disconnect()
    }
}

module.exports = { search: searchRedis }
