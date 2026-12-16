// Plugin elasticsearch: its Simple search (Query-Engine, api/services/simpleSearchDatabases.js calls it through the registry)

const nosql = require("./client")
const { searchOrigin } = require("./client")
const { plainValue } = require("../../utils/sourceOrigins")
const { warning, withTimeout, errorText } = require("../../api/services/simpleSearchDatabases")

// ---- Elasticsearch / OpenSearch: the index searches

// A value for query_string: its reserved characters and its spaces escaped (one term: the words are the
// simple_query_string's)
const escapeQueryString = value => String(value).replace(/[+\-=&|><!(){}[\]^"~*?:\\/\s]/g, "\\$&")

async function searchElasticsearch(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.index
    const origin = searchOrigin(entry)
    const errors = nosql.checkSearchIndex(entry)
    if (errors.length)
        return warnings.push(warning("config", "ELASTICSEARCH_CONFIG", `Elasticsearch index "${name}" is not searched: ${errors.join("; ")}`, name))
    try {
        // the words of the value (full text, any case), or the value inside a word (*value*, on the text fields)
        const query = value
            ? nosql.searchQuery(entry, {
                bool: {
                    should: [
                        { simple_query_string: { query: String(value), fields: ["*"], default_operator: "and", lenient: true } },
                        { query_string: { query: "*" + escapeQueryString(value) + "*", fields: ["*"], lenient: true, analyze_wildcard: true } }
                    ],
                    minimum_should_match: 1
                }
            })
            : nosql.searchQuery(entry)
        const answer = await withTimeout(nosql.searchPost(entry, "/_search", { size: options.maxResults, query }, options.timeout), options.timeout, "search")
        const hits = answer.hits?.hits || []
        for (const hit of hits) {
            if (full())
                break
            add(plainValue(nosql.hitFields(hit)), name, origin, { elasticsearch: name })
        }
        if (hits.length >= options.maxResults)
            warnings.push(warning("runtime", "ELASTICSEARCH_TRUNCATED", `Elasticsearch index "${name}": only the first ${options.maxResults} documents found are searched (simpleSearchOptions.maxResults)`, name))
    }
    catch (error) {
        const status = error?.response?.status
        warnings.push(warning("runtime", "ELASTICSEARCH_ERROR", `Elasticsearch index "${name}" could not be searched (${status ? "HTTP " + status : errorText(error)})`, name))
    }
}

module.exports = { search: searchElasticsearch }
