// Plugin ignite: Apache Ignite (SQL fields queries), with the apache-ignite-client thin client (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/ignite in both.

const { doubleQuoted, offsetLimit, driver, plainBigint } = require("../../utils/sqlCommon")

// ---- Apache Ignite (apache-ignite-client, thin client)

async function openIgnite(connection, kind) {
    const IgniteClient = driver("apache-ignite-client")
    const { IgniteClientConfiguration, SqlFieldsQuery } = IgniteClient
    const { host, port, database, user, password, options = {} } = connection
    const client = new IgniteClient()
    const configuration = new IgniteClientConfiguration(...String(host).split(",").map(h => h.includes(":") ? h : `${h}:${port || sqlClients[kind].defaultPort}`))
    if (user)
        configuration.setUserName(user).setPassword(password)
    await client.connect(configuration)
    const schema = database || "PUBLIC"
    // the cache the queries go through: options.cache, else that of the table of the query (SQL_<SCHEMA>_<TABLE>)
    const cacheOf = sql => {
        if (options.cache)
            return options.cache
        const table = /\bFROM\s+("?[\w$]+"?(?:\."?[\w$]+"?)?)/i.exec(sql)?.[1]
        if (!table)
            throw new Error("Ignite: options.cache is needed (the name of a cache the queries are sent through)")
        const parts = table.replace(/"/g, "").split(".")
        return `SQL_${(parts.length > 1 ? parts[0] : schema).toUpperCase()}_${parts[parts.length - 1].toUpperCase()}`
    }
    const run = async (sql, params) => {
        const query = new SqlFieldsQuery(sql).setSchema(schema).setIncludeFieldNames(true)
        if (params.length)
            query.setArgs(...params)
        const cursor = await client.getCache(cacheOf(sql)).query(query)
        const rows = await cursor.getAll()
        const names = cursor.getFieldNames()
        return { names, rows: rows.map(row => Object.fromEntries(names.map((name, i) => [name, plainBigint(row[i])]))) }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows
        },
        async columns(sql) {
            return (await run(sql, [])).names
        },
        close: async () => client.disconnect()
    }
}

const sqlClients = {
    ignite: { driver: "apache-ignite-client", open: openIgnite, placeholder: () => "?", page: offsetLimit, defaultPort: 10800, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)`, needs: ["host"], optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "ignite",
    name: "Apache Ignite",
    description: "Apache Ignite (SQL fields queries), with the apache-ignite-client thin client (not installed with the suite).",
    sqlClients
}
