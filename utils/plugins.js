// The plugins of the suite: one folder each in plugins/, the same in the Source-Connector and the Query-Engine
// (Query-Engine/test/sharedFiles.test.js checks it). A plugin adds something the suite reads; deleting its folder (in
// both services) removes it, config.plugins.disabled (in the config.js of each service) turns it off. The rest of the
// suite never names a plugin: a table of a database whose plugin is missing is not read, and its check says why.
//
//   plugins/<id>/index.js    module.exports = {
//     apiVersion: 1,                     // the interface it is written for (API_VERSIONS: those this suite loads)
//     id: "<id>",                        // the name of its folder
//     name: "SAP HANA",                  // for people (the wizard, the logs)
//     description: "...",
//     sqlClients: {                      // databases of the SQL connector (utils/sqlClients.js)
//       <client>: { open, placeholder, page, quote, text,                     // needed
//                   defaultPort, needs, driver, optionalDriver, orderRequired, backslashLike, databaseHint }
//     },
//     tableClients: {                    // tables of the SQL connector that are not SQL (read through pages())
//       <client>: { open,                                                      // needed: -> { pages(entry, size, options), close }
//                   needs, driver, databaseHint, tableHint,                    // a table: entry.table
//                   series, language, defaultPort }                            // series: entry.query over a range of time
//     },
//     connector: {                       // a connector: what it reads, copied by the Source-Connector, searched live by
//                                        // the Query-Engine (the documents in collections.<key>)
//       key, flag, configKey, list,      // e.g. "kafka", sourceConnectors.kafkaConnector, kafkaConnectorConfig.topics
//       label, one, collection,          // "Kafka topics", "Kafka topic", its default collection settings
//       publicKey, publicExtra,          // GET /api/config: kafkaTopics, more public fields of an entry
//       searchByDefault, searchLimits,   // simpleSearchOptions.<key> and its limits (defaults)
//       originOf(entry), start(), search(entry, value, context)   // needed
//     },
//     helpers: { ... }                   // optional: functions of its own, for its tests
//   }
//   plugins/<id>/test/*.test.js      its tests (the Source-Connector runs them with npm test)
//
// A plugin written for another apiVersion, without what its kind needs, or giving a client another plugin already
// gives, is not loaded: the log says why, the rest of the suite works without it. A new capability is optional for the
// plugins (the suite uses it where a plugin has it); a change the plugins must follow is a new apiVersion.

const fs = require("fs")
const path = require("path")

const API_VERSIONS = [1]
const FOLDER = path.join(__dirname, "..", "plugins")
const SQL_NEEDED = ["open", "placeholder", "page", "quote", "text"]
const TABLE_NEEDED = ["open"]
const CONNECTOR_NEEDED = { key: "string", flag: "string", configKey: "string", list: "string", originOf: "function", start: "function", search: "function" }
const CORE_CONNECTORS = ["api", "orion", "minio", "sql"]

function warn(message) {
    try {
        require("percocologger").warn(message)
    }
    catch {
        console.warn(message)
    }
}

// config.plugins.disabled: the ids of the plugins turned off
function disabledIds() {
    try {
        const list = require("../config").plugins?.disabled
        return Array.isArray(list) ? list.map(String) : []
    }
    catch {
        return []
    }
}

// What is wrong with a plugin ([] when it can be loaded)
function problemsOf(plugin, id) {
    if (!plugin || typeof plugin != "object")
        return ["its index.js exports nothing"]
    const problems = []
    if (!API_VERSIONS.includes(plugin.apiVersion))
        problems.push(`apiVersion ${JSON.stringify(plugin.apiVersion)}, this suite loads ${API_VERSIONS.join(", ")}`)
    if (plugin.id !== id)
        problems.push(`id ${JSON.stringify(plugin.id)}, not the name of its folder`)
    if (plugin.sqlClients !== undefined) {
        if (!plugin.sqlClients || typeof plugin.sqlClients != "object")
            problems.push("sqlClients is not an object")
        else
            for (const [client, definition] of Object.entries(plugin.sqlClients))
                for (const key of SQL_NEEDED)
                    if (typeof definition?.[key] != "function")
                        problems.push(`sqlClients.${client}.${key} is not a function`)
    }
    if (plugin.tableClients !== undefined) {
        if (!plugin.tableClients || typeof plugin.tableClients != "object")
            problems.push("tableClients is not an object")
        else
            for (const [client, definition] of Object.entries(plugin.tableClients))
                for (const key of TABLE_NEEDED)
                    if (typeof definition?.[key] != "function")
                        problems.push(`tableClients.${client}.${key} is not a function`)
        const both = Object.keys(plugin.tableClients || {}).filter(client => client in (plugin.sqlClients || {}))
        if (both.length)
            problems.push(`${both.join(", ")} both in sqlClients and tableClients`)
    }
    if (plugin.connector !== undefined) {
        const connector = plugin.connector
        if (!connector || typeof connector != "object")
            problems.push("connector is not an object")
        else {
            for (const [key, type] of Object.entries(CONNECTOR_NEEDED))
                if (typeof connector[key] != type)
                    problems.push(`connector.${key} is not a ${type}`)
            if (CORE_CONNECTORS.includes(connector.key))
                problems.push(`connector.key ${connector.key} is a connector of the core`)
        }
    }
    return problems
}

let loaded
// The first line of an error, without the paths of this computer
function shortError(error, folder) {
    return String(error?.message ?? error).split("\n")[0].split(folder).join("plugins").split(path.resolve(folder, "..")).join(".")
}

// Every folder of plugins/: the plugins loaded and what happened to each folder ({ id, state, problems, plugin })
function scan(folder = FOLDER) {
    const disabled = disabledIds()
    const plugins = []
    const found = []
    const clients = new Map()
    const ids = fs.existsSync(folder) ? fs.readdirSync(folder, { withFileTypes: true }).filter(e => e.isDirectory()).map(e => e.name).sort() : []
    for (const id of ids) {
        if (!fs.existsSync(path.join(folder, id, "index.js")))
            continue
        // turned off: not even required (it may be off because it does not work)
        if (disabled.includes(id)) {
            found.push({ id, state: "disabled", problems: [] })
            continue
        }
        let plugin
        try {
            plugin = require(path.join(folder, id))
        }
        catch (error) {
            warn(`plugin ${id} not loaded: ${error.message}`)
            found.push({ id, state: "error", problems: [shortError(error, folder)] })
            continue
        }
        const problems = problemsOf(plugin, id)
        const given = [...Object.keys(plugin?.sqlClients || {}), ...Object.keys(plugin?.tableClients || {}), ...(plugin?.connector?.key ? ["connector " + plugin.connector.key] : [])]
        const taken = given.filter(client => clients.has(client))
        if (taken.length)
            problems.push(`its databases ${taken.join(", ")} are given by ${taken.map(client => clients.get(client)).join(", ")}`)
        if (problems.length) {
            warn(`plugin ${id} not loaded: ${problems.join("; ")}`)
            found.push({ id, state: "error", problems, plugin })
            continue
        }
        for (const client of given)
            clients.set(client, id)
        plugins.push(plugin)
        found.push({ id, state: "loaded", problems: [], plugin })
    }
    return { plugins, found }
}

// The plugins loaded: [{ id, name, description, apiVersion, sqlClients, helpers }], by id
const load = (folder = FOLDER) => scan(folder).plugins

function scanned() {
    if (!loaded)
        loaded = scan()
    return loaded
}
const plugins = () => scanned().plugins

// The databases of the SQL connector given by the plugins: { <client>: definition }
function sqlClients() {
    return Object.assign({}, ...plugins().map(plugin => plugin.sqlClients || {}))
}

// The tables that are not SQL given by the plugins: { <client>: definition }
function tableClients() {
    return Object.assign({}, ...plugins().map(plugin => plugin.tableClients || {}))
}

// The connectors given by the plugins: [connector] (plugin.connector, with the id of its plugin)
function connectors() {
    return plugins().filter(plugin => plugin.connector).map(plugin => ({ ...plugin.connector, plugin: plugin.id }))
}
const connectorOf = key => connectors().find(connector => connector.key === key)

// An optional driver that cannot be found (installed by the guided setup or the SQL_DRIVERS build arg)
function installed(driver) {
    try {
        require.resolve(driver)
        return true
    }
    catch {
        return false
    }
}

// Every plugin as anyone may see it (no code, no configuration), for GET /api/config and the Plugins page of the
// frontend: { id, state (loaded, disabled: in config.plugins.disabled, error: not loaded), problems, name,
// description, apiVersion, sqlClients, tableClients (their names), connector ({ key, publicKey }), missingDrivers }
function inventory(found = scanned().found) {
    return found.map(({ id, state, problems, plugin }) => {
        const p = plugin && typeof plugin == "object" ? plugin : {}
        const clients = { ...(p.sqlClients || {}), ...(p.tableClients || {}) }
        return {
            id, state, problems: [...problems],
            ...(typeof p.name == "string" ? { name: p.name } : {}),
            ...(typeof p.description == "string" ? { description: p.description } : {}),
            ...(p.apiVersion !== undefined ? { apiVersion: p.apiVersion } : {}),
            sqlClients: Object.keys(p.sqlClients && typeof p.sqlClients == "object" ? p.sqlClients : {}),
            tableClients: Object.keys(p.tableClients && typeof p.tableClients == "object" ? p.tableClients : {}),
            ...(typeof p.connector?.key == "string" ? { connector: { key: p.connector.key, ...(typeof p.connector.publicKey == "string" ? { publicKey: p.connector.publicKey } : {}) } } : {}),
            missingDrivers: state == "loaded" ? [...new Set(Object.values(clients).filter(c => c?.optionalDriver && typeof c.driver == "string" && !installed(c.driver)).map(c => c.driver))] : []
        }
    })
}

module.exports = { API_VERSIONS, CORE_CONNECTORS, plugins, sqlClients, tableClients, connectors, connectorOf, inventory, load, scan, problemsOf, reload: () => { loaded = undefined } }
