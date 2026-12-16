// What the SQL databases of the plugins (plugins/<id>/index.js, sqlClients) have in common: quoting, pages, the
// driver of a database (required only when a table of that kind is read, with a clear error when it is missing), the
// address and the basic auth of the databases with an HTTP API, values written in the SQL. The same file is in the
// Source-Connector and the Query-Engine.

const doubleQuoted = name => '"' + String(name).replace(/"/g, '""') + '"'
const backquoted = name => "`" + String(name).replace(/`/g, "``") + "`"

// a page of rows
const offsetLimit = (limit, offset) => `LIMIT ${limit}` + (offset ? ` OFFSET ${offset}` : "")
const offsetFetch = (limit, offset) => `OFFSET ${offset || 0} ROWS FETCH NEXT ${limit} ROWS ONLY`

// The driver of a kind of database: a clear error when it is not installed
const drivers = {} // tests: other drivers (setDriver)
function driver(name) {
    if (drivers[name])
        return drivers[name]
    try {
        return require(name)
    }
    catch (error) {
        if (error?.code === "MODULE_NOT_FOUND")
            throw new Error(`the ${name} package is needed for this database: npm install ${name}`)
        throw error
    }
}
// tests: a module in place of a driver (none: the real one again)
function setDriver(name, module) {
    if (module)
        drivers[name] = module
    else
        delete drivers[name]
}

// The address of a database with an HTTP API: connection.host a host (with port and ssl) or a whole address
function httpBase(connection, defaultPort) {
    const host = String(connection.host || "")
    if (/^https?:\/\//i.test(host))
        return host.replace(/\/+$/, "")
    return `${connection.ssl ? "https" : "http"}://${host}:${connection.port || defaultPort}`
}
const basicAuth = ({ user, password }) => user ? { Authorization: "Basic " + Buffer.from(`${user}:${password || ""}`).toString("base64") } : {}

// A value as a SQL literal (an API that takes no params): text quoted, dates as milliseconds
function literal(value) {
    if (value === null || value === undefined)
        return "NULL"
    if (value instanceof Date)
        return String(value.getTime())
    if (typeof value == "number" || typeof value == "bigint")
        return String(value)
    if (typeof value == "boolean")
        return value ? "TRUE" : "FALSE"
    return "'" + String(value).replace(/'/g, "''") + "'"
}
// the ? of a SELECT replaced by the literals of the params (not those inside quotes)
function inlineParams(sql, params) {
    let i = 0
    return sql.replace(/'(?:[^']|'')*'|"(?:[^"]|"")*"|\?/g, token => token == "?" ? literal(params[i++]) : token)
}

// a big integer as a number when exact, else as text
const plainBigint = value => typeof value == "bigint" ? (Number.isSafeInteger(Number(value)) ? Number(value) : String(value)) : value

module.exports = { doubleQuoted, backquoted, offsetLimit, offsetFetch, driver, setDriver, httpBase, basicAuth, literal, inlineParams, plainBigint }
