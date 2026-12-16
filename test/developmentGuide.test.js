// docs/development.md, the map of the code, kept up to date: every file of the backends (connectors, utilities,
// services of the Query-Engine) is named there, and every database of the SQL connector (utils/sqlClients.js) is in
// docs/sql-connector.md. Skipped when the docs are not next to the Source-Connector.
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")

const root = path.join(__dirname, "..", "..")
const guide = path.join(root, "docs", "development.md")
const jsFiles = folder => fs.existsSync(path.join(root, folder)) ? fs.readdirSync(path.join(root, folder)).filter(f => f.endsWith(".js") && !f.includes(".sandbox.")) : []

test("docs/development.md names every connector, utility and service of the backends", t => {
    if (!fs.existsSync(guide))
        return t.skip("no docs/development.md")
    const text = fs.readFileSync(guide, "utf8")
    const folders = ["Source-Connector/inputConnectors", "Source-Connector/utils", "Query-Engine/api/services", "Query-Engine/utils", "Query-Engine/inputConnectors"]
    const missing = folders.flatMap(folder => jsFiles(folder).filter(file => !text.includes(file)).map(file => `${folder}/${file}`))
    assert.deepEqual(missing, [], "add them to docs/development.md (what they do)")
})

test("docs/sql-connector.md names every database of the SQL connector", t => {
    const page = path.join(root, "docs", "sql-connector.md")
    if (!fs.existsSync(page))
        return t.skip("no docs/sql-connector.md")
    const text = fs.readFileSync(page, "utf8")
    const { CLIENTS } = require("../utils/sqlClients")
    assert.deepEqual(Object.keys(CLIENTS).filter(client => !text.includes("`" + client + "`")), [], "add them to docs/sql-connector.md")
})
