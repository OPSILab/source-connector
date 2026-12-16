// utils/plugins.js: the plugins of plugins/<id>/index.js - those that can be loaded, the others left out with the
// reason in the log; config.plugins.disabled; the plugins of the repository all load
const { config, resetConfig } = require("./helpers/env")
const { test, after } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const plugins = require("../utils/plugins")

after(() => resetConfig())

const client = `{ open: async () => ({}), placeholder: () => "?", page: () => "", quote: n => n, text: c => c }`
function folder(files) {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-plugins-"))
    for (const [id, source] of Object.entries(files)) {
        fs.mkdirSync(path.join(root, id))
        fs.writeFileSync(path.join(root, id, "index.js"), source)
    }
    return root
}

test("load: a good plugin is loaded; another apiVersion, another id, a client without its functions, a client already given, an error at require: left out", () => {
    const root = folder({
        good: `module.exports = { apiVersion: 1, id: "good", name: "Good", sqlClients: { gooddb: ${client} } }`,
        future: `module.exports = { apiVersion: 2, id: "future", sqlClients: { futuredb: ${client} } }`,
        renamed: `module.exports = { apiVersion: 1, id: "other", sqlClients: { renameddb: ${client} } }`,
        partial: `module.exports = { apiVersion: 1, id: "partial", sqlClients: { partialdb: { open: async () => ({}) } } }`,
        twin: `module.exports = { apiVersion: 1, id: "twin", sqlClients: { gooddb: ${client} } }`,
        broken: `throw new Error("syntax of a plugin")`
    })
    assert.deepEqual(plugins.load(root).map(p => p.id), ["good"])
    assert.deepEqual(plugins.problemsOf(require(path.join(root, "future")), "future"), ["apiVersion 2, this suite loads 1"])
    assert.deepEqual(plugins.problemsOf(require(path.join(root, "partial")), "partial"),
        ["sqlClients.partialdb.placeholder is not a function", "sqlClients.partialdb.page is not a function", "sqlClients.partialdb.quote is not a function", "sqlClients.partialdb.text is not a function"])
    fs.rmSync(root, { recursive: true, force: true })
})

test("config.plugins.disabled: those plugins are not loaded", () => {
    const root = folder({ a: `module.exports = { apiVersion: 1, id: "a", sqlClients: { adb: ${client} } }`, b: `module.exports = { apiVersion: 1, id: "b", sqlClients: { bdb: ${client} } }` })
    config.plugins = { disabled: ["b"] }
    assert.deepEqual(plugins.load(root).map(p => p.id), ["a"])
    resetConfig()
    assert.deepEqual(plugins.load(root).map(p => p.id), ["a", "b"])
    fs.rmSync(root, { recursive: true, force: true })
})

test("the plugins of the repository: every folder loads, every database once; the list without code", () => {
    const folders = fs.readdirSync(path.join(__dirname, "..", "plugins")).filter(id => fs.existsSync(path.join(__dirname, "..", "plugins", id, "index.js")))
    plugins.reload()
    assert.deepEqual(plugins.plugins().map(p => p.id), folders.sort())
    const list = plugins.publicList()
    assert.ok(list.every(p => p.apiVersion === 1 && typeof p.name == "string" && Array.isArray(p.sqlClients)))
    assert.ok(Object.values(plugins.sqlClients()).every(c => typeof c.open == "function"))
})
