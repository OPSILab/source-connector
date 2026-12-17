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

test("inventory: every folder with its state - loaded, turned off (not required), not loaded and why, without the paths of this computer - and its missing drivers", () => {
    const root = folder({
        good: `module.exports = { apiVersion: 1, id: "good", name: "Good", description: "A good one", sqlClients: { gooddb: { ...${client}, optionalDriver: true, driver: "qes-no-such-driver" } }, connector: { key: "goodc", publicKey: "goodSources", flag: "f", configKey: "c", list: "l", originOf: () => "", start: () => {}, search: async () => [] } }`,
        future: `module.exports = { apiVersion: 2, id: "future", name: "Future", sqlClients: { futuredb: ${client} } }`,
        off: `throw new Error("never required")`,
        missing: `require("qes-no-such-module")`
    })
    config.plugins = { disabled: ["off"] }
    const list = plugins.inventory(plugins.scan(root).found)
    resetConfig()
    fs.rmSync(root, { recursive: true, force: true })
    assert.deepEqual(list.map(p => [p.id, p.state]), [["future", "error"], ["good", "loaded"], ["missing", "error"], ["off", "disabled"]])
    assert.deepEqual(list[0].problems, ["apiVersion 2, this suite loads 1"])
    assert.equal(list[0].name, "Future")
    assert.deepEqual(list[1], { id: "good", state: "loaded", problems: [], name: "Good", description: "A good one", apiVersion: 1, sqlClients: ["gooddb"], tableClients: [], connector: { key: "goodc", publicKey: "goodSources" }, missingDrivers: ["qes-no-such-driver"] })
    assert.equal(list[2].problems.length, 1)
    assert.match(list[2].problems[0], /qes-no-such-module/)
    assert.ok(!list[2].problems[0].includes(root) && !list[2].problems[0].includes("\n"))
    assert.deepEqual(list[3], { id: "off", state: "disabled", problems: [], sqlClients: [], tableClients: [], missingDrivers: [] })
})

test("the plugins of the repository: every folder loads, every database once; the list without code", () => {
    const folders = fs.readdirSync(path.join(__dirname, "..", "plugins")).filter(id => fs.existsSync(path.join(__dirname, "..", "plugins", id, "index.js")))
    plugins.reload()
    assert.deepEqual(plugins.plugins().map(p => p.id), folders.sort())
    const list = plugins.inventory()
    assert.deepEqual(list.map(p => p.id), folders)
    assert.ok(list.every(p => p.state == "loaded" && p.apiVersion === 1 && typeof p.name == "string" && Array.isArray(p.sqlClients)))
    assert.deepEqual(list, JSON.parse(JSON.stringify(list)))
    assert.ok(Object.values(plugins.sqlClients()).every(c => typeof c.open == "function"))
})
