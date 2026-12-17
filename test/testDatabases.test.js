// test/helpers/db.js: every test file gets databases of its own (node --test runs the files in parallel, and a file
// drops and empties its databases): the names of all the test files that use them are different and valid
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")
const { nameOf } = require("./helpers/db")

const ROOT = path.join(__dirname, "..")
const testFiles = () => [
    ...fs.readdirSync(path.join(ROOT, "test"), { recursive: true }).filter(f => String(f).endsWith(".test.js")).map(f => path.join(ROOT, "test", String(f))),
    ...fs.readdirSync(path.join(ROOT, "plugins")).flatMap(id => {
        const folder = path.join(ROOT, "plugins", id, "test")
        return fs.existsSync(folder) ? fs.readdirSync(folder).filter(f => f.endsWith(".test.js")).map(f => path.join(folder, f)) : []
    })
]

test("nameOf: from the path of the file; the plugins by id (several have a connector.test.js)", () => {
    assert.equal(nameOf(path.join(ROOT, "test", "rebuild.test.js")), "qes_test_rebuild")
    assert.equal(nameOf(path.join(ROOT, "plugins", "kafka", "test", "connector.test.js")), "qes_test_plugins_kafka_connector")
    assert.notEqual(nameOf(path.join(ROOT, "plugins", "redis", "test", "connector.test.js")), nameOf(path.join(ROOT, "plugins", "kafka", "test", "connector.test.js")))
})

test("every test file that uses the test databases: a name of its own, valid for PostgreSQL and MongoDB", () => {
    const users = testFiles().filter(file => /db\.setup\(/.test(fs.readFileSync(file, "utf8")))
    assert.ok(users.length > 10)
    const names = users.map(nameOf)
    assert.equal(new Set(names).size, names.length, `the same databases for two files: ${names.filter((n, i) => names.indexOf(n) != i)}`)
    assert.ok(names.every(name => /^[a-z0-9_]{1,63}$/.test(name)))
})
