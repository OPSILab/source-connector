// The plugins present (plugins/<id>): the tests of the core that use a database of a plugin are skipped without it
const fs = require("fs")
const path = require("path")

const hasPlugins = (...ids) => ids.every(id => fs.existsSync(path.join(__dirname, "..", "..", "plugins", id, "index.js")))
// the skip option of a test that needs these plugins
const needs = (...ids) => ({ skip: !hasPlugins(...ids) && `needs the plugins ${ids.join(", ")}` })

module.exports = { hasPlugins, needs }
