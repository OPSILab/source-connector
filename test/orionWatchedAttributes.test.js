// orion.watchedAttributes of the NGSI-LD subscription (inputConnectors/orionConnector.js): not set or empty, the
// attribute with the address of the data (attrWithUrl); the check of the existing subscriptions with the same list.
const { config, resetConfig } = require("./helpers/env")
const { test, beforeEach, after } = require("node:test")
const assert = require("node:assert/strict")

config.orion.subscribe = false
config.orion.recreateSubscriptionAtInterval = 0
const orion = require("../inputConnectors/orionConnector.js")

beforeEach(() => { resetConfig(); config.orion.subscribe = false })
after(() => resetConfig())

test("the list of the config", () => {
    config.orion.watchedAttributes = ["datasetUrl", "downloadURL"]
    assert.deepEqual(orion.watchedAttributes(), ["datasetUrl", "downloadURL"])
})

test("not set or empty: attrWithUrl, else datasetUrl", () => {
    delete config.orion.watchedAttributes
    config.orion.attrWithUrl = "downloadURL"
    assert.deepEqual(orion.watchedAttributes(), ["downloadURL"])
    config.orion.watchedAttributes = []
    assert.deepEqual(orion.watchedAttributes(), ["downloadURL"])
    delete config.orion.attrWithUrl
    assert.deepEqual(orion.watchedAttributes(), ["datasetUrl"])
})

test("an existing subscription: the same attributes in any order, without watchedAttributes in the config too", () => {
    config.orion.watchedAttributes = ["b", "a"]
    assert.equal(orion.attributesCheck(["a", "b"]), true)
    assert.equal(orion.attributesCheck(["a"]), false)
    delete config.orion.watchedAttributes
    config.orion.attrWithUrl = "datasetUrl"
    assert.equal(orion.attributesCheck(["datasetUrl"]), true)
    assert.equal(orion.attributesCheck(undefined), false)
})
