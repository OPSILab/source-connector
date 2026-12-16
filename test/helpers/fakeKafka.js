// A fake of the part of kafkajs the suite uses (plugins/kafka/client.js kafkaClient): Kafka -> consumer (connect,
// subscribe, run with eachBatch, seek, on CRASH, disconnect) and admin (fetchTopicOffsets). The topics live in memory;
// the offsets committed per group too. The same file is in the Query-Engine tests.
//
//   const fake = createFakeKafka()
//   fake.produce("orders", [{ key: "a", value: { id: 1 } }], { partition: 0 })   // objects -> JSON, null -> tombstone
//   connector.setClientFactory(fake.client)
//   await fake.settled()      // every running consumer has read everything (and is not inside eachBatch)

const toBuffer = value => value === null || value === undefined ? null : Buffer.from(typeof value == "string" ? value : JSON.stringify(value))

function createFakeKafka({ batchSize = 3 } = {}) {
    const topics = {}       // topic -> [partition] -> [message]
    const committed = {}    // groupId -> topic -> partition -> next offset
    const consumers = new Set()
    const clients = []      // [{ connection, options }]

    function partitionsOf(topic) {
        return topics[topic] || (topics[topic] = [[]])
    }

    function produce(topic, messages, { partition = 0, timestamp = Date.UTC(2026, 11, 1) } = {}) {
        const partitions = partitionsOf(topic)
        while (partitions.length <= partition)
            partitions.push([])
        const list = partitions[partition]
        for (const message of messages)
            list.push({
                key: toBuffer(message.key), value: toBuffer(message.value), headers: {},
                timestamp: String(message.timestamp ?? timestamp + list.length * 1000), offset: String(list.length)
            })
    }

    class FakeConsumer {
        constructor({ groupId }) {
            this.groupId = groupId
            this.events = { CRASH: "consumer.crash", GROUP_JOIN: "consumer.group_join" }
            this.listeners = {}
            this.positions = new Map()
            this.running = false
            this.busy = false
        }
        on(event, listener) {
            (this.listeners[event] = this.listeners[event] || []).push(listener)
        }
        emit(event, payload) {
            for (const listener of this.listeners[event] || [])
                listener({ type: event, payload })
        }
        async connect() {
            this.connected = true
        }
        async subscribe({ topics: names, topic, fromBeginning = false }) {
            if (!this.connected)
                throw new Error("not connected")
            this.topic = names ? names[0] : topic
            this.fromBeginning = fromBeginning
        }
        async run({ eachBatch, autoCommit = true, eachBatchAutoResolve = true }) {
            const offsets = committed[this.groupId]?.[this.topic] || {}
            partitionsOf(this.topic).forEach((list, partition) =>
                this.positions.set(partition, offsets[partition] ?? (this.fromBeginning ? 0 : list.length)))
            this.running = true
            consumers.add(this)
            this.loop = this.consume(eachBatch, autoCommit, eachBatchAutoResolve)
        }
        seek({ partition, offset }) {
            this.positions.set(partition, Number(offset))
        }
        commit(resolved) {
            const group = committed[this.groupId] || (committed[this.groupId] = {})
            Object.assign(group[this.topic] || (group[this.topic] = {}), resolved)
        }
        pending() {
            return partitionsOf(this.topic).some((list, partition) => (this.positions.get(partition) ?? list.length) < list.length)
        }
        async consume(eachBatch, autoCommit, eachBatchAutoResolve) {
            await new Promise(resolve => setImmediate(resolve))
            while (this.running) {
                let delivered = false
                const partitions = partitionsOf(this.topic)
                for (let partition = 0; partition < partitions.length && this.running; partition++) {
                    const list = partitions[partition]
                    if (!this.positions.has(partition))
                        this.positions.set(partition, this.fromBeginning ? 0 : list.length)
                    const from = this.positions.get(partition)
                    if (from >= list.length)
                        continue
                    delivered = true
                    const messages = list.slice(from, from + batchSize)
                    const resolved = {}
                    const batch = {
                        topic: this.topic, partition, messages, highWatermark: String(list.length),
                        lastOffset: () => messages.length ? messages[messages.length - 1].offset : String(list.length - 1)
                    }
                    this.busy = true
                    try {
                        await eachBatch({
                            batch,
                            resolveOffset: offset => { resolved[partition] = Number(offset) + 1 },
                            heartbeat: async () => { },
                            commitOffsetsIfNecessary: async () => { if (autoCommit) this.commit(resolved) },
                            isRunning: () => this.running,
                            isStale: () => false
                        })
                        if (eachBatchAutoResolve)
                            resolved[partition] = Number(messages[messages.length - 1].offset) + 1
                        if (autoCommit)
                            this.commit(resolved)
                        // the next fetch: after what was resolved (all of it when auto resolved), unless a seek moved it
                        if (this.positions.get(partition) === from)
                            this.positions.set(partition, resolved[partition] ?? from + messages.length)
                    }
                    catch (error) {
                        this.running = false
                        this.emit(this.events.CRASH, { error, groupId: this.groupId, restart: false })
                    }
                    finally {
                        this.busy = false
                    }
                }
                if (!delivered)
                    await new Promise(resolve => setTimeout(resolve, 2))
            }
        }
        async disconnect() {
            this.running = false
            consumers.delete(this)
            await this.loop
        }
    }

    const admin = () => ({
        connect: async () => { },
        disconnect: async () => { },
        fetchTopicOffsets: async topic => {
            if (!topics[topic])
                throw new Error("This server does not host this topic-partition")
            return topics[topic].map((list, partition) => ({ partition, offset: String(list.length), high: String(list.length), low: "0" }))
        }
    })

    function client(connection, options) {
        clients.push({ connection, options })
        return { consumer: options2 => new FakeConsumer(options2), admin }
    }

    // every running consumer has read everything it can
    async function settled(timeout = 2000) {
        const end = Date.now() + timeout
        while ([...consumers].some(consumer => consumer.busy || (consumer.running && consumer.pending()))) {
            if (Date.now() > end)
                throw new Error("the fake consumers did not read everything")
            await new Promise(resolve => setTimeout(resolve, 2))
        }
    }

    return { topics, committed, consumers, clients, produce, client, settled }
}

module.exports = { createFakeKafka }
