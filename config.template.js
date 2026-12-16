module.exports = {
  minioConfig: {
    endPoint: 'play.min.io',
    port: 9000,
    useSSL: true,
    accessKey: 'Q3AM3UQ867SPQQA43P2F',
    secretKey: 'zuf+tfteSlswRu7BJ86wekitnifILbZam1KYY3TG',
    defaultInputFolderName: "data model mapper",
    defaultBucket: "default",
    subscribe: {
      all: true,
      buckets: []
    },
    ownerInfoEndpoint: "" // who uploaded each file (e.g. https://dashboard.example.org/api/owner); empty: none
  },
  postgreConfig: {
    user: '',
    host: 'localhost',
    database: '',
    password: '',
    port: 5432
  },
  postgreReaderConfig: {
    user: '',
    host: 'localhost',
    database: '',
    password: '',
    port: 5432, // Porta di default per PostgreSQL
  },
  // The Data Model Mapper (utils/dmmEndpoints.js): its APIs are dmmBaseUrl + /api/map/transform (mapEndpoint),
  // /api/parse (parseEndpoint), /api/map (getMapEndpoint), /api/output? (sessionEndpoint), /api/reportSync
  // (reportEndpoint: state of a streamed mapping session) and /api/feedback (feedbackEndpoint: tells the mapper a part
  // has been stored). One of those keys written here wins over dmmBaseUrl, e.g. behind a proxy with other paths:
  // mapEndpoint: "https://proxy.example.org/dmm/transform",
  dmmBaseUrl: "http://localhost:5500",
  dmmSessionLostTimeoutMs: 300000, // the mapper does not know the session (or does not answer) for this long -> give up
  dmmNoProgressTimeoutMs: 1800000, // the session is alive but nothing moves for this long -> give up
  mapID: "",
  orion: {
    subscribe: true,
    deleteAllDuplicateSubscriptions: true,
    attrWithUrl: "datasetUrl",
    // NGSI-LD subscription: the attributes whose change is notified. Not set or empty: [attrWithUrl]
    watchedAttributes: ["datasetUrl"],
    orionBaseUrl: "http://localhost:1026",
    ngsiBrokerUrl: "", // with useNgsiBroker: where the entities are read instead of Orion
    notificationUrl: "http://localhost:3000/api/orion/subscribe",
    fiwareService: "",
    fiwareServicePath: "",
    checkSubscriptionInterval: 0,
    recreateSubscriptionAtInterval: 0,
    useNgsiBroker: false,
    // Fields of the Orion data (datapoints) whose values are not indexed in values / entries (the key is): a measure
    // like `value` has hundreds of thousands of distinct values. They stay searchable, they are just not suggested
    // (the frontend says so). After a change: POST /api/rebuild?mode=entries&connector=orion.
    datapointsNotIndexed: ["value"],
    // New Orion distributions not synchronized when one of these attributes matches one of the listed values: the exact
    // text (case sensitive), "regex:<pattern>" or a RegExp. Distributions already stored keep being updated.
    // "regex:/sdmx/2\\.1/dataflow/": every Eurostat metadata url (dataflow/ESTAT/...), present and future.
    skippingParams: {
      accessUrl: [
        "regex:/sdmx/2\\.1/dataflow/"
      ]
    },
    // Idra (the catalogue that puts the distributions in Orion) asked which dataset a new distribution belongs to
    // (utils/idraCatalog.js): with enabled, once a distribution of a dataset is stored (mapped successfully, with
    // datapoints), the other distributions of that dataset (the metadata, other copies or formats) are skipped, without
    // skippingParams (kept, they still apply when Idra cannot tell). The first time a dataset arrives its distributions
    // are tried as without Idra: one without datapoints (the metadata) is not stored, the first with datapoints is kept.
    // enabled false: the behaviour without Idra. baseUrl: up to /api/v1 (/client/cataloguesInfo and /client/search are
    // added); headers: e.g. { Authorization: "Bearer ..." } if Idra asks for one. cacheTtl: the catalogue is read again
    // after this; retryAfter: at most once in this time for an url not found or after a failure.
    idra: {
      enabled: false,
      baseUrl: "https://<host>/Idra/api/v1",
      timeout: 30000,
      cacheTtl: 3600000,
      retryAfter: 60000,
      pageSize: 100,
      language: "en",
      headers: {}
    }
  },
  syncInterval: 86400000,
  doNotSyncAtStart: false,
  upsertRecords: true,
  delays: 1,
  queryAllowedExtensions: ["csv", "json", "geojson"], // also "parquet": the Parquet files (utils/parquetFiles.js)
  parseCompatibilityMode: 0,
  port: 3000,
  // One config.js for both services on the same machine: sourceConnectorPort is the port of the Source-Connector (it wins over port),
  // queryEnginePort that of the other one. Not set: port.
  // sourceConnectorPort: 3000,
  // queryEnginePort: 3001,
  updateOwner: "later",
  // HTTP requests (url, query params, headers, body, status, response data, duration) saved in the MongoDB collection
  // "statuslog", as they are (credentials included); body and response data cut at maxDataSize characters. The
  // errors are kept forever, the successes (successes: false: not saved) for successRetentionDays (0: forever)
  // (utils/requestLog.js)
  // The password that the destructive operations require besides the login: the reset of the incremental APIs
  // (POST /api/incremental/reset, the frontend sends it in X-Management-Secret). Empty: those operations are disabled.
  // Set the same value as managementSecret in the config of the Query-Engine (deletion of cache backups, cache refresh).
  managementSecret: "",
  // After the datapoints of an Orion dataset have been written: the Query-Engine is asked to make again the cached
  // GraphQL queries of their surveys (POST <queryEngineUrl>/cache/refresh, with managementSecret; utils/cacheRefresh.js).
  // queryEngineUrl: the base url of its API, as the Source-Connector reaches it (e.g. http://query-engine:3001/api).
  // Not set (or no managementSecret): off, the cache stays as it is.
  // cacheRefresh: { queryEngineUrl: "http://localhost:3001/api", timeout: 30000 },
  // Backups of the apiConnector data (POST /api/backups, utils/apiBackups.js): in a MongoDB database of their own,
  // mongoDb (empty: "<main database>_backups"; MongoDB 4.4 or later); maxBackups: the most kept (the oldest deleted;
  // 0: no limit). Backup, restore and delete need managementSecret.
  // The key of the pseudonyms of the hideFields of the APIs (apiConnectorConfig.apiUrls[].hideFields, e.g.
  // ["entry.resource.participant.actor.display"]): HMAC-SHA256, the same value gives the same pseudonym. Long and
  // random; the same value in the config of the Query-Engine (its live Simple search). Changing it changes every
  // pseudonym (the records stored before keep the old ones: reset those APIs). Empty: an API with hideFields is not
  // stored (error).
  hideFieldsSecret: "",
  apiBackup: {
    mongoDb: "",
    maxBackups: 10
  },
  statusLog: {
    enabled: true,
    maxDataSize: 10000,
    successes: true,
    successRetentionDays: 30
  },
  mongo: "mongodb://localhost:22000/Minio-Mongo", // mongo url
  authConfig: {
    idmHost: "https://keycloak.example.org/auth",
    clientId: "",
    username: "",
    password: "",
    userInfoEndpoint: "", // with the login: the pilot of the user, i.e. their MinIO bucket (e.g. https://dashboard.example.org/api/user); empty: defaultBucket
    disableAuth: false,
    authRealm: "",
    introspect: false,
    publicKey: "",
    secret: "" // don't push it
  },
  sourceConnectors: {
    minioConnector: true,
    orionConnector: true,
    apiConnector: true,
    sqlConnector: false,       // the tables of sqlConnectorConfig (below)
    cassandraConnector: false, // the tables of cassandraConnectorConfig
    redisConnector: false,     // the keys and streams of redisConnectorConfig
    mongodbConnector: false,   // the collections of other MongoDB servers of mongodbConnectorConfig
    elasticsearchConnector: false, // the Elasticsearch / OpenSearch indices of elasticsearchConnectorConfig
    kafkaConnector: false      // the Kafka topics of kafkaConnectorConfig (Debezium too)
  },
  queryOptions: {
    simpleSearch: true,
    advancedSearch: true, // false: nothing is written to MongoDB, whatever collections.*.toMongo says
    SQLQuery: true,       // false: nothing is written to PostgreSQL, whatever collections.*.toPostgres says
    graphQLQuery: true
  },
  // One MongoDB collection and one PostgreSQL table per connector (utils/collections.js); the Query-Engine needs the
  // same collection names. toMongo / toPostgres: where the connector's data is written. Every name must be different.
  // MinIO: one PostgreSQL table per bucket, as before. Moving from the single `sources` collection:
  // scripts/migrateCollections.js
  // sql, cassandra, redis, mongodb, elasticsearch, kafka: the data of the external sources (sqlConnector,
  // cassandraConnector, redisConnector, mongodbConnector, elasticsearchConnector, kafkaConnector); the Query-Engine searches them once its own config.collections has the same
  // entry.
  collections: {
    api: { mongo: "sources", toMongo: true, postgres: "sources", toPostgres: true },
    orion: { mongo: "datapoints", toMongo: true, postgres: "datapoints", toPostgres: false },
    minio: { mongo: "minio", toMongo: true, toPostgres: true },
    sql: { mongo: "sql", toMongo: true, postgres: "sql_records", toPostgres: false },
    cassandra: { mongo: "cassandra", toMongo: true, postgres: "cassandra_records", toPostgres: false },
    redis: { mongo: "redis", toMongo: true, postgres: "redis_records", toPostgres: false },
    mongodb: { mongo: "mongodb", toMongo: true, postgres: "mongodb_records", toPostgres: false },
    elasticsearch: { mongo: "elasticsearch", toMongo: true, postgres: "elasticsearch_records", toPostgres: false },
    kafka: { mongo: "kafka", toMongo: true, postgres: "kafka_records", toPostgres: false }
  },
  apiConnectorConfig: {
    upsertRecords: false,
    pollInterval: 1000 * 60 * 60 * 24/*,
    apiUrls: [
      {
        name: "Example API",
        url: "https://example.com/api/data",
        // mapID: "my-map",          // optional: the answer mapped by the Data Model Mapper (mapEndpoint) before it is stored
        // mapSourceDataType: "json", // csv / xml...: an answer that is text, sent as it is
        // mapBatchSize: 1000,        // items per request to the mapper
        headers: {
          // "X-Scope-OrgID": "tenant-a",   // a plain text value: sent as it is (e.g. the tenant of a Loki)
          "Authorization": {
            type: "bearerToken",
            authProfile: "basic",
            credentials: {
              username: "username",
              password: "password"
            },
            authUrl: {
              value: "https://example.com/api/token",
              requestType: "POST"
            }
          },
          "Authorization": {
            type: "bearerToken",
            authProfile: "OAuth 2.0 Client Credentials Grant",
            credentials: {
              client_id: "username",
              client_secret: "password"
            },
            authUrl: {
              value: "https://example.com/api/token",
              requestType: "POST"
            }
          }
        }
      },            
      {
                name: "Orion pagination test",
                pagination: {
                    offsetParam: "offset",
                    limitParam: "limit",
                    limit: 2,
                    condition: (response) => (response.data.length > 0)
                },
                url: "http://localhost:1026/ngsi-ld/v1/entities?type=DistributionDCAT-AP",
      },
      {
                name: "Get batch example",
                batch: {
                    from: "http://url-to-get-batch.com/api/batch",
                    param: "id"
                },
                url: "https://url-to-use-batch/{batch}"
            }
    ]*/
  },
  // The plugins turned off (plugins/<id>, the name of the folder; e.g. ["db2", "hana"]): their databases are not
  // read. The same list in the config of both backends. To remove a plugin for good, delete its folder in both.
  plugins: { disabled: [] },
  // The rows of tables of external databases (inputConnectors/sqlConnector.js), with sourceConnectors.sqlConnector:
  // into collections.sql, every pollInterval ms. client: one of those of the plugins (docs/sql-connector.md) or of the
  // tables that are not SQL.
  // table (schema.table) or query (one SELECT, without ORDER BY). idColumn: the sourceId of the documents.
  // incrementalColumn: each poll reads only the rows with a greater value (startValue: the first poll from it);
  // without it, every poll reads the whole table and replaces it. Use a database user that can only read; the
  // passwords stay here, never in the documents.
  sqlConnectorConfig: {
    pollInterval: 1000 * 60 * 60 * 24,
    batchSize: 1000,
    tables: [
      // {
      //   name: "Events of the municipality",
      //   client: "postgres",
      //   connection: { host: "db.example.org", port: 5432, database: "city", user: "reader", password: "", ssl: false },
      //   table: "public.events",
      //   idColumn: "id",
      //   incrementalColumn: "updated_at",
      //   startValue: "2026-01-01"
      // }
    ]
  },
  // The rows of Cassandra tables (plugin cassandra, plugins/cassandra/connector.js), with sourceConnectors.cassandraConnector:
  // into collections.cassandra, every pollInterval ms, each poll the whole table (or CQL query) replacing it.
  // connection.host: one host or a list; localDataCenter: the data center of the hosts (e.g. "datacenter1").
  cassandraConnectorConfig: {
    pollInterval: 1000 * 60 * 60 * 24,
    fetchSize: 1000,
    tables: [
      // {
      //   name: "Readings",
      //   connection: { host: "cassandra.example.org", port: 9042, localDataCenter: "datacenter1", user: "reader", password: "" },
      //   table: "iot.readings",          // keyspace.table, or query: "SELECT ... FROM iot.readings WHERE ..."
      //   idColumns: ["sensor", "time"]   // optional: the sourceId of the documents
      // }
    ]
  },
  // The keys and the streams of Redis (plugin redis, plugins/redis/connector.js), with sourceConnectors.redisConnector: into
  // collections.redis, every pollInterval ms. match: the keys of a pattern, one document each, replaced at every poll;
  // stream: the entries of a stream, only the new ones at each poll; with subscribe: true, as they arrive (no polls).
  redisConnectorConfig: {
    pollInterval: 1000 * 60 * 60,
    batchSize: 500,
    retryInterval: 1000 * 60, // a followed stream whose server does not answer: tried again after this
    sources: [
      // { name: "Sensors", connection: { host: "redis.example.org", port: 6379, db: 0, password: "" }, match: "sensor:*" },
      // { name: "Readings", connection: { host: "redis.example.org", port: 6379, db: 0, password: "" }, stream: "readings" },
      // { name: "Live", connection: { host: "redis.example.org" }, stream: "live", subscribe: true }
    ]
  },
  // The documents of collections of other MongoDB servers (plugin mongodb, plugins/mongodb/connector.js), with
  // sourceConnectors.mongodbConnector: into collections.mongodb, every pollInterval ms. filter: a query (reading
  // operators only). incrementalField: each poll reads only the documents with a greater value (startValue: the first
  // poll from it); without it, every poll reads the whole collection and replaces it. subscribe: true (a replica set):
  // read once, then its changes as they happen (change streams), no polls.
  mongodbConnectorConfig: {
    pollInterval: 1000 * 60 * 60 * 24,
    batchSize: 1000,
    retryInterval: 1000 * 60, // a followed source whose server does not answer: tried again after this
    sources: [
      // {
      //   name: "Events",
      //   connection: { uri: "mongodb://reader:password@db.example.org:27017/?authSource=admin" },
      //   database: "city", collection: "events",
      //   filter: { status: "published" },
      //   incrementalField: "updatedAt",
      //   subscribe: false
      // }
    ]
  },
  // The documents of Elasticsearch / OpenSearch indices (plugin elasticsearch, plugins/elasticsearch/connector.js), with
  // sourceConnectors.elasticsearchConnector: into collections.elasticsearch, every pollInterval ms. query: a query of the
  // Query DSL. incrementalField: each poll reads only the documents with a greater value (startValue: the first poll
  // from it); without it, every poll reads the whole index and replaces it.
  elasticsearchConnectorConfig: {
    pollInterval: 1000 * 60 * 60 * 24,
    batchSize: 1000,
    indices: [
      // {
      //   name: "Events",
      //   client: "elasticsearch", // or opensearch
      //   connection: { url: "https://es.example.org:9200", user: "reader", password: "" }, // or apiKey: "..."
      //   index: "events",
      //   query: { term: { status: "published" } },
      //   incrementalField: "@timestamp"
      // }
    ]
  },
  // The messages of Kafka topics (plugin kafka, plugins/kafka/connector.js), with sourceConnectors.kafkaConnector: into
  // collections.kafka as they arrive (a consumer per topic, in the consumer group groupId: the position is committed in
  // Kafka). format: json / text / debezium (the change events of Debezium: the rows of the table). mode: append (every
  // message a document) / upsert (one per key, the latest). fromBeginning: the first time, the whole topic.
  kafkaConnectorConfig: {
    clientId: "source-connector",
    batchSize: 500,
    retryInterval: 1000 * 60, // brokers that do not answer at the start: tried again after this
    topics: [
      // {
      //   name: "Orders",
      //   connection: { brokers: ["kafka:9092"], ssl: false }, // sasl: { mechanism: "scram-sha-512", username: "reader", password: "" }
      //   topic: "orders",
      //   format: "json",
      //   mode: "append",
      //   fromBeginning: true
      // }
    ]
  }
}