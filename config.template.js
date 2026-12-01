module.exports = {
  minioConfig: {
    endPoint: 'play.min.io',
    port: 9000,
    useSSL: true,
    accessKey: 'Q3AM3UQ867SPQQA43P2F',
    secretKey: 'zuf+tfteSlswRu7BJ86wekitnifILbZam1KYY3TG',
    location: "us-east-1",
    defaultFileInput: "../../input/inputFile.json",
    defaultOutputFolderName: "private generic data",
    defaultInputFolderName: "data model mapper",
    defaultBucket: "default",
    subscribe: {
      all: true,
      buckets: []
    },
    ownerInfoEndpoint: "https://platform.beopendep.it/api/owner"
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
  mapEndpoint: "http://localhost:5500/api/map/transform",
  parseEndpoint: "http://localhost:5500/api/parse",
  getMapEndpoint: "http://localhost:5500/api/map",
  sessionEndpoint: "http://localhost:5500/api/output?",
  reportEndpoint: "http://localhost:5500/api/reportSync", // state of a streamed mapping session (completed / running)
  feedbackEndpoint: "http://localhost:5500/api/feedback", // tells the mapper a part has been stored
  dmmSessionLostTimeoutMs: 300000, // the mapper does not know the session (or does not answer) for this long -> give up
  dmmNoProgressTimeoutMs: 1800000, // the session is alive but nothing moves for this long -> give up
  mapID: "",
  orion: {
    protocol: "http",
    subscribe: true,
    deleteAllDuplicateSubscriptions: true,
    attrWithUrl: "datasetUrl",
    orionBaseUrl: "http://localhost:1026",
    hostname: "localhost",
    port: 1026,
    ngsiBrokerUrl: "https://dx-lab.it/",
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
  logLevel: "info",
  syncInterval: 86400000,
  doNotSyncAtStart: false,
  upsertRecords: true,
  delays: 1,
  queryAllowedExtensions: ["csv", "json", "geojson"],
  parseCompatibilityMode: 0,
  port: 3000,
  // One config.js for both services on the same machine: sourceConnectorPort is the port of the Source-Connector (it wins over port),
  // queryEnginePort that of the other one. Not set: port.
  // sourceConnectorPort: 3000,
  // queryEnginePort: 3001,
  updateOwner: "later",
  writeLogsOnFile: true,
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
    idmHost: "https://platform.beopendep.it/auth",
    clientId: "",
    username: "",
    password: "",
    userInfoEndpoint: "https://platform.beopendep.it/api/user",
    disableAuth: false,
    authProfile: "oidc",
    authRealm: "",
    introspect: false,
    publicKey: "",
    secret: "" // don't push it
  },
  sourceConnectors: {
    minioConnector: true,
    orionConnector: true,
    apiConnector: true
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
  collections: {
    api: { mongo: "sources", toMongo: true, postgres: "sources", toPostgres: true },
    orion: { mongo: "datapoints", toMongo: true, postgres: "datapoints", toPostgres: false },
    minio: { mongo: "minio", toMongo: true, toPostgres: true }
  },
  apiConnectorConfig: {
    upsertRecords: false,
    pollInterval: 1000 * 60 * 60 * 24/*,
    apiUrls: [
      {
        name: "Example API",
        url: "https://example.com/api/data",
        headers: {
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
  }
}