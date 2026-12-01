const logger = require("percocologger");
const log = logger.info;
const Dimensions = require("../models/Dimensions");
const config = require("../../config");
const minioWriter = require("../../inputConnectors/minioConnector");
const httpClient = require("../../utils/httpClient");
const http = require("http");
const https = require("https");
const fs = require("fs");
const { updateJWT } = require("../../utils/keycloak");
let bearerToken;
const Entity = require("../models/Entity")
const { replaceRecords } = require("../../utils/sourceRecords")
const { createQueue } = require("../../utils/requestQueue")
// Orion data goes to the Orion collection (collections.orion): datapoints upserted by dupl_hash (utils/datapoints.js),
// other records replaced by dataset url (utils/sourceRecords.js)
const { upsertDatapoints, openDatapointsWriter, surveysOf } = require("../../utils/datapoints")
const { refreshQueryEngineCache } = require("../../utils/cacheRefresh")
const { sleep, verifyLostSubscriptionOrion, checkMustUpdateDistributionDcatAp, fastAndPartialOrionizeEntity } = require("../../utils/common")
const { skippingMatch } = require("../../utils/distributionCheck")
// orion.idra.enabled: the dataset of a distribution (utils/idraCatalog.js), see otherStoredDistribution
const idraCatalog = require("../../utils/idraCatalog")
updateJWT()
  .then((token) => {
    logger.debug("Obtained Keycloak token:", token);
    bearerToken = token;
    logger.info("Initial Keycloak token obtained");
  })
  .catch((error) => logger.error(error.response?.data || error));

const path = require("path");
let attrWithUrl = config.orion?.attrWithUrl || "datasetUrl";
require("../../inputConnectors/orionConnector");

// orion.skippingParams: exact values, or patterns (utils/distributionCheck.skippingMatch)
function notContainsSkippingParams(ent) {
  return skippingMatch(ent, config.orion.skippingParams, message => logger.warn(message)) === undefined
}

// With orion.idra.enabled, for a new distribution: another distribution of its dataset (according to Idra) already stored,
// i.e. mapped successfully, { dataset, url }; else null (none stored: the first one mapped successfully will be kept;
// or Idra cannot tell: the behaviour without Idra)
async function otherStoredDistribution(id, downloadURL) {
  const idra = await idraCatalog.datasetOf(downloadURL)
  if (idra.unknown) {
    logger.info(`Entity ${id}: dataset not known through Idra (${idra.unknown})`)
    return null
  }
  const own = idraCatalog.normalizeUrl(downloadURL)
  const urls = idra.urls.filter(url => idraCatalog.normalizeUrl(url) != own)
  const stored = urls.length ?
    await Entity.findOne({ $or: [{ [`${attrWithUrl}.value`]: { $in: urls } }, { [attrWithUrl]: { $in: urls } }] }) :
    null
  if (!stored) {
    logger.info(`Entity ${id}: no distribution of the dataset ${idra.dataset} stored yet (Idra)`)
    return null
  }
  const doc = typeof stored.toObject == "function" ? stored.toObject() : stored
  return { dataset: idra.dataset, url: extractValue(doc, attrWithUrl) || doc.entityId }
}

function extractValue(ent, attr, nestedAttr, defaultValue) {
  if (nestedAttr)
    return ent[attr] ?
      ent[attr].value ?
        ent[attr].value["@value"] :
        ent[attr]["@value"] :
      defaultValue;
  return ent[attr] ?
    ent[attr].value ?
      ent[attr].value :
      ent[attr] :
    defaultValue;

}

function extractDownloadURL(ent) {
  let downloadURL
  if (
    ent[attrWithUrl] &&
    typeof ent[attrWithUrl] === "object" &&
    "value" in ent[attrWithUrl]
  ) {
    downloadURL = ent[attrWithUrl].value || ent[attrWithUrl];
  } else if (ent[attrWithUrl]) {
    downloadURL = ent[attrWithUrl];
  } else if (ent[attrWithUrl + ":value"]) {
    downloadURL = ent[attrWithUrl + ":value"];
  } else if (ent.value) {
    downloadURL = ent.value;
  }
  return downloadURL
}

const sessionEndpoint = () => config.sessionEndpoint || "http://localhost:5500/api/output?"
const reportEndpoint = () => config.reportEndpoint || "http://localhost:5500/api/reportSync"
const feedbackEndpoint = () => config.feedbackEndpoint || "http://localhost:5500/api/feedback"

function withQuery(base, params) {
  const query = Object.entries(params).map(([key, value]) => key + "=" + encodeURIComponent(value)).join("&")
  if (!base.includes("?"))
    return base + "?" + query
  return base + (base.endsWith("?") || base.endsWith("&") ? "" : "&") + query
}

// No keep-alive towards the mapper. Node >= 19 reuses sockets by default, the mapper (Node 16) closes the idle ones
// after 5 s, and between two parts the database insert easily lasts longer: the next request went out on a socket
// being closed and failed with ECONNRESET. These are a few short requests per part, a new connection costs nothing.
// proxyEnv: HTTP_PROXY / HTTPS_PROXY / NO_PROXY as for the other requests (utils/httpClient)
const dmmAgents = { httpAgent: new http.Agent({ keepAlive: false, proxyEnv: process.env }), httpsAgent: new https.Agent({ keepAlive: false, proxyEnv: process.env }) }
const CONNECTION_RESETS = new Set(["ECONNRESET", "EPIPE", "ECONNABORTED"])

// a reset connection is retried at once (twice at most): the requests below are all safe to repeat
async function retryOnReset(request) {
  for (let attempt = 1; ; attempt++)
    try {
      return await request()
    } catch (error) {
      if (attempt >= 3 || !CONNECTION_RESETS.has(error.code))
        throw error
      logger.debug(`Connection to the mapper reset (${error.code}), retrying`)
    }
}

// The token refused: 401 (RFC 6750: missing, expired, invalid); 403 too, as the mapper answered before it was
// aligned to the standard (to be removed once every mapper answers 401)
const TOKEN_REFUSED = new Set([401, 403])
const tokenRefused = error => TOKEN_REFUSED.has(Number(error?.response?.status))

// GET towards the Data Model Mapper; when the token is refused it is refreshed once (a long mapping outlives it)
async function dmmGet(url) {
  const get = () => retryOnReset(() => httpClient.get(url, { headers: { Authorization: `Bearer ${bearerToken}` }, ...dmmAgents }))
  try {
    return await get()
  } catch (error) {
    if (!tokenRefused(error))
      throw error
    logger.info("Token refused by the Data Model Mapper, refreshing it")
    bearerToken = await updateJWT(true)
    return await get()
  }
}

// part = number of the part stored (index + 1, as the mapper names its files): repeating it is harmless
async function sendFeedback(outputId, part) {
  for (let attempt = 1; ; attempt++)
    try {
      return await dmmGet(withQuery(feedbackEndpoint(), { id: outputId, part }))
    } catch (error) {
      if (attempt >= 5)
        throw new Error(`Feedback for session ${outputId} not delivered: ${error.response?.data || error.message}`)
      logger.warn(`Feedback for session ${outputId} failed (attempt ${attempt}), retrying:`, error.response?.data || error.message)
      await sleep(1000 * attempt)
    }
}

async function updateDimensions(dataToInsert) {
  const surveyKey = dataToInsert[0].survey.toUpperCase().replace(/\./g, "");
  const dimensionsFound = await Dimensions.findOne({ survey: surveyKey });
  const uniqueKeys = new Set();
  for (const obj of dataToInsert)
    for (const key in obj.dimensions)
      uniqueKeys.add(key);
  if (dimensionsFound)
    for (const key in dimensionsFound.dimensions)
      uniqueKeys.add(key);
  let dimensionsObject = {}
  for (let key of Array.from(uniqueKeys))
    dimensionsObject[key] = true
  const dimensionObject = {
    dimensions: dimensionsObject,
    survey: surveyKey
  };
  await Dimensions.findOneAndUpdate(
    { survey: surveyKey },
    dimensionObject,
    { upsert: true, new: true }
  );
  logger.debug("Dimension object saved/updated:", dimensionObject);
}

// Reads a streamed mapping session (POST .../transform?streamMode=true answered { id }) part by part:
// GET /output?id&index -> parts in order; an empty answer means "not written yet" or "no more parts", told apart
// with GET /reportSync (completed: true once the session has ended). Each stored part is acknowledged with
// GET /feedback?id, which lets the mapper write the next one (config.waitForFeedback) and empty the stored one
// (config.deleteAckedParts). A part is therefore read whole until acknowledged, and never read again after.
// Ends when the session is completed and no part is left; throws if it ended with an error, if the mapper does not
// know the session (restarted / expired) or does not answer for dmmSessionLostTimeoutMs, or if nothing moves for
// dmmNoProgressTimeoutMs.
// Returns { parts, surveys }: the parts read, the surveys of the datapoints written.
async function readMappingSession(outputId, { downloadURL, id, sqlName }) {
  if (!outputId)
    throw new Error("The Data Model Mapper did not return a session id")
  const lostAfter = config.dmmSessionLostTimeoutMs || 5 * 60 * 1000
  const stuckAfter = config.dmmNoProgressTimeoutMs || 30 * 60 * 1000
  logger.info(`Mapping session ${outputId}: reading its output`)
  // opened at the first non-empty part: replaces the datapoints of this dataset (downloadURL)
  let writer
  let chunkIndex = 0
  let lastId
  let completed = false          // the mapper said the session has ended
  let lastAnswer = Date.now()    // last time the mapper confirmed it knows the session
  let lastProgress = Date.now()  // last time something moved (a part read, rows or parts counted by the mapper)
  let progressMark
  while (true) {
    // a fresh read at every round: the previous part must never be taken for the next one
    let chunk
    try {
      chunk = (await dmmGet(withQuery(sessionEndpoint(), { id: outputId, lastId, index: chunkIndex }))).data
    } catch (error) {
      logger.error(`Error fetching part ${chunkIndex} of session ${outputId}:`, error.response?.data || error.message)
    }
    if (Array.isArray(chunk) && chunk.length) {
      logger.info(`Session ${outputId}: inserting ${chunk.length} datapoints of part ${chunkIndex}`)
      logger.debug("First datapoint:", chunk[0]);
      logger.debug("Last datapoint:", chunk[chunk.length - 1]);
      const dataToInsert = chunk.map((d) => ({ ...d, fromUrl: downloadURL }));
      if (!writer)
        // without upsertRecords the survey is emptied and filled again, as before
        writer = await openDatapointsWriter(downloadURL, { logName: "orion-notify " + id, sqlName, replaceSurvey: true })
      await writer.add(dataToInsert)
      lastId = chunk[chunk.length - 1]?._id
      await updateDimensions(dataToInsert)
      await sendFeedback(outputId, chunkIndex + 1)
      chunkIndex++
      lastAnswer = lastProgress = Date.now()
      continue
    }
    if (completed)
      break // ended, and still nothing at the last look: all parts have been read
    let status
    try {
      status = (await dmmGet(withQuery(reportEndpoint(), { id: outputId }))).data
    } catch (error) {
      logger.error(`Error fetching the state of session ${outputId}:`, error.response?.data || error.message)
    }
    if (status?.completed) {
      if (status.status === "error")
        throw new Error(`Mapping session ${outputId} ended with an error: ${status.error}`)
      logger.info(`Mapping session ${outputId} completed, ${status.parts} parts:`, status.MAPPING_REPORT)
      if (status.parts !== undefined && status.parts > chunkIndex)
        logger.debug(`Session ${outputId}: ${status.parts - chunkIndex} parts still to read`)
      completed = true
      continue // one more look: the last part may have been written between the two calls
    }
    const now = Date.now()
    if (status?.status) { // known and alive (starting / running)
      lastAnswer = now
      const mark = status.parts + ":" + status.MAPPING_REPORT?.Processed_objects
      if (mark !== progressMark) {
        progressMark = mark
        lastProgress = now
        logger.info(`Session ${outputId} ${status.status}:`, status.MAPPING_REPORT)
      }
    }
    if (now - lastAnswer > lostAfter)
      throw new Error(`Mapping session ${outputId} lost: ${status?.data || "the mapper does not answer"} for ${lostAfter / 1000}s`)
    if (now - lastProgress > stuckAfter)
      throw new Error(`Mapping session ${outputId} stuck: no progress for ${stuckAfter / 1000}s`)
    await sleep(1000)
  }
  if (writer)
    await writer.close()
  else
    logger.warn(`Session ${outputId}: no datapoints in the output`)
  return { parts: chunkIndex, surveys: writer?.surveys?.() || [] }
}

async function executeRequest(req, res) {
  logger.info({ body: JSON.stringify(req.body) });

  const data = req.body.data || req.body.value || req.body;
  const entities = Array.isArray(data) ? data : [data];

  for (const ent of entities) {
    const id = ent.id || ent["@id"]
    const modifiedDate = extractValue(ent, "modifiedDate", "@value", "unknown-date");
    let downloadURL = extractValue(ent, attrWithUrl)
    const format = extractValue(ent, "format")
    if (format && format.toLowerCase() != "xml") {
      logger.warn(`Entity ${id} has format ${format}, skipping...`);
      continue
    }
    if (!downloadURL) {
      downloadURL = extractDownloadURL(ent)
      if (!downloadURL || typeof downloadURL !== "string") {
        logger.warn(`no URL found for entity ${id}`);
        continue;
      }
    }
    logger.info(`Processing entity ${id} with modifiedDate ${modifiedDate}`);
    let existingEntity = id ?
      await Entity.findOne({ entityId: id }) :
      await Entity.findOne(ent)
    if (!existingEntity)
      existingEntity = await Entity.findOne({ [`${attrWithUrl}.value`]: downloadURL })
    if (!existingEntity)
      existingEntity = await Entity.findOne({ [attrWithUrl]: downloadURL })
    logger.info(`Existing entity: ${existingEntity}`);
    if (!existingEntity && idraCatalog.isEnabled()) {
      const other = await otherStoredDistribution(id, downloadURL)
      if (other) {
        logger.info(`Entity ${id}: the dataset ${other.dataset} is synchronized through ${other.url} (Idra), skipping...`)
        continue
      }
    }
    let mustUpdate, mustDownload
    if (existingEntity)
      mustUpdate = checkMustUpdateDistributionDcatAp(fastAndPartialOrionizeEntity(ent), fastAndPartialOrionizeEntity(existingEntity))
    else if (notContainsSkippingParams(fastAndPartialOrionizeEntity(ent))) {
      mustDownload = true
      logger.info(`Entity ${id} not found in database, mapping...`)
    }
    if (!mustDownload && !mustUpdate) {
      logger.info(existingEntity
        ? `Entity ${id} is up to date, skipping...`
        : `Entity ${id} matches skippingParams (new distributions with these values are not synchronized), skipping...`)
      continue
    }
    let mapID =
      req.query.mapID || req.params.mapID || ent.mapID || config.mapID;

    let retry = 2;
    let correctlyInserted = false
    let surveys = [] // of the datapoints written: their cache in the Query-Engine made again (utils/cacheRefresh.js)
    const sqlName = id + "-" + path.basename(new URL(downloadURL).pathname)
    if (!mapID) {
      const response = await httpClient.get(downloadURL);
      if (response?.data?.data?.datapoints) {
        await upsertDatapoints(response.data.data.datapoints, downloadURL, { logName: "orion-notify " + id, sqlName });
        surveys = surveysOf(response.data.data.datapoints)
      }
      else
        // the dataset as it is: Orion records, replaced by dataset url
        await replaceRecords(response.data, downloadURL, {
          logName: "orion-notify " + id,
          sqlName,
          connector: "orion"
        });
      correctlyInserted = true // reached only if the insertion above did not throw
    }
    else {
      let response
      while (retry > 0) {
        try {
          let map
          let maxWaitingTime = 100000; // Maximum waiting time in milliseconds
          while (!bearerToken) {
            logger.info("Waiting for bearer token to be available...");
            await sleep(1000);
            maxWaitingTime -= 1000;
            if (maxWaitingTime <= 0) {
              throw new Error("Bearer token not available after waiting for 100 seconds.");
            }
          }
          try {
            logger.debug("Fetching map from API Connector for downloadURL:", downloadURL);
            map = await httpClient.get(config.getMapEndpoint || "http://localhost:5500/api/map", {
              params: {
                description: downloadURL
              },
              headers: {
                Authorization: `Bearer ${bearerToken}`,
              }
            }
            )
          }
          catch (error) {
            logger.debug("Error fetching map from API Connector:", error.response?.data || error.message);
            // only "no map" (404) means parsing instead: any other error (token refused, mapper down...) fails this
            // attempt, handled below as an error of the mapping (token refreshed and retried, or given up)
            if (Number(error.response?.status) != 404)
              throw error
            logger.warn("No map. Parsing instead")
          }
          if (map?.data)
            response = await httpClient.post(
              config.mapEndpoint,
              {
                sourceDataType: format.toLowerCase() === "xml" ? "sdmx-xml" : format.toLowerCase(),
                sourceDataURL: downloadURL,
                decodeOptions: {
                  decodeFrom: format.toLowerCase() === "xml" ? "sdmx-xml" : format.toLowerCase(),
                },
                config: {
                  NGSI_entity: false,
                  ignoreValidation: true,
                  writers: [],
                  disableAjv: true,
                  mappingReport: true,
                  newSdmxDecode: true,
                  waitForFeedback: true, // the mapper waits for GET /feedback after each part (see readMappingSession)
                  deleteAckedParts: true // and empties the part on disk once acknowledged
                  //,
                  //mappingMode: "light"
                },
                mapDescription: downloadURL
              },
              {
                headers: {
                  Authorization: `Bearer ${bearerToken}`,
                },
                params: {
                  streamMode: true
                }
              }
            );
          else
            response = await httpClient.post(
              config.parseEndpoint,
              //config.mapEndpoint,
              {
                sourceDataType: format.toLowerCase() === "xml" ? "sdmx-xml" : format.toLowerCase(),
                sourceDataURL: downloadURL,
                decodeOptions: {
                  decodeFrom: format.toLowerCase() === "xml" ? "sdmx-xml" : format.toLowerCase(),
                },
                config: {
                  NGSI_entity: false,
                  ignoreValidation: true,
                  writers: [],
                  disableAjv: true,
                  mappingReport: true,
                  newSdmxDecode: false,
                  waitForFeedback: true,
                  deleteAckedParts: true
                },
              },
              {
                headers: {
                  Authorization: `Bearer ${bearerToken}`,
                },
                params: {
                  streamMode: true
                }
              }
            );
          retry -= 2;
          try {
            const session = await readMappingSession(response.data?.id, { downloadURL, id, sqlName })
            surveys = session?.surveys || []
            if (idraCatalog.isEnabled() && !session?.parts)
              // with Idra the first distribution of a dataset stored is the only one kept: not one without data (the
              // metadata of an SDMX dataset, for example), tried again at its next notification
              logger.warn(`Entity ${id}: no datapoints, not stored (orion.idra.enabled)`)
            else
              correctlyInserted = true;
          } catch (error) {
            logger.error("Error inserting datapoints:", error);
          }
        } catch (error) {
          logger.error(
            "Error fetching mapped data from API Connector:",
            error.response?.data || error.message
          );
          if (tokenRefused(error))
            try {
              bearerToken = await updateJWT(true);
              retry--;
            } catch (e) {
              logger.error("Error updating JWT:", e);
              retry--;
            }
          else {
            retry -= 2
            break
          }
        }
      }
      //logger.info(response.data.length)

      /*for (let i in response.data)
                  await minioWriter.insertInDBs(response.data[i], {
                      name: response.data[i].id || mapID + '-' + path.basename((new URL(downloadURL)).pathname) + i,
                      lastModified: new Date(),
                      versionId: 'null',
                      isDeleteMarker: false,
                      bucketName: 'orion-notify',
                      size: response.data.length,
                      isLatest: true,
                      etag: '',
                      insertedBy: 'orion-notify'
                  });*/
    }
    logger.info(`downloaded ${downloadURL}`);
    if (correctlyInserted) {
      if (mustUpdate)
        await Entity.findOneAndUpdate({ _id: existingEntity._id }, { ...ent, entityId: id })
      else if (mustDownload)
        await Entity.insertMany([{ ...ent, entityId: id }])
      // the datapoints of these surveys changed: their cached queries made again (never fails the notification)
      if (surveys.length)
        await refreshQueryEngineCache(surveys)
    }
  }
  return "OK";
}

// What a queued notification is about: its entities (id and dataset url), at most 20
function describeNotification(req) {
  const data = req?.body?.data || req?.body?.value || req?.body
  const entities = (Array.isArray(data) ? data : [data]).filter(ent => ent && typeof ent == "object")
  return {
    entities: entities.slice(0, 20).map(ent => {
      const url = extractDownloadURL(ent)
      return { id: ent.id || ent["@id"], ...(typeof url == "string" ? { url } : {}) }
    }),
    ...(entities.length > 20 ? { moreEntities: entities.length - 20 } : {})
  }
}

const notifications = createQueue(executeRequest, { describe: describeNotification })

module.exports = {

  // notifications waiting or being processed (GET /api/queue)
  queue() {
    return notifications.size()
  },

  // the same notifications, in arrival order (GET /api/queue): the first one, with startedAt, is being processed
  queueJobs() {
    return notifications.jobs()
  },

  // One notification at a time, in arrival order: an error ends that notification only (it is returned, as before),
  // the next ones go on - see utils/requestQueue.js
  notifyPath: async (req, res) => {
    try {
      return await notifications.push(req, res)
    }
    catch (error) {
      logger.error(error)
      return error
    }
  },

  sync() {
    if (config.sourceConnectors.minioConnector)
      minioWriter.sync()
    if (config.sourceConnectors.orionConnector)
      verifyLostSubscriptionOrion()
  },
};
