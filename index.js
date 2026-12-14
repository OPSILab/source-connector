process.percocologger = require("./percocologger.config");
const common = require("./utils/common")
const config = common.checkConfig(require('./config'), require('./config.template'))
require('./utils/collections').validateCollections() // two connectors on the same collection / table: stop here
const mongoose = require("mongoose");
mongoose.connect(config.mongo, { useNewUrlParser: true, useUnifiedTopology: true }).then(() => {
    const express = require('express');
    const bodyParser = require('body-parser');
    const app = express();
    const port = common.sourceConnectorPort(config); // sourceConnectorPort, else port
    const cors = require('cors');
    const logger = require('percocologger')
    logger.info(config.queryAllowedExtensions);
    logger.info("Connected to mongo")
    require("./utils/requestLog").install() // failed HTTP requests -> statuslog collection
    const routes = require("./api/routes/router")
    app.use(cors());
    app.use(express.urlencoded({ extended: false }));
    app.use(bodyParser.json());
    app.use(config.basePath || "/api", routes);
    app.listen(port, () => {
        logger.info(`Source connector server listens on http://localhost:${port}`);
        if (config.orion.checkSubscriptionInterval)
            setInterval(common.verifyLostSubscriptionOrion, config.orion.checkSubscriptionInterval)
        if (config.orion.subscribe)
            common.verifyLostSubscriptionOrion().then(() => {
                logger.info("lost subscription verified")
            })
        if (config.sourceConnectors.apiConnector)
            require("./inputConnectors/apiConnector")
        if (config.sourceConnectors.sqlConnector)
            require("./inputConnectors/sqlConnector").start()
        if (config.sourceConnectors.cassandraConnector)
            require("./inputConnectors/cassandraConnector").start()
        if (config.sourceConnectors.redisConnector)
            require("./inputConnectors/redisConnector").start()
        if (config.sourceConnectors.mongodbConnector)
            require("./inputConnectors/mongodbConnector").start()
        if (config.sourceConnectors.elasticsearchConnector)
            require("./inputConnectors/elasticsearchConnector").start()
        if (config.sourceConnectors.kafkaConnector)
            require("./inputConnectors/kafkaConnector").start()
    });
    logger.info(`Node.js version: ${process.version}`);
})
