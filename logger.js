const winston = require('winston');
require('winston-daily-rotate-file');
/**
* @author Hotam Singh
* @description {Function} It configures the log based on the configuration
* @param {object} config log config
* @return {object}
*/
function Logger(config) {
    try {
        const levels = {
            error: 0,
            warn: 1,
            info: 2,
            http: 3,
            verbose: 4,
            debug: 5,
            silly: 6
        };
        const colors = {
            error: 'red',
            warn: 'orange',
            info: 'green',
            http: 'yellow',
            verbose: 'blue',
            debug: 'white',
            silly: 'pink'
        };

        const logger = winston.createLogger({
            levels: levels,
            format: winston.format.combine(
                winston.format.timestamp({
                    format: 'YYYY-MM-DD HH:mm:ss'
                }),
                winston.format.printf(info => {
                    return `${info.level}: [ ${info.timestamp} ] ${info.message}`;
                }),
            ),
            exceptionHandlers: [
                new winston.transports.File({
                    filename: config.dir + '/exceptions.log'
                })
            ]
        });
        winston.addColors(colors);
        if (config.dailyRotate) {
            logger.add(new winston.transports.DailyRotateFile({
                level: process.env.NODE_ENV === 'dev' ? 'debug' : 'info',
                filename: config.dir + '/%DATE%.log',
                datePattern: 'DD-MM-YYYY',
                zippedArchived: false,
                maxFiles: '15d'
            }));
            logger.add(new winston.transports.DailyRotateFile({
                level: 'error',
                filename: config.dir + '/%DATE%-errors.log',
                datePattern: 'DD-MM-YYYY',
                zippedArchived: false,
                maxFiles: '15d'
            }));
        } else {
            logger.add(new winston.transports.File({
                level: process.env.NODE_ENV === 'dev' ? 'debug' : 'info',
                filename: config.dir + '/app-logs.log',
                zippedArchived: false,
                maxFiles: '15d'
            }));
            logger.add(new winston.transports.File({
                level: 'error',
                filename: config.dir + '/app-errors.log',
                zippedArchived: false,
                maxFiles: '15d'
            }));
        }

        if (process.env.NODE_ENV !== 'prod') {
            logger.add(new winston.transports.Console({
                format: winston.format.combine(
                    winston.format.timestamp(),
                    winston.format.colorize({ all: true }),
                    // winston.format.align(),
                    winston.format.printf((info) => {
                        return `${info.level}: [ ${info.timestamp} ] ${info.message}`;
                    }),
                ),
            }));
        }
        return logger;
    } catch (e) {
        throw e.message;
    }

}


module.exports = Logger;