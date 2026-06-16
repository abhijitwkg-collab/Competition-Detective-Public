// =====================================================================
// DECOUPLED BACKGROUND WORKER QUEUE (BULLMQ + REDIS)
// =====================================================================
const { Queue, Worker } = require('bullmq');
const IORedis = require('ioredis');

// Connect to the isolated Redis container configured in Docker Compose
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
const redisConnection = new IORedis(REDIS_URL, { maxRetriesPerRequest: null });

// Initialize the primary ingestion queue
const scraperQueue = new Queue('intel-scraper', { connection: redisConnection });

/**
 * We export the initialized Queue and Redis connection so the main server
 * can add jobs to the queue, and the background workers can process them.
 */
module.exports = { 
    scraperQueue, 
    redisConnection 
};
