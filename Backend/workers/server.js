// =====================================================================
// 1. ENVIRONMENT CONFIGURATION & DEPENDENCIES
// =====================================================================
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const { Queue, Worker } = require('bullmq');
const IORedis = require('ioredis');
const { Pinecone } = require('@pinecone-database/pinecone');
const Parser = require('rss-parser');

const PORT = process.env.PORT || 5001;
const MONGO_URI = process.env.MONGO_URI || 'mongodb://localhost:27017/competition_detective';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
const PINECONE_API_KEY = process.env.PINECONE_API_KEY || 'mock-key';
const PINECONE_INDEX_NAME = process.env.PINECONE_INDEX_NAME || 'competition-intel';
const GEMINI_API_KEY = process.env.GEMINI_API_KEY || ''; 

const app = express();
app.use(express.json());
app.use(cors());

const pc = new Pinecone({ apiKey: PINECONE_API_KEY });
const redisConnection = new IORedis(REDIS_URL, { maxRetriesPerRequest: null });
const rssParser = new Parser();

// =====================================================================
// 2. MONGOOSE RELATIONAL DATA SCHEMAS
// =====================================================================
const ActivitySchema = new mongoose.Schema({
    competitorId: { type: String, required: true, index: true },
    competitorName: { type: String, required: true },
    source: { type: String, required: true, enum: ['linkedin', 'twitter', 'x', 'reddit', 'techcrunch', 'forbes', 'podcast', 'rss_news', 'investment'] },
    title: { type: String, default: '' },
    content: { type: String, required: true },
    url: { type: String, default: '' },
    publishedAt: { type: Date, default: Date.now, index: true }
}, { timestamps: true });
const Activity = mongoose.model('Activity', ActivitySchema);

const ReportSchema = new mongoose.Schema({
    competitorName: { type: String, required: true },
    summaryText: { type: String, required: true },
    generatedAt: { type: Date, default: Date.now }
}, { timestamps: true });
const Report = mongoose.model('Report', ReportSchema);

// =====================================================================
// 3. PINECONE VECTOR MEMORY INDEXING SERVICE
// =====================================================================
function getMockEmbedding(text) {
    const vector = [];
    const safeText = String(text || "fallback");
    for (let i = 0; i < 1024; i++) {
        vector.push(Math.sin(safeText.length + i) * 0.1);
    }
    return vector;
}

async function upsertToVectorMemory(activityRecord) {
    try {
        const index = pc.Index(PINECONE_INDEX_NAME);

        if (!activityRecord || !activityRecord.content || String(activityRecord.content).trim() === '') {
            console.log("⚠️ No valid text content found in record. Skipping Pinecone upsert.");
            return false;
        }

        const textToChunk = String(activityRecord.content);
        const chunkSize = 500;
        const chunks = [];
        
        for (let i = 0; i < textToChunk.length; i += chunkSize) {
            chunks.push(textToChunk.substring(i, i + chunkSize));
        }

        if (chunks.length === 0) {
            console.log("⚠️ Zero semantic string chunks generated. Skipping execution pipeline.");
            return false;
        }

        const vectorsToUpsert = chunks.map((chunk, indexOffset) => {
            return {
                id: `${activityRecord._id}_chunk_${indexOffset}`,
                values: getMockEmbedding(chunk),
                metadata: {
                    competitorId: String(activityRecord.competitorId),
                    competitorName: String(activityRecord.competitorName),
                    source: String(activityRecord.source),
                    textChunk: String(chunk),
                    publishedAt: activityRecord.publishedAt ? activityRecord.publishedAt.toISOString() : new Date().toISOString()
                }
            };
        });

        await index.upsert({ records: vectorsToUpsert });
        console.log(`[Pinecone Success] 🚀 Vectorized and indexed ${vectorsToUpsert.length} structural chunks for ${activityRecord.competitorName}`);
        return true;
    } catch (error) {
        console.error('[Pinecone Error Log]', error);
        return false;
    }
}

// =====================================================================
// 4. GENERATIVE LLM AGENT CONTEXT SYNTHESIS SERVICE
// =====================================================================
async function generateWeeklySummary(competitorName, contexts) {
    const formattedContext = contexts.map((ctx, idx) => `[Source ${idx + 1} - ${ctx.source}]: ${ctx.textChunk}`).join('\n\n');
    
    const systemPrompt = `You are an elite Corporate Intelligence and OSINT Analyst tracking ${competitorName}.
Your objective is to compile a highly dense, accurate executive summary based strictly on the raw context provided.

Execution Directives:
1. Provide exactly 5 crucial, high-impact bullet points detailing operational movements, strategies, or hiring patterns.
2. Every single point MUST include a bracketed citation tag referencing the source number (e.g., [Source 1]).
3. Base your output exclusively on the provided context. Do not extrapolate, assume, or hallucinate.
4. Keep the tone professional, objective, and sharp.`;

    const userPrompt = `Target Competitor: ${competitorName}\n\nRaw Context Data:\n${formattedContext}`;

    if (!GEMINI_API_KEY) {
        return `[MOCK REPORT] Add GEMINI_API_KEY to .env to activate AI.`;
    }

    try {
        const response = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${GEMINI_API_KEY}`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                contents: [
                    { role: "user", parts: [{ text: `${systemPrompt}\n\n${userPrompt}` }] }
                ]
            })
        });
        
        const data = await response.json();
        if (data.error) {
            console.error('[Gemini API Error]', data.error);
            return `API Error: ${data.error.message}`;
        }
        return data.candidates[0].content.parts[0].text;
    } catch (err) {
        console.error('[Gemini Request Error]', err);
        return 'Failed to generate summary via Gemini.';
    }
}

// =====================================================================
// 5. BACKGROUND WORKER (BULLMQ TASK QUEUE & RSS SCRAPER ENGINE)
// =====================================================================
const scraperQueue = new Queue('intel-scraper', { connection: redisConnection });

const scraperWorker = new Worker('intel-scraper', async (job) => {
    const { competitorId, competitorName, targetSource } = job.data;
    console.log(`[Worker] 🔍 Executing LIVE RSS News feed fetch for: ${competitorName}`);

    try {
        let cleanQuery = competitorName;
        
        if (targetSource === 'linkedin') {
            cleanQuery = `${competitorName} hiring jobs team expansion`;
        } else if (targetSource === 'twitter' || targetSource === 'x') {
            cleanQuery = `${competitorName} site:x.com`;
        } else if (targetSource === 'reddit') {
            cleanQuery = `${competitorName} site:reddit.com`;
        } else if (targetSource === 'techcrunch') {
            cleanQuery = `${competitorName} site:techcrunch.com`;
        } else if (targetSource === 'forbes') {
            cleanQuery = `${competitorName} site:forbes.com`;
        } else if (targetSource === 'investment') {
            cleanQuery = `${competitorName} funding acquisition investment fiscal`;
        } else {
            cleanQuery = `${competitorName} company latest news updates`;
        }

        const feedUrl = `https://news.google.com/rss/search?q=${encodeURIComponent(cleanQuery)}&hl=en-US&gl=US&ceid=US:en`;
        const feed = await rssParser.parseURL(feedUrl);

        let compiledContent = '';
        if (feed.items && feed.items.length > 0) {
            compiledContent = `--- 🌐 LIVE GOOGLE NEWS RSS DATA ---\n` + 
                feed.items.slice(0, 10).map((item, i) => 
                    `Source ${i+1}: ${item.title}\nLink: ${item.link}\nPublished: ${item.pubDate}\n`
                ).join('\n');
            console.log(`   ✅ [Worker] Successfully retrieved ${feed.items.length} live news items!`);
        } else {
            compiledContent = `No live news data found in feed for ${competitorName}.`;
            console.log("⚠️ RSS feed returned 0 results.");
        }

        const record = new Activity({
            competitorId: competitorId,
            competitorName: competitorName,
            source: targetSource,
            title: `Live OSINT Scan - ${new Date().toLocaleDateString()}`,
            content: compiledContent,
            url: feedUrl,
            publishedAt: new Date()
        });

        await record.save();
        console.log(`[Worker] ✅ Securely committed payload to MongoDB for ${competitorName}`);

        await upsertToVectorMemory(record);
        return { success: true, savedId: record._id };
        
    } catch (error) {
        console.error(`[Worker Error] Feed Fetch Error for ${competitorName}:`, error.message);
        throw error;
    }
}, { connection: redisConnection });

scraperWorker.on('failed', (job, err) => {
    console.error(`[Worker Error] Job ${job.id} failed:`, err);
});

// =====================================================================
// 6. EXPRESS REST SYSTEM API ROUTING LAYERS & DB BOOTSTRAP
// =====================================================================
app.post('/api/scan', async (req, res) => {
    const { competitorId, competitorName, socialHandle, source } = req.body;
    if (!competitorId || !competitorName || !source) {
        return res.status(400).json({ error: 'Missing parameters.' });
    }
    const job = await scraperQueue.add(`scan_${competitorId}`, { 
        competitorId, 
        competitorName, 
        socialHandle,
        targetSource: source 
    });
    res.status(202).json({ message: 'Scan task queued.', jobId: job.id });
});

app.post('/api/report/compile', async (req, res) => {
    const { competitorName } = req.body;
    try {
        const index = pc.Index(PINECONE_INDEX_NAME);
        const queryVector = Array(1024).fill(0.1); 

        const queryResponse = await index.query({ 
            vector: queryVector, 
            topK: 5, 
            includeMetadata: true,
            filter: {
                competitorName: { $eq: String(competitorName) }
            }
        });
        
        if (!queryResponse.matches || queryResponse.matches.length === 0) {
            return res.status(404).json({ error: `No semantic data found for ${competitorName}. Run a scan first!` });
        }

        const contexts = queryResponse.matches.map(match => ({
            source: match.metadata.source,
            textChunk: match.metadata.textChunk
        }));

        const summaryResult = await generateWeeklySummary(competitorName, contexts);
        
        const newReport = new Report({ competitorName, summaryText: summaryResult });
        await newReport.save();
        res.status(200).json({ success: true, report: newReport });
    } catch (error) {
        console.error(error);
        res.status(500).json({ error: 'Failed to compile AI summary report.' });
    }
});

app.get('/api/reports', async (req, res) => {
    try {
        const reports = await Report.find().sort({ generatedAt: -1 });
        res.status(200).json(reports);
    } catch (error) {
        res.status(500).json({ error: 'Failed to fetch report history.' });
    }
});

mongoose.connect(MONGO_URI).then(() => {
    console.log('✅ Connected to MongoDB');
    app.listen(PORT, () => console.log(`🚀 Server running on port ${PORT}`));
});