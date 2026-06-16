// =====================================================================
// PINECONE VECTOR MEMORY & LLM SYNTHESIS SERVICE
// =====================================================================
const { Pinecone } = require('@pinecone-database/pinecone');

const PINECONE_API_KEY = process.env.PINECONE_API_KEY || 'mock-key';
const PINECONE_INDEX_NAME = process.env.PINECONE_INDEX_NAME || 'competition-intel';
const GEMINI_API_KEY = process.env.GEMINI_API_KEY || ''; 

const pc = new Pinecone({ apiKey: PINECONE_API_KEY });

// Generates a mathematical mock embedding for vector alignment
function getMockEmbedding(text) {
    const vector = [];
    const safeText = String(text || "fallback");
    for (let i = 0; i < 1024; i++) {
        vector.push(Math.sin(safeText.length + i) * 0.1);
    }
    return vector;
}

/**
 * Chunks raw text and upserts structural vectors to Pinecone
 */
async function upsertToVectorMemory(activityRecord) {
    try {
        const index = pc.Index(PINECONE_INDEX_NAME);

        if (!activityRecord || !activityRecord.content || String(activityRecord.content).trim() === '') {
            return false;
        }

        const textToChunk = String(activityRecord.content);
        const chunkSize = 500;
        const chunks = [];
        
        for (let i = 0; i < textToChunk.length; i += chunkSize) {
            chunks.push(textToChunk.substring(i, i + chunkSize));
        }

        const vectorsToUpsert = chunks.map((chunk, indexOffset) => {
            return {
                id: `${activityRecord._id}_chunk_${indexOffset}`,
                values: getMockEmbedding(chunk),
                metadata: {
                    competitorId: String(activityRecord.competitorId),
                    competitorName: String(activityRecord.competitorName),
                    source: String(activityRecord.source),
                    textChunk: String(chunk)
                }
            };
        });

        await index.upsert({ records: vectorsToUpsert });
        console.log(`[Pinecone Success] 🚀 Vectorized ${vectorsToUpsert.length} chunks for ${activityRecord.competitorName}`);
        return true;
    } catch (error) {
        console.error('[Pinecone Error]', error);
        return false;
    }
}

/**
 * Synthesizes vector context via Gemini 2.5 LLM
 */
async function generateWeeklySummary(competitorName, contexts) {
    const formattedContext = contexts.map((ctx, idx) => `[Source ${idx + 1} - ${ctx.source}]: ${ctx.textChunk}`).join('\n\n');
    
    const systemPrompt = `You are an elite Corporate Intelligence and OSINT Analyst tracking ${competitorName}.
Your objective is to compile a highly dense, accurate executive summary based strictly on the raw context provided.
Execution Directives:
1. Provide exactly 5 crucial, high-impact bullet points.
2. Every point MUST include a bracketed citation tag referencing the source number (e.g., [Source 1]).
3. Base output exclusively on context. Do not extrapolate.`;

    const userPrompt = `Target Competitor: ${competitorName}\n\nRaw Context Data:\n${formattedContext}`;

    if (!GEMINI_API_KEY) return `[MOCK REPORT] Add GEMINI_API_KEY to activate AI.`;

    try {
        const response = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${GEMINI_API_KEY}`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                contents: [{ role: "user", parts: [{ text: `${systemPrompt}\n\n${userPrompt}` }] }]
            })
        });
        const data = await response.json();
        return data.candidates[0].content.parts[0].text;
    } catch (err) {
        return 'Failed to generate summary via Gemini.';
    }
}

module.exports = { upsertToVectorMemory, generateWeeklySummary };