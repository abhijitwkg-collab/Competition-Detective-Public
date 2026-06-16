// =====================================================================
// OPTIONAL OSINT UTILITY: FALLBACK HTML SCRAPER (DUCKDUCKGO INTERFACE)
// =====================================================================
// NOTE: This module serves as an alternate fallback scraper. The primary production 
// pipeline utilizes the Google News RSS engine to bypass CAPTCHA constraints.

const axios = require('axios');
const cheerio = require('cheerio');

/**
 * Fetches real-time search results from DuckDuckGo HTML interface.
 * Demonstrates DOM parsing and network header masking techniques.
 * 
 * @param {string} query - The search string (e.g., "NVIDIA corporate news")
 * @returns {Promise<Array<{title: string, snippet: string, link: string}>>}
 */
async function searchDuckDuckGo(query) {
  try {
    const url = `https://html.duckduckgo.com/html/?q=${encodeURIComponent(query)}`;
    
    // Masking the request with a standard browser fingerprint to ensure ingestion delivery
    const { data } = await axios.get(url, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
      }
    });

    const $ = cheerio.load(data);
    const results = [];

    // Traverse the HTML structure to parse out the organic search results
    $('.links_main').each((index, element) => {
      const title = $(element).find('.result__title a').text().trim();
      const snippet = $(element).find('.result__snippet').text().trim();
      const link = $(element).find('.result__url').attr('href');

      if (title && snippet) {
        results.push({ title, snippet, link });
      }
    });

    return results;
  } catch (error) {
    console.error('❌ DuckDuckGo Scraping Error:', error.message);
    return [];
  }
}

module.exports = { searchDuckDuckGo };