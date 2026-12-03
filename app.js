/* PONS Radar — new-launch feed + sniper detection for PONS on Robinhood Chain.
   Data: Robinhood Chain public RPC https://rpc.mainnet.chain.robinhood.com
   (chain 4663, CORS *, eth_getLogs works) + DexScreener API (no key).
   No login, no wallet, no API keys.

   VERIFIED EVENT SIGNATURES (official docs docs.ponsfamily.com/developers/events,
   cross-checked with cast keccak, 3 Dec 2026):
   V2 factory 0x7ed598bcef8bd9edd8c97a195c6d13f40801ec7e (deployed block 26841846):
     TokenLaunched(address indexed token, address indexed curve, address indexed deployer,
                   address pairToken, uint256 launchConfigId, uint256 graduationThreshold)
       topic0 0x8d4aad4953d0ca700d468f3753aa14432d1b35b43ec6409f051fb6aa43a89607
     LaunchSwept(address indexed token, uint256 quoteOut, uint256 tokenOut)
       topic0 0xcdb72f157fd3666758a6ce201387ffb52038c7562e4fff352828da1096c4b6b4
     PoolGraduated(address indexed token, uint256 positionId, uint256 tokenAmount, uint256 pairTokenAmount)
       topic0 0x0a44ef75df69c534f43cd6c1aa3ef8983065fe5fe79ef9e79f6494e6f258c259
   Curve (per launch, address from TokenLaunched):
     CurveBuy(address indexed buyer, address indexed recipient, uint256 quoteIn,
              uint256 tokensOut, uint256 fee, uint256 tax)
       topic0 0xec36bf571f136799e8dc0b0b8bea4b04d8bd3d43de838aab0d5fc21d4cbfc455
     CurveSell(address indexed seller, address indexed recipient, uint256 tokensIn,
               uint256 quoteOut, uint256 fee, uint256 tax)
       topic0 0x8113d738abdcb6b38357e9d53a54a7157861a09031b453651f0fe7fe151f59df
   V1 factory 0xa5aab3f0c6eeadf30ef1d3eb997108e976351feb (closed to new launches Aug 2026;
   legacy factory 0x0c37a24f5d23a486fa692d1500881d698b1f77a4):
     TokenLaunched(address,address,address,address,address,uint256,uint256,uint256,uint256,uint256)
       topic0 0xdb51ea9ad51ab453a65a4cb7e60c3cb378c9501bb002609f8f97778fb6c4235a
       (indexed: token, deployer, dexFactory; data: pairToken, pool, dexId,
        launchConfigId, positionId, restrictionsEndBlock, initialBuyAmount)
   Transfer (holders): topic0 0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef

   ECONOMICS (docs + live reads, 3 Dec 2026): 1B fixed supply, 18 decimals.
   Curve split: 71.43% sold on curve / 20.41% seeded to Uniswap V4 at graduation /
   8.16% locked in the launch locker forever. Graduation threshold for ETH launches
   4.2 ETH (phantom quote 1.68 ETH). Launch fee exactly 0.0005 ETH.
   Curve price (marginal) = quoteReserve / tokenReserve; mcap = price x 1B supply.
   Graduation progress = realQuoteReserve / graduationThreshold.

   LIMITS (verified live): DexScreener only lists a token once it has a DEX pair,
   i.e. after graduation — brand-new curve tokens return no DexScreener data, so
   price/mcap for them comes from curve reserves. DexScreener batch endpoint
   returns at most 30 pairs per response, so we query it in small groups.
   eth_getLogs 500k-block ranges work on the public RPC. Block time ~0.1s, so the
   500k-block lookback is ~14h. RATE LIMIT (found 3 Dec 2026, live repro): the
   public RPC returns HTTP 429 on big JSON-RPC batches (a 60-call batch is
   rejected outright) and on rapid bursts (~50% of sequential batches fail).
   So: batches are capped at 10 calls, chunks are paced 250ms apart, single
   calls retry on 429 with backoff, enrichment runs 2-at-a-time, the feed
   renders before enrichment (first paint), and refresh cycles never overlap.
   BUG FOUND 3 Dec 2026 (by the failHard test): the rate-limit patch deleted
   the `hex()` helper that getLogsChunked relies on, so EVERY log query threw
   ReferenceError — and the old silent catch hid it, producing the fake
   "RPC OK · 0 launches loaded" in the browser. hex() is restored below.
   FALLBACK SEARCH (3 Dec 2026): nine public endpoints probed live — none can
   serve the app's eth_getLogs ranges (see RPC_FALLBACK note), so no fallback
   is wired; the primary remains the only usable log source.
   RPC PROXY (3 Dec 2026, 22:36 WIB): the phone browser cannot reach the
   direct RPC at all ("Failed to fetch" on every call, both deployments,
   reproduced live) while the VM + cloud browser reach it fine — the phone's
   network path to rpc.mainnet.chain.robinhood.com is broken. So the primary
   RPC is now a Cloudflare Worker proxy (pons-rpc-proxy.nekoslimeyin.workers.dev)
   that forwards JSON-RPC to the direct RPC; the direct RPC stays as fallback
   (rpcCall tries the proxy first, then the direct URL). Worker code:
   ~/workspace/pons-radar/worker.js. Proxy verified live: eth_chainId -> 0x1237.
   pons.family was unreachable from our VM, so the
   https://pons.family/token/<addr> deep-link path is UNVERIFIED — check it in a
   browser before relying on it. */
'use strict';

var RPC = 'https://pons-rpc-proxy.nekoslimeyin.workers.dev/'; // Cloudflare Worker proxy (primary: phone browsers can't reach the direct RPC)
var RPC_FALLBACK = 'https://rpc.mainnet.chain.robinhood.com'; // direct RPC, tried if the proxy fails
// Fallback search, 3 Dec 2026: NINE public endpoints probed live from this VM —
// NONE can serve the app's eth_getLogs ranges, so no third-party fallback exists.
// publicnode: getLogs archive-gated (needs token). drpc: max 100-block ranges.
// hypersync: 401, needs API token. blockreq: only last 1024 blocks.
// daybreak: max range <2000 blocks. blockvectra: max 100 blocks.
// alchemy demo: empty response. ankr: 403. blast public: hangs (no response).
// The proxy + direct RPC are the only two endpoints; both serve 100k-block ranges.
var DEX = 'https://api.dexscreener.com';
var PONS_SITE = 'https://pons.family';
var BLOCKSCOUT = 'https://robinhoodchain.blockscout.com';
var FEATURED_CA = '0x39dbed3a2bd333467115de45665cc57f813c4571'; // PONS token itself
var WETH = '0x0bd7d308f8e1639fa988df18a8011f41eacad73';
var ZERO_ADDR = '0x0000000000000000000000000000000000000000';

var V2_FACTORY = '0x7ed598bcef8bd9edd8c97a195c6d13f40801ec7e';
var V1_FACTORY = '0xa5aab3f0c6eeadf30ef1d3eb997108e976351feb';
var V1_LEGACY_FACTORY = '0x0c37a24f5d23a486fa692d1500881d698b1f77a4';
var LAUNCH_AND_BUY_ROUTER = '0xe33e9e479df8802cb0866d5d05258bec4cf62948'; // dev buys go through this

var T_LAUNCHED_V2 = '0x8d4aad4953d0ca700d468f3753aa14432d1b35b43ec6409f051fb6aa43a89607';
var T_LAUNCHED_V1 = '0xdb51ea9ad51ab453a65a4cb7e60c3cb378c9501bb002609f8f97778fb6c4235a';
var T_CURVE_BUY = '0xec36bf571f136799e8dc0b0b8bea4b04d8bd3d43de838aab0d5fc21d4cbfc455';
var T_CURVE_SELL = '0x8113d738abdcb6b38357e9d53a54a7157861a09031b453651f0fe7fe151f59df';
var T_GRADUATED = '0x0a44ef75df69c534f43cd6c1aa3ef8983065fe5fe79ef9e79f6494e6f258c259';
var T_TRANSFER = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';

var SEL = {
  name: '0x06fdde03', symbol: '0x95d89b41', decimals: '0x313ce567',
  logo: '0xfb7f21eb',
  realQuoteReserve: '0x4f1f58fd', quoteReserve: '0x9da771f4', tokenReserve: '0xcbcb3171',
  graduationThreshold: '0x8b0bc501', launchedAt: '0xbf56b371', pairToken: '0x3de35b79',
  getLaunchedToken: '0x3cf28b5a',
};

var POLL_MS = 20000;
var SNIPER_MIN_ETH = 0.05;        // buy > 0.05 ETH (native pairs)
var SNIPER_MIN_USD = 100;         // or > $100 (non-ETH pairs, via curve price)
var SNIPER_WINDOW_MS = 5 * 60 * 1000; // within the first 5 minutes
var MAX_FEED = 30;
var MAX_SNIPER_CHECK = 12;        // newest tokens checked for snipers per cycle
var LOOKBACK_BLOCKS = 500000;     // ~14h at ~0.1s blocks
var CHUNK_BLOCKS = 100000;
var DS_BATCH_SIZE = 8;            // DexScreener batch returns max 30 pairs per response
var SUPPLY = 1000000000;          // 1B fixed supply, all PONS launches

var state = {
  tokens: [],            // launch records, sorted launchedAtMs desc
  byAddr: {},            // address(lower) -> token
  sniper: {},            // address(lower) -> {status:'checking'|'done', ...result}
  pairMeta: {},          // pairToken(lower) -> {symbol, decimals, priceUsd}
  ethPriceUsd: null,
  paused: false,
  lastUpdate: null,
  lastError: null,
  logFailures: 0,        // eth_getLogs slices that failed in the current cycle
  logLastError: null,    // message of the most recent log failure
  lastSeenBlock: 0,
  firstLoadDone: false,
};

/* ---------- pure utils ---------- */
function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
    return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
  });
}
function rawToNum(bi, decimals) {
  // BigInt raw amount -> JS number, given decimals. Safe for display precision.
  if (bi == null) return 0;
  var d = 10n ** BigInt(decimals || 18);
  var whole = bi / d, frac = bi % d;
  return Number(whole) + Number(frac) / Number(d);
}
function fmtUsd(n) {
  n = Number(n || 0);
  if (n >= 1e6) return '$' + (n / 1e6).toFixed(2) + 'M';
  if (n >= 1000) return '$' + n.toLocaleString('en-US', { maximumFractionDigits: 0 });
  if (n >= 1) return '$' + n.toLocaleString('en-US', { maximumFractionDigits: 2 });
  if (n > 0) return '$' + n.toPrecision(2);
  return '$0';
}
function fmtEth(n) {
  n = Number(n || 0);
  if (n >= 1000) return n.toLocaleString('en-US', { maximumFractionDigits: 1 }) + ' ETH';
  if (n >= 1) return n.toLocaleString('en-US', { maximumFractionDigits: 3 }) + ' ETH';
  return n.toLocaleString('en-US', { maximumFractionDigits: 4 }) + ' ETH';
}
function fmtPriceUsd(n) {
  n = Number(n || 0);
  if (!n) return '$0';
  if (n < 0.000001) return '$' + n.toExponential(2);
  return '$' + n.toPrecision(3);
}
function fmtAge(ms) {
  var s = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (s < 60) return s + 's ago';
  var m = Math.floor(s / 60);
  if (m < 60) return m + 'm ago';
  var h = Math.floor(m / 60);
  if (h < 24) return h + 'h ' + (m % 60) + 'm ago';
  return Math.floor(h / 24) + 'd ago';
}
function shortAddr(a) {
  a = String(a || '');
  return a.length > 12 ? a.slice(0, 6) + '…' + a.slice(-4) : a;
}
function ipfsToHttp(u) {
  u = String(u || '');
  if (u.indexOf('ipfs://') === 0) return 'https://ipfs.io/ipfs/' + u.slice(7);
  return u;
}
function phaseLabel(phase, isV1) {
  if (isV1) return 'V1 pool';
  return { 0: 'On curve', 1: 'Swept', 2: 'Graduated', 3: 'Rescued' }[phase] || '—';
}
function topicAddr(topic) {
  return '0x' + String(topic || '').slice(26).toLowerCase();
}
function padTopic(a) {
  return '0x000000000000000000000000' + String(a || '').slice(2).toLowerCase();
}
function wordBigInt(data, wordIndex) {
  return BigInt('0x' + data.slice(2 + wordIndex * 64, 2 + (wordIndex + 1) * 64));
}
function decodeAbiString(hexData) {
  if (!hexData || hexData === '0x' || hexData.length < 130) return null;
  try {
    var off = Number.parseInt(hexData.slice(2, 66), 16);
    var len = Number.parseInt(hexData.slice(2 + off * 2, 2 + off * 2 + 64), 16);
    var bytes = hexData.slice(2 + off * 2 + 64, 2 + off * 2 + 64 + len * 2);
    var s = '';
    for (var i = 0; i < bytes.length; i += 2) s += String.fromCharCode(Number.parseInt(bytes.slice(i, i + 2), 16));
    return decodeURIComponent(escape(s));
  } catch (e) { return null; }
}
function decodeAbiUint(hexData) {
  if (!hexData || hexData === '0x') return null;
  try { return BigInt(hexData); } catch (e) { return null; }
}

/* ---------- RPC layer ----------
   The public RPC rate-limits hard: a 60-call batch is rejected with HTTP 429,
   and ~50% of rapid sequential batches fail the same way (reproduced live
   3 Dec 2026). Every call below is therefore paced and retried. */
function hex(n) { return '0x' + Number(n).toString(16); }
function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
function isRateLimit(e) {
  var m = String((e && e.message) || e || '');
  return /too many requests|429/i.test(m);
}
async function rpcCall(method, params) {
  var endpoints = [RPC];
  if (RPC_FALLBACK && RPC_FALLBACK !== RPC) endpoints.push(RPC_FALLBACK);
  var lastErr = null;
  for (var ep = 0; ep < endpoints.length; ep++) {
    var url = endpoints[ep];
    var delays = [0, 700, 2000, 4000];
    for (var attempt = 0; attempt < delays.length; attempt++) {
      if (delays[attempt]) await sleep(delays[attempt]);
      try {
        var res = await fetch(url, {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ jsonrpc: '2.0', method: method, params: params, id: 1 }),
        });
        var j = await res.json();
        if (j.error) {
          var msg = j.error.message || JSON.stringify(j.error);
          var err = new Error(method + ': ' + msg);
          lastErr = err;
          if ((j.error.code === 429 || isRateLimit(err)) && attempt < delays.length - 1) continue;
          break; // non-rate-limit error: try the next endpoint
        }
        return j.result;
      } catch (e) {
        lastErr = e;
        // Retry rate limits and transient network failures; anything else tries the next endpoint.
        if (attempt < delays.length - 1 && (isRateLimit(e) || /network|failed to fetch|load failed|econnreset|etimedout/i.test(String((e && e.message) || e)))) continue;
        break;
      }
    }
  }
  throw lastErr || new Error(method + ': RPC failed');
}
/* JSON-RPC batch, sent in small chunks so the public RPC does not 429.
   Falls back to sequential single calls (each with retry) on error. */
var RPC_BATCH_MAX = 10;
var RPC_BATCH_GAP_MS = 250;
async function rpcBatch(calls) {
  // calls: [{method, params}]
  var out = [];
  for (var s = 0; s < calls.length; s += RPC_BATCH_MAX) {
    if (s > 0) await sleep(RPC_BATCH_GAP_MS);
    var chunk = calls.slice(s, s + RPC_BATCH_MAX);
    try {
      var body = chunk.map(function (c, i) {
        return { jsonrpc: '2.0', method: c.method, params: c.params, id: i };
      });
      var res = await fetch(RPC, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      var j = await res.json();
      if (!Array.isArray(j)) throw new Error('batch not an array');
      for (var i = 0; i < chunk.length; i++) {
        var r = j.filter(function (x) { return x.id === i; })[0];
        out.push(r && !r.error ? r.result : null);
      }
    } catch (e) {
      for (var k = 0; k < chunk.length; k++) {
        try { out.push(await rpcCall(chunk[k].method, chunk[k].params)); }
        catch (e2) { out.push(null); }
      }
    }
  }
  return out;
}
async function ethCall(to, data) {
  try { return await rpcCall('eth_call', [{ to: to, data: data }, 'latest']); }
  catch (e) { return null; }
}
/* getLogs over a range, in CHUNK_BLOCKS pieces. Failures are COUNTED, never
   hidden: every failed 10k-block slice bumps state.logFailures and records its
   message. If failHard is true and NOTHING was retrieved at all, this THROWS,
   so the caller (refreshCycle) shows a real error instead of a fake
   "RPC OK · 0 launches loaded". Callers that can live with partial data
   (curve trades, holder counts) leave failHard off and get whatever logs
   could be fetched.
   BUG FIXED 3 Dec 2026: the old code swallowed slice errors with an empty
   catch (`catch (e2) { }`), so a fully-failed launch fetch returned [] and
   the site reported "RPC OK · 0 launches" while the feed was empty. */
async function getLogsChunked(addresses, topics, fromBlock, toBlock, failHard) {
  var all = [];
  var failed = 0;
  var lastErr = null;
  var from = fromBlock;
  while (from <= toBlock) {
    var to = Math.min(from + CHUNK_BLOCKS - 1, toBlock);
    try {
      var logs = await rpcCall('eth_getLogs', [{
        address: addresses, topics: topics,
        fromBlock: hex(from), toBlock: hex(to),
      }]);
      all = all.concat(logs || []);
    } catch (e) {
      lastErr = e;
      // retry the chunk in smaller slices (10k blocks)
      var f2 = from;
      while (f2 <= to) {
        var t2 = Math.min(f2 + 9999, to);
        try {
          var l2 = await rpcCall('eth_getLogs', [{
            address: addresses, topics: topics,
            fromBlock: hex(f2), toBlock: hex(t2),
          }]);
          all = all.concat(l2 || []);
        } catch (e2) { failed++; lastErr = e2; }
        f2 = t2 + 1;
      }
    }
    from = to + 1;
  }
  if (failed > 0) {
    state.logFailures = (state.logFailures || 0) + failed;
    state.logLastError = (lastErr && lastErr.message) || String(lastErr);
  }
  if (failHard && all.length === 0 && failed > 0) {
    throw new Error('eth_getLogs failed (' + failed + ' slice(s)): ' + (state.logLastError || 'unknown error'));
  }
  return all;
}
async function getBlockTimestamps(blockNumbers) {
  var uniq = Array.from(new Set(blockNumbers));
  var calls = uniq.map(function (b) {
    return { method: 'eth_getBlockByNumber', params: [hex(b), false] };
  });
  var res = await rpcBatch(calls);
  var map = {};
  for (var i = 0; i < uniq.length; i++) {
    if (res[i] && res[i].timestamp) map[uniq[i]] = Number.parseInt(res[i].timestamp, 16) * 1000;
  }
  return map;
}

/* ---------- log decoders ---------- */
function decodeV2Launch(log) {
  return {
    address: topicAddr(log.topics[1]),
    curve: topicAddr(log.topics[2]),
    deployer: topicAddr(log.topics[3]),
    pairToken: topicAddr('0x' + log.data.slice(2, 66)),
    launchConfigId: wordBigInt(log.data, 1).toString(),
    graduationThreshold: wordBigInt(log.data, 2),
    blockNumber: Number.parseInt(log.blockNumber, 16),
    txHash: log.transactionHash,
    version: 2,
  };
}
function decodeV1Launch(log) {
  return {
    address: topicAddr(log.topics[1]),
    curve: null,
    deployer: topicAddr(log.topics[2]),
    pairToken: topicAddr('0x' + log.data.slice(2, 66)),
    pool: topicAddr('0x' + log.data.slice(66, 130)),
    launchConfigId: wordBigInt(log.data, 3).toString(),
    graduationThreshold: null,
    blockNumber: Number.parseInt(log.blockNumber, 16),
    txHash: log.transactionHash,
    version: 1,
  };
}
function decodeCurveTrade(log) {
  var isBuy = log.topics[0].toLowerCase() === T_CURVE_BUY;
  return {
    isBuy: isBuy,
    sender: topicAddr(log.topics[1]),
    recipient: topicAddr(log.topics[2]),
    // CurveBuy data: (quoteIn, tokensOut, fee, tax); CurveSell: (tokensIn, quoteOut, fee, tax)
    amt1: wordBigInt(log.data, 0),
    amt2: wordBigInt(log.data, 1),
    fee: wordBigInt(log.data, 2),
    tax: wordBigInt(log.data, 3),
    blockNumber: Number.parseInt(log.blockNumber, 16),
    txHash: log.transactionHash,
  };
}
function decodeLaunchedToken(hexData) {
  // 15 words: token, curve, deployer, creatorFeeRecipient, pairToken,
  // graduationThreshold, poolFee, tickSpacing, creatorTaxBps, buybackEnabled,
  // phase, sweptQuote, sweptTokens, sweptAt, exists
  if (!hexData || hexData === '0x') return null;
  try {
    return {
      token: topicAddr('0x' + hexData.slice(2, 66)),
      curve: topicAddr('0x' + hexData.slice(66, 130)),
      deployer: topicAddr('0x' + hexData.slice(130, 194)),
      creatorFeeRecipient: topicAddr('0x' + hexData.slice(194, 258)),
      pairToken: topicAddr('0x' + hexData.slice(258, 322)),
      graduationThreshold: wordBigInt(hexData, 5),
      creatorTaxBps: Number(wordBigInt(hexData, 8)),
      buybackEnabled: wordBigInt(hexData, 9) !== 0n,
      phase: Number(wordBigInt(hexData, 10)),
      sweptQuote: wordBigInt(hexData, 11),
      sweptTokens: wordBigInt(hexData, 12),
      exists: wordBigInt(hexData, 14) !== 0n,
    };
  } catch (e) { return null; }
}

/* ---------- enrichment ---------- */
async function fetchPairMeta(pairToken) {
  var key = String(pairToken || '').toLowerCase();
  if (state.pairMeta[key]) return state.pairMeta[key];
  var meta = { symbol: 'ETH', decimals: 18, priceUsd: null };
  if (key && key !== ZERO_ADDR) {
    var res = await rpcBatch([
      { method: 'eth_call', params: [{ to: pairToken, data: SEL.symbol }, 'latest'] },
      { method: 'eth_call', params: [{ to: pairToken, data: SEL.decimals }, 'latest'] },
    ]);
    var sym = res[0] ? decodeAbiString(res[0]) : null;
    var dec = res[1] ? decodeAbiUint(res[1]) : null;
    if (sym) meta.symbol = sym;
    if (dec != null) meta.decimals = Number(dec);
  }
  state.pairMeta[key] = meta;
  return meta;
}

function curvePriceEth(t) {
  // marginal price in quote units per token (quoteReserve / tokenReserve)
  if (!t.quoteReserve || !t.tokenReserve || t.tokenReserve === 0n) return null;
  var meta = state.pairMeta[String(t.pairToken || '').toLowerCase()] || { decimals: 18 };
  var quote = rawToNum(t.quoteReserve, meta.decimals);
  var tokens = rawToNum(t.tokenReserve, 18);
  if (!tokens) return null;
  return quote / tokens;
}
function refreshDerived(t) {
  var meta = state.pairMeta[String(t.pairToken || '').toLowerCase()] || { decimals: 18, symbol: 'ETH' };
  var priceQuote = curvePriceEth(t);
  t.priceQuote = priceQuote;
  t.mcapQuote = priceQuote != null ? priceQuote * SUPPLY : null;
  var isNative = String(t.pairToken || '').toLowerCase() === ZERO_ADDR;
  if (isNative && state.ethPriceUsd && priceQuote != null) {
    t.priceUsd = priceQuote * state.ethPriceUsd;
    t.mcapUsd = t.mcapQuote * state.ethPriceUsd;
  } else if (meta.priceUsd && priceQuote != null) {
    t.priceUsd = priceQuote * meta.priceUsd;
    t.mcapUsd = t.mcapQuote * meta.priceUsd;
  }
  if (t.realQuoteReserve != null && t.graduationThreshold) {
    t.gradProgress = Number(t.realQuoteReserve) / Number(t.graduationThreshold) * 100;
  }
}

async function enrichToken(t) {
  // name / symbol / logo from the token contract (always available)
  var meta = await fetchPairMeta(t.pairToken);
  var calls = [
    { method: 'eth_call', params: [{ to: t.address, data: SEL.name }, 'latest'] },
    { method: 'eth_call', params: [{ to: t.address, data: SEL.symbol }, 'latest'] },
    { method: 'eth_call', params: [{ to: t.address, data: SEL.logo }, 'latest'] },
  ];
  if (t.version === 2) {
    calls.push({ method: 'eth_call', params: [{ to: V2_FACTORY, data: SEL.getLaunchedToken + t.address.slice(2).padStart(64, '0') }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.realQuoteReserve }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.quoteReserve }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.tokenReserve }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.graduationThreshold }, 'latest'] });
  }
  var res = await rpcBatch(calls);
  t.name = res[0] ? decodeAbiString(res[0]) : null;
  t.symbol = res[1] ? decodeAbiString(res[1]) : null;
  var logo = res[2] ? decodeAbiString(res[2]) : null;
  t.imageUrl = logo ? ipfsToHttp(logo) : null;
  if (t.version === 2) {
    var lt = res[3] ? decodeLaunchedToken(res[3]) : null;
    if (lt) {
      t.phase = lt.phase;
      t.creatorTaxBps = lt.creatorTaxBps;
      t.creatorFeeRecipient = lt.creatorFeeRecipient;
    }
    t.realQuoteReserve = res[4] ? decodeAbiUint(res[4]) : null;
    t.quoteReserve = res[5] ? decodeAbiUint(res[5]) : null;
    t.tokenReserve = res[6] ? decodeAbiUint(res[6]) : null;
    var th = res[7] ? decodeAbiUint(res[7]) : null;
    if (th != null) t.graduationThreshold = th;
    refreshDerived(t);
  }
  t.enriched = true;
}

async function enrichDexScreener(tokens) {
  // DexScreener batch, groups of DS_BATCH_SIZE. Best pair = highest liquidity.
  // Also refreshes the WETH (ETH/USD) price.
  var groups = [];
  for (var i = 0; i < tokens.length; i += DS_BATCH_SIZE) groups.push(tokens.slice(i, i + DS_BATCH_SIZE));
  for (var g = 0; g < groups.length; g++) {
    var addrs = groups[g].map(function (t) { return t.address; });
    addrs.push(WETH);
    try {
      var res = await fetch(DEX + '/latest/dex/tokens/' + addrs.join(','));
      if (!res.ok) continue;
      var j = await res.json();
      var pairs = j.pairs || [];
      var byToken = {};
      pairs.forEach(function (p) {
        var bt = String((p.baseToken && p.baseToken.address) || '').toLowerCase();
        if (!bt) return;
        if (bt === WETH && p.priceUsd) state.ethPriceUsd = Number(p.priceUsd);
        if (!byToken[bt]) byToken[bt] = [];
        byToken[bt].push(p);
      });
      groups[g].forEach(function (t) {
        var ps = byToken[t.address.toLowerCase()];
        if (!ps || !ps.length) return;
        ps.sort(function (a, b) { return Number((b.liquidity && b.liquidity.usd) || 0) - Number((a.liquidity && a.liquidity.usd) || 0); });
        var best = ps[0];
        t.ds = {
          dexId: best.dexId,
          pairAddress: best.pairAddress,
          priceUsd: best.priceUsd ? Number(best.priceUsd) : null,
          mcap: best.marketCap != null ? Number(best.marketCap) : (best.fdv != null ? Number(best.fdv) : null),
          volH1: best.volume ? Number(best.volume.h1 || 0) : 0,
          volH24: best.volume ? Number(best.volume.h24 || 0) : 0,
          liqUsd: best.liquidity ? Number(best.liquidity.usd || 0) : 0,
          txnsH24: best.txns && best.txns.h24 ? (Number(best.txns.h24.buys || 0) + Number(best.txns.h24.sells || 0)) : null,
          imageUrl: best.info && best.info.imageUrl ? best.info.imageUrl : null,
        };
        if (!t.imageUrl && t.ds.imageUrl) t.imageUrl = t.ds.imageUrl;
        if (!t.name && best.baseToken.name) t.name = best.baseToken.name;
        if (!t.symbol && best.baseToken.symbol) t.symbol = best.baseToken.symbol;
      });
      // pair-token USD prices for non-native quotes
      Object.keys(state.pairMeta).forEach(function (k) {
        var ps2 = byToken[k];
        if (ps2 && ps2.length && ps2[0].priceUsd) state.pairMeta[k].priceUsd = Number(ps2[0].priceUsd);
      });
    } catch (e) { /* DexScreener down — on-chain data still shows */ }
    await new Promise(function (r) { setTimeout(r, 250); });
  }
  // re-derive USD figures now that ETH price / pair prices may have arrived
  tokens.forEach(function (t) { refreshDerived(t); });
}

/* ---------- sniper detection ---------- */
/* Trades are decoded curve trades, oldest first. The dev buy goes through the
   LaunchAndBuy router (or the deployer wallet) in the launch block — excluded.
   firstBuy = earliest buy whose buyer is NOT deployer/router/factory AND whose
   recipient is NOT the deployer. */
function detectSniper(token, trades) {
  var deployer = String(token.deployer || '').toLowerCase();
  var launchedAt = Number(token.launchedAtMs || 0);
  var firstBuy = null;
  var truncated = Array.isArray(trades) && trades.length >= 1000;
  if (Array.isArray(trades)) {
    for (var i = 0; i < trades.length; i++) {
      var tr = trades[i];
      if (!tr || !tr.isBuy) continue;
      var buyer = String(tr.sender || '').toLowerCase();
      var recip = String(tr.recipient || '').toLowerCase();
      if (buyer === deployer || buyer === LAUNCH_AND_BUY_ROUTER || buyer === V2_FACTORY.toLowerCase()) continue;
      if (recip === deployer) continue;
      firstBuy = tr; break;
    }
  }
  if (!firstBuy) {
    return { checked: true, firstBuy: null, isSniper: false, truncated: truncated, totalTrades: (trades || []).length };
  }
  var isNative = String(token.pairToken || '').toLowerCase() === ZERO_ADDR;
  var quoteInEth = isNative ? rawToNum(firstBuy.amt1, 18) : null;
  var usdValue = null;
  if (isNative && state.ethPriceUsd) usdValue = quoteInEth * state.ethPriceUsd;
  else if (!isNative && token.priceUsd != null) usdValue = rawToNum(firstBuy.amt2, 18) * token.priceUsd;
  var secondsAfterLaunch = Math.max(0, Math.round((Number(firstBuy.timestampMs || 0) - launchedAt) / 1000));
  var soldBack = false, soldBackQuote = 0n, soldBackUsd = 0;
  for (var j = 0; j < (trades || []).length; j++) {
    var s = trades[j];
    if (s && !s.isBuy && String(s.sender || '').toLowerCase() === String(firstBuy.sender).toLowerCase()
        && Number(s.blockNumber) > Number(firstBuy.blockNumber)) {
      soldBack = true; soldBackQuote += s.amt2; // CurveSell amt2 = quoteOut
    }
  }
  if (soldBack) {
    soldBackUsd = isNative && state.ethPriceUsd ? rawToNum(soldBackQuote, 18) * state.ethPriceUsd : 0;
  }
  var overThreshold = isNative
    ? (quoteInEth != null && quoteInEth > SNIPER_MIN_ETH)
    : (usdValue != null && usdValue > SNIPER_MIN_USD);
  return {
    checked: true,
    firstBuy: {
      sender: firstBuy.sender, quoteInEth: quoteInEth, usdValue: usdValue,
      tokensOut: rawToNum(firstBuy.amt2, 18),
      secondsAfterLaunch: secondsAfterLaunch, soldBack: soldBack,
      soldBackEth: isNative ? rawToNum(soldBackQuote, 18) : null, soldBackUsd: soldBackUsd,
      txHash: firstBuy.txHash,
    },
    isSniper: overThreshold && (Number(firstBuy.timestampMs || 0) - launchedAt) <= SNIPER_WINDOW_MS,
    truncated: truncated,
    totalTrades: (trades || []).length,
  };
}

async function fetchCurveTrades(token, fromBlock, toBlock) {
  if (!token.curve) return [];
  var logs = await getLogsChunked([token.curve], [[T_CURVE_BUY, T_CURVE_SELL]], fromBlock, toBlock);
  var trades = logs.map(decodeCurveTrade);
  // attach timestamps
  var blocks = trades.map(function (t) { return t.blockNumber; });
  var tsMap = await getBlockTimestamps(blocks);
  trades.forEach(function (t) { t.timestampMs = tsMap[t.blockNumber] || null; });
  trades.sort(function (a, b) { return a.blockNumber - b.blockNumber; });
  return trades;
}

/* ---------- render ---------- */
function el(id) { return document.getElementById(id); }

function tokenLogo(t) {
  if (!t.imageUrl) return '';
  return '<img class="logo-img" src="' + esc(t.imageUrl) + '" alt="" loading="lazy" onerror="this.style.display=\'none\'">';
}
function sniperBadge(addr) {
  var r = state.sniper[addr.toLowerCase()];
  if (!r) return '<span class="badge checking">not checked yet</span>';
  if (r.status === 'checking') return '<span class="badge checking">checking sniper…</span>';
  if (!r.firstBuy) return '<span class="badge clean">no early buy</span>';
  if (r.isSniper) return '<span class="badge sniper">🚨 SNIPER</span>';
  return '<span class="badge early">early buy</span>';
}
function sniperLine(addr) {
  var r = state.sniper[addr.toLowerCase()];
  if (!r || r.status !== 'done' || !r.firstBuy) return '';
  var f = r.firstBuy;
  var size = f.quoteInEth != null ? fmtEth(f.quoteInEth) : (f.usdValue != null ? fmtUsd(f.usdValue) : '—');
  var out = '<div class="sniper-line">First buyer (not creator): <b>' + esc(shortAddr(f.sender)) + '</b> · '
    + size + ' · ' + f.secondsAfterLaunch + 's after launch · '
    + (f.soldBack
      ? '<span class="sold">SOLD BACK' + (f.soldBackEth != null ? ' (' + fmtEth(f.soldBackEth) + ')' : '') + '</span>'
      : '<span class="hold">STILL HOLDING</span>') + '</div>';
  if (r.truncated) out += '<div class="sniper-line"><span class="badge trunc">⚠ 1000+ curve trades — detection may be incomplete</span></div>';
  return out;
}
function tokenMcap(t) {
  if (t.ds && t.ds.mcap != null) return fmtUsd(t.ds.mcap);
  if (t.mcapUsd != null) return fmtUsd(t.mcapUsd);
  if (t.mcapQuote != null) {
    var meta = state.pairMeta[String(t.pairToken || '').toLowerCase()] || { symbol: 'ETH' };
    return fmtEth(t.mcapQuote).replace(' ETH', ' ' + meta.symbol);
  }
  return '—';
}
function tokenPrice(t) {
  if (t.ds && t.ds.priceUsd != null) return fmtPriceUsd(t.ds.priceUsd);
  if (t.priceUsd != null) return fmtPriceUsd(t.priceUsd);
  if (t.priceQuote != null) {
    var meta = state.pairMeta[String(t.pairToken || '').toLowerCase()] || { symbol: 'ETH' };
    return t.priceQuote.toExponential(2) + ' ' + meta.symbol;
  }
  return '—';
}
function tokenVol1h(t) {
  if (t.ds) return fmtUsd(t.ds.volH1);
  if (t.curveVol1hUsd != null) return fmtUsd(t.curveVol1hUsd);
  return '—';
}
function tokenVol24h(t) {
  if (t.ds) return fmtUsd(t.ds.volH24);
  if (t.curveVol24hUsd != null) return fmtUsd(t.curveVol24hUsd);
  return '—';
}
function tokenCard(t) {
  var addr = String(t.address || '').toLowerCase();
  var grad = t.gradProgress != null ? t.gradProgress : null;
  var gradTxt = grad != null
    ? grad.toFixed(1) + '% (' + phaseLabel(t.phase, t.version === 1) + ')'
    : phaseLabel(t.phase, t.version === 1);
  return '<article class="token" data-addr="' + esc(t.address) + '">'
    + '<div class="head">' + tokenLogo(t)
    + '<h3>' + esc(t.name || '?') + ' <span class="tick">$' + esc(t.symbol || '?') + '</span></h3>'
    + sniperBadge(addr)
    + '<span class="age">' + (t.launchedAtMs ? fmtAge(t.launchedAtMs) : '') + '</span></div>'
    + '<div class="stats"><span>Mcap <b>' + tokenMcap(t) + '</b></span>'
    + '<span>Price <b>' + tokenPrice(t) + '</b></span>'
    + '<span>Vol 1h <b>' + tokenVol1h(t) + '</b></span>'
    + '<span>Vol 24h <b>' + tokenVol24h(t) + '</b></span>'
    + '<span>Swaps 24h <b>' + (t.ds && t.ds.txnsH24 != null ? Number(t.ds.txnsH24).toLocaleString('en-US') : '—') + '</b></span>'
    + '<span>Liquidity <b>' + (t.ds ? fmtUsd(t.ds.liqUsd) : '—') + '</b></span>'
    + '<span>Graduation <b>' + gradTxt + '</b></span></div>'
    + sniperLine(addr)
    + '</article>';
}

function filteredTokens() {
  var q = (el('searchInput').value || '').trim().toLowerCase();
  var onlyNew = el('filterNew').checked;
  var onlySniper = el('filterSniper').checked;
  var now = Date.now();
  return state.tokens.filter(function (t) {
    if (q && !(String(t.name || '').toLowerCase().includes(q) || String(t.symbol || '').toLowerCase().includes(q))) return false;
    if (onlyNew && now - Number(t.launchedAtMs || 0) > 60 * 60 * 1000) return false;
    if (onlySniper) {
      var r = state.sniper[String(t.address || '').toLowerCase()];
      if (!r || r.status !== 'done' || !r.isSniper) return false;
    }
    return true;
  });
}

function vol1hUsd(t) {
  if (t.ds) return Number(t.ds.volH1 || 0);
  if (t.curveVol1hUsd != null) return t.curveVol1hUsd;
  return 0;
}
function renderTrending() {
  var top = state.tokens.slice().sort(function (a, b) {
    return vol1hUsd(b) - vol1hUsd(a);
  }).slice(0, 8);
  if (!top.length || !top.some(function (t) { return vol1hUsd(t) > 0; })) {
    el('trendingList').innerHTML = '<p class="muted">No 1h volume data yet.</p>';
    return;
  }
  el('trendingList').innerHTML = top.map(function (t, i) {
    return '<div class="trend-card" data-addr="' + esc(t.address) + '">'
      + '<span class="rank">#' + (i + 1) + '</span>'
      + '<h3>' + tokenLogo(t) + esc(t.name || '?') + ' <span class="muted">$' + esc(t.symbol || '?') + '</span></h3>'
      + '<div class="row"><span>Vol 1h</span><b>' + fmtUsd(vol1hUsd(t)) + '</b></div>'
      + '<div class="row"><span>Mcap</span><b>' + tokenMcap(t) + '</b></div>'
      + '<div class="row"><span>Graduation</span><b>' + (t.gradProgress != null ? t.gradProgress.toFixed(1) + '%' : phaseLabel(t.phase, t.version === 1)) + '</b></div>'
      + '</div>';
  }).join('');
}

function renderFeed() {
  var list = filteredTokens().slice(0, MAX_FEED);
  el('feedCount').textContent = String(filteredTokens().length);
  if (!list.length) {
    el('feedList').innerHTML = '<p class="muted">No tokens match the filter.</p>';
    return;
  }
  el('feedList').innerHTML = list.map(tokenCard).join('');
}

async function renderFeatured() {
  var box = el('featuredBox');
  if (!box) return;
  try {
    var res = await fetch(DEX + '/latest/dex/tokens/' + FEATURED_CA);
    var j = await res.json();
    var pairs = (j.pairs || []).filter(function (p) {
      return String((p.baseToken && p.baseToken.address) || '').toLowerCase() === FEATURED_CA;
    });
    pairs.sort(function (a, b) { return Number((b.liquidity && b.liquidity.usd) || 0) - Number((a.liquidity && a.liquidity.usd) || 0); });
    var best = pairs[0];
    if (!best) { box.innerHTML = '<p class="muted">Featured token could not be loaded.</p>'; return; }
    var t = {
      address: FEATURED_CA,
      name: best.baseToken.name, symbol: best.baseToken.symbol,
      imageUrl: best.info && best.info.imageUrl ? best.info.imageUrl : null,
      launchedAtMs: null, version: 1, phase: 2,
      ds: {
        priceUsd: best.priceUsd ? Number(best.priceUsd) : null,
        mcap: best.marketCap != null ? Number(best.marketCap) : (best.fdv != null ? Number(best.fdv) : null),
        volH1: best.volume ? Number(best.volume.h1 || 0) : 0,
        volH24: best.volume ? Number(best.volume.h24 || 0) : 0,
        liqUsd: best.liquidity ? Number(best.liquidity.usd || 0) : 0,
        txnsH24: best.txns && best.txns.h24 ? (Number(best.txns.h24.buys || 0) + Number(best.txns.h24.sells || 0)) : null,
      },
    };
    box.innerHTML = tokenCard(t).replace('class="token"', 'class="token featured"')
      + '<p style="margin-top:8px"><a class="btn" href="' + PONS_SITE + '/token/' + FEATURED_CA + '" target="_blank" rel="noopener">Open PONS on pons.family ↗</a></p>';
  } catch (e) {
    box.innerHTML = '<p class="muted">Featured token could not be loaded.</p>';
  }
}

function renderStatus() {
  var dot = el('apiDot'), st = el('apiStatus');
  if (state.lastError) {
    dot.className = 'dot bad'; st.textContent = 'RPC error: ' + state.lastError;
  } else {
    dot.className = 'dot ok'; st.textContent = 'RPC OK · ' + state.tokens.length + ' launches loaded · ETH ' + (state.ethPriceUsd ? '$' + Number(state.ethPriceUsd).toLocaleString('en-US') : '—')
      + (state.logFailures ? ' · ⚠ ' + state.logFailures + ' log slice(s) failed (partial data)' : '');
  }
  el('lastUpdate').textContent = state.lastUpdate
    ? state.lastUpdate.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: 'UTC' }) + ' UTC'
    : '—';
}

function renderAll() { renderTrending(); renderFeed(); renderStatus(); }

/* ---------- polling cycle ---------- */
async function fetchNewLaunches(fromBlock, toBlock) {
  var logs = await getLogsChunked(
    [V2_FACTORY, V1_FACTORY, V1_LEGACY_FACTORY],
    [[T_LAUNCHED_V2, T_LAUNCHED_V1]],
    fromBlock, toBlock, true); // failHard: a total log failure must surface, not read as "0 launches"
  var fresh = [];
  var blocks = [];
  logs.forEach(function (log) {
    var t = log.topics[0].toLowerCase() === T_LAUNCHED_V2 ? decodeV2Launch(log) : decodeV1Launch(log);
    var key = t.address.toLowerCase();
    if (state.byAddr[key]) return;
    fresh.push(t);
    blocks.push(t.blockNumber);
  });
  if (!fresh.length) return [];
  var tsMap = await getBlockTimestamps(blocks);
  fresh.forEach(function (t) {
    t.launchedAtMs = tsMap[t.blockNumber] || Date.now();
    state.byAddr[t.address.toLowerCase()] = t;
    state.tokens.push(t);
  });
  state.tokens.sort(function (a, b) { return Number(b.launchedAtMs || 0) - Number(a.launchedAtMs || 0); });
  if (state.tokens.length > 100) {
    state.tokens.slice(100).forEach(function (t) { delete state.byAddr[t.address.toLowerCase()]; });
    state.tokens = state.tokens.slice(0, 100);
  }
  return fresh;
}

async function refreshPrices() {
  // batched curve reads for tokens launched < 6h ago (they move fast)
  var now = Date.now();
  var actives = state.tokens.filter(function (t) {
    return t.version === 2 && t.curve && now - Number(t.launchedAtMs || 0) <= 6 * 60 * 60 * 1000;
  }).slice(0, 20); // 20 tokens x 3 calls = 60 batched eth_calls per cycle
  if (!actives.length) return;
  var calls = [];
  actives.forEach(function (t) {
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.realQuoteReserve }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.quoteReserve }, 'latest'] });
    calls.push({ method: 'eth_call', params: [{ to: t.curve, data: SEL.tokenReserve }, 'latest'] });
  });
  var res = await rpcBatch(calls);
  actives.forEach(function (t, i) {
    var r = res[i * 3], q = res[i * 3 + 1], tk = res[i * 3 + 2];
    if (r) t.realQuoteReserve = decodeAbiUint(r);
    if (q) t.quoteReserve = decodeAbiUint(q);
    if (tk) t.tokenReserve = decodeAbiUint(tk);
    refreshDerived(t);
  });
}

async function checkSnipersForNew() {
  var now = Date.now();
  var candidates = state.tokens.filter(function (t) {
    var addr = String(t.address || '').toLowerCase();
    return t.version === 2 && t.curve && now - Number(t.launchedAtMs || 0) <= 60 * 60 * 1000 && !state.sniper[addr];
  }).slice(0, MAX_SNIPER_CHECK);
  for (var i = 0; i < candidates.length; i++) {
    var t = candidates[i];
    var addr = String(t.address || '').toLowerCase();
    state.sniper[addr] = { status: 'checking' };
    try {
      var latest = await rpcCall('eth_blockNumber', []).then(function (h) { return Number.parseInt(h, 16); });
      var trades = await fetchCurveTrades(t, t.blockNumber, latest);
      // curve volumes for trending (last 1h / 24h, in USD for native pairs)
      var isNative = String(t.pairToken || '').toLowerCase() === ZERO_ADDR;
      if (isNative && state.ethPriceUsd) {
        var v1h = 0, v24h = 0;
        trades.forEach(function (tr) {
          var ts = Number(tr.timestampMs || 0);
          var q = tr.isBuy ? rawToNum(tr.amt1, 18) : rawToNum(tr.amt2, 18);
          if (now - ts <= 60 * 60 * 1000) v1h += q;
          if (now - ts <= 24 * 60 * 60 * 1000) v24h += q;
        });
        t.curveVol1hUsd = v1h * state.ethPriceUsd;
        t.curveVol24hUsd = v24h * state.ethPriceUsd;
      }
      state.sniper[addr] = Object.assign({ status: 'done' }, detectSniper(t, trades));
    } catch (e) {
      delete state.sniper[addr]; // retry next cycle
    }
    renderFeed(); renderTrending();
    await new Promise(function (r) { setTimeout(r, 300); }); // pause to avoid rate limits
  }
}

async function refreshCycle() {
  if (state.refreshing) return; // never overlap cycles: the RPC 429s under bursts
  state.refreshing = true;
  state.logFailures = 0;
  state.logLastError = null;
  try {
    var latest = Number.parseInt(await rpcCall('eth_blockNumber', []), 16);
    var from = state.firstLoadDone
      ? Math.max(state.lastSeenBlock + 1, latest - LOOKBACK_BLOCKS)
      : latest - LOOKBACK_BLOCKS;
    var fresh = await fetchNewLaunches(from, latest);
    state.lastSeenBlock = latest;
    state.firstLoadDone = true;
    // first paint: show the feed immediately (names/prices fill in as enrichment lands)
    renderAll();
    renderFeatured();
    // enrich brand-new tokens (on-chain first, then DexScreener in small batches).
    // Paced: the public RPC 429s under bursts, so 2 at a time with a gap, newest first.
    if (fresh.length) {
      for (var i = 0; i < fresh.length; i += 2) {
        await Promise.all(fresh.slice(i, i + 2).map(enrichToken));
        fresh.slice(i, i + 2).forEach(function (t) { refreshDerived(t); });
        renderAll();
        await sleep(300);
      }
      await enrichDexScreener(fresh);
      fresh.forEach(function (t) { refreshDerived(t); });
    }
    await refreshPrices();
    // refresh DexScreener data for graduated tokens in the feed (they have pairs)
    var graduated = state.tokens.filter(function (t) { return t.phase === 2; }).slice(0, 16);
    if (graduated.length) await enrichDexScreener(graduated);
    state.lastError = null;
    state.lastUpdate = new Date();
    renderAll();
    renderFeatured();
    checkSnipersForNew(); // background, does not block rendering
  } catch (e) {
    state.lastError = (e && e.message) || String(e);
    state.lastUpdate = new Date();
    renderStatus();
  } finally {
    state.refreshing = false;
  }
}

/* ---------- detail panel ---------- */
async function showDetail(address) {
  address = String(address || '').trim();
  var panel = el('detailPanel');
  if (!/^0x[0-9a-fA-F]{40}$/.test(address)) {
    panel.innerHTML = '<p class="muted">Invalid address. Enter the full contract address (0x + 40 hex characters).</p>';
    return;
  }
  panel.innerHTML = '<p class="muted">Loading token details…</p>';
  try {
    var latest = Number.parseInt(await rpcCall('eth_blockNumber', []), 16);
    var t = state.byAddr[address.toLowerCase()] || null;
    var isKnown = !!t;
    if (!t) {
      // unknown token: build a minimal record from on-chain reads
      t = { address: address, version: 2, curve: null, deployer: null, pairToken: ZERO_ADDR, blockNumber: latest, launchedAtMs: null };
      var glt = await ethCall(V2_FACTORY, SEL.getLaunchedToken + address.slice(2).padStart(64, '0'));
      var lt = glt ? decodeLaunchedToken(glt) : null;
      if (lt && lt.exists) {
        t.curve = lt.curve; t.deployer = lt.deployer; t.pairToken = lt.pairToken;
        t.graduationThreshold = lt.graduationThreshold; t.phase = lt.phase;
        t.creatorTaxBps = lt.creatorTaxBps; t.creatorFeeRecipient = lt.creatorFeeRecipient;
        // find the launch block from the factory TokenLaunched log for this token
        var llogs = await getLogsChunked([V2_FACTORY], [T_LAUNCHED_V2, padTopic(address)],
          Math.max(0, latest - LOOKBACK_BLOCKS), latest);
        if (llogs.length) {
          t.blockNumber = Number.parseInt(llogs[0].blockNumber, 16);
          var tsMap = await getBlockTimestamps([t.blockNumber]);
          t.launchedAtMs = tsMap[t.blockNumber] || null;
        }
      } else {
        t.version = 1; // not a V2 launch — treat as a plain token with a pool
      }
      await enrichToken(t);
    }
    // DexScreener pair data (graduated tokens)
    var ds = null;
    try {
      var dres = await fetch(DEX + '/latest/dex/tokens/' + address);
      var dj = await dres.json();
      var pairs = (dj.pairs || []).filter(function (p) {
        return String((p.baseToken && p.baseToken.address) || '').toLowerCase() === address.toLowerCase();
      });
      pairs.sort(function (a, b) { return Number((b.liquidity && b.liquidity.usd) || 0) - Number((a.liquidity && a.liquidity.usd) || 0); });
      if (pairs.length) {
        var best = pairs[0];
        ds = {
          dexId: best.dexId, pairAddress: best.pairAddress,
          priceUsd: best.priceUsd ? Number(best.priceUsd) : null,
          mcap: best.marketCap != null ? Number(best.marketCap) : (best.fdv != null ? Number(best.fdv) : null),
          volH1: best.volume ? Number(best.volume.h1 || 0) : 0,
          volH24: best.volume ? Number(best.volume.h24 || 0) : 0,
          liqUsd: best.liquidity ? Number(best.liquidity.usd || 0) : 0,
          txnsH24: best.txns && best.txns.h24 ? (Number(best.txns.h24.buys || 0) + Number(best.txns.h24.sells || 0)) : null,
        };
        t.ds = ds;
      }
    } catch (e) { /* no DexScreener data — curve data still shows */ }

    // curve trades + sniper analysis (V2 only)
    var trades = [], sn = { checked: false, firstBuy: null, isSniper: false, totalTrades: 0 };
    var holders = null, holdersPartial = false;
    if (t.version === 2 && t.curve && t.blockNumber) {
      trades = await fetchCurveTrades(t, t.blockNumber, latest);
      sn = detectSniper(t, trades);
      // holders from Transfer logs (capped window)
      var hFrom = t.blockNumber;
      if (latest - hFrom > 500000) { hFrom = latest - 500000; holdersPartial = true; }
      var tlogs = await getLogsChunked([t.address], [[T_TRANSFER]], hFrom, latest);
      var hset = {};
      tlogs.forEach(function (l) {
        var to = topicAddr(l.topics[2]);
        if (to !== ZERO_ADDR) hset[to] = true;
      });
      holders = Object.keys(hset).length;
      if (tlogs.length >= 1000) holdersPartial = true;
    }
    var grad = t.gradProgress != null ? t.gradProgress : null;
    var meta = state.pairMeta[String(t.pairToken || '').toLowerCase()] || { symbol: 'ETH', decimals: 18 };
    var isNative = String(t.pairToken || '').toLowerCase() === ZERO_ADDR;
    var rows = trades.slice(-20).reverse().map(function (tr) {
      var qEth = isNative
        ? (tr.isBuy ? rawToNum(tr.amt1, 18) : rawToNum(tr.amt2, 18))
        : null;
      var tokAmt = rawToNum(tr.isBuy ? tr.amt2 : tr.amt1, 18);
      return '<tr><td>' + (tr.timestampMs ? new Date(tr.timestampMs).toLocaleTimeString('en-US', { timeZone: 'UTC' }) + ' UTC' : '—') + '</td>'
        + '<td class="' + (tr.isBuy ? 'buy' : 'sell') + '">' + (tr.isBuy ? 'BUY' : 'SELL') + '</td>'
        + '<td class="addr">' + esc(shortAddr(tr.sender)) + '</td>'
        + '<td>' + (qEth != null ? fmtEth(qEth) : '—') + '</td>'
        + '<td>' + tokAmt.toLocaleString('en-US', { maximumFractionDigits: 0 }) + ' ' + esc(t.symbol || '') + '</td>'
        + '<td><a href="' + BLOCKSCOUT + '/tx/' + esc(tr.txHash) + '" target="_blank" rel="noopener">tx ↗</a></td></tr>';
    }).join('');
    var snHtml;
    if (!sn.checked) snHtml = '<p>Curve trades could not be loaded (V1 token or no curve).</p>';
    else if (!sn.firstBuy) snHtml = '<p>No recorded buy from a non-creator wallet on the curve.</p>';
    else {
      var f = sn.firstBuy;
      snHtml = '<p>First buyer (not creator): <b class="addr">' + esc(f.sender) + '</b><br>'
        + 'Size: <b>' + (f.quoteInEth != null ? fmtEth(f.quoteInEth) : (f.usdValue != null ? fmtUsd(f.usdValue) : '—')) + '</b> · ' + f.secondsAfterLaunch + ' seconds after launch · '
        + (sn.isSniper ? '<span class="badge sniper">🚨 SNIPER</span>' : '<span class="badge early">early buy (below sniper threshold)</span>') + '<br>'
        + 'Status: ' + (f.soldBack
            ? '<span class="sold">SOLD BACK ON CURVE' + (f.soldBackEth != null ? ' (' + fmtEth(f.soldBackEth) + ')' : '') + '</span>'
            : '<span class="hold">STILL HOLDING (on curve)</span>')
        + (sn.truncated ? '<br><span class="badge trunc">⚠ 1000+ curve trades — detection may be incomplete</span>' : '')
        + '<br><span class="muted">Note: sells after graduation happen on the Uniswap V4 pool and are not tracked here.</span>'
        + '</p>';
    }
    var quoteSym = meta.symbol;
    panel.innerHTML =
      '<h3>' + tokenLogo(t) + ' ' + esc(t.name || '?') + ' <span class="muted">$' + esc(t.symbol || '?') + '</span></h3>'
      + '<p class="muted addr">' + esc(t.address) + ' · Creator: <span class="addr">' + esc(shortAddr(t.deployer)) + '</span>'
      + (t.launchedAtMs ? ' · Launched: ' + new Date(t.launchedAtMs).toLocaleString('en-US', { timeZone: 'UTC' }) + ' UTC' : '')
      + (t.creatorTaxBps != null ? ' · Creator tax: ' + (t.creatorTaxBps / 100).toFixed(2) + '%' : '')
      + '</p>'
      + '<div class="stat-grid">'
      + '<div class="stat"><div class="k">Price</div><div class="v">' + tokenPrice(t) + '</div></div>'
      + '<div class="stat"><div class="k">Market cap</div><div class="v">' + tokenMcap(t) + '</div></div>'
      + '<div class="stat"><div class="k">Vol 24h</div><div class="v">' + tokenVol24h(t) + '</div></div>'
      + '<div class="stat"><div class="k">Vol 1h</div><div class="v">' + tokenVol1h(t) + '</div></div>'
      + '<div class="stat"><div class="k">Holders' + (holdersPartial ? ' *' : '') + '</div><div class="v">' + (holders == null ? '—' : Number(holders).toLocaleString('en-US')) + '</div></div>'
      + '<div class="stat"><div class="k">Curve trades</div><div class="v">' + (t.version === 2 ? Number(sn.totalTrades || trades.length).toLocaleString('en-US') : '—') + '</div></div>'
      + '<div class="stat"><div class="k">ETH price</div><div class="v">' + (state.ethPriceUsd ? '$' + Number(state.ethPriceUsd).toLocaleString('en-US') : '—') + '</div></div>'
      + '<div class="stat"><div class="k">Graduation</div><div class="v">' + (grad != null ? grad.toFixed(1) + '% · ' + phaseLabel(t.phase, t.version === 1) : phaseLabel(t.phase, t.version === 1)) + '</div></div>'
      + '</div>'
      + (grad != null ? '<div class="progress"><div style="width:' + Math.min(100, grad).toFixed(1) + '%"></div></div>' : '')
      + (t.version === 2 && t.graduationThreshold
          ? '<p class="muted small">Graduation threshold: ' + fmtEth(rawToNum(t.graduationThreshold, meta.decimals)) + ' · collected: ' + (t.realQuoteReserve != null ? fmtEth(rawToNum(t.realQuoteReserve, meta.decimals)) : '—') + ' · pair: ' + esc(quoteSym) + '</p>'
          : '')
      + (holdersPartial ? '<p class="muted small">* Holder count from a partial Transfer-log window (capped at 500k blocks / 1000 logs).</p>' : '')
      + '<h3 style="margin-top:16px">🎯 Sniper analysis</h3>' + snHtml
      + '<h3 style="margin-top:16px">📜 Latest curve trades (' + trades.length + ' loaded)</h3>'
      + (rows ? '<div style="overflow-x:auto"><table class="trades"><tr><th>Time</th><th>Type</th><th>Wallet</th><th>' + esc(quoteSym) + '</th><th>Token</th><th>Tx</th></tr>' + rows + '</table></div>'
              : '<p class="muted">No curve trades yet.</p>')
      + '<div class="ext-links"><a href="' + PONS_SITE + '/token/' + esc(t.address) + '" target="_blank" rel="noopener">Open on pons.family ↗</a>'
      + '<a href="https://dexscreener.com/robinhood/' + esc(t.address) + '" target="_blank" rel="noopener">DexScreener ↗</a>'
      + '<a href="' + BLOCKSCOUT + '/token/' + esc(t.address) + '" target="_blank" rel="noopener">Blockscout ↗</a></div>';
  } catch (e) {
    panel.innerHTML = '<p class="muted">Failed to load token: ' + esc((e && e.message) || String(e)) + '. Check the address and try again.</p>';
  }
}

/* ---------- init (browser only) ---------- */
function init() {
  el('searchInput').addEventListener('input', renderFeed);
  el('filterNew').addEventListener('change', renderFeed);
  el('filterSniper').addEventListener('change', renderFeed);
  el('btnRefresh').addEventListener('click', function () { refreshCycle(); });
  el('btnPause').addEventListener('click', function () {
    state.paused = !state.paused;
    el('btnPause').textContent = state.paused ? '▶ Resume auto-refresh' : '⏸ Pause auto-refresh';
    if (!state.paused) refreshCycle();
  });
  el('btnDetail').addEventListener('click', function () { showDetail(el('detailAddr').value); });
  el('detailAddr').addEventListener('keydown', function (ev) { if (ev.key === 'Enter') showDetail(el('detailAddr').value); });
  document.addEventListener('click', function (ev) {
    var card = ev.target.closest ? ev.target.closest('[data-addr]') : null;
    if (card && card.getAttribute('data-addr')) {
      el('detailAddr').value = card.getAttribute('data-addr');
      showDetail(card.getAttribute('data-addr'));
      document.querySelector('.detail-search').scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  });
  refreshCycle();
  setInterval(function () { if (!state.paused) refreshCycle(); }, POLL_MS);
}

if (typeof document !== 'undefined' && typeof window !== 'undefined') {
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
}

if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    esc: esc, rawToNum: rawToNum, fmtUsd: fmtUsd, fmtEth: fmtEth,
    rpcCall: rpcCall, rpcBatch: rpcBatch, sleep: sleep,
    getLogsChunked: getLogsChunked,
    // test-only hooks (Node): point the RPC layer at another URL and back.
    _setRpc: function (u) { RPC = u; },
    _getRpc: function () { return RPC; },
    _setRpcFallback: function (u) { RPC_FALLBACK = u; },
    _getRpcFallback: function () { return RPC_FALLBACK; },
    fmtPriceUsd: fmtPriceUsd, fmtAge: fmtAge, shortAddr: shortAddr,
    ipfsToHttp: ipfsToHttp, phaseLabel: phaseLabel,
    decodeV2Launch: decodeV2Launch, decodeV1Launch: decodeV1Launch,
    decodeCurveTrade: decodeCurveTrade, decodeLaunchedToken: decodeLaunchedToken,
    decodeAbiString: decodeAbiString, decodeAbiUint: decodeAbiUint,
    detectSniper: detectSniper, state: state,
    constants: {
      V2_FACTORY: V2_FACTORY, T_LAUNCHED_V2: T_LAUNCHED_V2, T_CURVE_BUY: T_CURVE_BUY,
      T_CURVE_SELL: T_CURVE_SELL, T_GRADUATED: T_GRADUATED,
      LAUNCH_AND_BUY_ROUTER: LAUNCH_AND_BUY_ROUTER,
    },
  };
}
