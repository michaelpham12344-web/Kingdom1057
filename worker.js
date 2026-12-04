/**
 * Kingdom 1057 Worker
 * Routes:
 *   GET  /                    → serve website 
 *   GET  /state               → read shared KV state
 *   PUT  /state               → write shared KV state
 *   GET  /kingshot-player?id= → player from our own roster (login required)
 *   GET  /mp/*                → cached MightPulse data (Kingdom page, Lookup cards)
 *   GET  /scout/*             → Enemy Scout, any kingdom via MightPulse (admin)
 *   POST /register-player     → store a verified player ID in KV
 *   POST /admin-redeem        → manually trigger gift code redemption (admin)
 *   GET  /gift-log            → return redemption log from KV
 *   GET  /gift-players        → [runner] player list for the external redeemer (shared secret)
 *   POST /gift-report         → [runner] external redeemer reports results back (shared secret)
 *   Cron every 30 min         → batched auto-redeem (5 players per run)
 */

const KINGSHOT_API  = "https://kingshot.net/api";
// Upstream error keys that mean "their API is down", not "no such player"
const KS_OUTAGE_KEYS_SRV = ['PLAYER_API_UNAVAILABLE','SERVICE_UNAVAILABLE','UPSTREAM_ERROR'];
// Admin role is bound to this single Player ID. Password alone can never grant admin.
const ADMIN_PID_SRV = '158134757';
const GIFTCODE_API  = "https://ks-giftcode.centurygame.com/api";
const SALT          = "tB87#kPtkxqOS2";
const BATCH_SIZE    = 5;   // players per cron run — keeps well under 30s CPU limit

const STATE_KEY     = "svs_state";
const PLAYERS_KEY   = "registered_players";  // { [id]: {id, name, kingdom} }
const REDEEMED_KEY  = "redeemed_codes";       // ["playerId:code", ...]
const GIFT_LOG_KEY  = "gift_log";             // last 30 run entries
const QUEUE_KEY     = "redeem_queue";         // { codes: [...], playerIds: [...], pos: N, date: "YYYY-MM-DD" }

// ── Pure-JS MD5 (no crypto API needed in CF Workers) ──
function md5(str) {
  function safeAdd(x,y){const l=(x&0xffff)+(y&0xffff);return(((x>>16)+(y>>16)+(l>>16))<<16)|(l&0xffff);}
  function rol(n,c){return(n<<c)|(n>>>(32-c));}
  function cmn(q,a,b,x,s,t){return safeAdd(rol(safeAdd(safeAdd(a,q),safeAdd(x,t)),s),b);}
  function ff(a,b,c,d,x,s,t){return cmn((b&c)|((~b)&d),a,b,x,s,t);}
  function gg(a,b,c,d,x,s,t){return cmn((b&d)|(c&(~d)),a,b,x,s,t);}
  function hh(a,b,c,d,x,s,t){return cmn(b^c^d,a,b,x,s,t);}
  function ii(a,b,c,d,x,s,t){return cmn(c^(b|(~d)),a,b,x,s,t);}
  const enc=new TextEncoder(),bytes=enc.encode(str),len8=bytes.length;
  const len32=(((len8+8)>>6)+1)*16,x=new Int32Array(len32);
  for(let i=0;i<len8;i++)x[i>>2]|=bytes[i]<<((i%4)*8);
  x[len8>>2]|=0x80<<((len8%4)*8);x[len32-2]=len8*8;
  let a=1732584193,b=-271733879,c=-1732584194,d=271733878;
  for(let i=0;i<len32;i+=16){
    const[oa,ob,oc,od]=[a,b,c,d];
    a=ff(a,b,c,d,x[i],7,-680876936);d=ff(d,a,b,c,x[i+1],12,-389564586);c=ff(c,d,a,b,x[i+2],17,606105819);b=ff(b,c,d,a,x[i+3],22,-1044525330);
    a=ff(a,b,c,d,x[i+4],7,-176418897);d=ff(d,a,b,c,x[i+5],12,1200080426);c=ff(c,d,a,b,x[i+6],17,-1473231341);b=ff(b,c,d,a,x[i+7],22,-45705983);
    a=ff(a,b,c,d,x[i+8],7,1770035416);d=ff(d,a,b,c,x[i+9],12,-1958414417);c=ff(c,d,a,b,x[i+10],17,-42063);b=ff(b,c,d,a,x[i+11],22,-1990404162);
    a=ff(a,b,c,d,x[i+12],7,1804603682);d=ff(d,a,b,c,x[i+13],12,-40341101);c=ff(c,d,a,b,x[i+14],17,-1502002290);b=ff(b,c,d,a,x[i+15],22,1236535329);
    a=gg(a,b,c,d,x[i+1],5,-165796510);d=gg(d,a,b,c,x[i+6],9,-1069501632);c=gg(c,d,a,b,x[i+11],14,643717713);b=gg(b,c,d,a,x[i],20,-373897302);
    a=gg(a,b,c,d,x[i+5],5,-701558691);d=gg(d,a,b,c,x[i+10],9,38016083);c=gg(c,d,a,b,x[i+15],14,-660478335);b=gg(b,c,d,a,x[i+4],20,-405537848);
    a=gg(a,b,c,d,x[i+9],5,568446438);d=gg(d,a,b,c,x[i+14],9,-1019803690);c=gg(c,d,a,b,x[i+3],14,-187363961);b=gg(b,c,d,a,x[i+8],20,1163531501);
    a=gg(a,b,c,d,x[i+13],5,-1444681467);d=gg(d,a,b,c,x[i+2],9,-51403784);c=gg(c,d,a,b,x[i+7],14,1735328473);b=gg(b,c,d,a,x[i+12],20,-1926607734);
    a=hh(a,b,c,d,x[i+5],4,-378558);d=hh(d,a,b,c,x[i+8],11,-2022574463);c=hh(c,d,a,b,x[i+11],16,1839030562);b=hh(b,c,d,a,x[i+14],23,-35309556);
    a=hh(a,b,c,d,x[i+1],4,-1530992060);d=hh(d,a,b,c,x[i+4],11,1272893353);c=hh(c,d,a,b,x[i+7],16,-155497632);b=hh(b,c,d,a,x[i+10],23,-1094730640);
    a=hh(a,b,c,d,x[i+13],4,681279174);d=hh(d,a,b,c,x[i],11,-358537222);c=hh(c,d,a,b,x[i+3],16,-722521979);b=hh(b,c,d,a,x[i+6],23,76029189);
    a=hh(a,b,c,d,x[i+9],4,-640364487);d=hh(d,a,b,c,x[i+12],11,-421815835);c=hh(c,d,a,b,x[i+15],16,530742520);b=hh(b,c,d,a,x[i+2],23,-995338651);
    a=ii(a,b,c,d,x[i],6,-198630844);d=ii(d,a,b,c,x[i+7],10,1126891415);c=ii(c,d,a,b,x[i+14],15,-1416354905);b=ii(b,c,d,a,x[i+5],21,-57434055);
    a=ii(a,b,c,d,x[i+12],6,1700485571);d=ii(d,a,b,c,x[i+3],10,-1894986606);c=ii(c,d,a,b,x[i+10],15,-1051523);b=ii(b,c,d,a,x[i+1],21,-2054922799);
    a=ii(a,b,c,d,x[i+8],6,1873313359);d=ii(d,a,b,c,x[i+15],10,-30611744);c=ii(c,d,a,b,x[i+6],15,-1560198380);b=ii(b,c,d,a,x[i+13],21,1309151649);
    a=ii(a,b,c,d,x[i+4],6,-145523070);d=ii(d,a,b,c,x[i+11],10,-1120210379);c=ii(c,d,a,b,x[i+2],15,718787259);b=ii(b,c,d,a,x[i+9],21,-343485551);
    a=safeAdd(a,oa);b=safeAdd(b,ob);c=safeAdd(c,oc);d=safeAdd(d,od);
  }
  return[a,b,c,d].map(n=>{let s='';for(let j=0;j<4;j++)s+=('0'+((n>>(j*8))&0xff).toString(16)).slice(-2);return s;}).join('');
}

function signRequest(fid, time) {
  return md5(`fid=${fid}&time=${time}${SALT}`);
}

async function redeemOne(fid, code, attempt=1) {
  const MAX_ATTEMPTS = 3;
  const time = Date.now();
  const sign = signRequest(fid, time);
  const body = new URLSearchParams({ fid: String(fid), code: code, time: String(time), sign });
  try {
    const res = await fetch(GIFTCODE_API + '/redeem_code', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: body.toString()
    });
    const data = await res.json();
    if (data.err_code === 0)     return { ok: true };
    if (data.err_code === 40014) return { ok: false, err: 'already used' };
    if (data.err_code === 40008) return { ok: false, err: 'expired' };
    // Temporary server error — retry with backoff
    if ((data.msg || '').toUpperCase().includes('TIMEOUT') && attempt < MAX_ATTEMPTS) {
      await new Promise(r => setTimeout(r, 2000 * attempt));
      return redeemOne(fid, code, attempt + 1);
    }
    return { ok: false, err: data.msg || String(data.err_code) };
  } catch(e) {
    if (attempt < MAX_ATTEMPTS) {
      await new Promise(r => setTimeout(r, 2000 * attempt));
      return redeemOne(fid, code, attempt + 1);
    }
    return { ok: false, err: 'network error' };
  }
}

// ── BATCHED redemption — processes BATCH_SIZE players per call ──
// Queue stored in KV: { codes, playerIds, pos, date }
// Each cron run advances pos by BATCH_SIZE until all players done for current codes.
async function runBatch(env) {
  // 1. Fetch current active codes
  let codes = [];
  try {
    const res = await fetch(KINGSHOT_API + '/gift-codes');
    const data = await res.json();
    if (data.status === 'success' && data.data && data.data.giftCodes) {
      codes = data.data.giftCodes
        .filter(c => !c.expiresAt || new Date(c.expiresAt) > new Date())
        .map(c => c.code);
    }
  } catch(e) {
    return { ok: false, message: 'Failed to fetch gift codes: ' + e.message };
  }
  if (!codes.length) return { ok: true, message: 'No active codes.' };

  // 2. Load players
  const playersRaw = await env.SVS_KV.get(PLAYERS_KEY);
  const players = playersRaw ? Object.values(JSON.parse(playersRaw)) : [];
  if (!players.length) return { ok: true, message: 'No registered players.' };

  // 3. Load or reset queue
  // Reset queue if: codes changed since last queue, or new day, or queue exhausted
  const today = new Date().toISOString().slice(0, 10);
  const queueRaw = await env.SVS_KV.get(QUEUE_KEY);
  let queue = queueRaw ? JSON.parse(queueRaw) : null;
  const codesKey = codes.slice().sort().join(',');
  const needsReset = !queue
    || queue.date !== today
    || queue.codesKey !== codesKey
    || queue.pos >= queue.playerIds.length;

  if (needsReset) {
    // Fresh queue for today — only include players who haven't gotten all codes yet
    const redeemedRaw = await env.SVS_KV.get(REDEEMED_KEY);
    const redeemed = new Set(redeemedRaw ? JSON.parse(redeemedRaw) : []);
    // Find players that still need at least one code
    const pending = players.filter(p =>
      codes.some(c => !redeemed.has(`${p.id}:${c}`))
    );
    if (!pending.length) return { ok: true, message: 'All players already have all active codes.' };
    queue = { codesKey, codes, playerIds: pending.map(p => p.id), pos: 0, date: today };
  }

  // 4. Process this batch
  const redeemedRaw = await env.SVS_KV.get(REDEEMED_KEY);
  const redeemed = new Set(redeemedRaw ? JSON.parse(redeemedRaw) : []);

  const batchIds = queue.playerIds.slice(queue.pos, queue.pos + BATCH_SIZE);
  const batchPlayers = batchIds.map(id => players.find(p => p.id === id)).filter(Boolean);

  const results = [];
  for (const player of batchPlayers) {
    for (const code of queue.codes) {
      const key = `${player.id}:${code}`;
      if (redeemed.has(key)) continue;
      const result = await redeemOne(player.id, code);
      results.push({ name: player.name, id: player.id, code, ok: result.ok, err: result.err || null });
      if (result.ok || result.err === 'already used') redeemed.add(key);
      await new Promise(r => setTimeout(r, 3000));
    }
  }

  // 5. Advance queue position
  queue.pos += BATCH_SIZE;
  await env.SVS_KV.put(QUEUE_KEY, JSON.stringify(queue));
  await env.SVS_KV.put(REDEEMED_KEY, JSON.stringify([...redeemed]));

  // 6. Append to log
  if (results.length) {
    const logRaw = await env.SVS_KV.get(GIFT_LOG_KEY);
    const log = logRaw ? JSON.parse(logRaw) : [];
    log.push({
      time: new Date().toISOString().slice(0,16).replace('T',' ') + ' UTC',
      codes: queue.codes,
      results
    });
    if (log.length > 30) log.splice(0, log.length - 30);
    await env.SVS_KV.put(GIFT_LOG_KEY, JSON.stringify(log));
  }

  const remaining = Math.max(0, queue.playerIds.length - queue.pos);
  const ok = results.filter(r => r.ok).length;
  const skip = results.filter(r => r.err === 'already used').length;
  const fail = results.filter(r => !r.ok && r.err !== 'already used').length;
  return {
    ok: true,
    message: `Batch done: ${ok} redeemed, ${skip} skip, ${fail} failed. ${remaining} players still queued.`
  };
}

// Manual "redeem all now" — runs batches sequentially until queue empty (admin only, no cron limit)
async function runFull(env) {
  let total = { ok: 0, skip: 0, fail: 0 };
  let runs = 0;
  const MAX_RUNS = 20; // safety cap: 20 × 5 = 100 players max per manual trigger
  while (runs++ < MAX_RUNS) {
    const result = await runBatch(env);
    if (!result.ok) return result;
    // Parse counts from message
    const m = result.message.match(/(\d+) redeemed, (\d+) skip, (\d+) failed/);
    if (m) { total.ok += +m[1]; total.skip += +m[2]; total.fail += +m[3]; }
    if (result.message.includes('0 players still queued') ||
        result.message.includes('already have all') ||
        result.message.includes('No active') ||
        result.message.includes('No registered')) break;
  }
  return { ok: true, message: `Full run complete: ${total.ok} redeemed, ${total.skip} already used, ${total.fail} failed.` };
}

function cors() {
  return { 'Access-Control-Allow-Origin':'*','Access-Control-Allow-Methods':'GET,PUT,POST,OPTIONS','Access-Control-Allow-Headers':'Content-Type' };
}
function json(data, status=200) {
  return new Response(JSON.stringify(data), { status, headers:{'Content-Type':'application/json',...cors()} });
}

// ════════════ MINISTER SPOTS SERVER-SIDE AUTOMATION (Phase 3) ════════════
// Self-contained port of the client's schedule + allocation logic, with no DOM
// dependency, so the cron can clear/allocate without a browser open. Suffixed
// "Srv" throughout to keep this fully independent of the identically-named
// client functions living inside the SITE_HTML string.
// ══════════════════════════════════════════════════════════════════════
// KvK SCHEDULE — SINGLE SOURCE OF TRUTH
// This object is used by the server AND injected verbatim into the client
// (see ${JSON.stringify(KVK)} inside SITE_HTML), so the two can never drift.
//
// A KvK runs 6 days: Prep Day 1-5 (Mon-Fri), then Battle Day (Sat), ending
// Sat 23:59:59 UTC. It repeats every 28 days, forever.
//
//   Day 1  Mon  Prep Day 1   <- Construction Minister
//   Day 2  Tue  Prep Day 2   <- Research Minister
//   Day 3  Wed  Prep Day 3
//   Day 4  Thu  Prep Day 4   <- Troops Minister
//   Day 5  Fri  Prep Day 5
//   Day 6  Sat  BATTLE DAY
//
// Submissions OPEN the moment the previous KvK ends (Sun 00:00, 22 days before
// Day 1) and CLOSE 24h before each board's own day. Allocation runs 1 minute
// after close. To move the schedule, change ANCHOR — nothing else.
// ══════════════════════════════════════════════════════════════════════
const KVK = {
  ANCHOR:       Date.UTC(2026, 6, 13, 0, 0, 0),  // Mon 13 Jul 2026 00:00 UTC = Prep Day 1
  CYCLE_MS:     28 * 86400000,                   // repeats every 28 days
  PREP_DAYS:    5,                               // Prep Day 1..5
  TOTAL_DAYS:   6,                               // + Battle Day
  BOARD_DAY:    { buildings:0, research:1, troops:3 },  // 0-based day offset
  CLOSE_LEAD_MS: 24 * 3600000,                   // submissions close 24h before the board's day
  OPEN_LEAD_MS:  22 * 86400000                   // open when the previous KvK ends
};

const MS_BOARD_DAY_OFFSET_SRV = KVK.BOARD_DAY;
const MS_BOARDS_SRV = ['buildings','research','troops'];
const MS_BOARD_LABEL_SRV = { buildings:'Construction', research:'Research', troops:'Troops' };
const MS_PTS_SRV = { perMin: 30, truegold: 2000, dust: 1000 };
const MS_TOTAL_SLOTS_SRV = 48;
const MS_MIN_SLOTS_PICKED_SRV = 4;
const _DAY_SRV = 86400000, _H_SRV = 3600000;

function nextKvKStartSrv(now){ let t=KVK.ANCHOR; if(now>=t){ t += Math.ceil((now-t+1)/KVK.CYCLE_MS)*KVK.CYCLE_MS; } return t; }
// Day-1 of the KvK we're currently *inside*, or the next one if we're between events.
// The window reaches back OPEN_LEAD_MS so the submission period counts as "this KvK".
function currentKvKDay1Srv(now, override){
  if(override) return override;
  var k = Math.floor((now - KVK.ANCHOR) / KVK.CYCLE_MS);
  for(var i=k-1; i<=k+1; i++){
    var day1 = KVK.ANCHOR + i*KVK.CYCLE_MS;
    if(now >= day1 - KVK.OPEN_LEAD_MS && now < day1 + KVK.TOTAL_DAYS*_DAY_SRV) return day1;
  }
  return nextKvKStartSrv(now);
}
function msScheduleSrv(now, override){
  var day1 = currentKvKDay1Srv(now, override);
  var sched = {
    day1: day1,
    openAt:  day1 - KVK.OPEN_LEAD_MS,               // the moment the previous KvK ended
    clearAt: day1 - KVK.OPEN_LEAD_MS,               // old submissions are wiped then
    endAt:   day1 + KVK.TOTAL_DAYS*_DAY_SRV,        // Sun 00:00 after Battle Day
    boards:{}
  };
  Object.keys(MS_BOARD_DAY_OFFSET_SRV).forEach(function(b){
    var dStart = day1 + MS_BOARD_DAY_OFFSET_SRV[b]*_DAY_SRV;
    sched.boards[b] = {
      dayStart: dStart,
      deadline: dStart - KVK.CLOSE_LEAD_MS - 60000, // submissions close 24h01m before the day
      allocAt:  dStart - KVK.CLOSE_LEAD_MS          // allocation runs 24h before (1 min after close)
    };
  });
  return sched;
}
// Automatic-assignment time for a board: the admin's per-spot override if set,
// otherwise the computed KvK schedule (24h before that board's day).
function msBoardAllocAtSrv(state, sched, b){
  try {
    var o = state.msBoardAllocAt && state.msBoardAllocAt[b];
    if(o){ var t = new Date(o).getTime(); if(!isNaN(t) && t >= sched.openAt) return t; }
  } catch(e){}
  return sched.boards[b] ? sched.boards[b].allocAt : Infinity;
}
function msBoardScoreSrv(board, c){
  c = c || {};
  if(board==='buildings') return (c.construction||0)*MS_PTS_SRV.perMin + (c.general||0)*MS_PTS_SRV.perMin + (c.truegold||0)*MS_PTS_SRV.truegold;
  if(board==='research')  return (c.research||0)*MS_PTS_SRV.perMin + (c.general||0)*MS_PTS_SRV.perMin + (c.dust||0)*MS_PTS_SRV.dust;
  if(board==='troops')    return (c.training||0) + (c.general||0);
  return 0;
}
// Faithful port of the client's msRunAllocationForBoard — same two-pass logic,
// operating on a plain submissions array instead of the global MS object.
function msRunAllocationForBoardSrv(board, submissions, prev){
  const pinned = new Map();
  if(prev){ (prev.assignments||[]).forEach(a => { if(a.pinned) pinned.set(a.slot, a.entry); }); }
  const pinnedIGNs = new Set([...pinned.values()].map(e => e.ign));
  const takenSlots = new Set(pinned.keys());
  const assignments = [];
  pinned.forEach((entry, slot) => { assignments.push({entry, slot, pinned:true}); });

  const applied = submissions.filter(e => !e.boards || !e.boards.length || e.boards.indexOf(board)>=0);
  const candidates = applied.filter(e => !pinnedIGNs.has(e.ign));

  const scoreOf = (board==='troops')
    ? (e => (e.committedHours && e.committedHours.training) || 0)
    : (e => (e.scores && e.scores[board]) || 0);
  const timeOf  = e => e.submittedAt ? new Date(e.submittedAt).getTime() : 0;
  const picksOf = e => (e.picksByBoard && e.picksByBoard[board]) || e.picks || [];
  const favsOf  = e => (e.favByBoard && e.favByBoard[board]) || e.favourites || [];

  const byConstraint = [...candidates].sort((a,b) => {
    const pa=picksOf(a).length, pb=picksOf(b).length;
    if(pa!==pb) return pa-pb;
    if(scoreOf(a)!==scoreOf(b)) return scoreOf(b)-scoreOf(a);
    return timeOf(a)-timeOf(b);
  });
  const placed = new Set();
  const CONSTRAINED_MAX_PICKS = MS_MIN_SLOTS_PICKED_SRV;
  byConstraint.forEach(entry => {
    if(picksOf(entry).length > CONSTRAINED_MAX_PICKS) return;
    if(takenSlots.size >= MS_TOTAL_SLOTS_SRV) return;
    const favs = favsOf(entry).filter(s => !takenSlots.has(s));
    const pick = favs.length ? favs[0] : picksOf(entry).find(s => !takenSlots.has(s));
    if(pick !== undefined){ takenSlots.add(pick); assignments.push({entry, slot:pick}); placed.add(entry.ign); }
  });

  const remaining = candidates.filter(e => !placed.has(e.ign)).sort((a,b) => {
    if(scoreOf(a)!==scoreOf(b)) return scoreOf(b)-scoreOf(a);
    return timeOf(a)-timeOf(b);
  });
  const rejected = [], unassigned = [], rejectReasons = {};
  remaining.forEach(entry => {
    if(takenSlots.size >= MS_TOTAL_SLOTS_SRV){ rejectReasons[entry.ign]='all-full'; rejected.push(entry); return; }
    const favs = favsOf(entry).filter(s => !takenSlots.has(s));
    const pick = favs.length ? favs[0] : picksOf(entry).find(s => !takenSlots.has(s));
    if(pick !== undefined){ takenSlots.add(pick); assignments.push({entry, slot:pick}); placed.add(entry.ign); }
    else unassigned.push(entry);
  });
  unassigned.forEach(entry => { rejectReasons[entry.ign]='picks-taken'; rejected.push(entry); });

  assignments.sort((a,b) => a.slot - b.slot);
  const winners = assignments.map(a => a.entry);
  return {winners, rejected, assignments, rejectReasons, board};
}

function msAuditPushSrv(state, who, action){
  state.msAuditLog = state.msAuditLog || [];
  state.msAuditLog.unshift({ who: who, action: action, when: Date.now() });
  if(state.msAuditLog.length > 30) state.msAuditLog = state.msAuditLog.slice(0, 30);
}

// The next instant Minister automation has real work to do: the cycle's clear-out,
// or a board's assignment time (admin override wins). Returns null if nothing is
// pending. This is what the Durable Object sets its alarm to, so allocation fires
// at the exact time shown in the UI rather than whenever a poll happened to land.
function msNextAutomationAtSrv(state){
  const now = Date.now();
  let sched;
  try {
    sched = msScheduleSrv(now, null);
  } catch(e){ return null; }

  const auto = state.msAuto;
  const cycleId = sched.day1;
  let next = null;
  const consider = function(t){
    if(typeof t !== 'number' || !isFinite(t) || t <= now) return;
    if(next === null || t < next) next = t;
  };

  // A cycle we have not adopted yet: everything in it is still pending.
  const sameCycle = auto && auto.cycleId === cycleId;
  if(!sameCycle || !auto.clearedAt) consider(sched.openAt);
  MS_BOARDS_SRV.forEach(function(b){
    if(sameCycle && auto.allocDone && auto.allocDone[b]) return;
    consider(msBoardAllocAtSrv(state, sched, b));
  });

  // Nothing left this cycle -> wake for the next one.
  if(next === null) consider(sched.day1 + KVK.CYCLE_MS - KVK.OPEN_LEAD_MS);
  return next;
}

// Runs on every cron tick. Clears old submissions once per KvK cycle at Day1-7d,
// and runs each board's allocation once at its own Day1-36h mark. Idempotent via
// state.msAuto, keyed to the cycle's Day-1 timestamp so a 30-min tick cadence
// can never double-fire either action.
function msAutomationTick(state){
  const now = Date.now();
  // Force-KvK-Day-1 was removed: per-spot timing overrides cover the same ground
  // without silently shifting all three spots at once. Any value left in old
  // state is deliberately ignored.
  const sched = msScheduleSrv(now, null);
  const cycleId = sched.day1;

  let auto = state.msAuto;
  let changed = false;

  // Bootstrap: first time this code has ever run, adopt the current cycle WITHOUT
  // retroactively clearing or allocating anything that's already in the past for it
  // (e.g. deploying mid-cycle shouldn't wipe a KvK that's already underway).
  // Automation takes full effect starting with the next detected cycle.
  if(!auto){
    auto = { cycleId: cycleId, clearedAt: (now >= sched.openAt) ? now : null, allocDone: {} };
    MS_BOARDS_SRV.forEach(function(b){ if(now >= msBoardAllocAtSrv(state, sched, b)) auto.allocDone[b] = true; });
    state.msAuto = auto;
    msAuditPushSrv(state, 'system(cron)', 'Automation initialised for current cycle (no retroactive clear/allocate).');
    changed = true;
  }
  // New cycle detected — reset the per-cycle markers.
  if(auto.cycleId !== cycleId){
    auto = { cycleId: cycleId, clearedAt: null, allocDone: {} };
    state.msAuto = auto;
    changed = true;
  }

  // Auto-clear old submissions once, at Day1-7d.
  if(now >= sched.openAt && !auto.clearedAt){
    state.msSubmissionsByPlayer = {};
    state.msSubmissions = [];
    state.msLastAllocation = null;
    state.msAllocByBoard = {};
    auto.clearedAt = now;
    msAuditPushSrv(state, 'system(cron)', 'Auto-cleared old Minister Spots submissions for new KvK cycle.');
    changed = true;
  }

  // Auto-run allocation per board, once each, at that board's own Day1-36h mark.
  const submissions = state.msSubmissionsByPlayer ? Object.values(state.msSubmissionsByPlayer) : (state.msSubmissions||[]);
  state.msAllocByBoard = state.msAllocByBoard || {};
  let lastRunBoard = null;
  MS_BOARDS_SRV.forEach(function(b){
    const allocAt = msBoardAllocAtSrv(state, sched, b);
    // Admin pushed this spot's assignment time into the future — let it run again.
    if(now < allocAt){
      if(auto.allocDone[b]){ delete auto.allocDone[b]; changed = true; }
      return;
    }
    if(!auto.allocDone[b]){
      const prev = state.msAllocByBoard[b] || null;
      state.msAllocByBoard[b] = msRunAllocationForBoardSrv(b, submissions, prev);
      state.msAllocByBoard[b].runAt = now;
      state.msAllocByBoard[b].day1 = sched.day1;
      auto.allocDone[b] = true;
      lastRunBoard = b;
      msAuditPushSrv(state, 'system(cron)', 'Auto-ran allocation: '+(MS_BOARD_LABEL_SRV[b]||b)+' ('+state.msAllocByBoard[b].winners.length+'/'+MS_TOTAL_SLOTS_SRV+' placed).');
      changed = true;
    }
  });
  if(lastRunBoard) state.msLastAllocation = state.msAllocByBoard[lastRunBoard];

  if(changed) state.msAuto = auto;
  return changed;
}

const SITE_HTML=`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Kingdom 1057 — Kingshot</title>
<link href="https://fonts.googleapis.com/css2?family=Archivo:wdth,wght@62..125,400..900&family=Cinzel:wght@500;600;700&family=Rajdhani:wght@400;500;600;700&family=Share+Tech+Mono&family=Barlow:wght@300;400;500;600;700&family=Barlow+Condensed:wght@500;600;700&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<style>
:root {
  --bg:#171210;--bg2:#1e1712;--bg3:#251c15;--bg4:#2f241a;
  --border:rgba(201,165,92,0.16);--border2:rgba(201,165,92,0.34);
  --accent:#a8322c;--accent2:#e08d5e;
  --garrison:#4a7fd4;--attack:#2ecc71;
  --enemy:#e04545;--gold:#d9a648;--green:#2ecc71;
  --text:#eadfc9;--text2:#a5947a;--text3:#6e5f4c;
  --mono:'Share Tech Mono',monospace;--head:'Cinzel',serif;--body:'Barlow',sans-serif;
}
*{box-sizing:border-box;margin:0;padding:0;}
body{background:radial-gradient(1100px 480px at 50% -8%,rgba(168,50,44,.12),transparent 62%),radial-gradient(900px 520px at 50% 112%,rgba(217,166,72,.05),transparent 60%),var(--bg);background-attachment:fixed;color:var(--text);font-family:var(--body);font-size:14px;min-height:100vh;}
.nav{display:flex;align-items:center;gap:0;border-bottom:1px solid var(--border2);background:linear-gradient(180deg,#241a12,#1c1510);padding:0 24px;overflow-x:auto;-webkit-overflow-scrolling:touch;}
.nav-logo{display:flex;align-items:center;gap:9px;font-family:var(--head);font-size:16px;font-weight:700;color:var(--text);letter-spacing:.05em;margin-right:28px;padding:11px 0;white-space:nowrap;}
.nav-logo span{color:var(--gold);}
.tab{position:relative;font-family:var(--head);font-size:12.5px;font-weight:600;letter-spacing:.03em;padding:17px 18px;cursor:pointer;color:var(--text2);border-top:2px solid transparent;transition:all .2s;white-space:nowrap;}
.tab:hover{color:var(--text);}
.tab.active{color:var(--gold);border-top-color:var(--gold);background:linear-gradient(180deg,rgba(168,50,44,.32),rgba(168,50,44,0) 88%);}
.tab.active::after{content:"";position:absolute;left:50%;transform:translateX(-50%);bottom:-1px;width:0;height:0;border-left:6px solid transparent;border-right:6px solid transparent;border-top:6px solid var(--gold);}
.utc-clock{margin-left:auto;font-family:var(--mono);font-size:16px;color:var(--gold);letter-spacing:.08em;}
.page{display:none;padding:28px;max-width:1300px;margin:0 auto;}
.page.active{display:block;}
.sec-title{font-family:var(--head);font-size:10.5px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--text2);margin-bottom:10px;border-left:3px solid var(--gold);padding-left:10px;}
.card{background:linear-gradient(180deg,var(--bg4) 0%,var(--bg3) 100%);border:1px solid var(--border);border-radius:10px;padding:18px 20px;margin-bottom:18px;box-shadow:0 2px 12px rgba(0,0,0,.35);}
.card-title{font-family:var(--head);font-size:14px;font-weight:600;color:var(--gold);margin-bottom:14px;letter-spacing:.03em;}
input[type=text],input[type=number],input[type=time],input[type=date],select{background:var(--bg4);border:1px solid var(--border2);border-radius:5px;color:var(--text);font-family:var(--body);font-size:13px;padding:7px 10px;outline:none;transition:border-color .2s;}
input:focus,select:focus{border-color:var(--gold);}
button:focus-visible,.tab:focus-visible,input:focus-visible,select:focus-visible{outline:2px solid var(--gold);outline-offset:2px;}
@media (prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important;}}
select{cursor:pointer;}select option{background:var(--bg4);}
label{font-size:12px;color:var(--text2);display:block;margin-bottom:4px;}
/* ══ LANDING (Entry design 1B) ══ */
.lgWrap{max-width:520px;width:100%;background:linear-gradient(180deg,var(--bg3),var(--bg2));border:1px solid var(--border);border-radius:16px;overflow:hidden;box-shadow:0 24px 70px rgba(0,0,0,.5);}
.lgBanner{text-align:center;padding:34px 26px 24px;background:linear-gradient(180deg,rgba(168,50,44,.22),transparent);border-bottom:1px solid var(--border);}
.lgCrest{position:relative;width:56px;height:64px;margin:0 auto 12px;}
.lgCrest .lgNum{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;font-size:14px;color:var(--gold);padding-top:4px;}
.lgKicker{font-family:var(--head);font-size:11px;font-weight:500;letter-spacing:.22em;color:var(--text2);margin-bottom:4px;}
.lgWord{font-family:var(--head);font-size:27px;font-weight:700;color:var(--text);letter-spacing:.03em;}
.lgWord span{color:var(--gold);}
.lgTag{font-family:var(--head);font-size:9.5px;letter-spacing:.24em;color:var(--text3);text-transform:uppercase;margin-top:8px;}
.lgBody{padding:20px 24px 30px;}
.lgChips{display:grid;grid-template-columns:1fr 1fr 1fr;gap:8px;}
.lgChip{background:var(--bg2);border:1px solid var(--border);border-radius:11px;padding:12px 6px;text-align:center;}
.lgChip .lgIco{font-size:19px;margin-bottom:5px;}
.lgChip .lgCap{font-size:11px;color:var(--text2);line-height:1.35;}
.lgMore{display:block;width:100%;text-align:center;background:none;border:none;color:var(--accent2);font-family:var(--body);font-size:12.5px;cursor:pointer;padding:8px 0 0;}
.lgMore:hover{color:#f0a978;}
.lgStory{background:rgba(201,165,92,.04);border:1px solid var(--border);border-radius:11px;padding:14px 15px;font-size:12.5px;line-height:1.85;color:var(--text2);margin-top:10px;}
.lgRail{display:flex;align-items:center;gap:8px;margin:20px 0;}
.lgNode{display:flex;align-items:center;gap:7px;}
.lgDot{width:24px;height:24px;border-radius:50%;font-family:var(--head);font-weight:700;font-size:12px;display:flex;align-items:center;justify-content:center;border:1.5px solid var(--border2);background:transparent;color:var(--text3);transition:.2s;}
.lgNode.lgOn .lgDot{background:var(--gold);color:#100c0a;border-color:var(--gold);}
.lgNode.lgDone .lgDot{background:var(--green);color:#100c0a;border-color:var(--green);}
.lgNode .lgT{font-size:12px;font-weight:600;color:var(--text3);}
.lgNode.lgOn .lgT,.lgNode.lgDone .lgT{color:var(--text);}
.lgBar{flex:1;height:1.5px;background:rgba(201,165,92,.24);}
.lgQ{font-family:var(--head);font-size:15px;font-weight:600;color:var(--gold);margin-bottom:6px;}
.lgHelp{font-size:13px;color:var(--text2);line-height:1.55;margin-bottom:14px;}
.lgHelp b,.lgHelp strong{color:var(--text);}
.lgInput{width:100%;background:var(--bg4);border:1.5px solid var(--border2);border-radius:11px;color:var(--text);font-family:var(--body);font-size:17px;padding:15px 16px;outline:none;}
.lgInput:focus{border-color:var(--gold);}
select.lgInput{cursor:pointer;font-size:15px;}
.lgPri{width:100%;background:linear-gradient(180deg,#b8423a,#962b25);color:#fff;border:none;border-radius:11px;padding:15px;font-family:var(--body);font-size:16px;font-weight:700;cursor:pointer;box-shadow:0 3px 14px rgba(150,43,37,.4);margin-top:12px;}
.lgPri:disabled{opacity:.6;cursor:default;}
.lgLnk{color:var(--accent2);font-size:13px;cursor:pointer;background:none;border:none;font-family:var(--body);padding:0;}
.lgLnk:hover{color:#f0a978;}
.lgBack{display:inline-flex;align-items:center;gap:6px;color:var(--text2);font-size:13.5px;cursor:pointer;background:none;border:none;font-family:var(--body);margin-bottom:14px;padding:0;}
.lgBack:hover{color:var(--text);}
.lgGuide{margin-top:14px;background:var(--bg2);border:1px solid var(--border);border-radius:12px;padding:14px;}
.lgTile{width:100%;text-align:left;cursor:pointer;background:var(--bg2);border:1.5px solid var(--border2);border-radius:13px;padding:15px 16px;display:flex;gap:13px;align-items:flex-start;transition:.15s;font-family:var(--body);}
.lgTile:hover{border-color:var(--gold);background:var(--bg3);}
.lgTile.lgTileGold{border-color:rgba(217,166,72,.3);}
.lgTile .lgTi{font-size:22px;line-height:1;}
.lgTile .lgTh{font-family:var(--head);font-size:15px;color:var(--text);margin-bottom:3px;}
.lgTile.lgTileGold .lgTh{color:var(--gold);}
.lgTile .lgTs{font-size:12.5px;color:var(--text2);line-height:1.45;}
.lgFound{display:flex;align-items:center;gap:12px;background:var(--bg2);border:1px solid rgba(46,204,113,.3);border-radius:12px;padding:12px 14px;}
.lgFound.lgFoundBad{border-color:rgba(224,69,69,.4);}
.lgAv{width:40px;height:40px;border-radius:11px;flex-shrink:0;background:linear-gradient(135deg,#3a2c1e,#2a2016);border:1px solid var(--border2);display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;color:var(--gold);font-size:16px;object-fit:cover;}
.lgFoundName{font-family:var(--head);font-size:14.5px;color:var(--text);}
.lgFoundId{font-size:11.5px;color:var(--text2);font-family:var(--mono);}
.lgOk{color:var(--green);font-size:12px;font-weight:700;white-space:nowrap;}
.lgNo{color:var(--enemy);font-size:12px;font-weight:700;white-space:nowrap;}
.lgErr{background:rgba(224,69,69,.09);border:1px solid rgba(224,69,69,.35);border-radius:11px;padding:12px 14px;font-size:13px;color:#ffb0b0;line-height:1.5;}
.lgHint{font-size:11.5px;color:var(--text3);margin-top:10px;line-height:1.5;}
.lgOutage{background:rgba(255,157,77,.08);border:1px solid rgba(255,157,77,.4);border-radius:12px;padding:15px 16px;margin-bottom:16px;}
.lgOutageH{font-family:var(--head);font-size:14px;font-weight:600;color:#ff9d4d;margin-bottom:5px;}
.lgRow{display:flex;gap:8px;margin-top:12px;}
.lgRow .lgInput{font-size:15px;padding:13px 14px;}
.lgPwErr{color:#ff7070;font-size:12.5px;margin-top:8px;}
.lgFoot{text-align:center;font-family:var(--head);font-size:9.5px;letter-spacing:.26em;color:#3e352a;text-transform:uppercase;margin-top:26px;}
@media (max-width:520px){.lgBody{padding:18px 18px 26px;}.lgWord{font-size:23px;}}
/* ══ BATTLE STRATEGY (design 4a) ══ */
.bs4app{max-width:1000px;margin:0 auto;border:1px solid rgba(201,165,92,.22);border-radius:20px;overflow:hidden;background:radial-gradient(900px 400px at 50% -5%,rgba(168,50,44,.12),transparent 60%),#150f0c;box-shadow:0 34px 90px rgba(0,0,0,.5);}
.bs4top{display:flex;justify-content:space-between;align-items:center;padding:16px 22px;border-bottom:1px solid var(--border);background:rgba(11,9,8,.6);flex-wrap:wrap;gap:14px;}
.bs4brand{display:flex;align-items:center;gap:12px;}
.bs4crest{position:relative;width:34px;height:39px;flex-shrink:0;}
.bs4crest .bs4num1057{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;font-size:9px;color:var(--gold);padding-top:3px;}
.bs4title{font-family:var(--head);font-size:16px;font-weight:700;letter-spacing:.03em;color:var(--text);}
.bs4sub{font-size:11px;color:var(--text3);}
.bs4clockrow{display:flex;align-items:center;gap:5px;justify-content:flex-end;}
.bs4clockrow .mono{font-family:var(--mono);font-size:20px;color:var(--gold);background:var(--bg4);border:1px solid var(--border2);border-radius:5px;padding:4px 9px;min-width:40px;text-align:center;}
.bs4clocklbl{font-size:9.5px;color:var(--text3);letter-spacing:.16em;text-align:right;margin-top:4px;}
.bs4tabs{display:flex;padding:0 22px;border-bottom:1px solid var(--border);background:rgba(11,9,8,.35);}
.bs4tab{padding:15px 4px;margin-right:28px;cursor:pointer;font-family:var(--head);font-size:15px;font-weight:700;letter-spacing:.03em;color:var(--text2);background:none;border:none;border-bottom:2.5px solid transparent;display:flex;align-items:center;gap:8px;transition:color .15s,text-shadow .15s;}
.bs4tab:hover{color:var(--text);}
.bs4tab .bs4n{font-family:var(--mono);font-size:11px;font-weight:700;background:var(--bg4);color:var(--text2);border:1px solid var(--border2);border-radius:5px;padding:2px 7px;transition:.15s;}
.bs4tab:hover .bs4n{border-color:var(--gold);color:var(--gold);}
.bs4tab.active{color:var(--gold);border-bottom-color:var(--gold);text-shadow:0 0 14px rgba(217,166,72,.45);}
.bs4tab.active .bs4n{background:var(--gold);color:#100c0a;border-color:var(--gold);box-shadow:0 0 10px rgba(217,166,72,.5);}
.bs4pane{padding:22px 22px 30px;}
.bs4hint{font-size:13px;color:var(--text3);margin-bottom:18px;display:flex;align-items:center;gap:8px;}
.bs4card{background:#16130f;border:1px solid var(--border);border-radius:14px;padding:18px;margin-bottom:16px;}
.bs4card h3{font-family:var(--head);font-size:15px;font-weight:600;color:var(--text);margin:0 0 4px 0;}
.bs4card .bs4desc{font-size:12.5px;color:var(--text3);margin-bottom:16px;}
.bs4grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:14px;}
.bs4lbl{font-size:10.5px;color:var(--text3);letter-spacing:.08em;text-transform:uppercase;margin-bottom:5px;}
.bs4row{display:flex;gap:9px;flex-wrap:wrap;align-items:flex-end;}
.bs4console{background:radial-gradient(400px 200px at 20% 0%,rgba(217,166,72,.1),transparent),#16130f;border:1.5px solid rgba(217,166,72,.3);border-radius:14px;padding:18px;margin-bottom:16px;}
.bs4console h3{color:var(--gold);}
.bs4converge{margin-top:16px;padding-top:14px;border-top:1px solid var(--border);display:flex;align-items:center;gap:12px;flex-wrap:wrap;}
.bs4zone{border-radius:11px;padding:15px;background:#1a140f;border:1px solid var(--border);}
.bs4zone .bs4zh{font-family:var(--head);font-size:12px;letter-spacing:.08em;margin-bottom:11px;color:var(--accent2);}
@media (max-width:700px){.bs4pane{padding:16px 14px 26px;}.bs4tabs{padding:0 14px;}.bs4top{padding:14px;}.bs4tab{margin-right:18px;}}
/* ══ MINISTER SPOTS (design 2a) ══ */
.ms2wrap{width:100%;margin:0 0 4px 0;}
.ms2head{padding:24px 22px 18px;border-bottom:1px solid rgba(201,165,92,.12);background:linear-gradient(180deg,rgba(168,50,44,.16),transparent);border-radius:16px 16px 0 0;}
.ms2id{display:flex;align-items:center;gap:12px;margin-bottom:16px;}
.ms2crest{position:relative;width:38px;height:44px;flex-shrink:0;}
.ms2crest .ms2n{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;font-size:10px;color:var(--gold);padding-top:3px;}
.ms2title{font-family:var(--head);font-size:18px;font-weight:700;color:var(--text);letter-spacing:.02em;}
.ms2who{font-size:11.5px;color:var(--text3);}
.ms2who b{color:var(--text2);}
.ms2dl{display:flex;align-items:center;gap:10px;background:rgba(217,166,72,.08);border:1px solid rgba(217,166,72,.25);border-radius:10px;padding:9px 13px;}
.ms2dl.closed{background:rgba(224,69,69,.08);border-color:rgba(224,69,69,.35);}
.ms2dl .ms2dlt{font-size:11px;color:var(--text2);}
.ms2dl .ms2dlv{font-family:var(--mono);font-size:15px;color:var(--gold);}
.ms2dl.closed .ms2dlv{color:var(--enemy);}
/* stepper — the .ms-step-tab buttons keep their IDs, msGoStep still toggles .active */
.ms2stepper{display:flex;align-items:flex-start;padding:16px 6px 6px;gap:0;}
.phase-tabs.ms2stepper{margin-bottom:14px;}
.ms2stepper .ms-step-tab{flex:1;display:flex;flex-direction:column;align-items:center;gap:5px;cursor:pointer;background:none;border:none;padding:0;position:relative;min-width:0;white-space:normal;letter-spacing:0;font-size:inherit;}
.ms2stepper .ms-step-tab.active,.ms2stepper .ms-step-tab:hover{background:none;border-top-color:transparent;color:inherit;}
.ms2stepper .ms-step-tab.active::after{display:none;content:none;}
.ms2stepper .ms-step-tab .ms2dot{width:26px;height:26px;flex-shrink:0;border-radius:50%;background:transparent;border:1.5px solid var(--border2);color:var(--text3);font-family:var(--head);font-weight:700;font-size:12px;display:flex;align-items:center;justify-content:center;transition:.18s;}
.ms2stepper .ms-step-tab .ms2lab{font-size:9.5px;font-weight:600;letter-spacing:.03em;color:var(--text3);text-align:center;line-height:1.25;}
.ms2stepper .ms-step-tab.active .ms2dot{background:var(--gold);border-color:var(--gold);color:#100c0a;}
.ms2stepper .ms-step-tab.active .ms2lab{color:var(--text);}
.ms2stepper .ms-step-tab.done .ms2dot{background:var(--green);border-color:var(--green);color:#100c0a;}
.ms2stepper .ms-step-tab.done .ms2lab{color:var(--text2);}
.ms2stepper .ms-step-tab .ms2bar{display:flex;align-items:center;width:100%;}
.ms2stepper .ms-step-tab .ms2line{flex:1;height:2px;background:rgba(201,165,92,.2);}
.ms2stepper .ms-step-tab:first-child .ms2line-l,.ms2stepper .ms-step-tab:last-child .ms2line-r{background:transparent;}
.ms2manage{margin-left:8px;flex:0 0 auto!important;}
@media (max-width:560px){.ms2head{padding:20px 16px 14px;}.ms2stepper{padding:14px 2px 4px;}.ms2stepper .ms-step-tab .ms2lab{font-size:8.5px;}}
/* ══ Alliance zones — full-width alliances, teams spread across, 2 leaders per row ══ */
.bs4ally{width:100%;flex:0 0 100%;margin-bottom:14px;}
.bs4teamgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(330px,1fr));gap:12px;align-items:start;}
/* Leader cards stay the same fixed width everywhere (turrets, teams, pool) and simply
   wrap — that's what keeps them uniform. Team zones just need room to fit two across. */
.bs-team-zone{align-content:start;}
.bs-team-zone .bs-leader-card{cursor:default;}
@media (max-width:640px){.bs4teamgrid{grid-template-columns:1fr;}}
.field{display:flex;flex-direction:column;}
.row{display:flex;gap:12px;flex-wrap:wrap;align-items:flex-end;margin-bottom:14px;}
.btn{font-family:var(--body);font-size:13px;font-weight:600;letter-spacing:.03em;padding:7px 16px;border-radius:6px;border:none;cursor:pointer;transition:all .15s;white-space:nowrap;}
.btn:active{transform:translateY(1px);}
.btn-primary{background:linear-gradient(180deg,#b8423a,#962b25);color:#fff;box-shadow:0 1px 6px rgba(150,43,37,.4);}.btn-primary:hover{background:linear-gradient(180deg,#c94e45,#a8322c);}
.btn-danger{background:rgba(220,50,50,.15);color:#e05555;border:1px solid rgba(220,50,50,.3);}.btn-danger:hover{background:rgba(220,50,50,.28);}
.btn-ghost{background:transparent;color:var(--text2);border:1px solid var(--border2);}.btn-ghost:hover{border-color:var(--accent);color:var(--accent2);}
.btn-gold{background:rgba(217,166,72,.15);color:var(--gold);border:1px solid rgba(217,166,72,.35);}.btn-gold:hover{background:rgba(217,166,72,.28);}
.btn-garrison{background:rgba(42,127,255,.15);color:#6ab0ff;border:1px solid rgba(42,127,255,.35);}.btn-garrison:hover{background:rgba(42,127,255,.28);}
.btn-attack{background:rgba(46,204,113,.12);color:#5ddb8a;border:1px solid rgba(46,204,113,.3);}.btn-attack:hover{background:rgba(46,204,113,.22);}
.btn-sm{padding:5px 11px;font-size:12px;}
.badge{display:inline-block;font-size:11px;font-weight:600;padding:2px 8px;border-radius:3px;letter-spacing:.05em;}
.badge-tg5{background:rgba(217,166,72,.18);color:var(--gold);border:1px solid rgba(217,166,72,.35);}
.badge-tg4{background:rgba(201,165,92,.18);color:#6ab0ff;border:1px solid rgba(201,165,92,.35);}
.badge-tg3{background:rgba(100,200,100,.12);color:#7dc87d;border:1px solid rgba(100,200,100,.25);}
table{width:100%;border-collapse:collapse;}
th{font-family:var(--head);font-size:11px;letter-spacing:.08em;color:var(--text3);text-transform:uppercase;padding:8px 10px;border-bottom:1px solid var(--border);text-align:left;}
td{padding:9px 10px;border-bottom:1px solid var(--border);font-size:13px;vertical-align:middle;}
tr:last-child td{border-bottom:none;}
tr:hover td{background:rgba(255,255,255,.02);}
.mono{font-family:var(--mono);}
.launch-time{font-family:var(--mono);font-size:18px;color:var(--gold);letter-spacing:.08em;}
.copy-line{background:var(--bg4);border:1px solid var(--border);border-radius:5px;padding:10px 14px;font-family:var(--mono);font-size:13px;color:var(--accent2);margin:4px 0;cursor:pointer;transition:background .15s;display:flex;justify-content:space-between;align-items:center;}
.copy-line:hover{background:rgba(217,166,72,.10);}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;margin-right:5px;}
.dot-free{background:var(--green);}
.dot-locked{background:var(--enemy);animation:blink 1.2s infinite;}
.dot-garrison{background:var(--gold);}
.dot-inflight{background:#a855f7;animation:blink 0.8s infinite;}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:16px;}
.grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;}
.stat-box{background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:14px 16px;}
.stat-val{font-family:var(--mono);font-size:26px;color:var(--accent2);}
.stat-lbl{font-size:11px;color:var(--text3);text-transform:uppercase;letter-spacing:.08em;margin-top:4px;}
.pool-row{display:flex;gap:10px;align-items:center;padding:8px 0;border-bottom:1px solid var(--border);flex-wrap:wrap;}
.pool-row:last-child{border-bottom:none;}
.pool-bar-wrap{flex:1;height:6px;background:var(--bg4);border-radius:99px;overflow:hidden;min-width:80px;}
.pool-bar{height:100%;border-radius:99px;}

/* ── SIMULATOR ── */
.sim-layout{display:grid;grid-template-columns:260px 1fr;gap:18px;}
.alliance-panel{display:flex;flex-direction:column;gap:12px;}
.ap-card{background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:14px;}
.ap-title{font-family:var(--head);font-size:13px;font-weight:700;letter-spacing:.07em;margin-bottom:10px;display:flex;align-items:center;gap:8px;}
.ap-title.garrison-col{color:#6ab0ff;}
.ap-title.attack-col{color:#5ddb8a;}
.ap-title.enemy-col{color:#ff7070;}
.leader-chip{display:flex;align-items:center;gap:7px;padding:7px 10px;border-radius:5px;background:var(--bg3);border:1px solid var(--border);margin-bottom:5px;cursor:pointer;transition:all .15s;user-select:none;}
.leader-chip:hover{border-color:var(--accent);}
.leader-chip.can-launch{border-color:rgba(46,204,113,.4);}
.leader-chip.can-launch:hover{background:rgba(46,204,113,.1);border-color:var(--green);}
.leader-chip.garrisoned{opacity:.5;cursor:not-allowed;border-color:rgba(217,166,72,.3);}
.leader-chip.in-flight{border-color:rgba(168,85,247,.5);background:rgba(168,85,247,.08);}
.leader-chip.disabled{opacity:.35;cursor:not-allowed;}
.chip-name{font-weight:600;font-size:13px;flex:1;}
.chip-march{font-family:var(--mono);font-size:11px;color:var(--text3);}
.chip-status{font-size:10px;font-family:var(--head);letter-spacing:.05em;font-weight:600;}
.chip-status.free{color:var(--green);}
.chip-status.garrisoned{color:var(--gold);}
.chip-status.in-flight{color:#a855f7;}

/* TIMELINE */
.timeline-area{display:flex;flex-direction:column;gap:4px;}
.tl-header{display:flex;padding-left:0;margin-bottom:4px;}
.tl-tick{font-family:var(--mono);font-size:10px;color:var(--text3);flex:1;text-align:left;}
.tl-row{display:flex;align-items:center;gap:8px;margin-bottom:3px;}
.tl-label{font-family:var(--head);font-size:11px;font-weight:600;letter-spacing:.05em;color:var(--text2);width:56px;text-align:right;flex-shrink:0;}
.tl-track{flex:1;height:24px;background:var(--bg4);border-radius:4px;position:relative;overflow:visible;border:1px solid var(--border);}
.tl-seg{position:absolute;top:0;height:100%;display:flex;align-items:center;justify-content:center;font-size:10px;font-family:var(--head);font-weight:600;letter-spacing:.04em;border-radius:3px;overflow:hidden;white-space:nowrap;}
.tl-seg.garrison-seg{background:rgba(42,127,255,.4);border:1px solid rgba(42,127,255,.65);color:#9ec8ff;}
.tl-seg.attack-seg{background:rgba(46,204,113,.3);border:1px solid rgba(46,204,113,.6);color:#7de8a8;}
.tl-seg.enemy-seg{background:rgba(224,58,58,.38);border:1px solid rgba(224,58,58,.65);color:#ffaaaa;}
.tl-seg.inflight-seg{background:rgba(168,85,247,.25);border:1px dashed rgba(168,85,247,.6);color:#d8b4fe;}
.tl-marker{position:absolute;top:-6px;width:2px;height:36px;background:rgba(255,255,255,.15);pointer-events:none;}

.occ-row{display:flex;gap:16px;flex-wrap:wrap;margin-top:12px;}
.occ-box{background:var(--bg4);border-radius:6px;padding:10px 14px;min-width:110px;}
.occ-lbl{font-size:10px;color:var(--text3);text-transform:uppercase;letter-spacing:.07em;margin-bottom:3px;}
.occ-val{font-family:var(--mono);font-size:18px;}
.occ-val.garrison-col{color:#6ab0ff;}
.occ-val.attack-col{color:#5ddb8a;}
.occ-val.enemy-col{color:#ff7070;}

.win-banner{display:none;font-family:var(--head);font-size:17px;font-weight:700;letter-spacing:.07em;padding:11px 18px;border-radius:7px;margin-top:12px;text-align:center;}
.win-banner.win{background:rgba(42,127,255,.18);color:var(--accent2);border:1px solid rgba(42,127,255,.4);}
.win-banner.lose{background:rgba(224,58,58,.18);color:#ff7070;border:1px solid rgba(224,58,58,.4);}

.sim-log{max-height:150px;overflow-y:auto;font-family:var(--mono);font-size:11px;color:var(--text2);line-height:2;}
.sim-info{font-size:13px;color:var(--text2);margin-bottom:12px;line-height:1.7;}

.enemy-btns{display:flex;gap:8px;flex-wrap:wrap;margin-top:6px;}
.enemy-btn{font-family:var(--head);font-size:13px;font-weight:600;padding:9px 16px;border-radius:6px;border:2px solid rgba(224,58,58,.5);color:#ff7070;background:rgba(224,58,58,.1);cursor:pointer;letter-spacing:.05em;transition:all .18s;}
.enemy-btn:hover{background:rgba(224,58,58,.22);}

.team-mgmt{margin-bottom:18px;}
.team-row{display:flex;align-items:center;gap:8px;padding:6px 0;border-bottom:1px solid var(--border);}
.team-row:last-child{border-bottom:none;}

#toast{position:fixed;bottom:24px;right:24px;background:var(--accent);color:#fff;font-family:var(--head);font-size:14px;font-weight:600;letter-spacing:.06em;padding:10px 20px;border-radius:6px;opacity:0;transition:opacity .3s;pointer-events:none;z-index:9999;}
#toast.show{opacity:1;}
.drop-zone.drag-over{border-color:var(--accent)!important;background:rgba(201,165,92,.06);}
.team-mgmt:active{cursor:grabbing;}

/* TURRETS */
.turret-card{background:var(--bg4);border:1.5px solid var(--border);border-radius:8px;padding:12px 14px;text-align:center;transition:border-color .2s;}
.turret-card.ours{border-color:rgba(42,127,255,.6);background:rgba(42,127,255,.08);}
.turret-card.enemy{border-color:rgba(224,58,58,.5);background:rgba(224,58,58,.07);}
.turret-title{font-family:var(--head);font-size:13px;font-weight:700;letter-spacing:.06em;margin-bottom:8px;color:var(--text2);}
.turret-status{font-size:11px;font-family:var(--head);font-weight:600;letter-spacing:.06em;margin-bottom:8px;}
.turret-status.ours{color:#6ab0ff;}
.turret-status.enemy{color:#ff7070;}
.turret-status.empty{color:var(--text3);}
.turret-select{width:100%;font-size:12px;margin-bottom:8px;}
.turret-btns{display:flex;gap:5px;justify-content:center;}

/* PET BUFFS */
.pet-card{background:var(--bg4);border:1.5px solid var(--border);border-radius:8px;padding:12px 14px;min-width:140px;flex:1;max-width:180px;transition:border-color .2s;}
.pet-card.active{border-color:rgba(168,85,247,.5);background:rgba(168,85,247,.07);}
.pet-card.expiring{border-color:rgba(217,166,72,.6);background:rgba(217,166,72,.06);animation:pulse-gold .8s infinite;}
.pet-card.expired{border-color:rgba(224,58,58,.4);background:rgba(224,58,58,.05);}
@keyframes pulse-gold{0%,100%{border-color:rgba(217,166,72,.6)}50%{border-color:rgba(217,166,72,.2)}}
.pet-name{font-weight:600;font-size:13px;margin-bottom:3px;}
.pet-tier{font-size:11px;color:var(--text3);margin-bottom:8px;}
.pet-timer{font-family:var(--mono);font-size:18px;font-weight:600;margin-bottom:8px;min-height:24px;}
.pet-timer.active{color:#c084fc;}
.pet-timer.expiring{color:var(--gold);}
.pet-timer.expired{color:var(--enemy);}
.pet-timer.idle{color:var(--text3);}
.pet-toggle{width:100%;font-family:var(--head);font-size:12px;font-weight:600;letter-spacing:.05em;padding:6px;border-radius:4px;border:none;cursor:pointer;transition:all .15s;}
.pet-toggle.on{background:rgba(168,85,247,.25);color:#c084fc;}
.pet-toggle.off{background:var(--bg3);color:var(--text3);border:1px solid var(--border);}

/* BATTLE STRATEGY */
.bs-slot{background:var(--bg4);border:2px dashed var(--border);border-radius:8px;padding:10px;min-height:90px;transition:all .15s;}
.bs-slot.drag-over{border-color:var(--accent);background:rgba(201,165,92,.08);border-style:solid;}
.bs-slot-label{font-family:var(--head);font-size:12px;font-weight:700;letter-spacing:.06em;color:var(--text2);margin-bottom:8px;text-align:center;}
.bs-team-zone{min-height:120px;border:2px dashed var(--border);border-radius:8px;padding:10px;display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px;transition:all .15s;}
.bs-team-zone.drag-over{border-color:var(--accent);background:rgba(201,165,92,.06);border-style:solid;}
.bs-team-header{font-family:var(--head);font-size:13px;font-weight:700;letter-spacing:.05em;color:var(--text2);margin-bottom:6px;}
.bs-leader-card{background:var(--bg3);border:1.5px solid var(--border);border-radius:7px;padding:8px 10px;cursor:grab;width:140px;transition:border-color .15s,opacity .15s;user-select:none;}
.bs-leader-card:hover{border-color:var(--accent2);}
.bs-leader-card.dragging{opacity:.35;}
.bs-leader-name{font-weight:600;font-size:13px;margin-bottom:2px;}
.bs-leader-meta{font-size:11px;color:var(--text3);margin-bottom:6px;}
.bs-pet-bar{height:6px;border-radius:99px;overflow:hidden;background:var(--bg2);}
.bs-pet-bar-fill{height:100%;border-radius:99px;transition:background .2s;}
.bs-pet-bar-fill.on{background:#a855f7;}
.bs-pet-bar-fill.warn{background:var(--gold);}
.bs-pet-bar-fill.off{background:var(--enemy);}
.bs-pet-label{font-size:10px;text-align:center;margin-top:3px;letter-spacing:.04em;font-family:var(--head);font-weight:600;}
.bs-pet-label.on{color:#c084fc;}
.bs-pet-label.warn{color:var(--gold);}
.bs-pet-label.off{color:#ff7070;}
.team-dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;vertical-align:middle;}
.team-dot.free{background:var(--green);}
.team-dot.rallying{background:#ff5555;box-shadow:0 0 6px rgba(255,85,85,.7);}
.bs-modal-overlay{position:fixed;inset:0;background:rgba(0,0,0,.6);z-index:9998;display:flex;align-items:center;justify-content:center;padding:20px;}
.bs-modal{background:var(--bg2);border:1px solid var(--border2);border-radius:12px;max-width:380px;width:100%;max-height:80vh;display:flex;flex-direction:column;overflow:hidden;}
/* Multi-team rally: swapped into the Final Calculation card, capped so the card
   keeps roughly its normal footprint and scrolls internally instead of growing. */
.bsMultiBody{max-height:430px;overflow-y:auto;}
.bsMultiHead{display:flex;align-items:center;gap:10px;margin-bottom:12px;}
.bsMultiRow.me{background:rgba(217,166,72,.12);border-radius:5px;padding:4px 7px;margin:2px -7px;}
.bsMultiDelay{display:inline-flex;align-items:center;gap:2px;margin-left:8px;font-weight:400;}
.bsMultiDelay button{background:var(--bg3);border:1px solid var(--border2);color:var(--text2);border-radius:4px;width:20px;height:20px;line-height:1;cursor:pointer;font-size:13px;padding:0;}
.bsMultiDelay button:hover{border-color:var(--gold);color:var(--gold);}
.bsMultiDelay > span{font-family:var(--mono);font-size:11px;color:var(--text3);min-width:48px;text-align:center;}
.bsMultiDelay > span.on{color:var(--gold);font-weight:600;}
/* Minister Spots - per-spot timing overrides */
.msSpotTbl{width:100%;border-collapse:collapse;font-size:12.5px;}
.msSpotTbl th{text-align:left;font-size:11px;color:var(--text3);font-weight:600;padding:0 8px 6px 0;white-space:nowrap;}
.msSpotTbl td{padding:7px 8px 7px 0;vertical-align:top;border-top:1px solid var(--border);}
.msSpotTbl input[type=datetime-local]{width:195px;font-size:12px;}
.msSpotName{font-weight:600;color:var(--text);white-space:nowrap;}
.msSpotDef{font-size:10.5px;color:var(--text3);margin-top:3px;}
.msSpotOv{font-size:10.5px;color:#ff9d4d;margin-top:3px;font-weight:600;}
.bsMultiPick{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:12px;}
.bsMultiChip{display:flex;align-items:center;gap:7px;background:var(--bg3);border:1.5px solid var(--border2);border-radius:20px;padding:6px 13px;cursor:pointer;font-size:13px;color:var(--text2);user-select:none;transition:.12s;}
.bsMultiChip:hover{border-color:var(--gold);}
.bsMultiChip.on{background:rgba(217,166,72,.16);border-color:var(--gold);color:var(--text);font-weight:600;}
.bsMultiGrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:12px;}
.bsMultiTeam{background:var(--bg4);border:1px solid var(--border);border-radius:9px;padding:12px 14px;}
.bsMultiTeamH{display:flex;align-items:center;gap:7px;font-weight:700;font-size:13px;margin-bottom:9px;}
.bsMultiRow{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:4px 0;font-size:13px;border-bottom:1px solid rgba(255,255,255,.04);}
.bsMultiRow:last-child{border-bottom:none;}
.bsMultiLand{background:rgba(217,166,72,.1);border:1px solid rgba(217,166,72,.35);border-radius:8px;padding:10px 14px;margin-bottom:12px;font-size:13px;color:var(--text);}
.bs-modal-head{display:flex;align-items:center;gap:10px;padding:14px 16px;border-bottom:1px solid var(--border);}
.bs-modal-list{overflow-y:auto;padding:8px;}
.bs-add-row{display:flex;align-items:center;gap:8px;padding:9px 11px;border-radius:7px;border:1px solid var(--border);background:var(--bg3);margin-bottom:6px;cursor:pointer;}
.bs-add-row:hover{border-color:var(--accent);}
.bs-add-row.here{opacity:.55;cursor:default;}
.bs-add-row.here:hover{border-color:var(--border);}
.ally-pill{font-size:10px;padding:2px 9px;border-radius:10px;cursor:pointer;border:1px solid var(--border);color:var(--text3);background:var(--bg2);user-select:none;}
.ally-pill.garrison.active{background:rgba(42,127,255,.2);color:#6ab0ff;border-color:rgba(42,127,255,.5);}
.ally-pill.attack.active{background:rgba(46,204,113,.2);color:#5ddb8a;border-color:rgba(46,204,113,.5);}
.bs-layout{display:flex;align-items:flex-start;}
.bs-sidebar{width:290px;flex-shrink:0;background:var(--bg2);border:1px solid var(--border);border-radius:12px;position:sticky;top:90px;max-height:calc(100vh - 110px);overflow-y:auto;margin-right:16px;}
.bs-sidebar .side-brand{padding:14px 16px;border-bottom:1px solid var(--border);}
.bs-main{flex:1;min-width:0;}
@media(max-width:900px){.bs-layout{flex-direction:column;}.bs-sidebar{width:100%;position:static;max-height:none;margin-right:0;margin-bottom:16px;}}
.bs-sidebar .side-sec{padding:14px 16px;border-bottom:1px solid var(--border);}
.bs-sidebar .side-sec h3{font-family:var(--head);font-weight:700;letter-spacing:.05em;text-transform:uppercase;font-size:15px;color:var(--accent2);margin:0 0 10px;display:flex;align-items:center;gap:7px;}

/* MINISTER SPOTS */
.ms-slot-btn{font-family:var(--mono);font-size:11px;padding:8px 4px;border-radius:5px;border:1px solid var(--border2);background:var(--bg4);color:var(--text2);cursor:pointer;transition:all .15s;text-align:center;}
.ms-slot-btn:hover{border-color:var(--accent);}
.ms-slot-btn.selected{background:rgba(201,165,92,.25);color:var(--accent2);border-color:var(--accent);font-weight:600;}
.ms-slot-btn.taken{background:rgba(224,58,58,.12);color:#ff8080;border-color:rgba(224,58,58,.3);cursor:not-allowed;opacity:.6;}
.ms-verify-field{background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:12px 14px;}
.ms-verify-field label{margin-bottom:6px;font-size:15px;font-weight:700;color:var(--gold);letter-spacing:.01em;}
.ms-slider-row{margin-bottom:18px;}
.ms-slider-row input[type=range]{width:100%;margin:8px 0;accent-color:var(--accent);}
.ms-rank-row{display:flex;align-items:center;gap:10px;padding:8px 10px;border-bottom:1px solid var(--border);font-size:13px;}
.ms-rank-row:last-child{border-bottom:none;}
.ms-rank-num{font-family:var(--mono);width:32px;color:var(--text3);}
.ms-rank-row.winner{background:rgba(46,204,113,.06);}
.ms-rank-row.rejected{background:rgba(224,58,58,.05);opacity:.7;}
.phase-tabs{display:flex;flex-wrap:wrap;gap:6px;}
.phase-tabs .tab{border:1px solid var(--border);border-radius:6px;padding:8px 14px;}
.phase-tabs .tab.active{background:rgba(201,165,92,.12);}

@media(max-width:900px){.sim-layout{grid-template-columns:1fr;}.page{padding:14px 12px;}.grid2,.grid3{grid-template-columns:1fr;}#msSlotGrid{grid-template-columns:repeat(4,1fr)!important;}#msVerifyGrid{grid-template-columns:1fr!important;}.nav{padding:0 10px;}.nav-logo{margin-right:14px;font-size:16px;}.tab{padding:14px 12px;font-size:13px;}#syncStatus{margin-right:8px;font-size:10px!important;}.utc-clock{font-size:13px!important;}.phase-tabs .tab{padding:7px 10px;font-size:12px;}.landing-grid{grid-template-columns:1fr!important;}#bsTurretGrid{grid-template-columns:repeat(2,1fr)!important;}#page-strategy{padding-bottom:74px!important;}}
@media(max-width:480px){#bsTurretGrid{grid-template-columns:1fr!important;}}
#bsStickyBar{position:fixed;left:0;right:0;bottom:0;z-index:60;background:var(--bg4);border-top:1px solid var(--border2);padding:10px 14px;align-items:center;gap:10px;box-shadow:0 -4px 14px rgba(0,0,0,.35)}
.bs-launch-soon{animation:bsPulse 1s infinite}
@keyframes bsPulse{0%,100%{background:transparent}50%{background:rgba(255,80,80,.16)}}
.bs-launch-go{background:rgba(60,200,120,.12);border-radius:4px}

.mono{font-family:var(--mono)}
.scoutChipBtn{background:var(--bg3);border:1px solid var(--border);border-radius:14px;color:var(--text2);font-family:var(--mono);font-size:12px;padding:4px 12px;cursor:pointer}
.scoutChipBtn:hover{border-color:var(--gold);color:var(--text)}
.scoutHead{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:16px;border-color:var(--enemy)!important}
.scoutHeadL{display:flex;align-items:center;gap:14px}
.scoutShield{width:52px;height:60px;flex-shrink:0;display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;font-size:15px;color:var(--gold);background:linear-gradient(180deg,#3a2c1e,#241a10);border:2px solid var(--gold);border-radius:8px 8px 22px 22px}
.scoutKName{font-family:var(--head);font-size:22px;font-weight:700}
.scoutChip{display:inline-block;font-size:11px;color:var(--text2);border:1px solid var(--border);border-radius:5px;padding:2px 8px;margin-top:6px}
.scoutChip.warn{color:#e0a05e;border-color:rgba(224,140,60,.4)}
.scoutThreat{text-align:center}
.scoutThreatL{font-family:var(--head);font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:var(--text3)}
.scoutVerdict{font-family:var(--head);font-size:34px;font-weight:700;line-height:1.05;letter-spacing:.02em}
.scoutGap{font-family:var(--mono);font-size:22px;font-weight:600;margin-top:2px}
.scoutGapSub{font-size:11px;color:var(--text3);margin-top:2px;line-height:1.4}
.scoutGrades{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:14px}
.scoutGrade{text-align:center;background:rgba(46,204,113,.06);border:1px solid rgba(46,204,113,.2);border-radius:8px;padding:9px}
.scoutGradeL{font-family:var(--head);font-size:10px;letter-spacing:.05em;color:var(--text3)}
.scoutGradeV{font-family:var(--head);font-size:20px;font-weight:700;color:var(--green)}
.scoutCall{display:flex;gap:10px;align-items:flex-start;background:rgba(0,0,0,.25);border:1px solid var(--border);border-radius:8px;padding:11px 14px;font-size:13px;color:var(--text);line-height:1.5}
.scoutCallTag{font-family:var(--head);font-size:10px;font-weight:700;letter-spacing:.06em;color:var(--gold);border:1px solid var(--border2);border-radius:4px;padding:2px 7px;flex-shrink:0;margin-top:1px}
.scoutRally{display:grid;grid-template-columns:1fr 40px 1fr;align-items:center;gap:8px;margin-bottom:6px}
.scoutRallyCell{text-align:center;padding:12px;border-radius:8px}
.scoutRallyCell.enemy{background:rgba(224,69,69,.07);border:1px solid rgba(224,69,69,.25)}
.scoutRallyCell.ours{background:rgba(46,204,113,.07);border:1px solid rgba(46,204,113,.25)}
.scoutRallyN{font-family:var(--mono);font-size:32px;font-weight:600}
.scoutRallyCell.enemy .scoutRallyN{color:var(--enemy)}
.scoutRallyCell.ours .scoutRallyN{color:var(--green)}
.scoutRallyL{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3)}
.scoutVs{text-align:center;font-family:var(--head);font-size:12px;color:var(--text3)}
.scoutTgRow{display:grid;grid-template-columns:56px 1fr 34px;align-items:center;gap:10px;padding:4px 0}
.scoutTgL{font-family:var(--head);font-size:13px;font-weight:600;color:var(--gold)}
.scoutTgBar{height:15px;background:var(--bg2);border-radius:4px;overflow:hidden}
.scoutTgFill{height:100%;background:linear-gradient(90deg,#e0885e,#c85a3a);opacity:.9}
.scoutTgN{font-family:var(--mono);font-size:13px;font-weight:600;text-align:right}
.scoutKvkStats{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:12px}
.scoutStat{text-align:center;background:var(--bg3);border-radius:8px;padding:11px}
.scoutStatV{font-family:var(--mono);font-size:22px;font-weight:600}
.scoutStatL{font-family:var(--head);font-size:10px;text-transform:uppercase;letter-spacing:.04em;color:var(--text3);margin-top:2px}
.scoutKing{font-size:12.5px;color:var(--text2);margin-bottom:10px}
.scoutSov{font-family:var(--head);font-size:10px;font-weight:600;color:var(--gold);background:rgba(217,166,72,.12);border:1px solid rgba(217,166,72,.35);border-radius:5px;padding:2px 8px}
.scoutMatchups{border:1px solid var(--border);border-radius:8px;overflow:hidden}
.scoutMatchup{display:grid;grid-template-columns:1fr 40px 60px 1.2fr;align-items:center;gap:8px;padding:8px 12px;border-bottom:1px solid var(--border);font-size:12px}
.scoutMatchup:last-child{border-bottom:none}
.scoutAiRow{display:flex;gap:12px;align-items:center;flex-wrap:wrap}
.scoutBrief{font-size:13.5px;line-height:1.62;color:var(--text)}
.scoutH2HTop{display:grid;grid-template-columns:1fr 54px 1fr;background:rgba(0,0,0,.25);border-radius:8px;margin-bottom:8px}
.scoutH2HSide{padding:12px 14px}.scoutH2HSide.r{text-align:right}
.scoutH2HK{font-family:var(--head);font-size:15px;font-weight:700}
.scoutH2HK.enemy{color:#ff9a9a}.scoutH2HK.ours{color:#8fd6a8}
.scoutH2HVs{display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;color:var(--gold)}
.scoutH2HRow{display:grid;grid-template-columns:1fr 130px 1fr;align-items:center;border-bottom:1px solid var(--border)}
.scoutH2HRow:last-child{border-bottom:none}
.scoutH2HNum{font-family:var(--mono);font-size:14px;font-weight:600;padding:10px 14px}.scoutH2HNum.r{text-align:right}
.scoutH2HM{text-align:center;font-family:var(--head);font-size:10px;text-transform:uppercase;color:var(--text3)}
.scoutTblWrap{overflow-x:auto;border:1px solid var(--border);border-radius:8px}
.scoutTbl{width:100%;border-collapse:collapse;min-width:520px}
.scoutTbl th{font-family:var(--head);font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:var(--text3);text-align:left;padding:9px 12px;border-bottom:1px solid var(--border);background:rgba(0,0,0,.2);white-space:nowrap}
.scoutTbl th.num{text-align:right}
.scoutTbl td{padding:8px 12px;border-bottom:1px solid var(--border);font-size:13px;white-space:nowrap}
.scoutTbl td.num{text-align:right}
.scoutTbl tbody tr:last-child td{border-bottom:none}
.scoutTbl tbody tr:hover td{background:rgba(217,166,72,.03)}
.scoutTbl td.top,.scoutTbl .mono.top{color:var(--gold);font-weight:600}
.scoutName{font-family:var(--head);font-size:13px;font-weight:600}
.scoutAlly{font-family:var(--mono);font-size:10px;font-weight:600;padding:2px 6px;border-radius:3px;border:1px solid var(--border);background:var(--bg4);color:var(--text2)}
.scoutAlly.top{border-color:var(--gold);color:var(--gold)}
.scoutRatio{font-family:var(--mono);font-size:11.5px;font-weight:600;padding:2px 8px;border-radius:4px}
.scoutRatio.over{background:rgba(224,69,69,.12);color:#ff8080}
.scoutRatio.under{background:rgba(46,204,113,.12);color:#5fd48a}
.scoutBoardSel{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
.scoutBoardBtn{font-family:var(--head);font-size:11.5px;font-weight:600;padding:6px 11px;border-radius:6px;cursor:pointer;border:1px solid var(--border);background:var(--bg3);color:var(--text2)}
.scoutBoardBtn:hover{border-color:var(--gold);color:var(--text)}
.scoutBoardBtn.on{background:linear-gradient(180deg,rgba(168,50,44,.35),rgba(168,50,44,.12));color:var(--gold);border-color:var(--gold)}
@media(max-width:560px){.scoutGrades{grid-template-columns:repeat(2,1fr)}.scoutHead{flex-direction:column;align-items:stretch;text-align:center}.scoutHeadL{justify-content:center}}

</style>
<script>
// DragDropTouch polyfill — enables HTML5 drag-and-drop on iOS and Android
// Adapted from Bernardo Castilho's drag-drop-touch (MIT licence)
(function(){if(typeof document==='undefined')return;var _dragSource=null,_lastTarget=null,_img=null,_ptDown=null,_lastDT=null,_isDragging=false;
function _reset(){_isDragging=false;_dragSource=null;_lastTarget=null;if(_img){_img.parentNode&&_img.parentNode.removeChild(_img);_img=null;}}
function _dispatchEvt(el,type,touch){var e=document.createEvent('Event');e.initEvent(type,true,true);if(touch){e.clientX=touch.clientX;e.clientY=touch.clientY;}e.dataTransfer={data:{},setData:function(k,v){this.data[k]=v;},getData:function(k){return this.data[k];},effectAllowed:'all',dropEffect:'move',setDragImage:function(img){if(_img&&_img.parentNode)_img.parentNode.removeChild(_img);_img=img.cloneNode(true);_img.style.cssText='position:fixed;left:-9999px;top:-9999px;pointer-events:none;opacity:0.7;z-index:99999;';document.body.appendChild(_img);}};el.dispatchEvent(e);return e;}
function _closestDrop(el){while(el){if(el.getAttribute&&el.getAttribute('ondragover'))return el;el=el.parentNode;}return null;}
document.addEventListener('touchstart',function(e){
  var el=e.target;while(el&&!el.draggable)el=el.parentNode;
  if(!el)return;
  _dragSource=el;_ptDown={x:e.touches[0].clientX,y:e.touches[0].clientY};_isDragging=false;
  _lastDT=new Date();
},true);
document.addEventListener('touchmove',function(e){
  if(!_dragSource)return;
  var t=e.touches[0];
  if(!_isDragging){var dx=t.clientX-_ptDown.x,dy=t.clientY-_ptDown.y;if(Math.sqrt(dx*dx+dy*dy)<10)return;_isDragging=true;_dispatchEvt(_dragSource,'dragstart',t);}
  e.preventDefault();
  var drop=_closestDrop(document.elementFromPoint(t.clientX,t.clientY));
  if(drop!==_lastTarget){if(_lastTarget)_dispatchEvt(_lastTarget,'dragleave',t);_lastTarget=drop;if(drop)_dispatchEvt(drop,'dragover',t);}
  if(_img){_img.style.left=(t.clientX+10)+'px';_img.style.top=(t.clientY+10)+'px';}
  // auto-scroll
  var m=80,sp=12,h=window.innerHeight;
  if(t.clientY<m)window.scrollBy(0,-sp);else if(t.clientY>h-m)window.scrollBy(0,sp);
},true);
document.addEventListener('touchend',function(e){
  if(!_isDragging){_reset();return;}
  var t=e.changedTouches[0];
  var drop=_closestDrop(document.elementFromPoint(t.clientX,t.clientY));
  if(drop)_dispatchEvt(drop,'drop',t);
  _dispatchEvt(_dragSource,'dragend',t);
  _reset();
},true);
})();
</script>
</head>
<body>
<!-- LANDING PAGE — Entry design 1B -->
<div id="page-landing" style="min-height:100vh;display:flex;align-items:flex-start;justify-content:center;background:var(--bg);padding:28px 16px 60px">
  <div class="lgWrap">

    <!-- Banner -->
    <div class="lgBanner">
      <div class="lgCrest">
        <svg width="56" height="64" viewBox="0 0 60 68" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><path d="M30 2 L56 11 V35 C56 51 44 61 30 66 C16 61 4 51 4 35 V11 Z" fill="rgba(217,166,72,.1)" stroke="#d9a648" stroke-width="2.4"/></svg>
        <div class="lgNum">1057</div>
      </div>
      <div class="lgKicker">WELCOME TO</div>
      <div class="lgWord">KINGDOM <span>1057</span></div>
      <div class="lgTag">&#10022; The greatest kingdom of all time &#10022;</div>
    </div>

    <div class="lgBody">
      <div id="lg2Card" class="lgFound" style="display:none;margin-bottom:14px"></div>

      <div id="lg2Id">
        <div class="lgQ">Your Player ID</div>
        <input type="text" id="lg2Pid" class="lgInput" inputmode="numeric" autocomplete="off" placeholder="e.g. 158134757" onkeydown="if(event.key==='Enter')lg2Look()">
        <button class="lgPri" id="lg2LookBtn" onclick="lg2Look()">Continue</button>
        <div id="lg2Msg" class="lgPwErr" style="margin-top:8px"></div>
        <div class="lgHint">Find it in-game: tap your profile picture (top left). The number under your name is your Player ID.</div>
      </div>

      <div id="lg2Member" style="display:none">
        <button class="lgPri" onclick="lg2EnterMember()">Enter as member</button>
        <div class="lgHint" style="text-align:center">Found in the Kingdom 1057 roster.</div>
      </div>

      <div id="lg2Pin" style="display:none;text-align:center">
        <div class="lgQ" id="lg2PinTitle">Enter your PIN</div>
        <div class="lgHint" id="lg2PinHint" style="margin-top:0"></div>
        <div id="lg2Dots" class="lg2Dots"></div>
        <div id="lg2Pad" class="lg2Pad">
          <button data-k="1">1</button><button data-k="2">2</button><button data-k="3">3</button>
          <button data-k="4">4</button><button data-k="5">5</button><button data-k="6">6</button>
          <button data-k="7">7</button><button data-k="8">8</button><button data-k="9">9</button>
          <span></span><button data-k="0">0</button><button data-k="del" aria-label="Delete">&#9003;</button>
        </div>
        <button class="lgLnk" id="lg2ForgotBtn" style="margin-top:12px;color:var(--accent2)" onclick="lg2Forgot()">Forgot PIN?</button>
      </div>

      <div id="lg2Unknown" style="display:none">
        <div class="lgErr"><b>ID not in our roster.</b> We could not find <span id="lg2UnknownId" class="mono"></span> in Kingdom 1057. New in the kingdom? Ask an admin to add you, then try again.</div>
        <button class="lgPri" onclick="lg2Reset()">Try another ID</button>
      </div>

      <div id="lg2Forgot" style="display:none">
        <div class="lgGuide"><b style="color:var(--gold)">Reset request sent.</b><div style="font-size:13px;color:var(--text2);margin-top:6px;line-height:1.5">The admin will clear your PIN. Next time you log in you choose a new one. Nobody can see your PIN, not even the admin.</div></div>
        <button class="lgPri" onclick="lg2Reset()">Back</button>
      </div>

      <div id="lg2Locked" style="display:none">
        <div class="lgErr" id="lg2LockedMsg">Too many wrong PINs.</div>
        <button class="lgPri" onclick="lg2Reset()">Back</button>
      </div>

      <div class="lgFoot">&#10022; Kingdom 1057 doesn't lose &#10022;</div>

    </div>
  </div>
</div>

<div id="stickyTop" style="position:sticky;top:0;z-index:100">
<!-- USER BAR — shown after login -->
<div id="userBar" style="display:none;background:var(--bg3);border-bottom:1px solid var(--border);padding:6px 16px;align-items:center;gap:10px;font-size:13px">
  <img id="userBarAvatar" src="" style="width:28px;height:28px;border-radius:50%;border:1px solid var(--border2);display:none">
  <div style="display:flex;flex-direction:column;gap:1px">
    <span id="userBarName" style="font-weight:600;color:var(--text);line-height:1.2"></span>
    <span id="userBarPlayerId" style="font-size:10px;color:var(--text3);font-family:monospace"></span>
  </div>
  <span id="userBarKingdom" style="color:var(--text3);font-size:11px"></span>
  <span id="userBarRole" style="font-size:11px;padding:2px 8px;border-radius:10px;background:rgba(201,165,92,.15);color:var(--accent2);margin-left:4px"></span>
  <span style="flex:1"></span>
  <span id="syncStatus" style="font-size:11px;color:var(--text3);margin-right:8px"></span>
  <button class="btn btn-ghost btn-sm" onclick="logOut()" style="font-size:11px;padding:3px 10px;opacity:.8">Sign Out</button>
</div>

<nav class="nav" id="mainNav" style="display:none">
  <div class="nav-logo" role="button" tabindex="0" aria-label="Home" title="Home" onclick="showPage('home')"><svg width="26" height="30" viewBox="0 0 60 68" xmlns="http://www.w3.org/2000/svg" style="flex-shrink:0" aria-hidden="true"><path d="M14 12 L20 4 L30 10 L40 4 L46 12 Z" fill="#d9a648"/><path d="M8 16 H52 V38 C52 52 42 60 30 66 C18 60 8 52 8 38 Z" fill="#7e1f26" stroke="#d9a648" stroke-width="3"/><path d="M14 34 L30 24 L46 34 V42 L30 32 L14 42 Z" fill="#d9a648" opacity="0.92"/></svg>KINGDOM<span>1057</span></div>
  <span class="navGroup">WAR</span>
  <div class="tab active" onclick="showPage('strategy')">Strategy</div>
  <div class="tab" onclick="showPage('minister')">Ministers</div>
  <div class="tab" id="tabScout" onclick="showPage('scout')" style="display:none">Enemy Scout</div>
  <span class="navSep" aria-hidden="true"></span><span class="navGroup">KINGDOM</span>
  <div class="tab" id="tabKingdom" onclick="showPage('kingdom')" style="display:none">Kingdom</div>
  <div class="tab" id="tabLookup" onclick="showPage('lookup')" style="display:none">Lookup</div>
  <div class="tab" id="tabAttendance" onclick="showPage('attendance')" style="display:none">Attendance</div>
  <span class="navSep" id="navSepAdmin" aria-hidden="true" style="display:none"></span>
  <div class="tab" id="tabAdmin" onclick="showPage('admin')" style="display:none">Admin</div>
  <div id="syncStatusNav" style="font-family:var(--head);font-size:11px;font-weight:600;letter-spacing:.04em;margin-right:14px;margin-left:auto;color:var(--text3);white-space:nowrap;flex-shrink:0"></div>
  <div id="kvkTimer" style="flex-shrink:0;display:flex;align-items:center;gap:6px;margin-left:auto;font-family:var(--head);font-size:12px;font-weight:600;letter-spacing:.04em;background:var(--bg3);border:1px solid var(--border);border-radius:16px;padding:4px 12px;margin-right:12px;white-space:nowrap"><span id="kvkLabel" style="color:var(--text3)">⚔️ Next KvK</span><span id="kvkCountdown" style="color:#6ab0ff;font-family:var(--mono)">—</span></div>
  <div class="utc-clock" id="utcClock" style="flex-shrink:0;margin-left:0">00:00:00</div>
  <div class="navMe" id="navMe"><div class="navAv" id="navAv">?</div><div><div class="navMeN" id="navMeN"></div><div class="navMeR" id="navMeR"></div></div><button class="navOut" onclick="logOut()" aria-label="Sign out" title="Sign out"><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"></path><path d="M16 17l5-5-5-5"></path><path d="M21 12H9"></path></svg></button></div>
</nav>
</div>
<div id="toast">Copied!</div>

<!-- ══════════════════ HOME — default landing after login (revamp) ══════════════════ -->
<div id="page-home" class="page">
  <header class="rvHead"><div><h1 class="rvH1" id="rvHomeH1">Kingdom 1057</h1><p class="rvLede" id="rvHomeLede"></p></div>
    <div class="rvHeadR"><button class="crMeBtn" id="crHomeMe" onclick="showPage('profile')"><span class="crMeAv" id="crHomeAv" aria-hidden="true"></span><span><b>Your profile</b><small id="crHomeMeSub">Account, spots, battle</small></span></button></div></header>
  <div class="rvSplit">
    <section class="rvMain">
      <div class="rvPanel rvCta" id="rvHomeCta" style="display:none"></div>
      <div class="rvPanel" style="margin-bottom:16px">
        <div class="rvPh2"><h2 class="rvH2" id="rvHomeKvkT">This KvK</h2><span class="rvSubT">Prep days 1 to 5, then battle day. Gold days have a minister board.</span></div>
        <div class="rvRib" id="rvHomeRib" role="img"></div>
      </div>
      <div class="rvPanel" style="margin-bottom:16px">
        <div class="rvPh2"><h2 class="rvH2">Coming up</h2><span class="rvSubT">All times UTC</span></div>
        <div class="rvAgenda" id="rvHomeAgenda"></div>
      </div>
      <div class="rvGrid2">
        <div class="rvPanel" id="rvHomeKd"></div>
        <div class="rvPanel" id="rvHomeEv"></div>
      </div>
    </section>
    <aside class="rvSide">
      <div class="rvPanel" id="rvHomeBattle" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="rvHomeMin" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="rvHomeNeeds" style="display:none"></div>
    </aside>
  </div>
</div>

<!-- ══════════════════ PROFILE — opened from the avatar in the top bar or Home ══════════════════ -->
<div id="page-profile" class="page">
  <header class="rvHead"><div><h1 class="rvH1" id="prH1">Your profile</h1><p class="rvLede" id="prLede">Your account, your place in the battle plan and your minister spots.</p></div>
    <div class="rvHeadR"><button class="btn btn-ghost" onclick="showPage('home')">Back to Home</button></div></header>
  <div class="rvSplit">
    <section class="rvMain">
      <div class="rvPanel prId" id="prId" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="prHeroes"></div>
    </section>
    <aside class="rvSide">
      <div class="rvPanel" id="prBattle" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="prMin" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="prAtt" style="margin-bottom:16px"></div>
      <div class="rvPanel" id="prSec"></div>
    </aside>
  </div>
</div>
<!-- ══════════════════════ RALLY COORDINATOR ══════════════════════ -->
<!-- ══════════════════ BATTLE STRATEGY — design 4a ══════════════════ -->
<!-- Replaces the old page-coordinator (Rally Leaders table) and page-setup (Team Setup).
     Every element ID those pages owned that is still read by JS lives on below:
     garrisonAllianceName / attackAllianceName (read by the sync payload + bsEnsureAlliances). -->
<div id="page-strategy" class="page">
  <header class="rvHead"><div><h1 class="rvH1" id="rvStratH1">Battle plan</h1><p class="rvLede" id="rvStratLede">Set this up once before the battle: add your rally leaders, then place each one on a turret or in a team. Launch uses this plan.</p></div>
    <div class="rvHeadR"><div id="rvWinWrap"><div class="bs4lbl" id="rvWinLbl">Rally window</div><div class="rvSeg rvWinSeg" role="group" aria-labelledby="rvWinLbl"><button class="btn" data-dur="300" onclick="rvSetDur(300)">5 min</button><button class="btn" data-dur="600" onclick="rvSetDur(600)">10 min</button></div></div><button class="btn btn-ghost" id="rvHowBtn" aria-expanded="false" aria-controls="rvHowPop" onclick="rvHowToggle()">How placing works</button><nav class="rvSub" aria-label="Strategy sections"><button id="rvSubSetup" class="on" aria-pressed="true" onclick="bsShowTab('setup')">Battle plan</button><button id="rvSubLaunch" aria-pressed="false" onclick="bsShowTab('launch')">Launch</button></nav></div></header>
  <div id="rvHowPop" class="rvHowPop" hidden><div class="bs4card" style="padding:14px 18px">
        <div onclick="bsToggleHowTo()" style="cursor:pointer;display:flex;justify-content:space-between;align-items:center;user-select:none">
          <strong style="color:var(--text);font-size:15px">How placing works</strong>
          <span id="bsHowToChevron" style="color:var(--text3);font-size:12px">&#9660;</span>
        </div>
        <div class="sim-info" id="bsHowToBody" style="margin:10px 0 0 0">
          Tap a leader in the list, then tap a turret or a team to place them. You can also use &#8646; on a leader, or <b>Add leader</b> on a turret or team. A leader sits in one place at a time; &#215; sends them back to Not placed. The paw button starts or stops the 2.5 h pet buff.
        </div>
      </div></div>
  <div class="bs4app">

    <!-- TOP BAR -->
    <div class="bs4top">
      <div class="bs4brand">
        <div class="bs4crest">
          <svg width="34" height="39" viewBox="0 0 60 68" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><path d="M30 2 L56 11 V35 C56 51 44 61 30 66 C16 61 4 51 4 35 V11 Z" fill="rgba(217,166,72,.1)" stroke="#d9a648" stroke-width="2.6"/></svg>
          <div class="bs4num1057">1057</div>
        </div>
        <div>
          <div class="bs4title">Battle Strategy</div>
          <div class="bs4sub">Kingdom 1057 &#183; R4/R5 planning</div>
        </div>
      </div>
      <div>
        <div class="bs4clockrow">
          <div id="bsClockHH" class="mono">00</div><span style="color:var(--text2)">:</span>
          <div id="bsClockMM" class="mono">00</div><span style="color:var(--text2)">:</span>
          <div id="bsClockSS" class="mono">00</div>
        </div>
        <div class="bs4clocklbl">UTC NOW &#183; LIVE</div>
      </div>
    </div>

    <!-- TABS -->
    <div class="bs4tabs">
      <button class="bs4tab active" id="bs4TabSetup" onclick="bsShowTab('setup')"><span class="bs4n">1</span>Setup</button>
      <button class="bs4tab" id="bs4TabLaunch" onclick="bsShowTab('launch')"><span class="bs4n">2</span>Launch</button>
    </div>

    <!-- ══════════ TAB 1 — SETUP ══════════ -->
    <div class="bs4pane" id="bs4PaneSetup">
      <div class="rvCols">
        <div class="rvColL">
      <!-- RALLY LEADERS -->
      <div class="bs4card">
        <h3>Rally leaders</h3>
        <div class="bs4desc">Add each rally leader by Player ID. March time drives the launch calculation.</div>
        <div class="rvAddRow"><div class="rvGrowF"><label class="bs4lbl" for="bsAddPlayerId">Player ID</label><input type="text" id="bsAddPlayerId" placeholder="158134757" inputmode="numeric"></div><button class="btn btn-ghost" onclick="bsLookupPlayer()">Look up</button></div>
        <div id="bsAddPreview" style="margin-bottom:10px"></div>
        <div class="rvAddRow"><div style="width:110px"><label class="bs4lbl" for="bsAddMarch">March (s)</label><input type="number" id="bsAddMarch" placeholder="42" min="0" max="300"></div><button class="btn btn-primary" onclick="bsAddLeaderById()">Add leader</button></div>

        <div id="bsLeaderOverview" style="margin-bottom:18px"></div>

        <div class="bs4lbl" id="rvPoolLbl">Not placed yet</div>
        <div id="bsLeaderPool" style="display:flex;flex-wrap:wrap;gap:10px;min-height:70px;border:2px dashed var(--border);border-radius:8px;padding:12px"></div>
      </div>

      <!-- ALLIANCES & TEAMS -->
      <details class="rvAdm rvAllyEdit"><summary>Alliances and teams <span class="rvSubT">Add or remove alliances, rename teams</span></summary><div class="rvAdmBody">
        <div class="bs4lbl">Alliances</div>
        <div id="bsAllianceList" style="margin-bottom:10px"></div>
        <div class="bs4row" id="bsAddAllianceRow" style="margin-bottom:20px">
          <input type="text" id="bsNewAllianceName" placeholder="New alliance name…" style="flex:1;min-width:150px">
          <button class="btn btn-ghost btn-sm" onclick="bsAddAlliance()">+ Add Alliance</button>
        </div>

        <div class="bs4lbl">Teams</div>
        <div id="bsTeamList" style="margin-bottom:10px"></div>
        <div class="bs4row">
          <input type="text" id="bsNewTeamName" placeholder="New team name…" style="flex:1;min-width:150px" onkeydown="if(event.key==='Enter')bsAddTeam()">
          <button class="btn btn-primary" onclick="bsAddTeam()">+ Create Team</button>
        </div>
      </div></details>

              </div>
        <div class="rvColR">
      <section id="crTeams" class="crTeams" aria-label="Teams"></section>
      <div id="rvPlaceHint" class="rvPlaceHint" role="status" hidden><span id="rvPlaceTxt"></span><button class="btn btn-ghost btn-sm" onclick="rvPlaceCancel()">Cancel</button></div>
      <!-- TURRETS -->
      <div class="bs4card">
        <h3>Turrets</h3>
        <div class="bs4desc">Place each leader on a turret with <b>+ Add leader</b>, or the &#8646; button on a card. Tap &#10005; to send them back to the pool.</div>
        <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px" id="bsTurretGrid"></div>
      </div>

      <!-- ALLIANCE ZONES (teams + their placed leaders) -->
      <div id="bsAllianceZones" style="margin-bottom:0"></div>
        </div>
      </div>
    </div>

    <!-- ══════════ TAB 2 — LAUNCH ══════════ -->
    <div class="bs4pane" id="bs4PaneLaunch" style="display:none">
      <div class="bs4card rvFinal">
        <div class="rvFinalTop">
          <div class="rvTeamsH"><h3>Teams</h3><div class="rvSeg" role="group" aria-label="How many teams"><button class="btn on" id="rvModeOne" aria-pressed="true" onclick="bsMultiClose()">One</button><button class="btn" id="rvModeMulti" aria-pressed="false" onclick="bsMultiOpen()">Several</button></div></div>
          <div>
            <div class="rvOffRow">
              <div class="rvField">
                <div class="bs4lbl" id="rvOffLbl">First rally launches in</div>
                <div class="rvSeg" role="group" aria-labelledby="rvOffLbl"><button class="btn btn-gold btn-sm" id="bsOffsetBtn-15" onclick="bsSetOffset(15)">+15s</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-30" onclick="bsSetOffset(30)">+30s</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-45" onclick="bsSetOffset(45)">+45s</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-60" onclick="bsSetOffset(60)">+1m</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-120" onclick="bsSetOffset(120)">+2m</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-180" onclick="bsSetOffset(180)">+3m</button><button class="btn btn-gold btn-sm" id="bsOffsetBtn-240" onclick="bsSetOffset(240)">+4m</button></div>
              </div>
              <div class="rvField">
                <label class="bs4lbl" for="bsOffsetManual">Custom seconds</label>
                <div id="bsCustomOffsetWrap" style="display:flex;align-items:center;gap:8px">
                  <input type="number" id="bsOffsetManual" min="0" placeholder="Seconds" style="width:130px" onkeydown="if(event.key==='Enter')bsSetOffsetManual()">
                  <button class="btn btn-ghost" onclick="bsSetOffsetManual()">Set</button>
                </div>
              </div>
              <div class="rvField" id="rvDurField">
                <label class="bs4lbl" for="bsDur">Rally window</label>
                <select id="bsDur" onchange="bsDurChanged()">
                  <option value="300">5 min</option>
                  <option value="600">10 min</option>
                </select>
              </div>
            </div>
            <div class="bs4converge"><div id="bsOffsetPreview" class="mono" style="font-size:14px;color:var(--gold)"></div></div>
          </div>
        </div>
        <div class="rvLaunchGrid">
          <aside class="rvTeamsCol">
            <div class="rvLegend"><span><span class="team-dot free"></span>Free</span><span><span class="team-dot rallying"></span>Rallying</span></div>
            <div id="bsTeamButtons" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px"></div>
            <p class="rvSmall" id="rvModeHint">Several teams at once: switch to Several above to land 2 or more teams together.</p>
          </aside>
          <div class="rvConvCol">
            <div id="bsSingleView">
              <div id="bsFinalResult">
                <div style="color:var(--text3);font-size:13px">Select an offset, then click a team to see the schedule.</div>
              </div>
              <p class="rvSmall" id="rvTapHint">Tap a time to copy just that one.</p>
            </div>
            <!-- Swapped in place of the view above — same card, no overlay. -->
            <div id="bsMultiView" style="display:none"></div>
          </div>
        </div>
      </div>

      <!-- PET ACTIVATION PLAN -->
      <div class="bs4card">
        <h3>Pet activation plan</h3>
        <div class="bs4desc">Select leaders, pick a UTC time, and add a plan. At that time their 2.5h pet buff auto-activates for everyone in the plan.</div>
        <div id="bsPetSelChips" style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px"></div>
        <div style="display:flex;align-items:flex-end;gap:10px;flex-wrap:wrap;margin-bottom:14px">
          <div class="field" style="margin:0"><label>Activation time (UTC)</label><input type="time" id="bsPetPlanTime" step="60" style="width:130px"></div>
          <button class="btn btn-primary" onclick="bsAddPetPlan()">Add plan</button>
        </div>
        <div id="bsPetPlanList"></div>
      </div>
    </div>

  </div>

  <div id="bsStickyBar" style="display:none">
    <span id="bsStickyInfo" style="flex:1;font-size:12px;color:var(--text2);min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap"></span>
    <button class="btn btn-gold btn-sm" onclick="bsCopySelectedTeam()">&#128203; Copy</button>
  </div>
</div>


<!-- MINISTER SPOTS PAGE -->
<div id="page-minister" class="page">
  <header class="rvHead"><div><h1 class="rvH1" id="rvMsH1">Minister spots</h1><p class="rvLede" id="rvMsLede">Apply for a half-hour minister buff on each board. Spots are handed out automatically when the board closes, ranked by the speedups you commit.</p></div>
    <div class="rvHeadR"><span class="rvPill warn" id="rvMsPill">Entry not sent yet</span><nav class="rvSub" id="rvMsSub" aria-label="Minister sections" style="display:none"><button id="rvMsSignup" class="on" aria-pressed="true" onclick="rvMsSignup()">Sign up</button><button id="rvMsManage" aria-pressed="false" onclick="msOpenManage()">Manage spots</button></nav></div></header>
 <div class="ms2wrap">

  <!-- HEADER — crest, identity, deadline strip (design 2a) -->
  <div class="ms2head">
    <div class="ms2id">
      <div class="ms2crest">
        <svg width="38" height="44" viewBox="0 0 60 68" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><path d="M30 2 L56 11 V35 C56 51 44 61 30 66 C16 61 4 51 4 35 V11 Z" fill="rgba(217,166,72,.1)" stroke="#d9a648" stroke-width="2.6"/></svg>
        <div class="ms2n">1057</div>
      </div>
      <div style="flex:1;min-width:0">
        <div class="ms2title">Minister Spots</div>
        <div class="ms2who" id="ms2Who">Kingdom 1057</div>
      </div>
    </div>
    <div class="ms2dl" id="ms2Deadline">
      <span style="font-size:15px" id="ms2DlIcon">&#8987;</span>
      <div style="flex:1;min-width:0">
        <div class="ms2dlt" id="ms2DlLabel">Submissions close in</div>
        <div class="ms2dlv" id="ms2DlValue">&#8212;</div>
      </div>
    </div>
    <!-- KvK schedule strip (unchanged — msRenderScheduleStrip writes here) -->
    <div id="msScheduleStrip" style="display:none;margin-top:12px;padding-top:12px;border-top:1px solid var(--border)"></div>
  </div>

  <!-- STEPPER — same button IDs, so msGoStep()'s .active logic is untouched -->
  <div class="phase-tabs ms2stepper">
    <button class="tab ms-step-tab" id="msStepTab0" onclick="msGoStep(0)" style="display:none">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">&#10003;</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">My Entry</span>
    </button>
    <button class="tab ms-step-tab" id="msStepTabA" onclick="msGoApply()">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">1</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">Apply</span>
    </button>
    <button class="tab ms-step-tab active" id="msStepTab1" onclick="msGoStep(1)">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">2</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">Upload</span>
    </button>
    <button class="tab ms-step-tab" id="msStepTab2" onclick="msGoStep(2)">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">3</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">Verify</span>
    </button>
    <button class="tab ms-step-tab" id="msStepTab3" onclick="msGoStep(3)">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">4</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">Commit</span>
    </button>
    <button class="tab ms-step-tab" id="msStepTab4" onclick="msGoStep(4)">
      <span class="ms2bar"><span class="ms2line ms2line-l"></span><span class="ms2dot">5</span><span class="ms2line ms2line-r"></span></span>
      <span class="ms2lab">Timeslots</span>
    </button>
    <button class="tab ms-step-tab ms2manage" id="msStepTab5" onclick="msOpenManage()" style="display:none;color:var(--gold)">
      <span class="ms2bar"><span class="ms2dot" style="border-color:var(--gold);color:var(--gold)">&#9881;</span></span>
      <span class="ms2lab" style="color:var(--gold)">Manage</span>
    </button>
  </div>
 </div>


  <!-- STEP 1: APPLY / BOARD PICK (rendered below the step tabs, like every other step) -->
  <div id="msBoardPick" class="card" style="display:none;margin-bottom:18px">
    <div class="card-title">Which boards are you applying for?</div>
    <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Pick one or more. The rest of the signup only asks for what each one needs.</p>
    <div id="msBoardPickGrid" style="display:flex;flex-direction:column;gap:10px;margin-bottom:16px"></div>
    <button class="btn btn-primary" onclick="msBoardPickContinue()">Continue →</button>
  </div>

  <!-- STEP 0: MY SUBMISSION OVERVIEW -->
  <div id="msStep0" class="ms-step" style="display:none">
    <div class="card" style="margin-bottom:14px;border:1px solid rgba(46,204,113,.2)">
      <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;margin-bottom:14px">
        <div>
          <div class="card-title" style="margin:0;display:flex;align-items:center;gap:12px"><span class="rvChkC" aria-hidden="true"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><path d="M4 12.5l5 5L20 6.5"></path></svg></span>Your entry is in</div>
          <div style="font-size:12px;color:var(--text3);margin-top:3px">Your entry has been saved. You're all set!</div>
        </div>
        <button class="btn btn-ghost btn-sm" onclick="msEditSubmission()">Edit my entry</button>
      </div>
      <div id="msOverviewContent"></div>
    </div>
    <div style="background:rgba(201,165,92,.06);border:1px solid rgba(201,165,92,.2);border-radius:7px;padding:12px 14px;font-size:12px;color:var(--text2)">
    💡 <strong>Want to change your entry?</strong> Click "Edit my submission" above. You'll start from "Which minister spots are you applying for?" and need to complete all steps again. Your current submission will be kept until you submit a new one.
    </div>
  </div>

  <!-- STEP 1: UPLOAD -->
  <div id="msStep1" class="ms-step">
    <div class="card">
    <div class="card-title" style="display:flex;align-items:center;gap:10px">Upload your speedups <span onclick="msChangeBoards()" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back to Apply</span></div>
      <div class="row">
        <div id="msIdentityDisplay" style="background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:10px 14px;display:flex;align-items:center;gap:12px">
          <img id="msIdentityAvatar" src="" style="width:36px;height:36px;border-radius:50%;border:2px solid var(--border2);display:none">
          <div>
            <div style="font-weight:600" id="msIdentityName">—</div>
            <div style="font-size:12px;color:var(--text3)" id="msIdentityAlliance">—</div>
          </div>
          <input type="hidden" id="msAlliance" value="">
          <input type="hidden" id="msIGN" value="">
        </div>
      </div>
      <div id="msIdentityError" style="display:none;color:#ff7070;font-size:12px;margin-bottom:10px;background:rgba(224,58,58,.1);border:1px solid rgba(224,58,58,.3);border-radius:5px;padding:8px 12px">⚠ Please enter both your Alliance name and in-game name before continuing.</div>
      <div class="sec-title">Upload your inventory screenshot</div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:10px">Take a screenshot of your speedup items in the in-game inventory (Construction, Research, Training, General). Works from phone or desktop.</p>
      <!-- HOW-TO GUIDE -->
      <div style="background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:12px 14px;margin-bottom:14px;display:flex;gap:14px;align-items:flex-start;flex-wrap:wrap">
        <img src="data:image/jpeg;base64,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" alt="How to screenshot speedups" style="width:140px;border-radius:6px;border:1px solid var(--border);flex-shrink:0">
        <div style="flex:1;min-width:200px">
          <div style="font-size:12px;font-weight:600;color:var(--text);margin-bottom:8px">📸 How to take the screenshot</div>
          <ul style="color:var(--text2);font-size:12px;line-height:2;margin:0;padding-left:16px">
            <li>Open the game and tap your <strong>Backpack</strong></li>
            <li>Go to the <strong>top right upper corner</strong></li>
            <li>Tap the <strong>Speedups</strong> tab</li>
            <li>At the bottom, make sure <strong style="color:var(--gold)">Hrs ✓</strong> is selected — not Day(s) or Min</li>
            <li>Take a screenshot showing all 4 speedup types: General, Soldier Training, Construction and Research</li>
          </ul>
          <div style="margin-top:10px;font-size:12px;color:#ff9d4d">⚠ <strong>Important:</strong> Make sure <strong>Hrs</strong> is checked (green tick) at the bottom — exactly like in the example image. This gives the most accurate reading. If you use Day(s) or Min instead, the numbers may be slightly off.</div>
          <div style="margin-top:6px;font-size:12px;color:var(--text3)">💡 <strong>Tip:</strong> The screenshot doesn't need to be perfect — as long as the 4 speedup rows and their numbers are visible, the scanner will pick them up automatically.</div>
        </div>
      </div>
      <label for="msFileInput" id="msUploadZone" style="display:block;border:2px dashed var(--border2);border-radius:10px;padding:22px 14px;text-align:center;cursor:pointer;margin-bottom:10px;background:var(--bg3)">
        <svg width="32" height="32" viewBox="0 0 24 24" fill="none" stroke="#d9a648" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 16V4M7 9l5-5 5 5"></path><path d="M4 20h16"></path></svg>
        <div style="font-size:13px;color:var(--text);font-weight:600;margin-top:4px">Upload your speedups screenshot</div>
        <div style="font-size:11px;color:var(--text3);margin-top:2px">Tap to take a photo or choose from your gallery</div>
      </label>
      <input type="file" id="msFileInput" accept="image/*" style="display:none">
      <div id="msImgPreviewWrap" style="display:none;margin:12px 0">
        <img id="msImgPreview" style="max-width:280px;border-radius:8px;border:1px solid var(--border)">
      </div>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
        <button class="btn btn-primary" id="msScanBtn" onclick="msRunOCR()">Scan screenshot</button>
        <button class="btn btn-ghost" onclick="msSkipToManual()">Enter numbers by hand</button></div><div class="rvStepFoot"><button class="btn btn-ghost" onclick="msChangeBoards()">Back</button><span class="rvSubT">Scan the screenshot, or enter the numbers by hand.</span>
      </div>
      <div id="msOCRProgressWrap" style="display:none;margin-top:12px">
        <div style="display:flex;justify-content:space-between;margin-bottom:4px">
          <span id="msOCRStatus" style="font-size:12px;color:var(--text2)">Starting…</span>
          <span id="msOCRPct" class="mono" style="font-size:12px;color:var(--accent2)">0%</span>
        </div>
        <div style="height:6px;background:var(--bg4);border-radius:99px;overflow:hidden">
          <div id="msOCRBar" style="height:100%;width:0%;background:linear-gradient(90deg,var(--accent),var(--gold));border-radius:99px;transition:width .3s"></div>
        </div>
      </div>
    </div>
  </div>

  <!-- STEP 2: VERIFY -->
  <div id="msStep2" class="ms-step" style="display:none">
    <div class="card">
      <div class="card-title" style="display:flex;align-items:center;gap:10px">Check the numbers <span onclick="msGoStep(1)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Confirm the detected speedup amounts below. If a number looks wrong, correct it manually — OCR isn't perfect. Enter the raw amount and pick its unit; it converts to hours automatically.</p>
      <div id="msVerifyGrid" style="display:grid;grid-template-columns:1fr 1fr;gap:14px"></div>
      <div class="rvStepFoot"><button class="btn btn-ghost" onclick="msGoStep(1)">Back</button><span class="rvSubT">Fix anything the scanner misread.</span><button class="btn btn-primary" onclick="msMarkStepComplete(2);msGoStep(3)">Continue</button></div>
    </div>
  </div>

  <!-- STEP 3: COMMITMENT SLIDERS -->
  <div id="msStep3" class="ms-step" style="display:none">
    <div class="card">
      <div class="card-title" style="display:flex;align-items:center;gap:10px">How much will you use this KvK? <span onclick="msGoStep(2)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">For each category, set how much of your speedups you plan to commit this KvK. This determines your ranking priority for minister spots.</p>
      <div id="msSliderGrid"></div>
      <div class="rvStepFoot"><button class="btn btn-ghost" onclick="msGoStep(2)">Back</button><span class="rvSubT">Your ranking comes from what you commit.</span><button class="btn btn-primary" onclick="msMarkStepComplete(3);msGoStep(4)">Continue</button></div>
    </div>
  </div>

<!-- STEP 4: TIMESLOT PICKS -->
  <div id="msStep4" class="ms-step" style="display:none">
    <div class="card">
      <div class="card-title" style="display:flex;align-items:center;gap:10px">Pick your timeslots <span onclick="msGoStep(3)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <div id="msSignupSummary" style="background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:10px 14px;margin-bottom:14px"></div>
      <div id="msBoardSwitcher" style="display:none;gap:6px;flex-wrap:wrap;margin-bottom:8px"></div>
      <p id="msPerBoardHint" style="display:none;color:var(--text2);font-size:12px;margin-bottom:10px">Each minister spot has its <strong style="color:var(--text)">own timeslot board</strong> — use the tabs above to fill in every board you applied for.</p>
      <p style="color:var(--text2);font-size:12px;margin-bottom:6px">Select at least <strong style="color:var(--text)">4 timeslots</strong> that work best for you (UTC).</p>
      <div style="background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:8px 12px;font-size:12px;color:var(--text2);margin-bottom:10px"><strong style="color:var(--gold)">Favourites:</strong> after picking a slot, switch to Mark favourites (or tap its star) to make it a <strong style="color:var(--text)">priority favourite</strong> (max 2 per board). When spots are assigned, the system tries to give you one of your starred slots first — before falling back to your other picks.</div>
      <div id="msSlotPickCount" style="font-size:12px;color:var(--text3);margin-bottom:10px">0 slots selected</div>

      <div style="display:flex;gap:8px;align-items:flex-end;flex-wrap:wrap;margin-bottom:12px">
        <div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">From</div>
        <select id="msRangeFrom" class="ms-range-sel"></select></div>
        <div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">To</div>
        <select id="msRangeTo" class="ms-range-sel"></select></div>
        <button class="btn btn-sm" onclick="msSelectRange()">Select range</button>
        <button class="btn btn-sm btn-ghost" onclick="msClearPicks()">Clear all</button>
      </div>
      <div class="rvSlotBar"><div class="rvSeg" role="group" aria-label="What a tap does"><button class="btn on" data-m="pick" aria-pressed="true" onclick="rvSlotMode(&quot;pick&quot;)">Pick slots</button><button class="btn" data-m="fav" aria-pressed="false" onclick="rvSlotMode(&quot;fav&quot;)">Mark favourites</button></div><span class="rvSubT" id="rvFavCount"></span></div>

<div id="msSlotLegend" class="rvLeg"><span><i style="background:var(--rvS2)"></i>Free</span><span><i style="background:rgba(111,224,165,.3)"></i>Wide open</span><span><i style="background:rgba(108,166,219,.45)"></i>Some interest</span><span><i style="background:rgba(200,68,59,.6)"></i>High demand</span><span><i style="background:var(--gold)"></i>Your pick</span></div>

      <div id="msSlotGrid"></div>

      <div id="msDeadlineBanner" style="display:none;margin:12px 0"></div>
      <div class="rvStepFoot"><button class="btn btn-ghost" onclick="msGoStep(3)">Back</button><span class="rvSubT" id="rvSubmitNote"></span><button class="btn btn-primary" id="msSubmitBtn" onclick="msSubmitEntry()">Submit my entry</button></div>
    <div id="msSubmitHint" style="font-size:12px;margin-top:8px"></div>
    </div>
  </div>

  <!-- STEP 5: RESULTS / LEADER VIEW -->
  <div id="msStep5" class="ms-step" style="display:none">
    <div id="msManageBoardTabs" class="rvUTabs" role="tablist" style="display:none"></div>
    <div class="rvStats">
      <div><b id="msTotalSubs">0</b><span>entries</span></div>
      <div><b id="msWinnerCount">0</b><span>spots filled, of 48</span></div>
      <div><b id="msRejectedCount" class="rvRed">0</b><span>not selected</span></div>
      <div><b id="rvMsState" class="rvGoldT">-</b><span id="rvMsStateSub">this board</span></div>
    </div>
    <div id="msR4NoticeBanner" style="display:none;background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:10px 14px;margin-bottom:12px;font-size:12.5px;color:var(--text2)">
        Running allocation, clearing submissions, and overriding the deadline or KvK schedule are <strong>Admin-only</strong>. You can still assign, swap, lock and search players in Manage Spots below.
      </div>
    <div class="card" id="msManagePanel" style="margin-bottom:14px;display:none">
      <div class="rvPh2"><h2 class="rvH2">Assign and move</h2>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
          <span id="msPanelCounter" style="font-size:12px;color:var(--text3)"></span>
          <select id="msCopyFilter" style="font-size:12px;padding:3px 6px">
            <option value="">Copy: All</option>
            <option>FIR</option><option>LOC</option><option>LYL</option><option>KNG</option><option>KOV</option><option>TLA</option>
          </select>
          <button class="btn btn-sm" onclick="msCopyByAlliance()">Copy list</button>
          <span id="msCopiedMsg" style="font-size:12px;color:var(--green);opacity:0;transition:opacity .2s">Copied ✓</span>
          <button class="btn btn-ghost btn-sm" onclick="msUndoLast()">Undo</button>
        </div>
      </div>
      <p class="rvSmall" style="margin:-6px 0 14px">Tap a player on the bench, then tap a slot. Slots they asked for are marked blue.</p>
      <div id="msPanelGrid" class="rvPanelGrid">
        <div>
          <h3 class="rvH3">Bench</h3>
          <input id="msBenchSearch" placeholder="Search players" style="width:100%;margin-bottom:8px" oninput="msRenderBench()">
          <div style="display:flex;gap:6px;margin-bottom:12px">
            <input id="msAddPlayerId" placeholder="Add by Player ID" style="flex:1;min-width:0">
            <button class="btn btn-ghost" onclick="msAddPlayerById()" aria-label="Add player">+</button>
          </div>
          <div id="msBenchList"></div>
        </div>
        <div>
          <div id="msBoardHint" class="rvSmall" style="margin:0 0 10px">Select a bench player to begin.</div>
          <div id="msBoard"></div>
        </div>
      </div>
      <div class="rvFeed"><h3 class="rvH3">Recent changes</h3><div id="msAuditFeed"></div></div>
    </div>
    <section id="crMsAdmin" class="crMsAdmin" hidden aria-label="Overview">
      <div class="rvPh2"><h2 class="rvH2">Overview</h2><span class="rvSubT">Every entry, the schedule and the admin tools for this KvK.</span></div>
      <div class="rvStats" id="crMsAdmStats"></div>
      <div class="card crMsCard" id="crMsOpen"></div>
      <div class="card crMsCard"><h3 class="rvH3">Timers and admin tools</h3><div id="msBoardTimersPanel" class="crTimers"></div>
      <div id="msAdminGuard" style="display:none;background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:14px;margin-bottom:10px">
        <div style="font-size:13px;color:var(--text2);margin-bottom:10px">🔒 Admin password required to manage results.</div>
        <div style="display:flex;gap:8px">
          <input type="password" id="msAdminPwInput" placeholder="Admin password" style="width:160px" onkeydown="if(event.key==='Enter')msUnlockAdmin()">
          <button class="btn btn-primary btn-sm" onclick="msUnlockAdmin()">Unlock</button>
        </div>
        <div id="msAdminPwErr" style="display:none;color:#ff7070;font-size:12px;margin-top:6px">Incorrect password.</div>
      </div>
      <div id="msAdminActions" style="display:none">
        <div id="msDeadlineAdminBanner" style="display:none;background:rgba(255,157,77,.1);border:1px solid rgba(255,157,77,.4);border-radius:7px;padding:10px 14px;margin-bottom:12px"></div>
        <div id="msSpotSchedule" style="margin-bottom:14px"></div>
        <button class="btn btn-gold" onclick="msRunAllocation()">Run allocation now</button>
        <button class="btn btn-ghost btn-sm" onclick="msClearAllSubs()" style="margin-left:8px">Clear all entries</button>
        <div style="margin-top:12px;padding-top:12px;border-top:1px solid var(--border);display:flex;gap:8px;align-items:flex-end;flex-wrap:wrap">
          <div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">My alliance (to submit as a player)</div>
          <select id="msMyAllianceSelect" style="width:130px">
            <option value="">Select…</option>
            <option>FIR</option><option>LOC</option><option>LYL</option>
            <option>KNG</option><option>KOV</option><option>TLA</option>
          </select></div>
          <button class="btn btn-sm" onclick="msSetMyAlliance()">Set my alliance</button>
        </div>
      </div>
      </div>
      <div class="card crMsCard"><div class="rvPh2"><h3 class="rvH3">All entries</h3><span class="rvSubT" id="crMsEntN"></span></div><div id="crMsEntries"></div></div>
    </section>
  </div>

</div>

<script>
// ════════════ STATE ════════════
const S = {
  leaders: [],   // {id, name, march, tier, dur, teamId, status, timerEnd, launchTimeStr}
  teams: [],     // {id, name, alliance: allianceId|null}
  alliances: []  // {id, name, color}
};
const BS_ALLIANCE_PALETTE = ['#c084fc','#f5b833','#ff8fa3','#4dd0e1','#ffb74d','#a5d6a7','#9575cd','#4db6ac'];
const BS_TEAM_PALETTE = ['#6ab0ff','#5ddb8a','#ff8fa3','#f5b833','#c084fc','#4dd0e1','#ffb74d','#9575cd'];
// Rally leaders are always shown A→Z. One sort, applied to S.leaders itself, so
// every consumer (pool, teams, turrets, overview, modals) inherits the order.
function bsSortLeaders(){
  if(!S.leaders) return;
  S.leaders.sort(function(a,b){
    return String(a.name||'').localeCompare(String(b.name||''), undefined, {sensitivity:'base', numeric:true});
  });
}
function bsEnsureTeamColors(){
  (S.teams||[]).forEach(function(t,i){ if(!t.color) t.color=BS_TEAM_PALETTE[i % BS_TEAM_PALETTE.length]; });
}
// Legacy field names, kept only to migrate saved state that predates S.alliances.
var bsLegacyAllyNames = { garrison:'', attack:'' };
function bsEnsureAlliances(){
  if(!S.alliances) S.alliances=[];
  if(S.alliances.length===0){
    S.alliances=[
      {id:'garrison',name:bsLegacyAllyNames.garrison||'Garrison',color:'#6ab0ff'},
      {id:'attack',name:bsLegacyAllyNames.attack||'Attacking',color:'#5ddb8a'}
    ];
  }
}

// Minister Spots shared state (declared early so sync functions below can reference it safely)
const MS = {
  deadline: null,
  draft: { alliance:'', ign:'', verify:{}, commit:{}, picks:[], favourites:[] }, // in-progress entry
  submissions: [], // {id, alliance, ign, verify:{cat:{amount,unit,hours}}, commit:{cat:pct}, picks:[slotIdx...], committedHours:{cat:hours}}
  _lastAllocation: null,
  _allocByBoard: {},
  boardDeadlines: {},   // admin per-board overrides: { buildings:ISO|null, research:..., troops:... }
  boardAllocAt: {},     // admin per-spot automatic-assignment overrides, same shape
  _manageBoard: null,
  auditLog: [], // {who, action, when} — last ~25 manual leader changes, shared across leaders
  _currentStep: 1
};

// Record a leader action to the shared audit log
function msLogAction(action){
  var who = (typeof verifiedPlayer!=='undefined' && verifiedPlayer && verifiedPlayer.name) ? verifiedPlayer.name : (AUTH.role||'leader');
  MS.auditLog = MS.auditLog || [];
  MS.auditLog.unshift({ who: who, action: action, when: Date.now() });
  if(MS.auditLog.length > 30) MS.auditLog = MS.auditLog.slice(0, 30);
}

// ════════════ SHARED SYNC (Cloudflare Worker + KV) ════════════
// Set this to your deployed Worker URL — see DEPLOY.md
const SYNC_API_URL = ""; // same-origin: the Worker now serves both the site and the API
const SYNC_POLL_MS = 20000; // check for updates from others every 20s
let syncPushTimer = null;
let syncLastPushedJSON = null;
let syncApplyingRemote = false; // guards against re-triggering a push while applying a pull
let syncRev = null;   // server revision this client last saw
let syncBase = {};    // last known shared state — we diff against this to build a patch
let syncPollTimer = null;
let syncSafetyTimer = null;   // retired: replaced by the free WS ping above
// Identifies THIS tab. The server echoes it back on the broadcast so we can ignore our
// own writes — otherwise every keystroke you save comes straight back, re-renders the
// DOM, and yanks the caret out of the field you are typing in.
const SYNC_CLIENT_ID = 'c' + Math.random().toString(36).slice(2) + Date.now().toString(36);
let syncWs = null;
let syncWsRetry = 0;
let syncWsTimer = null;

// Must match MERGE_KEYS on the server: id-keyed maps where we send only the changed
// entries, so two people editing different leaders/players never collide.
const CLIENT_MERGE_KEYS = ['rally', 'teamRally', 'msSubmissionsByPlayer', 'msAllocByBoard'];

// Mirrors the server's ACL. A member's browser still runs the display timers, which can
// nudge local state (a pet expiring, a rally timer running out) — without this, those
// nudges would be pushed up and dropped by the server, wasting a write every time.
const CLIENT_ROLE_RANK = { member: 1, rallyleader: 2, r4r5: 3, admin: 4 };
const CLIENT_KEY_MIN_ROLE = {
  leaders: 'rallyleader', teams: 'rallyleader', alliances: 'rallyleader',
  garrisonAllianceName: 'rallyleader', attackAllianceName: 'rallyleader',
  bsMultiSched: 'rallyleader',
  rally: 'rallyleader', teamRally: 'rallyleader', petPlans: 'rallyleader',
  bsSetup: 'rallyleader', bsFrozen: 'rallyleader', finalCalc: 'rallyleader',
  msAllocByBoard: 'r4r5', msLastAllocation: 'r4r5', msAuditLog: 'r4r5',
  msSubmissionsByPlayer: 'member',
  msDeadline: 'admin', msBoardDeadlines: 'admin', msBoardAllocAt: 'admin',
};
function syncCanWrite(key){
  const role = (typeof AUTH !== 'undefined' && AUTH.role) ? AUTH.role : null;
  if (!role) return false;
  const need = CLIENT_KEY_MIN_ROLE[key] || 'admin';
  return (CLIENT_ROLE_RANK[role] || 0) >= CLIENT_ROLE_RANK[need];
}

// ── Server-authoritative clock ──────────────────────────────────────────────────
// Device clocks drift (a desktop being 10s off is completely normal). Every timer
// in this app compares an absolute timestamp set by ONE device against Date.now()
// on ANOTHER, so drift shows up directly as countdowns disagreeing. We take the
// DO's clock as truth and offset every time-critical read by the measured skew.
let syncSkew = 0;
function syncSetSkew(serverNow){
  if (typeof serverNow !== 'number') return;
  const s = serverNow - Date.now();
  if (Math.abs(s) < 3600000) syncSkew = s; // ignore absurd values
}
function nowSync(){ return Date.now() + syncSkew; }

// ═══════════════ MASTER 1-SECOND SCHEDULER ═══════════════
// Every per-second UI job runs off ONE timer that re-aligns to the wall clock
// after each tick. setInterval(fn,1000) fires at whatever phase the page
// happened to load at and drifts under load, so a value could sit on screen up
// to ~1s past the second it belongs to — that is the "countdown lags a second"
// symptom. Re-arming to the next true boundary of nowSync() flips the text
// within a few ms of the rollover. Jobs also skip work when their page is not
// visible, so a hidden tab does no DOM churn at all.
const BS_TICKS = [];
function onEachSecond(fn, pageId){ BS_TICKS.push({ fn: fn, pageId: pageId || null }); }
function _tickPageActive(id){
  if(!id) return true;
  const el = document.getElementById('page-' + id);
  return !!(el && el.classList.contains('active'));
}
let _tickTimer = null, _tickLastSec = -1;
function _tickRun(){
  _tickTimer = null;
  const sec = Math.floor(nowSync() / 1000);
  if(sec !== _tickLastSec && !document.hidden){
    _tickLastSec = sec;
    for(let i = 0; i < BS_TICKS.length; i++){
      const t = BS_TICKS[i];
      if(!_tickPageActive(t.pageId)) continue;
      try { t.fn(); } catch(e) {}
    }
  }
  _tickArm();
}
function _tickArm(){
  if(_tickTimer) return;
  let ms = 1000 - (nowSync() % 1000);
  if(ms < 12) ms += 1000;               // don't double-fire on the same second
  _tickTimer = setTimeout(_tickRun, ms);
}
_tickArm();
document.addEventListener('visibilitychange', function(){
  if(document.hidden) return;
  _tickLastSec = -1;                    // force an immediate catch-up repaint
  if(_tickTimer){ clearTimeout(_tickTimer); _tickTimer = null; }
  _tickRun();
});

function syncEnabled() {
  // Empty string is a valid, intentional value meaning "same origin as this page"
  // (used when the Worker serves both the site and the API together).
  return SYNC_API_URL === "" || (SYNC_API_URL && !SYNC_API_URL.startsWith("REPLACE_"));
}

let syncSerialize = function() {
  // Only persist what should be shared. Leave out transient per-session timers
  // (rally countdown / cooldown) since those are tied to a live moment in time.
  return JSON.stringify({
    leaders: S.leaders.map(l => ({
      id: l.id, name: l.name, march: l.march, tier: l.tier, dur: l.dur,
      teamId: l.teamId, pet: l.pet ? { active: !!l.pet.active, startMs: l.pet.startMs || null } : { active: false, startMs: null },
      bsSlot: l.bsSlot || { slotType: 'pool', slotId: null }
    })),
    teams: S.teams.map(t => ({ id: t.id, name: t.name, alliance: t.alliance, color: t.color, customName: !!t.customName })),
    alliances: S.alliances || [],
    garrisonAllianceName: ((S.alliances||[])[0]||{}).name || '',
    attackAllianceName: ((S.alliances||[])[1]||{}).name || '',
    msSubmissions: (typeof MS!=='undefined') ? MS.submissions : [],
    msLastAllocation: (typeof MS!=='undefined') ? MS._lastAllocation : null,
    msAllocByBoard: (typeof MS!=='undefined') ? MS._allocByBoard : null,
    msDeadline: (typeof MS!=='undefined') ? MS.deadline : null,
    msBoardDeadlines: (typeof MS!=='undefined') ? (MS.boardDeadlines||{}) : {},
    msBoardAllocAt: (typeof MS!=='undefined') ? (MS.boardAllocAt||{}) : {},
    msActionHint: (typeof MS!=='undefined') ? (MS._pendingAction||null) : null,
    msSubmissionsByPlayer: (typeof MS!=='undefined') ? (MS.submissionsByPlayer||{}) : {},
    msAuditLog: (typeof MS!=='undefined') ? (MS.auditLog||[]) : [],
    // Rally state, per leader. Kept in its own key (not folded into leaders) so a
    // rally start never collides with a team edit or a slot move.
    rally: (function(){
      var r = {};
      S.leaders.forEach(function(l){
        r[l.id] = { status: l.status || 'free', timerEnd: l.timerEnd || null, cooldownEnd: l.cooldownEnd || null };
      });
      return r;
    })(),
    // Team land timers, set by the Final Calculation "Copy" button.
    teamRally: (typeof bsTeamRally !== 'undefined') ? bsTeamRally : {},
    // Pet activation plans — previously local-only, so they never reached anyone else.
    petPlans: (typeof bsPetPlans !== 'undefined') ? bsPetPlans : [],
    // Launch times are fully derivable from the land time + each leader's march,
    // so we sync the inputs and let every client compute the same answer.
    finalCalc: (function(){
      var d = document.getElementById('landDate'), t = document.getElementById('landTime');
      return { landDate: d ? d.value : '', landTime: t ? t.value : '' };
    })(),
    // The "Shared Setup" card — rally duration, marker offset, selected team.
    // It was named shared but nothing in it ever left the browser.
    bsSetup: (function(){
      var d = document.getElementById('bsDur');
      return {
        dur: d ? (parseInt(d.value, 10) || 300) : 300,
        offsetSec: (typeof BS_CALC !== 'undefined') ? BS_CALC.offsetSec : null,
        selectedTeamId: (typeof BS_CALC !== 'undefined') ? BS_CALC.selectedTeamId : null
      };
    })(),
    // Multi-team rally schedule. Shared like bsFrozen so every leader counts down
    // to the same absolute instant on their own device.
    bsMultiSched: (typeof BS_MULTI !== 'undefined' && BS_MULTI.calc) ? BS_MULTI.calc : null,
    // The schedule frozen by the Final Calculation "Copy" button. launchSec values are
    // absolute epoch seconds, so every device counts down to the same instant.
    // _fired is local (it drives the vibrate), so it is deliberately not sent.
    bsFrozen: (function(){
      if (typeof BS_CALC === 'undefined' || !BS_CALC.frozen) return null;
      return {
        teamId: BS_CALC.frozen.teamId,
        results: (BS_CALC.frozen.results || []).map(function(r){
          return { name: r.name, march: r.march, launchSec: r.launchSec };
        })
      };
    })(),
    _replace: (typeof MS!=='undefined') ? (MS._pendingReplace||null) : null
  });
}

let syncApplyRemote = function(data) {
  syncApplyingRemote = true;
  try {
    // Rally state now travels with the state instead of being reset on every pull.
    const _rally = data.rally || {};
    const _oldLeaders = {};
    S.leaders.forEach(function(l){ _oldLeaders[l.id] = l; });
    S.leaders = (data.leaders || []).map(function(l){
      const r = _rally[l.id] || {};
      return Object.assign({}, _oldLeaders[l.id] || {}, l, {
        status: r.status || 'free',
        timerEnd: (typeof r.timerEnd === 'number') ? r.timerEnd : null,
        cooldownEnd: (typeof r.cooldownEnd === 'number') ? r.cooldownEnd : null,
        launchTimeStr: null, landTimeStr: null
      });
    });
    if (typeof bsSortLeaders === 'function') bsSortLeaders();
    if (data.teamRally && typeof bsTeamRally !== 'undefined') bsTeamRally = data.teamRally;
    if (Array.isArray(data.petPlans) && typeof bsPetPlans !== 'undefined') bsPetPlans = data.petPlans;
    // Merge incoming teams over the existing objects instead of replacing them, so
    // local-only fields (notably t._bsLastCalc, which Copy needs) survive a patch.
    const _oldTeams = {};
    S.teams.forEach(function(t){ _oldTeams[t.id] = t; });
    S.teams = (data.teams || []).map(function(t){ return Object.assign({}, _oldTeams[t.id] || {}, t); });
    S.alliances = (data.alliances && data.alliances.length) ? data.alliances : (S.alliances || []);
    if (typeof bsLegacyAllyNames !== 'undefined') {
      if (data.garrisonAllianceName) bsLegacyAllyNames.garrison = data.garrisonAllianceName;
      if (data.attackAllianceName)   bsLegacyAllyNames.attack   = data.attackAllianceName;
    }
    bsEnsureAlliances();
    // Final Calculation: restore the land time, then recompute launch times locally.
    if (data.finalCalc) {
      const _fd = document.getElementById('landDate'), _ft = document.getElementById('landTime');
      if (_fd && data.finalCalc.landDate !== undefined) _fd.value = data.finalCalc.landDate || '';
      if (_ft && data.finalCalc.landTime !== undefined) _ft.value = data.finalCalc.landTime || '';
      if (_ft && _ft.value && typeof calcLaunchTimes === 'function') { try { calcLaunchTimes(); } catch(e){} }
    }
    if (typeof renderPetPlans === 'function') renderPetPlans();
    // Shared Setup: rally duration, marker offset, selected team.
    if (data.bsSetup && typeof BS_CALC !== 'undefined') {
      const _bd = document.getElementById('bsDur');
      if (_bd && data.bsSetup.dur) _bd.value = String(data.bsSetup.dur);
      BS_CALC.offsetSec = (typeof data.bsSetup.offsetSec === 'number') ? data.bsSetup.offsetSec : null;
      if (data.bsSetup.selectedTeamId !== undefined) BS_CALC.selectedTeamId = data.bsSetup.selectedTeamId;
    }
    // Frozen (copied) schedule. Rebuilt only when it actually changes, so an unrelated
    // patch doesn't re-arm the "GO!" vibrate on everyone's phone.
    // Multi-team schedule from the coordinator. Rebuilt only when it actually
    // changes, so an unrelated patch cannot re-arm the GO vibrate on every phone.
    if (data.bsMultiSched !== undefined && typeof BS_MULTI !== 'undefined') {
      const _ms = data.bsMultiSched || null;
      const _msig = _ms ? JSON.stringify(_ms) : 'null';
      if (_msig !== _bsMultiSig) {
        _bsMultiSig = _msig;
        BS_MULTI.calc = _ms;
        BS_MULTI.preview = _ms;
        BS_MULTI.fired = {};
        if (_ms && _ms.teams && _ms.teams.length) {
          BS_MULTI.teamIds = _ms.teams.map(function(t){ return t.id; });
          // Surface it by itself, the way the frozen single-team schedule does.
          if (typeof bsMultiShow === 'function') { bsMultiShow(true); bsMultiRender(); }
        } else if (typeof bsMultiVisible === 'function' && bsMultiVisible()) {
          bsMultiRender();
        }
      }
    }
    if (data.bsFrozen !== undefined && typeof BS_CALC !== 'undefined') {
      const _f = data.bsFrozen;
      const _sig = _f ? JSON.stringify([_f.teamId, (_f.results||[]).map(function(r){ return [r.name, r.march, r.launchSec]; })]) : 'null';
      if (_sig !== _bsFrozenSig) {
        _bsFrozenSig = _sig;
        BS_CALC.frozen = _f ? {
          teamId: _f.teamId,
          results: (_f.results || []).map(function(r){
            return { name: r.name, march: r.march, launchSec: r.launchSec, _fired: false };
          })
        } : null;
      }
    }
    if (typeof bsRenderTeamButtons === 'function') bsRenderTeamButtons();
    if (typeof BS_CALC !== 'undefined') {
      if (BS_CALC.frozen && typeof bsRenderFrozen === 'function') bsRenderFrozen();
      else if (BS_CALC.selectedTeamId !== null && BS_CALC.offsetSec !== null && typeof bsCalcTeam === 'function') {
        try { bsCalcTeam(BS_CALC.selectedTeamId, BS_CALC.offsetSec, false); } catch(e){}
      }
    }
    if (typeof renderLeaderTable === 'function') renderLeaderTable();
    if (typeof renderSetup === 'function') renderSetup();
    if (typeof renderBattleStrategy === 'function') renderBattleStrategy();
    if (typeof MS!=='undefined') {
      MS.submissions = data.msSubmissions || [];
      MS._lastAllocation = data.msLastAllocation || null;
      MS._allocByBoard = data.msAllocByBoard || MS._allocByBoard || {};
      MS.deadline = data.msDeadline || null;
      MS.boardDeadlines = data.msBoardDeadlines || {};
      MS.boardAllocAt = data.msBoardAllocAt || {};
      if(data.msSubmissionsByPlayer) { MS.submissionsByPlayer = data.msSubmissionsByPlayer; MS.submissions = Object.values(MS.submissionsByPlayer); }
      if(data.msAuditLog) { MS.auditLog = data.msAuditLog; }
      if (typeof msRenderResultsSummary==='function') msRenderResultsSummary();
      if (typeof msRenderFinalSchedule==='function') msRenderFinalSchedule();
      if (typeof msRenderRejectedList==='function') msRenderRejectedList();
    }
  } finally {
    syncApplyingRemote = false;
  }
}

async function syncPull() {
if (!syncEnabled()) return false;
  // Not logged in yet — /state requires a token, so this could only 401. Stay quiet.
  if (typeof AUTH === 'undefined' || !AUTH.token) { updateSyncStatus('off'); return false; }
  try {
    const res = await fetch(SYNC_API_URL.replace(/\\/$/, '') + '/state', { cache: 'no-store', headers: stateHeaders() });
  if (res.status === 401) { syncSessionExpired(); return false; }
  if (!res.ok) { updateSyncStatus('error'); return false; }
    const data = await res.json();
    // _rev is transport metadata, not shared state — pull it out before comparing.
    const rev = (typeof data._rev === 'number') ? data._rev : null;
    syncSetSkew(data._now);
    delete data._rev; delete data._now;
    const json = JSON.stringify(data);
    // A successful response means we ARE connected and synced, even if the
    // shared state is still empty (e.g. first-ever load, nobody has saved
    // anything yet). Only the "apply remote data" step should be skipped
    // when there's nothing to apply.
    updateSyncStatus('synced');
if (json !== syncLastPushedJSON && Object.keys(data).length) {
      syncApplyRemote(data);
      syncLastPushedJSON = json;
    }
    if (Object.keys(data).length) syncBase = JSON.parse(json);
    if (rev !== null) syncRev = rev;
    return true;
  } catch (e) {
    updateSyncStatus('offline');
    return false;
  }
}

// ── First-sync loading state: shown right after login until the shared state has been
// pulled successfully (retries a few times — covers KV edge-propagation delays on relog).
let _syncFirstDone=false;
function syncShowLoading(show){
  let ov=document.getElementById('syncLoadingOverlay');
  if(!show){ if(ov) ov.style.display='none'; return; }
  if(!ov){
    ov=document.createElement('div'); ov.id='syncLoadingOverlay';
    ov.style.cssText='position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(15,12,8,.82);display:flex;flex-direction:column;align-items:center;justify-content:center;z-index:9998;gap:14px';
    ov.innerHTML='<div style="width:34px;height:34px;border:3px solid var(--border);border-top-color:var(--accent2);border-radius:50%;animation:syncspin 0.9s linear infinite"></div>'+
      '<div style="font-family:var(--head);letter-spacing:.05em;color:var(--accent2);font-size:14px;font-weight:600">Synchronizing data…</div>'+
      '<div style="font-size:11px;color:var(--text3)">Pulling the latest shared state for Kingdom 1057</div>';
    var st=document.createElement('style'); st.textContent='@keyframes syncspin{to{transform:rotate(360deg)}}'; document.head.appendChild(st);
    document.body.appendChild(ov);
  }
  ov.style.display='flex';
}
async function syncFirstPull(){
  if(!syncEnabled() || _syncFirstDone) return;
  syncWsConnect();
  syncShowLoading(true);
  var ok=false;
  for(var i=0;i<4 && !ok;i++){
    ok = await syncPull();
    if(!ok) await new Promise(function(r){ setTimeout(r,1200); });
  }
  _syncFirstDone=true;
  syncShowLoading(false);
  if(!ok) toast('Could not reach the sync server — showing local data. It keeps retrying in the background.');
}

async function syncPushNow() {
  if (!syncEnabled() || syncApplyingRemote) return;
  const json = syncSerialize();
  const cur = JSON.parse(json);

  // Build a patch of ONLY the top-level keys this client actually changed since
  // it last saw the server. Keys we don't send are left untouched server-side —
  // so renaming a team can no longer wipe a Minister Spots submission that
  // arrived in the meantime.
  const patch = {};
  const replaceKeys = Array.isArray(cur._replace) ? cur._replace : [];
  Object.keys(cur).forEach(function(k){
    if (k === 'msActionHint' || k === '_replace') return; // one-shot signals
    if (k === 'msSubmissions') return;                    // derived server-side from msSubmissionsByPlayer
    if (!syncCanWrite(k)) return;                         // not ours to write
    if (CLIENT_MERGE_KEYS.indexOf(k) >= 0 && replaceKeys.indexOf(k) < 0
        && cur[k] && typeof cur[k] === 'object' && !Array.isArray(cur[k])) {
      // Send ONLY the entries that changed, plus tombstones for removed ones.
      const base = (syncBase[k] && typeof syncBase[k] === 'object') ? syncBase[k] : {};
      const sub = {};
      Object.keys(cur[k]).forEach(function(id){
        if (JSON.stringify(cur[k][id]) !== JSON.stringify(base[id])) sub[id] = cur[k][id];
      });
      Object.keys(base).forEach(function(id){
        if (!(id in cur[k])) sub[id] = null; // tombstone = delete
      });
      if (Object.keys(sub).length) patch[k] = sub;
    } else if (JSON.stringify(cur[k]) !== JSON.stringify(syncBase[k])) {
      patch[k] = cur[k];
    }
  });
  if (cur.msActionHint) patch.msActionHint = cur.msActionHint;
  if (!Object.keys(patch).length) return; // nothing changed

  try {
    const res = await fetch(SYNC_API_URL.replace(/\\/$/, '') + '/state', {
      method: 'PUT',
      headers: stateHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({ _baseRev: syncRev, patch: patch, _replace: replaceKeys, _client: SYNC_CLIENT_ID })
    });
    if (res.status === 401) { syncSessionExpired(); return; }
    if (res.status === 403) {
      const e = await res.json().catch(function(){ return {}; });
      updateSyncStatus('error');
      if (typeof toast === 'function') toast(syncPermMessage(e && e.error));
      await syncPull();   // pull the truth back so the screen stops showing a rejected edit
      return;
    }
    if (!res.ok) { updateSyncStatus('error'); return; }
    const out = await res.json();
    if (out && out.ok === false) { updateSyncStatus('error'); return; }

    if (typeof out.rev === 'number') syncRev = out.rev;
    syncSetSkew(out.now);
    if (typeof MS !== 'undefined') MS._pendingReplace = null; // one-shot
    delete patch.msActionHint;
    syncMergeIntoBase(patch, replaceKeys);

    // Someone else wrote while we were editing. The server merged both, and handed
    // back the result — apply it now rather than waiting for the next poll.
    if (out.conflict && out.state) {
      const s = out.state;
      if (typeof s._rev === 'number') syncRev = s._rev;
      syncSetSkew(s._now);
      delete s._rev; delete s._now;
      syncApplyRemote(s);
      syncBase = JSON.parse(JSON.stringify(s));
      syncLastPushedJSON = JSON.stringify(syncBase);
    }
    updateSyncStatus('synced');
  } catch (e) {
    updateSyncStatus('offline');
  }
}

// Fold a patch into our local base copy, using the same merge rule as the server.
function syncMergeIntoBase(patch, replaceKeys) {
  const replace = replaceKeys || [];
  Object.keys(patch).forEach(function(k){
    if (k === 'msActionHint' || k === '_replace') return;
    const v = patch[k];
    if (CLIENT_MERGE_KEYS.indexOf(k) >= 0 && replace.indexOf(k) < 0
        && v && typeof v === 'object' && !Array.isArray(v)) {
      const cur = (syncBase[k] && typeof syncBase[k] === 'object') ? syncBase[k] : {};
      Object.keys(v).forEach(function(id){
        if (v[id] === null) delete cur[id]; else cur[id] = JSON.parse(JSON.stringify(v[id]));
      });
      syncBase[k] = cur;
    } else {
      syncBase[k] = JSON.parse(JSON.stringify(v));
    }
  });
  syncLastPushedJSON = JSON.stringify(syncBase);
}

// A change was pushed to us over the socket — merge and re-render. Sub-second.
function syncApplyPatchFromServer(patch, replaceKeys) {
  syncMergeIntoBase(patch || {}, replaceKeys || []);
  syncApplyRemote(JSON.parse(JSON.stringify(syncBase)));
}

// The token is dead (expired, or issued before the identity fix). Send them back to the
// landing page rather than leaving a permanent "Sync error" on screen.
function syncSessionExpired() {
  // If we never had a token, this 401 is not an expired session — it just means
  // "nobody has logged in yet". The landing page polls /state before auth, and
  // reloading on that 401 traps the user in a ~1.5s reload loop on the login screen.
  if (typeof AUTH === 'undefined' || !AUTH.token) { updateSyncStatus('off'); return; }

  updateSyncStatus('error');
  authSaveToken(null);
  AUTH.role = null;
  if (typeof toast === 'function') toast('Your session has expired — please log in again.');
  setTimeout(function(){ location.reload(); }, 1500);
}

function syncPermMessage(code) {
  if (code === 'submission-not-yours')            return "That submission belongs to another player — you can't change it.";
  if (code === 'cannot-author-submission')        return "You can put a player on the bench, but you can't fill in their hours or TrueGold.";
  if (code === 'would-overwrite-real-submission') return 'That player already has a real submission — it was left untouched.';
  if (code === 'submission-identity-mismatch')    return "That submission doesn't match your Player ID.";
  if (code === 'verify-required')                 return 'Player ID verification is unavailable, so an existing submission cannot be changed right now.';
  if (code === 'admin-required')                  return 'That action is admin-only.';
  return 'That change was rejected by the server.';
}

function syncQueuePush() {
  if (!syncEnabled() || syncApplyingRemote) return;
  updateSyncStatus('saving');
  clearTimeout(syncPushTimer);
  syncPushTimer = setTimeout(syncPushNow, 800); // debounce rapid edits
}

function updateSyncStatus(state) {
  const map = {
    synced: ['● Synced', 'var(--green)'],
    saving: ['● Saving…', 'var(--gold)'],
    offline: ['● Offline — changes saved locally only', '#ff7070'],
    error: ['● Sync error', '#ff7070'],
    off: ['', 'var(--text3)']
  };
  const [txt, color] = map[state] || map.off;
  ['syncStatus', 'syncStatusNav'].forEach(id => {
    const el = document.getElementById(id);
    if (el) { el.textContent = txt; el.style.color = color; }
  });
}

// Poll only while the tab is actually visible. Used as the FALLBACK path when the
// socket can't be established — and as a slow safety net even when it can.
function syncStartPolling(){
  if (syncPollTimer) return;
  syncPollTimer = setInterval(syncPull, SYNC_POLL_MS);
}
function syncStopPolling(){
  if (!syncPollTimer) return;
  clearInterval(syncPollTimer);
  syncPollTimer = null;
}
// Belt and braces: even with a healthy socket, re-pull every 5 minutes in case a
// broadcast was ever missed. Cheap (~12 requests/hour/user).
// The old safety net was a /state fetch every 5 minutes, forever, in every open
// tab. Each one woke the Durable Object, which defeated the hibernation the DO is
// explicitly set up for. The socket itself is free while idle, so instead we send
// a 'ping' over it: the runtime answers 'pong' via setWebSocketAutoResponse
// WITHOUT waking the object. Same dead-socket detection, no DO wake-ups, and it
// reacts in ~90s instead of up to 5 minutes.
const SYNC_PING_MS = 45000;
let syncPingTimer = null, syncLastPong = 0;
function syncStartSafetyPoll(){
  syncLastPong = Date.now();
  if (syncPingTimer) return;
  syncPingTimer = setInterval(function(){
    const ws = syncWs;
    if (!ws || ws.readyState !== 1) return;          // not open — retry logic owns it
    // No pong across two intervals means the socket is a zombie: the tab thinks it
    // is connected but nothing is arriving. Drop it so the existing backoff reconnects.
    if (Date.now() - syncLastPong > SYNC_PING_MS * 2 + 5000) {
      try { ws.close(); } catch(e){}
      return;
    }
    try { ws.send('ping'); } catch(e){}
  }, SYNC_PING_MS);
}
function syncStopSafetyPoll(){
  if (!syncPingTimer) return;
  clearInterval(syncPingTimer);
  syncPingTimer = null;
}

// ── WebSocket: the server pushes changes instead of us asking for them ─────────
// Outgoing messages are free, so a change fanning out to 50 spectators costs nothing.
// Writes still go over PUT /state — the socket is receive-only.
function syncWsUrl(){
  const proto = (location.protocol === 'https:') ? 'wss:' : 'ws:';
  return proto + '//' + location.host + '/ws?token=' + encodeURIComponent((typeof AUTH!=='undefined' && AUTH.token) ? AUTH.token : '');
}
function syncWsConnect(){
  if (!syncEnabled()) return;
  if (typeof AUTH === 'undefined' || !AUTH.token) return;
  if (syncWs && (syncWs.readyState === 0 || syncWs.readyState === 1)) return;
  let ws;
  try { ws = new WebSocket(syncWsUrl()); } catch(e){ syncWsRetryLater(); return; }
  syncWs = ws;
  ws.onopen = function(){
    syncWsRetry = 0;
    syncStopPolling();      // live push — no need to ask any more
    syncStartSafetyPoll();
    updateSyncStatus('synced');
  };
  ws.onmessage = function(ev){
    if (ev.data === 'pong') { syncLastPong = Date.now(); return; }
    syncLastPong = Date.now();   // any inbound frame proves the socket is alive
    let m; try { m = JSON.parse(ev.data); } catch(e){ return; }
    if (m.type === 'hello') {
      syncSetSkew(m.now);
      if (typeof m.rev === 'number') syncRev = m.rev;
      if (m.state) {
        const s = m.state;
        delete s._rev; delete s._now;
        if (Object.keys(s).length) {
          syncApplyRemote(s);
          syncBase = JSON.parse(JSON.stringify(s));
          syncLastPushedJSON = JSON.stringify(syncBase);
        }
      }
      _syncFirstDone = true; syncShowLoading(false);
      updateSyncStatus('synced');
    } else if (m.type === 'patch') {
      syncSetSkew(m.now);
      if (typeof m.rev === 'number') syncRev = m.rev;
      // Our own edit coming back to us. We already applied it locally; re-applying
      // would rebuild the DOM and steal focus mid-keystroke. Take the rev, drop the rest.
      if (m.from && m.from === SYNC_CLIENT_ID) { updateSyncStatus('synced'); return; }
      syncApplyPatchFromServer(m.patch, m.replace);
      updateSyncStatus('synced');
    }
  };
  ws.onclose = function(){ if (syncWs === ws) syncWs = null; syncStopSafetyPoll(); syncWsRetryLater(); };
  ws.onerror = function(){ try { ws.close(); } catch(e){} };
}
function syncWsRetryLater(){
  syncWsRetry++;
  // Socket won't come up (blocked proxy, flaky mobile network) — fall back to the
  // 20s poll so the app keeps working exactly as it did before. Keep retrying quietly.
  if (syncWsRetry >= 3) syncStartPolling();
  const delay = Math.min(30000, 1000 * Math.pow(2, Math.min(syncWsRetry, 5)));
  clearTimeout(syncWsTimer);
  syncWsTimer = setTimeout(syncWsConnect, delay);
}

if (syncEnabled()) {
  syncPull();
  syncStartPolling();   // dropped as soon as the socket opens
  syncWsConnect();
  document.addEventListener('visibilitychange', function(){
    if (document.hidden) { syncStopPolling(); }
    else {
      syncPull();                                  // catch up on anything missed
      if (!syncWs || syncWs.readyState > 1) { syncWsConnect(); syncStartPolling(); }
    }
  });
} else {
  setTimeout(() => updateSyncStatus('off'), 0);
}

// ════════════ NAV ════════════
function showPage(p) {
  document.querySelectorAll('.page').forEach(e=>e.classList.remove('active'));
  document.querySelectorAll('.nav > .tab').forEach(e=>e.classList.remove('active'));
  document.getElementById('page-'+p).classList.add('active');
  event.currentTarget.classList.add('active');
  if(p==='strategy') { renderBattleStrategy(); bsTickClock(); }
  if(p==='setup') renderSetup();
  if(p==='coordinator') renderLeaderTable();
  if(p==='minister') msInit();
}

// UTC clock
function updateClock(){
  const n=new Date(nowSync());
  document.getElementById('utcClock').textContent=
    String(n.getUTCHours()).padStart(2,'0')+':'+String(n.getUTCMinutes()).padStart(2,'0')+':'+String(n.getUTCSeconds()).padStart(2,'0')+' UTC';
  updateKvK();
}
// KvK countdown — next KvK begins at 00:00 UTC on the anchor date, then repeats every 28 days.
// To change it: set KVK_ANCHOR_UTC to any known KvK start (00:00 UTC). Month is 0-based: 6 = July.
// Injected from the server's KVK object at build time — single source of truth.
const KVK = ${JSON.stringify(KVK)};
const KVK_ANCHOR_UTC = KVK.ANCHOR;
const KVK_CYCLE_MS   = KVK.CYCLE_MS;
function nextKvKStart(now){ let t=KVK.ANCHOR; if(now>=t){ t += Math.ceil((now-t+1)/KVK.CYCLE_MS)*KVK.CYCLE_MS; } return t; }

// Which day of the KvK are we on, and what is it called?
// Returns null when we're between events.
function kvkPhase(now){
  if(now===undefined) now = Date.now();
  var day1 = currentKvKDay1(now);
  var end  = day1 + KVK.TOTAL_DAYS*86400000;
  if(now < day1 || now >= end) return null;              // between KvKs
  var dayIdx = Math.floor((now - day1)/86400000) + 1;    // 1..6
  var isBattle = dayIdx > KVK.PREP_DAYS;
  return {
    day1: day1,
    end: end,
    dayIndex: dayIdx,
    isBattleDay: isBattle,
    label: isBattle ? 'KvK Battle Day' : ('KvK Prep Day ' + dayIdx),
    dayEnd: day1 + dayIdx*86400000,
    battleStart: day1 + KVK.PREP_DAYS*86400000
  };
}
function _kvkFmt(ms){
  let diff=Math.max(0,ms);
  const d=Math.floor(diff/86400000); diff%=86400000;
  const h=Math.floor(diff/3600000); diff%=3600000;
  const m=Math.floor(diff/60000); diff%=60000;
  const s=Math.floor(diff/1000);
  return (d?d+'d ':'')+String(h).padStart(2,'0')+'h '+String(m).padStart(2,'0')+'m '+String(s).padStart(2,'0')+'s';
}
function updateKvK(){
  const el=document.getElementById('kvkCountdown'); if(!el) return;
  const lbl=document.getElementById('kvkLabel');
  const now=Date.now();
  const ph=kvkPhase(now);

  // Between KvKs — count down to the next one.
  if(!ph){
    if(lbl) lbl.textContent='⚔️ Next KvK';
    el.style.color='#6ab0ff';
    el.textContent=_kvkFmt(nextKvKStart(now)-now);
    return;
  }

  // Inside a KvK — name the phase, then count down to what matters next.
  if(lbl) lbl.textContent=(ph.isBattleDay?'⚔️ ':'⛏️ ')+ph.label;

  let target=null, suffix='';
  try {
    const sch=msSchedule(now);
    let soonest=null, which=null;
    Object.keys(sch.boards).forEach(function(b){
      const dl=sch.boards[b].deadline;
      if(dl>now && (soonest===null || dl<soonest)){ soonest=dl; which=b; }
    });
    if(soonest!==null){
      target=soonest;
      const _bm=(typeof MS_BOARD_META!=='undefined' && MS_BOARD_META[which]) ? MS_BOARD_META[which].label : which;
      suffix=' · '+_bm+' closes';
    }
  } catch(e){}

  if(target===null){
    if(!ph.isBattleDay){ target=ph.battleStart; suffix=' · to Battle Day'; }
    else { target=ph.end; suffix=' · KvK ends'; }
  }

  el.style.color = ph.isBattleDay ? '#e04545' : 'var(--gold)';
  el.textContent = _kvkFmt(target-now) + suffix;
}
// ════════════ KvK SCHEDULE (Minister Spots automation timing) ════════════
// Board → day offset from KvK Day 1.  Day 1 Construction=buildings, Day 2 Research, Day 4 Troops.
const MS_BOARD_DAY_OFFSET = KVK.BOARD_DAY;
const _MS_DAY = 86400000, _MS_H = 3600000;
// Admin override for the next KvK Day-1 start (setter arrives in a later phase). Read-only here.
// Day-1 start (00:00 UTC) of the currently-active or next KvK. Unlike nextKvKStart, this stays
// anchored to the CURRENT KvK during the event window, so mid-event allocation (e.g. Troops on
// Day 4) computes against the right cycle instead of rolling forward to the next one.
function currentKvKDay1(now){
  var k = Math.floor((now - KVK.ANCHOR) / KVK.CYCLE_MS);
  for(var i=k-1; i<=k+1; i++){
    var day1 = KVK.ANCHOR + i*KVK.CYCLE_MS;
    if(now >= day1 - KVK.OPEN_LEAD_MS && now < day1 + KVK.TOTAL_DAYS*_MS_DAY) return day1;
  }
  return nextKvKStart(now);
}
// Full computed schedule for the active/next KvK. All values are epoch ms (UTC).
function msSchedule(now){
  if(now===undefined) now = Date.now();
  var day1 = currentKvKDay1(now);
  var sched = {
    day1: day1,
    openAt:  day1 - KVK.OPEN_LEAD_MS,          // opens the moment the previous KvK ends
    clearAt: day1 - KVK.OPEN_LEAD_MS,
    endAt:   day1 + KVK.TOTAL_DAYS*_MS_DAY,
    boards:{}
  };
  Object.keys(MS_BOARD_DAY_OFFSET).forEach(function(b){
    var dStart = day1 + MS_BOARD_DAY_OFFSET[b]*_MS_DAY;
    sched.boards[b] = {
      dayStart: dStart,
      deadline: dStart - KVK.CLOSE_LEAD_MS - 60000, // submissions close 24h01m before the day
      allocAt:  dStart - KVK.CLOSE_LEAD_MS          // allocation runs 24h before (1 min after close)
    };
  });
  return sched;
}
var _MS_MON = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
function fmtUTCDate(ms){
  var d = new Date(ms);
  return d.getUTCDate()+' '+_MS_MON[d.getUTCMonth()]+' '+d.getUTCFullYear();
}
function fmtUTCDateTime(ms){
  var d = new Date(ms);
  return fmtUTCDate(ms)+', '+String(d.getUTCHours()).padStart(2,'0')+':'+String(d.getUTCMinutes()).padStart(2,'0')+' UTC';
}

onEachSecond(updateClock); updateClock();

// ════════════ HELPERS ════════════
function fmtSec(s){
  s=Math.max(0,Math.round(s));
  const h=Math.floor(s/3600),m=Math.floor((s%3600)/60),ss=s%60;
  if(h>0) return h+':'+String(m).padStart(2,'0')+':'+String(ss).padStart(2,'0');
  return String(m).padStart(2,'0')+':'+String(ss).padStart(2,'0');
}
function fmtHMS(s){
  s=Math.max(0,Math.round(s));
  return Math.floor(s/3600)+':'+String(Math.floor((s%3600)/60)).padStart(2,'0')+':'+String(s%60).padStart(2,'0');
}
function toast(msg){
  const t=document.getElementById('toast'); t.textContent=msg||'Copied!'; t.classList.add('show');
  setTimeout(()=>t.classList.remove('show'),1800);
}
function copyText(text, silent){
  const done=()=>{ if(!silent) toast('Copied!'); };
  const fallback=()=>{
    try{
      const el=document.createElement('textarea'); el.value=text;
      el.setAttribute('readonly','');
      el.style.position='fixed'; el.style.top='0'; el.style.left='0'; el.style.opacity='0';
      document.body.appendChild(el);
      if(/ipad|iphone|ipod/i.test(navigator.userAgent)){
        // iOS Safari: plain select() does not work — need a real Range + setSelectionRange
        el.contentEditable=true;
        const range=document.createRange(); range.selectNodeContents(el);
        const sel=window.getSelection(); sel.removeAllRanges(); sel.addRange(range);
        el.setSelectionRange(0,999999);
      } else { el.select(); }
      const ok=document.execCommand('copy'); document.body.removeChild(el);
      if(ok){ done(); return Promise.resolve(); }
      copyShowManual(text);
      return Promise.reject(new Error('copy failed'));
    }catch(e){ copyShowManual(text); return Promise.reject(e); }
  };
  // Clipboard API silently fails when the page is not focused (e.g. user just
  // came back from the game app) — skip straight to the fallback in that case.
  if(navigator.clipboard&&navigator.clipboard.writeText&&window.isSecureContext&&document.hasFocus()){
    return navigator.clipboard.writeText(text).then(()=>{ done(); }).catch(()=>fallback());
  }
  return fallback();
}
// Last-resort manual copy: show the text in a modal so nothing is ever lost mid-battle.
function copyShowManual(text){
  let ov=document.getElementById('copyManualOverlay');
  if(!ov){
    ov=document.createElement('div'); ov.id='copyManualOverlay';
    ov.style.cssText='position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(0,0,0,.6);display:flex;align-items:center;justify-content:center;z-index:9999;padding:20px';
    ov.onclick=function(e){ if(e.target===ov) ov.style.display='none'; };
    document.body.appendChild(ov);
  }
  ov.innerHTML='<div style="background:var(--bg3);border:1px solid var(--border);border-radius:10px;padding:16px;max-width:420px;width:100%">'+
    '<div style="font-weight:700;color:var(--accent2);margin-bottom:8px;font-family:var(--head)">Automatic copy failed</div>'+
    '<div style="font-size:12px;color:var(--text2);margin-bottom:8px">Tap and hold (or Ctrl+C) the text below, then choose Copy.</div>'+
    '<textarea id="copyManualText" readonly style="width:100%;height:120px;font-family:var(--mono);font-size:12px;background:var(--bg4);color:var(--text);border:1px solid var(--border);border-radius:6px;padding:8px"></textarea>'+
    '<button class="btn btn-ghost btn-sm" style="margin-top:8px;width:100%" onclick="document.getElementById(&quot;copyManualOverlay&quot;).style.display=&quot;none&quot;">Close</button></div>';
  const ta=document.getElementById('copyManualText'); if(ta){ ta.focus(); ta.select(); }
  ov.style.display='flex';
  const _ta=document.getElementById('copyManualText'); if(_ta) _ta.value=text;
}
function uid(){return Math.random().toString(36).slice(2,8);}

// ════════════ COORDINATOR ════════════
function setLandNow(){
  const n=new Date(); n.setUTCMinutes(n.getUTCMinutes()+5);
  document.getElementById('landTime').value=String(n.getUTCHours()).padStart(2,'0')+':'+String(n.getUTCMinutes()).padStart(2,'0')+':'+String(n.getUTCSeconds()).padStart(2,'0');
  document.getElementById('landDate').value=n.toISOString().slice(0,10);
}
function calcLaunchTimes(){
  const tv=document.getElementById('landTime').value; if(!tv){alert('Enter land time.');return;}
  const [hh,mm,ss]=tv.split(':').map(Number);
  const dv=document.getElementById('landDate').value;
  const base=dv?new Date(dv+'T00:00:00Z'):(()=>{const d=new Date();d.setUTCHours(0,0,0,0);return d;})();
  const landMs=base.getTime()+hh*3600000+mm*60000+(ss||0)*1000;
  const lines=document.getElementById('launchLines'); lines.innerHTML='';
  if(S.leaders.length===0){lines.innerHTML='<div style="color:var(--text3);font-size:13px">No rally leaders added yet.</div>';document.getElementById('launchOutput').style.display='block';return;}
  S.leaders.forEach(l=>{
    const lMs=landMs-l.march*1000; const lt=new Date(lMs);
    l.launchTimeStr=String(lt.getUTCHours()).padStart(2,'0')+':'+String(lt.getUTCMinutes()).padStart(2,'0')+':'+String(lt.getUTCSeconds()).padStart(2,'0');
    l.landTimeStr=tv;
    const tb=\`<span class="badge badge-\${l.tier.toLowerCase()}">\${l.tier}</span>\`;
    const cs=\`\${l.name} → Launch at \${l.launchTimeStr} UTC (march \${l.march}s → land \${tv} UTC)\`;
    const div=document.createElement('div'); div.className='copy-line';
    div.innerHTML=\`<span><strong style="color:var(--text);font-size:14px">\${l.name}</strong> \${tb} &nbsp;→ launch at <span class="launch-time">\${l.launchTimeStr}</span> <span style="color:var(--text3);font-size:12px">(march \${l.march}s)</span></span><span style="font-size:10px;color:var(--text3)">click to copy</span>\`;
    div.onclick=()=>copyText(cs); lines.appendChild(div);
  });
  document.getElementById('launchOutput').style.display='block';
  renderLeaderTable();
  syncQueuePush();
}
function copyAllLaunch(){
  const tv=document.getElementById('landTime').value; if(!tv||!S.leaders.length) return;
  const lines=S.leaders.map(l=>\`\${l.name} (\${l.tier}) → Launch \${l.launchTimeStr||'??:??:??'} UTC | March \${l.march}s | Land \${tv} UTC\`);
  lines.unshift(\`=== SVS Launch Orders — Land: \${tv} UTC ===\`);
  copyText(lines.join('\\n'));
}
function addLeader(){
  const _rn=document.getElementById('rlName');
  if(!_rn) return;                       // page-coordinator removed — bsAddLeaderById() is the live path
  const name=_rn.value.trim();
  const march=parseInt(document.getElementById('rlMarch').value);
  const tier=document.getElementById('rlTier').value;
  const dur=parseInt(document.getElementById('rlDur').value);
  const teamId=document.getElementById('rlTeam').value||null;
  if(!name||isNaN(march)){alert('Enter name and march time.');return;}
  S.leaders.push({id:uid(),name,march,tier,dur,teamId,status:'free',timerEnd:null,launchTimeStr:null,landTimeStr:null});
  document.getElementById('rlName').value=''; document.getElementById('rlMarch').value='';
  renderLeaderTable(); renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy();
  syncQueuePush();
}
function removeLeader(id){
  S.leaders=S.leaders.filter(l=>l.id!==id);
  renderLeaderTable(); renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy();
  syncQueuePush();
}
function updateLeaderMarch(id, value){
  const march=parseInt(value);
  if(isNaN(march)||march<1||march>300) return;
  const l=S.leaders.find(x=>x.id===id);
  if(l){ l.march=march; renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy(); syncQueuePush(); }
}
function startRallyTimer(id){
  const l=S.leaders.find(x=>x.id===id); if(!l) return;
  const t=nowSync();
  l.status='locked';
  l.timerEnd=t+l.dur*1000;
  // cooldown = rally dur + 2x march
  l.cooldownEnd=t+l.dur*1000+l.march*2*1000;
  renderLeaderTable(); syncQueuePush();
}
function stopTimer(id){
  const l=S.leaders.find(x=>x.id===id); if(!l) return;
  l.status='free'; l.timerEnd=null; l.cooldownEnd=null; renderLeaderTable(); syncQueuePush();
}
function renderLeaderTable(){
  // update team dropdown
  const sel=document.getElementById('rlTeam');
  if(!sel) return;
  const cur=sel.value;
  sel.innerHTML='<option value="">No team</option>'+S.teams.map(t=>\`<option value="\${t.id}">\${t.name}</option>\`).join('');
  if(cur) sel.value=cur;

  const tbody=document.getElementById('leaderBody');
  if(!S.leaders.length){tbody.innerHTML='<tr><td colspan="9" style="color:var(--text3);text-align:center;padding:18px">No leaders added yet.</td></tr>';return;}
  tbody.innerHTML=S.leaders.map(l=>{
    const now=Date.now();
    const dot=l.status==='locked'?'dot-locked':'dot-free';
    const stxt=l.status==='locked'?'IN RALLY':'FREE';
    const tb=\`<span class="badge badge-\${l.tier.toLowerCase()}">\${l.tier}</span>\`;
    const team=S.teams.find(t=>t.id===l.teamId);
    const teamTxt=team?\`<span style="font-size:12px;color:var(--text3)">\${team.name}</span>\`:'<span style="color:var(--text3);font-size:11px">—</span>';
    const lt=l.launchTimeStr?\`<span class="mono" style="color:var(--gold)">\${l.launchTimeStr}</span>\`:'<span style="color:var(--text3)">—</span>';
    const ti=l.timerEnd?\`<span class="mono" id="ct\${l.id}" style="color:var(--accent2)">—</span>\`:'<span style="color:var(--text3)">—</span>';
    // cooldown display
    let cdTxt='<span style="color:var(--text3)">—</span>';
    if(l.cooldownEnd){
      const cdRem=(l.cooldownEnd-now)/1000;
      if(cdRem>0) cdTxt=\`<span class="mono" id="cd\${l.id}" style="color:#a855f7">—</span>\`;
      else cdTxt=\`<span style="color:var(--green);font-size:12px">✓ FREE</span>\`;
    }
    const startBtn=l.status==='free'
      ?\`<button class="btn btn-primary btn-sm" onclick="startRallyTimer('\${l.id}')">▶ \${l.dur===300?'5':'10'}m</button>\`
      :\`<button class="btn btn-danger btn-sm" onclick="stopTimer('\${l.id}')">■ Stop</button>\`;
    return \`<tr class="\${l.status==='locked'?'locked-row':''}">
      <td><strong>\${l.name}</strong></td>
      <td><input type="number" min="1" max="300" value="\${l.march}" style="width:58px;font-family:var(--mono);font-size:13px;background:var(--bg4);border:1px solid var(--border2);border-radius:4px;padding:4px 6px;color:var(--text);text-align:center" onchange="updateLeaderMarch('\${l.id}',this.value)">s</td>
      <td>\${tb}</td><td>\${teamTxt}</td>
      <td><span class="dot \${dot}"></span>\${stxt}</td>
      <td class="mono" style="font-size:12px">\${l.dur===300?'5 min':'10 min'}</td>
      <td>\${lt}</td><td>\${ti}</td><td>\${cdTxt}</td>
      <td><div style="display:flex;gap:5px">\${startBtn} <button class="btn btn-ghost btn-sm" onclick="removeLeader('\${l.id}')">✕</button></div></td>
    </tr>\`;
  }).join('');
}
function tickTimers(){
  // Cheap bail-out: nothing running and no panel on screen means no work to do.
  // This ran twice a second over the whole roster even with zero live rallies.
  if(document.hidden) return;
  if(!document.getElementById('activeTimers') && !S.leaders.some(function(l){ return l.timerEnd || l.cooldownEnd; })) return;
  const now=Date.now();
  let needsRender=false;
  S.leaders.forEach(l=>{
    // rally timer
    if(l.timerEnd){
      const rem=(l.timerEnd-now)/1000;
      const el=document.getElementById('ct'+l.id);
      if(rem<=0){
        l.status='free'; l.timerEnd=null; needsRender=true;
      } else if(el){
        el.textContent=fmtSec(rem);
        el.style.color=rem<30?'#e05555':rem<60?'var(--gold)':'var(--accent2)';
      }
    }
    // cooldown timer
    if(l.cooldownEnd){
      const cdRem=(l.cooldownEnd-now)/1000;
      const cdEl=document.getElementById('cd'+l.id);
      if(cdRem<=0){
        l.cooldownEnd=null; needsRender=true;
      } else if(cdEl){
        cdEl.textContent=fmtSec(cdRem);
        cdEl.style.color=cdRem<30?'var(--green)':'#a855f7';
      }
    }
  });
  if(needsRender) renderLeaderTable();

// active timers panel
  const panel=document.getElementById('activeTimers');
  if(!panel) return;
  const active=S.leaders.filter(l=>l.timerEnd);
  if(!active.length){panel.innerHTML='<div style="color:var(--text3);font-size:13px">No active rallies.</div>';return;}
  panel.innerHTML=active.map(l=>{
    const rem=Math.max(0,(l.timerEnd-now)/1000);
    const pct=Math.round((1-rem/l.dur)*100);
    const col=rem<30?'#e05555':rem<60?'var(--gold)':'var(--accent2)';
    const cdRem=l.cooldownEnd?Math.max(0,(l.cooldownEnd-now)/1000):0;
    return \`<div style="margin-bottom:10px">
      <div style="display:flex;justify-content:space-between;margin-bottom:4px">
        <span><strong>\${l.name}</strong> <span class="badge badge-\${l.tier.toLowerCase()}">\${l.tier}</span></span>
        <span class="mono" style="color:\${col};font-size:18px">\${fmtSec(rem)}</span>
      </div>
      <div style="background:var(--bg4);height:5px;border-radius:99px;overflow:hidden;margin-bottom:4px">
        <div style="height:100%;width:\${pct}%;background:\${col};border-radius:99px;transition:width .5s"></div>
      </div>
      \${cdRem>0?\`<div style="font-size:11px;color:#a855f7">Cooldown (free in): <span class="mono">\${fmtSec(cdRem)}</span></div>\`:''}
    </div>\`;
  }).join('');
}
setInterval(tickTimers,500);
renderLeaderTable();

// ════════════ TEAM SETUP ════════════
function addTeam(){
  const _nt=document.getElementById('newTeamName');
  if(!_nt) return;                       // page-setup removed — bsAddTeam() is the live path
  const name=_nt.value.trim();
  if(!name) return;
  S.teams.push({id:uid(),name,alliance:null});
  _nt.value='';
  renderSetup(); renderLeaderTable();
  if(typeof renderBattleStrategy==='function') renderBattleStrategy();
  syncQueuePush();
}
function removeTeam(id){
  S.teams=S.teams.filter(t=>t.id!==id);
  S.leaders.forEach(l=>{if(l.teamId===id)l.teamId=null;});
  renderSetup(); renderLeaderTable(); if(typeof renderBattleStrategy==='function') renderBattleStrategy();
  syncQueuePush();
}
function assignTeam(teamId,alliance){
  const t=S.teams.find(x=>x.id===teamId);
  if(t) t.alliance=(alliance===null||t.alliance===alliance)?null:alliance;
  renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy();
  syncQueuePush();
}
function updateAllianceNames(){
  if(typeof bsEnsureAlliances==='function') bsEnsureAlliances();
  const gn=((S.alliances||[])[0]||{}).name||'';
  const an=((S.alliances||[])[1]||{}).name||'';
  ['garrisonName','attackName'].forEach((id,i)=>{
    const el=document.getElementById(id); if(el) el.textContent=(i===0?gn:an)?'('+(i===0?gn:an)+')':'';
  });
  const gTitle=document.getElementById('bsGarrisonTitle');
  const aTitle=document.getElementById('bsAttackTitle');
  if(gTitle) gTitle.textContent=gn||'Garrison Alliance';
  if(aTitle) aTitle.textContent=an||'Attacking Alliance';
  syncQueuePush();
}

let dragTeamId=null;
function onTeamDragStart(e,teamId){ dragTeamId=teamId; e.dataTransfer.effectAllowed='move'; e.currentTarget.style.opacity='0.5'; }
function onTeamDragEnd(e){ e.currentTarget.style.opacity='1'; dragTeamId=null; }
function onDropZone(e,alliance){
  e.preventDefault();
  document.querySelectorAll('.drop-zone').forEach(z=>z.classList.remove('drag-over'));
  if(!dragTeamId) return;
  const t=S.teams.find(x=>x.id===dragTeamId);
  if(t){ t.alliance=alliance; renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy(); toast(\`Team moved to \${alliance==='garrison'?'Garrison':'Attacking'}\`); syncQueuePush(); }
}
function onDropZoneUnassign(e){
  e.preventDefault();
  document.querySelectorAll('.drop-zone').forEach(z=>z.classList.remove('drag-over'));
  if(!dragTeamId) return;
  const t=S.teams.find(x=>x.id===dragTeamId);
  if(t){ t.alliance=null; renderSetup(); if(typeof renderBattleStrategy==='function') renderBattleStrategy(); toast('Team unassigned'); syncQueuePush(); }
}
function onDragOver(e){ e.preventDefault(); e.currentTarget.classList.add('drag-over'); }
function onDragLeave(e){ e.currentTarget.classList.remove('drag-over'); }

function renderSetup(){
  const gList=document.getElementById('garrisonTeamList');
  if(!gList) return;
  const aList=document.getElementById('attackTeamList');
  const tList=document.getElementById('teamsList');
  if(!tList) return;

  // drop zones in the alliance cards
  function dropZoneHTML(alliance, teams){
    const inner=teams.length?teams.map(t=>draggableTeamCard(t)).join(''):'<div style="color:var(--text3);font-size:12px;padding:8px 0">Drop a team here or use buttons below.</div>';
    return \`<div class="drop-zone" 
      ondragover="onDragOver(event)" ondragleave="onDragLeave(event)" ondrop="onDropZone(event,'\${alliance}')"
      style="min-height:60px;border:2px dashed var(--border);border-radius:6px;padding:8px;transition:border-color .15s">
      \${inner}
    </div>\`;
  }
  const gTeams=S.teams.filter(t=>t.alliance==='garrison');
  const aTeams=S.teams.filter(t=>t.alliance==='attack');
  if(gList) gList.innerHTML=dropZoneHTML('garrison',gTeams);
  if(aList) aList.innerHTML=dropZoneHTML('attack',aTeams);

  if(!S.teams.length){tList.innerHTML='<div style="color:var(--text3);font-size:13px">No teams created yet.</div>';return;}

  // unassigned drop zone
  const unassigned=S.teams.filter(t=>!t.alliance);
  tList.innerHTML=\`
    <div style="font-size:11px;color:var(--text3);letter-spacing:.08em;text-transform:uppercase;margin-bottom:8px">
      💡 Drag teams into the alliance boxes above, or use the buttons
    </div>
    \${S.teams.map(t=>{
      const leaders=S.leaders.filter(l=>l.teamId===t.id);
      const allianceTag=t.alliance
        ?\`<span class="badge" style="\${t.alliance==='garrison'?'background:rgba(42,127,255,.18);color:#6ab0ff;border:1px solid rgba(42,127,255,.35)':'background:rgba(46,204,113,.12);color:#5ddb8a;border:1px solid rgba(46,204,113,.3)'}">\${t.alliance==='garrison'?'🏰 Garrison':'⚔️ Attacking'}</span>\`
        :'<span style="color:var(--text3);font-size:12px">Unassigned</span>';
      return \`<div class="team-mgmt" draggable="true"
        ondragstart="onTeamDragStart(event,'\${t.id}')" ondragend="onTeamDragEnd(event)"
        style="cursor:grab;background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:12px 14px;margin-bottom:10px;transition:border-color .15s">
        <div class="team-row" style="border:none;padding:0 0 8px 0">
          <span style="font-size:16px;margin-right:8px;color:var(--text3)">⠿</span>
          <strong style="font-size:14px;flex:1">\${t.name}</strong>
          \${allianceTag}
          <button class="btn btn-garrison btn-sm" onclick="assignTeam('\${t.id}','garrison')">🏰 Garrison</button>
          <button class="btn btn-attack btn-sm" onclick="assignTeam('\${t.id}','attack')">⚔️ Attack</button>
          \${t.alliance?\`<button class="btn btn-ghost btn-sm" onclick="assignTeam('\${t.id}',null)">✕ Remove</button>\`:''}
          <button class="btn btn-danger btn-sm" onclick="removeTeam('\${t.id}')">🗑</button>
        </div>
        <div style="display:flex;flex-wrap:wrap;gap:6px">
          \${leaders.length
            ?leaders.map(l=>\`<span style="background:var(--bg3);border:1px solid var(--border);border-radius:4px;padding:3px 9px;font-size:12px"><span class="badge badge-\${l.tier.toLowerCase()}" style="margin-right:4px">\${l.tier}</span>\${l.name} <span style="color:var(--text3);font-family:var(--mono);font-size:10px">\${l.march}s</span></span>\`).join('')
            :'<span style="color:var(--text3);font-size:12px">No leaders — assign in Rally Coordinator</span>'}
        </div>
      </div>\`;
    }).join('')}\`;
}
function draggableTeamCard(t){
  const leaders=S.leaders.filter(l=>l.teamId===t.id);
  return \`<div draggable="true" ondragstart="onTeamDragStart(event,'\${t.id}')" ondragend="onTeamDragEnd(event)"
    style="background:var(--bg3);border:1px solid var(--border);border-radius:5px;padding:7px 10px;margin-bottom:5px;cursor:grab;display:flex;align-items:center;gap:8px">
    <span style="color:var(--text3);font-size:14px">⠿</span>
    <div style="flex:1">
      <div style="font-weight:600;font-size:13px">\${t.name}</div>
      <div style="font-size:11px;color:var(--text3);margin-top:2px">\${leaders.map(l=>l.name).join(', ')||'No leaders'}</div>
    </div>
  </div>\`;
}
renderSetup();

// ════════════ PET BUFFS ════════════
const PET_DUR = 2.5 * 3600 * 1000; // 2.5h in ms
const WARN_MS = 15 * 60 * 1000;    // warn at 15 min left

function renderPetGrid(){
  const grid=document.getElementById('petGrid'); if(!grid) return;
  if(!S.leaders.length){
    grid.innerHTML='<div style="color:var(--text3);font-size:13px">No leaders added yet. Add leaders in Rally Coordinator.</div>';
    return;
  }
  // init pet state if missing
  S.leaders.forEach(l=>{ if(!l.pet) l.pet={active:false,startMs:null}; });
  grid.innerHTML=S.leaders.map(l=>{
    const p=l.pet;
    const now=Date.now();
    let cardCls='',timerTxt='—',timerCls='idle',btnTxt='▶ Activate',btnCls='off';
    if(p.active && p.startMs){
      const elapsed=now-p.startMs;
      const rem=PET_DUR-elapsed;
      if(rem<=0){
        p.active=false; p.startMs=null;
        cardCls='expired'; timerTxt='EXPIRED'; timerCls='expired'; btnTxt='▶ Activate'; btnCls='off';
      } else {
        const s=Math.ceil(rem/1000);
        timerTxt=fmtSec(s);
        if(rem<=WARN_MS){ cardCls='expiring'; timerCls='expiring'; }
        else { cardCls='active'; timerCls='active'; }
        btnTxt='■ Stop'; btnCls='on';
      }
    }
    return \`<div class="pet-card \${cardCls}" id="petcard-\${l.id}">
      <div class="pet-name">\${l.name}</div>
      <div class="pet-tier"><span class="badge badge-\${l.tier.toLowerCase()}">\${l.tier}</span></div>
      <div class="pet-timer \${timerCls}" id="pettimer-\${l.id}">\${timerTxt}</div>
      <button class="pet-toggle \${btnCls}" onclick="petToggle('\${l.id}')">\${btnTxt}</button>
    </div>\`;
  }).join('');
}

function petToggle(leaderId){
  const l=S.leaders.find(x=>x.id===leaderId); if(!l) return;
  if(!l.pet) l.pet={active:false,startMs:null};
  if(l.pet.active){ l.pet.active=false; l.pet.startMs=null; }
  else { l.pet.active=true; l.pet.startMs=nowSync(); }
  renderPetGrid();
  syncQueuePush();
}

function petActivateAll(){
  S.leaders.forEach(l=>{ if(!l.pet) l.pet={active:false,startMs:null}; l.pet.active=true; l.pet.startMs=nowSync(); });
  renderPetGrid();
  syncQueuePush();
}
function petResetAll(){
  S.leaders.forEach(l=>{ if(l.pet){ l.pet.active=false; l.pet.startMs=null; } });
  renderPetGrid();
  syncQueuePush();
}

function tickPets(){
  if(!S.leaders.length) return;
  const now=nowSync();
  let healed=false;
  S.leaders.forEach(function(l){ if(l.pet&&l.pet.active&&!l.pet.startMs){ l.pet.active=false; healed=true; } });
  if(healed){ if(typeof renderBattleStrategy==='function') renderBattleStrategy(); if(typeof syncQueuePush==='function') syncQueuePush(); }
  S.leaders.forEach(l=>{
    if(!l.pet||!l.pet.active||!l.pet.startMs) return;
    const rem=PET_DUR-(now-l.pet.startMs);
    const expired=rem<=0;
    if(expired){ l.pet.active=false; l.pet.startMs=null; }
    const expiring=!expired&&rem<=WARN_MS;
    const txt=expired?'EXPIRED':fmtSec(Math.ceil(rem/1000));
    // Pet Planner card
    const timerEl=document.getElementById('pettimer-'+l.id);
    if(timerEl){
      const cardEl=document.getElementById('petcard-'+l.id);
      const btnEl=cardEl?cardEl.querySelector('.pet-toggle'):null;
      if(expired){ timerEl.textContent='EXPIRED'; timerEl.className='pet-timer expired'; if(cardEl)cardEl.className='pet-card expired'; if(btnEl){ btnEl.textContent='▶ Activate'; btnEl.className='pet-toggle off'; } }
      else { timerEl.textContent=txt; timerEl.className='pet-timer '+(expiring?'expiring':'active'); if(cardEl)cardEl.className='pet-card '+(expiring?'expiring':'active'); }
    }
    // Battle Strategy card
    const bsFill=document.getElementById('bspetfill-'+l.id);
    const bsLabel=document.getElementById('bspetlabel-'+l.id);
    if(bsFill&&bsLabel){
      if(expired){ bsFill.className='bs-pet-bar-fill off'; bsFill.style.width='0%'; bsLabel.className='bs-pet-label off'; bsLabel.textContent='No pet — tap to start'; }
      else { const cls=expiring?'warn':'on'; bsFill.className='bs-pet-bar-fill '+cls; bsFill.style.width=Math.max(0,Math.min(100,rem/PET_DUR*100))+'%'; bsLabel.className='bs-pet-label '+cls; bsLabel.textContent=txt; }
    }
  });
}
onEachSecond(tickPets);

// ── Pet Activation Plan (Battle Strategy) — arm a batch of leaders to auto-activate at a UTC time ──
let bsPetPlans=[]; let bsPetSel=[];
function bsPetSelToggle(id){ const i=bsPetSel.indexOf(id); if(i>=0)bsPetSel.splice(i,1); else bsPetSel.push(id); renderPetPlanChips(); }
function bsAddPetPlan(){
  const inp=document.getElementById('bsPetPlanTime'); if(!inp) return;
  const v=inp.value; if(!v){ toast('Pick a UTC time'); return; }
  if(!bsPetSel.length){ toast('Select at least one leader'); return; }
  const parts=v.split(':'); const hh=parseInt(parts[0],10), mm=parseInt(parts[1],10);
  const now=new Date(nowSync());
  let t=Date.UTC(now.getUTCFullYear(),now.getUTCMonth(),now.getUTCDate(),hh,mm,0);
  if(t<=nowSync()) t+=86400000;
  bsPetPlans.push({id:'pp'+Date.now(),targetMs:t,hh:hh,mm:mm,leaderIds:bsPetSel.slice(),fired:false});
  bsPetSel=[]; renderPetPlans(); toast('Plan added'); syncQueuePush();
}
function bsRemovePetPlan(id){ bsPetPlans=bsPetPlans.filter(p=>p.id!==id); renderPetPlans(); syncQueuePush(); }

// Pet plans are fired by the server on a Durable Object alarm, so they go off at the
// planned instant whether or not anyone has the app open. This is now display-only:
// the client just re-renders whatever the server tells it.
function bsFirePetPlans(){ /* server-driven — see KingdomState.alarm() */ }


function renderPetPlanChips(){
  const el=document.getElementById('bsPetSelChips'); if(!el) return;
  const planned={};
  bsPetPlans.forEach(function(p){ if(!p.fired) p.leaderIds.forEach(function(id){ planned[id]=true; }); });
  el.innerHTML = S.leaders.length ? S.leaders.map(function(l){
    const on=bsPetSel.indexOf(l.id)>=0;
    const has=!!planned[l.id];
    const bd=on?'var(--accent)':(has?'var(--green)':'var(--border)');
    const bg=on?'rgba(201,165,92,.15)':(has?'rgba(124,200,121,.12)':'var(--bg3)');
    const cl=on?'var(--accent2)':(has?'var(--green)':'var(--text2)');
    return '<span onclick="bsPetSelToggle('+"'"+l.id+"'"+')" title="'+(has?'Already in a pet activation plan':'')+'" style="cursor:pointer;user-select:none;font-size:12px;padding:4px 10px;border-radius:14px;border:1px solid '+bd+';background:'+bg+';color:'+cl+'">'+(has?'🐾 ':'')+l.name+'</span>';
  }).join('') : '<span style="color:var(--text3);font-size:12px">No leaders yet.</span>';
}
function renderPetPlanList(){
  const el=document.getElementById('bsPetPlanList'); if(!el) return;
  if(!bsPetPlans.length){ el.innerHTML='<div style="color:var(--text3);font-size:12px">No plans yet. Select leaders, pick a UTC time, and add a plan.</div>'; return; }
  const now=Date.now();
  el.innerHTML=bsPetPlans.map(function(p){
    const hhmm=String(p.hh).padStart(2,'0')+':'+String(p.mm).padStart(2,'0');
    let status;
    if(p.fired) status='<span style="color:#c084fc">✓ Activated</span>';
    else status='<span style="color:var(--gold)">in '+fmtSec(Math.ceil(Math.max(0,p.targetMs-now)/1000))+'</span>';
    const names=p.leaderIds.map(function(id){ const l=S.leaders.find(function(x){return x.id===id;}); return l?l.name:'?'; }).join(', ');
    return '<div style="padding:8px 10px;background:var(--bg3);border:1px solid var(--border);border-radius:6px;margin-bottom:6px">'+
      '<div style="display:flex;align-items:center;gap:10px">'+
        '<span style="font-family:var(--mono);color:var(--text);font-size:14px">'+hhmm+' UTC</span>'+
        '<span style="color:var(--text2);font-size:12px">'+p.leaderIds.length+' leader'+(p.leaderIds.length===1?'':'s')+'</span>'+
        '<span style="font-size:12px">'+status+'</span>'+
        '<span style="flex:1"></span>'+
        '<span onclick="bsRemovePetPlan('+"'"+p.id+"'"+')" style="cursor:pointer;color:var(--text3);font-size:14px;padding:6px 8px" title="Remove">✕</span>'+
      '</div>'+
      '<div style="color:var(--text3);font-size:11px;margin-top:4px;line-height:1.5">'+names+'</div>'+
    '</div>';
  }).join('');
}
function renderPetPlans(){ renderPetPlanChips(); renderPetPlanList(); }
onEachSecond(function(){ bsFirePetPlans(); renderPetPlanList(); }, 'strategy');
renderPetGrid();

// ════════════ BATTLE STRATEGY ════════════
const BS_TURRETS = [{name:'North'},{name:'East'},{name:'South'},{name:'West'}];
// assignment state per leader: {slotType:'pool'|'turret'|'team', slotId: turretIndex|teamId|null}
function bsGetAssignment(leaderId){
  const l=S.leaders.find(x=>x.id===leaderId);
  if(!l) return {slotType:'pool',slotId:null};
  if(!l.bsSlot) l.bsSlot={slotType:'pool',slotId:null};
  return l.bsSlot;
}
function bsRemoveFromSlot(leaderId){
  const l=S.leaders.find(x=>x.id===leaderId); if(!l) return;
  l.bsSlot={slotType:'pool',slotId:null};
  renderBattleStrategy(); syncQueuePush();
}

function bsLeaderCardHTML(l){
  const p=l.pet||{active:false,startMs:null};
  let petCls='off',petTxt='No pet — tap to start',petPct=0;
  if(p.active&&p.startMs){
    const rem=PET_DUR-(nowSync()-p.startMs);
    if(rem>0){ petCls=(rem<=WARN_MS)?'warn':'on'; petTxt=fmtSec(Math.ceil(rem/1000)); petPct=Math.max(0,Math.min(100,rem/PET_DUR*100)); }
  }
  // Team color accent reflects the leader's ACTUAL current placement (bsSlot), not the
  // unused legacy l.teamId field — that's what was producing the always-wrong "No team" label.
  const inPool = !l.bsSlot || l.bsSlot.slotType==='pool';
  let placedTeam=null;
  if(l.bsSlot && l.bsSlot.slotType==='team'){ bsEnsureTeamColors(); placedTeam=S.teams.find(t=>t.id===l.bsSlot.slotId); }
  const accent = placedTeam ? ('border-left:4px solid '+placedTeam.color+';') : '';
  const removeBtn = inPool ? '' : '<span onclick="event.stopPropagation();bsRemoveFromSlot(\\''+l.id+'\\')" title="Remove — back to pool" style="cursor:pointer;color:#ff8080;font-size:14px;padding:6px 8px">✕</span>';
  return \`<div class="bs-leader-card" id="bsleader-\${l.id}" style="\${accent}">
    <div class="bs-leader-name" style="display:flex;align-items:center;gap:4px"><span style="flex:1">\${l.name} <span class="badge badge-\${l.tier.toLowerCase()}" style="margin-left:3px">\${l.tier}</span></span>\${removeBtn}<span onclick="event.stopPropagation();bsOpenMoveModal('\${l.id}')" title="Move" style="cursor:pointer;color:var(--text3);font-size:14px;padding:6px 8px">⇄</span></div>
    <div class="bs-leader-meta">March time: \${l.march}s</div>
    <div class="bs-pet-bar" style="cursor:pointer" onclick="bsTogglePet(event,'\${l.id}')" title="Click to toggle 2.5h pet buff"><div class="bs-pet-bar-fill \${petCls}" id="bspetfill-\${l.id}" style="width:\${petPct}%"></div></div>
    <div class="bs-pet-label \${petCls}" id="bspetlabel-\${l.id}" style="cursor:pointer" onclick="bsTogglePet(event,'\${l.id}')">\${petTxt}</div>
  </div>\`;
}

function bsTogglePet(e,leaderId){
  e.stopPropagation();
  petToggle(leaderId);
  renderBattleStrategy();
}

let bsDragLeaderId=null;
function bsOnDragStart(e,leaderId){
  bsDragLeaderId=leaderId;
  e.dataTransfer.effectAllowed='move';
  const el=document.getElementById('bsleader-'+leaderId);
  if(el) el.classList.add('dragging');
}
function bsOnDragEnd(e){
  const el=bsDragLeaderId?document.getElementById('bsleader-'+bsDragLeaderId):null;
  if(el) el.classList.remove('dragging');
  bsDragLeaderId=null;
  document.querySelectorAll('.bs-slot,.bs-team-zone,#bsLeaderPool').forEach(z=>z.classList.remove('drag-over'));
}
function bsOnDragOver(e){ e.preventDefault(); e.currentTarget.classList.add('drag-over'); }
function bsOnDragLeave(e){ e.currentTarget.classList.remove('drag-over'); }
let bsAddModalTarget=null;  // {slotType:'team'|'turret', slotId}
function bsOpenAddModal(slotType, slotId){
  bsAddModalTarget={slotType:slotType, slotId:slotId};
  let ov=document.getElementById('bsAddOverlay');
  if(!ov){ ov=document.createElement('div'); ov.id='bsAddOverlay'; ov.className='bs-modal-overlay'; ov.onclick=function(e){ if(e.target===ov) bsCloseAddModal(); }; document.body.appendChild(ov); }
  ov.style.display='flex';
  bsRenderAddModal();
}
function bsCloseAddModal(){ const ov=document.getElementById('bsAddOverlay'); if(ov) ov.style.display='none'; bsAddModalTarget=null; }
function bsAddTargetLabel(){
  if(!bsAddModalTarget) return '';
  if(bsAddModalTarget.slotType==='turret'){ var tr=BS_TURRETS[bsAddModalTarget.slotId]; return tr?('🗼 '+tr.name):'turret'; }
  var tm=S.teams.find(function(x){return x.id===bsAddModalTarget.slotId;}); return tm?tm.name:'team';
}
function bsAddIsHere(l){
  if(!bsAddModalTarget||!l.bsSlot) return false;
  return l.bsSlot.slotType===bsAddModalTarget.slotType && l.bsSlot.slotId===bsAddModalTarget.slotId;
}
function bsRenderAddModal(){
  const ov=document.getElementById('bsAddOverlay'); if(!ov||!bsAddModalTarget) return;
  bsSortLeaders();
  const rows=S.leaders.map(function(l){
    const onThis=bsAddIsHere(l);
    let where='';
    if(l.bsSlot&&l.bsSlot.slotType==='team'){ const ot=S.teams.find(function(x){return x.id===l.bsSlot.slotId;}); where=(onThis?'here':('on '+(ot?ot.name:'a team'))); }
    else if(l.bsSlot&&l.bsSlot.slotType==='turret'){ const tr=BS_TURRETS[l.bsSlot.slotId]; where=(onThis?'here':('on '+(tr?tr.name:'a turret'))); }
    const placed=l.bsSlot&&l.bsSlot.slotType!=='pool';
    const badge = placed ? '<span style="font-size:10px;color:'+(onThis?'var(--green)':'var(--gold)')+';border:1px solid '+(onThis?'var(--green)':'var(--gold)')+';border-radius:4px;padding:1px 5px">'+where+'</span>' : '';
    const action = onThis ? '<span style="color:var(--green);font-size:14px">✓</span>' : '<span style="color:var(--accent2);font-size:12px">+ add</span>';
    const click = onThis ? '' : ' onclick="bsAddToSlot('+"'"+l.id+"'"+')"';
    return '<div class="bs-add-row'+(onThis?' here':'')+'"'+click+'><span style="flex:1;font-size:13px;color:var(--text)">'+l.name+' <span style="color:var(--text3);font-size:11px">'+l.tier+'</span></span>'+badge+action+'</div>';
  }).join('');
  ov.innerHTML='<div class="bs-modal"><div class="bs-modal-head"><span style="font-family:var(--head);font-weight:600;letter-spacing:.04em;color:var(--accent2);flex:1">Add to '+bsAddTargetLabel()+'</span><span onclick="bsCloseAddModal()" style="cursor:pointer;color:var(--text3);font-size:18px">✕</span></div><div class="bs-modal-list">'+(S.leaders.length?rows:'<div style="color:var(--text3);font-size:12px;padding:10px">No leaders yet.</div>')+'</div></div>';
}
function bsAddToSlot(leaderId){
  const l=S.leaders.find(function(x){return x.id===leaderId;}); if(!l||!bsAddModalTarget) return;
  const tgt=bsAddModalTarget;
  l.bsSlot={slotType:tgt.slotType, slotId:tgt.slotId};
  renderBattleStrategy(); syncQueuePush(); bsRenderAddModal();
}
function bsHexA(hex,a){
  hex=(hex||'').replace('#','');
  if(hex.length!==6) return 'rgba(120,130,150,'+a+')';
  var r=parseInt(hex.substr(0,2),16),g=parseInt(hex.substr(2,2),16),b=parseInt(hex.substr(4,2),16);
  return 'rgba('+r+','+g+','+b+','+a+')';
}
function teamBoxHTML(t){
  const occupants=S.leaders.filter(l=>l.bsSlot&&l.bsSlot.slotType==='team'&&l.bsSlot.slotId===t.id);
  bsEnsureAlliances();
  const pills=S.alliances.map(function(a){
    const active=t.alliance===a.id;
    const st=active
      ? ('background:'+bsHexA(a.color,.28)+';color:'+a.color+';border-color:'+bsHexA(a.color,.65)+';font-weight:700;')
      : ('background:var(--bg4);color:var(--text2);border-color:var(--border2);');
    return '<span class="ally-pill" style="'+st+'" onclick="bsSetTeamAlliance('+"'"+t.id+"'"+','+"'"+a.id+"'"+')">'+a.name+'</span>';
  }).join('');
  return \`<div class="bs-team-box" id="bsteam-\${t.id}" style="background:var(--bg3);border:1.5px solid var(--border);border-radius:8px;padding:10px">
      <div class="bs-team-header" style="display:flex;align-items:center;gap:6px"><span style="flex:1;font-weight:600">\${t.name}</span><span onclick="bsRenameTeam('\${t.id}')" title="Rename" style="cursor:pointer;color:var(--text3);font-size:12px">✎</span><span onclick="bsDeleteTeam('\${t.id}')" title="Delete team" style="cursor:pointer;color:#e0685f;font-size:13px">✕</span></div>
      <div class="bs-alliance-toggle" style="display:flex;gap:5px;flex-wrap:wrap;margin:7px 0 8px">\${pills}</div>
      <button style="width:100%;margin-bottom:8px;background:rgba(201,165,92,.15);border:1.5px solid var(--accent);color:var(--accent2);font-weight:700;font-size:12px;padding:7px;border-radius:6px;cursor:pointer;font-family:var(--head);letter-spacing:.03em" onclick="bsOpenAddModal('team','\${t.id}')">➕ Add Leader</button>
      <div class="bs-team-zone">
        \${occupants.length?occupants.map(o=>bsLeaderCardHTML(o)).join(''):'<div style="color:var(--text3);font-size:12px;padding:8px">No leaders yet.</div>'}
      </div>
    </div>\`;
}
function renderBsAllianceZones(){
  bsEnsureAlliances();
  var el=document.getElementById('bsAllianceZones'); if(!el) return;
  var known={}; S.alliances.forEach(function(a){ known[a.id]=true; });
  var cards='';
  S.alliances.forEach(function(a){
    var teams=S.teams.filter(function(t){return t.alliance===a.id;});
    cards+='<div class="card bs4ally"><div class="card-title" style="color:'+a.color+'">🛡️ '+a.name+'</div>'+
      (teams.length
        ? '<div class="bs4teamgrid">'+teams.map(teamBoxHTML).join('')+'</div>'
        : '<div style="color:var(--text3);font-size:12px">No teams yet — add one below.</div>')+
      bsAddTeamRowHTML(a)+
      '</div>';
  });
  var un=S.teams.filter(function(t){return !t.alliance || !known[t.alliance];});
  if(un.length){
    cards+='<div class="card bs4ally"><div class="card-title" style="color:var(--text3)">📦 Unassigned</div><div class="bs4teamgrid">'+un.map(teamBoxHTML).join('')+'</div></div>';
  }
  el.innerHTML='<div style="display:flex;flex-wrap:wrap;gap:0">'+cards+'</div>';

  // Max 2 alliances — hide the "add alliance" row once both exist.
  var _row=document.getElementById('bsAddAllianceRow');
  if(_row) _row.style.display=(S.alliances.length>=2)?'none':'';
}
function bsRenameTeam(teamId){
  var t=S.teams.find(function(x){return x.id===teamId;}); if(!t) return;
  var n=prompt('Rename team', t.name); if(n===null) return;
  n=n.trim(); if(!n) return;
  if(!n){ t.customName=false; if(typeof bsAutoNameTeams==='function') bsAutoNameTeams(); }
  else { t.name=n; t.customName=true; }
  renderBattleStrategy(); if(typeof renderSetup==='function') renderSetup(); syncQueuePush();
}
function bsDeleteTeam(teamId){
  var t=S.teams.find(function(x){return x.id===teamId;}); if(!t) return;
  if(!confirm('Delete team "'+t.name+'"? Its leaders go back to the pool.')) return;
  S.leaders.forEach(function(l){ if(l.bsSlot&&l.bsSlot.slotType==='team'&&l.bsSlot.slotId===teamId) l.bsSlot={slotType:'pool',slotId:null}; });
  S.teams=S.teams.filter(function(x){return x.id!==teamId;});
  renderBattleStrategy(); if(typeof renderSetup==='function') renderSetup(); syncQueuePush();
}
const BS_MAX_ALLIANCES = 2;
function bsAddAlliance(){
  bsEnsureAlliances();
  var el=document.getElementById('bsNewAllianceName'); if(!el) return;
  if(S.alliances.length >= BS_MAX_ALLIANCES){
    toast('Maximum ' + BS_MAX_ALLIANCES + ' alliances \u2014 rename or remove one first');
    return;
  }
  var name=(el.value||'').trim(); if(!name){ toast('Enter an alliance name'); return; }
  var color=BS_ALLIANCE_PALETTE[S.alliances.length % BS_ALLIANCE_PALETTE.length];
  S.alliances.push({id:'ally_'+Date.now(), name:name, color:color});
  el.value='';
  renderBattleStrategy(); syncQueuePush(); toast('Alliance added');
}
function bsRenameAlliance(id,val){
  bsEnsureAlliances();
  var a=S.alliances.find(function(x){return x.id===id;}); if(!a) return;
  var name=(val||'').trim(); if(!name) return;
  a.name=name; renderBattleStrategy(); syncQueuePush();
}
function bsRemoveAlliance(id){
  bsEnsureAlliances();
  if(S.alliances.length<=1){ toast('Keep at least one alliance'); return; }
  var a=S.alliances.find(function(x){return x.id===id;}); if(!a) return;
  if(!confirm('Remove alliance "'+a.name+'"? Its teams become unassigned.')) return;
  S.alliances=S.alliances.filter(function(x){return x.id!==id;});
  S.teams.forEach(function(t){ if(t.alliance===id) t.alliance=null; });
  renderBattleStrategy(); syncQueuePush();
}
function renderBsAllianceList(){
  bsEnsureAlliances();
  var el=document.getElementById('bsAllianceList'); if(!el) return;
  el.innerHTML=S.alliances.map(function(a){
    return '<div style="display:flex;align-items:center;gap:7px;margin-bottom:6px">'+
      '<span style="width:10px;height:10px;border-radius:50%;background:'+a.color+';flex-shrink:0"></span>'+
      '<input value="'+(a.name||'').replace(/"/g,'&quot;')+'" onchange="bsRenameAlliance('+"'"+a.id+"'"+',this.value)" style="flex:1;font-size:12px;padding:4px 7px">'+
      '<span onclick="bsRemoveAlliance('+"'"+a.id+"'"+')" style="cursor:pointer;color:var(--text3);font-size:13px" title="Remove alliance">✕</span>'+
    '</div>';
  }).join('');
}
let bsMoveLeaderId=null;
function bsOpenMoveModal(leaderId){
  bsMoveLeaderId=leaderId;
  let ov=document.getElementById('bsMoveOverlay');
  if(!ov){ ov=document.createElement('div'); ov.id='bsMoveOverlay'; ov.className='bs-modal-overlay'; ov.onclick=function(e){ if(e.target===ov) bsCloseMoveModal(); }; document.body.appendChild(ov); }
  ov.style.display='flex'; bsRenderMoveModal();
}
function bsCloseMoveModal(){ const ov=document.getElementById('bsMoveOverlay'); if(ov) ov.style.display='none'; bsMoveLeaderId=null; }
function bsMoveTo(slotType,slotId){
  const l=S.leaders.find(function(x){return x.id===bsMoveLeaderId;}); if(!l) return;
  l.bsSlot={slotType:slotType,slotId:slotId};
  renderBattleStrategy(); syncQueuePush(); bsCloseMoveModal();
}
function bsRenderMoveModal(){
  const ov=document.getElementById('bsMoveOverlay'); if(!ov||!bsMoveLeaderId) return;
  const l=S.leaders.find(function(x){return x.id===bsMoveLeaderId;}); if(!l){ bsCloseMoveModal(); return; }
  const cur=l.bsSlot||{slotType:'pool',slotId:null};
  function row(label,type,id,active){
    let arg;
    if(id===null) arg='null'; else if(typeof id==='number') arg=String(id); else arg="'"+id+"'";
    const click=active?'':' onclick="bsMoveTo('+"'"+type+"'"+','+arg+')"';
    return '<div class="bs-add-row'+(active?' here':'')+'"'+click+'><span style="flex:1;font-size:13px;color:var(--text)">'+label+'</span>'+(active?'<span style="color:var(--green);font-size:14px">✓ here</span>':'<span style="color:var(--accent2);font-size:12px">move</span>')+'</div>';
  }
  let rows=row('Rally Leader Pool','pool',null,cur.slotType==='pool');
  BS_TURRETS.forEach(function(t,i){ rows+=row('🗼 '+t.name,'turret',i,cur.slotType==='turret'&&cur.slotId===i); });
  S.teams.forEach(function(t){ const an=t.alliance?(' · '+bsAllianceName(t.alliance)):''; rows+=row(t.name+an,'team',t.id,cur.slotType==='team'&&cur.slotId===t.id); });
  ov.innerHTML='<div class="bs-modal"><div class="bs-modal-head"><span style="font-family:var(--head);font-weight:600;letter-spacing:.04em;color:var(--accent2);flex:1">Move '+l.name+'</span><span onclick="bsCloseMoveModal()" style="cursor:pointer;color:var(--text3);font-size:18px">✕</span></div><div class="bs-modal-list">'+rows+'</div></div>';
}
function bsAllianceName(which){
  bsEnsureAlliances();
  var a=(S.alliances||[]).find(function(x){return x.id===which;});
  return a?a.name:(which==='garrison'?'Garrison':which==='attack'?'Attacking':'Alliance');
}
function bsAllianceColor(which){
  bsEnsureAlliances();
  var a=(S.alliances||[]).find(function(x){return x.id===which;});
  return a?a.color:'var(--text3)';
}
function bsSetTeamAlliance(teamId, alliance){
  const t=S.teams.find(function(x){return x.id===teamId;}); if(!t) return;
  if(t.alliance===alliance) return;
  t.alliance=alliance;
  renderBattleStrategy();
  syncQueuePush();
}
let bsPendingPlayer=null;
async function bsLookupPlayer(){
  const idEl=document.getElementById('bsAddPlayerId'); const pid=(idEl&&idEl.value||'').trim();
  const prev=document.getElementById('bsAddPreview'); if(!prev) return;
  if(!pid){ toast('Enter a Player ID'); return; }
  prev.innerHTML='<span style="color:var(--text3);font-size:12px">Looking up…</span>';
  const p=await doPlayerLookup(pid);
  if(p && p._outage){ bsPendingPlayer=null; prev.innerHTML='<span style="color:var(--enemy);font-size:12px">⚠ kingshot.net lookup is down — add the leader manually.</span>'; return; }
  if(!p){ bsPendingPlayer=null; prev.innerHTML='<span style="color:var(--enemy);font-size:12px">⚠ Player not found. Check the ID.</span>'; return; }
  bsPendingPlayer={ playerId:p.playerId, name:p.name, avatar:p.profilePhoto||null };
  prev.innerHTML='<div style="display:flex;align-items:center;gap:10px;background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:8px 10px">'+(p.profilePhoto?'<img src="'+p.profilePhoto+'" style="width:36px;height:36px;border-radius:50%;flex-shrink:0">':'')+'<div><div style="font-weight:700">'+p.name+'</div><div style="font-size:11px;color:var(--text3)">ID: '+p.playerId+'</div></div></div>';
}
function bsAddLeaderById(){
  const march=parseInt((document.getElementById('bsAddMarch')||{}).value,10);
  if(!bsPendingPlayer){ toast('Look up a Player ID first'); return; }
  if(isNaN(march)||march<0){ toast('Enter a march time'); return; }
  S.leaders.push({id:uid(),name:bsPendingPlayer.name,march:march,tier:'TG5',dur:300,teamId:null,status:'free',timerEnd:null,launchTimeStr:null,landTimeStr:null,avatar:bsPendingPlayer.avatar,playerId:bsPendingPlayer.playerId,bsSlot:{slotType:'pool',slotId:null},pet:{active:false,startMs:null}});
  bsSortLeaders();
  bsPendingPlayer=null;
  const a=document.getElementById('bsAddPlayerId'); if(a)a.value='';
  const b=document.getElementById('bsAddMarch'); if(b)b.value='';
  const c=document.getElementById('bsAddPreview'); if(c)c.innerHTML='';
  if(typeof renderLeaderTable==='function') renderLeaderTable();
  renderBattleStrategy();
  syncQueuePush();
  toast('Leader added');
}
function bsEditMarch(leaderId,val){
  const l=S.leaders.find(function(x){return x.id===leaderId;}); if(!l) return;
  const m=parseInt(val,10); if(isNaN(m)||m<0) return;
  l.march=m; syncQueuePush(); if(typeof renderLeaderTable==='function') renderLeaderTable();
}
function bsRemoveLeaderOverview(leaderId){
  S.leaders=S.leaders.filter(function(x){return x.id!==leaderId;});
  renderBattleStrategy(); if(typeof renderLeaderTable==='function') renderLeaderTable(); syncQueuePush();
}
function renderBsLeaderOverview(){
  const el=document.getElementById('bsLeaderOverview'); if(!el) return;
  bsSortLeaders();
  if(!S.leaders.length){ el.innerHTML='<div style="color:var(--text3);font-size:12px">No rally leaders yet.</div>'; return; }
  el.innerHTML='<div style="font-size:11px;color:var(--text3);margin-bottom:5px">'+S.leaders.length+' rally leader'+(S.leaders.length===1?'':'s')+'</div>'+S.leaders.map(function(l){
    return '<div style="display:flex;align-items:center;gap:8px;padding:6px 8px;background:var(--bg3);border:1px solid var(--border);border-radius:6px;margin-bottom:5px">'+
      (l.avatar?'<img src="'+l.avatar+'" style="width:26px;height:26px;border-radius:50%;flex-shrink:0">':'<span style="width:26px;height:26px;border-radius:50%;background:var(--bg4);display:inline-block;flex-shrink:0"></span>')+
      '<span style="flex:1;font-size:13px;color:var(--text)">'+l.name+'</span>'+
      '<span style="font-size:11px;color:var(--text3)">march</span>'+
      '<input type="number" min="0" value="'+l.march+'" onchange="bsEditMarch('+"'"+l.id+"'"+',this.value)" style="width:60px;font-size:12px">'+
      '<span onclick="bsRemoveLeaderOverview('+"'"+l.id+"'"+')" style="cursor:pointer;color:var(--text3);font-size:14px" title="Remove leader">✕</span>'+
    '</div>';
  }).join('');
}
// Inline "add team" row rendered at the bottom of each alliance card, so a team
// can be created straight into the alliance you are already looking at.
function bsAddTeamRowHTML(a){
  var id='bsQuickTeam-'+a.id;
  return '<div style="display:flex;gap:6px;margin-top:10px;flex-wrap:wrap">'+
    '<input type="text" id="'+id+'" placeholder="New team in '+(a.name||'').replace(/"/g,'&quot;')+'\u2026" '+
      'style="flex:1;min-width:140px;font-size:12px" '+
      'onkeydown="if(event.key===&quot;Enter&quot;)bsAddTeamTo(&quot;'+a.id+'&quot;)">'+
    '<button class="btn btn-primary btn-sm" onclick="bsAddTeamTo(&quot;'+a.id+'&quot;)">+ Add Team</button>'+
  '</div>';
}
// Lowest unused "Team N", so deleting Team 2 lets the next one reuse the number.
function bsNextTeamNumber(){
  var used={};
  (S.teams||[]).forEach(function(t){
    var m=/^Team\s+(\d+)$/.exec(t.name||''); if(m) used[parseInt(m[1],10)]=true;
  });
  var n=1; while(used[n]) n++;
  return n;
}
function bsAddTeamTo(allianceId){
  var el=document.getElementById('bsQuickTeam-'+allianceId); if(!el) return;
  var name=(el.value||'').trim();
  if(!name) name='Team '+bsNextTeamNumber();
  bsEnsureAlliances(); bsEnsureTeamColors();
  // No customName flag: once leaders are placed, bsAutoNameTeams() renames the
  // team after them, exactly like a team created from the Teams field above.
  S.teams.push({id:uid(),name:name,alliance:allianceId,
    color:BS_TEAM_PALETTE[S.teams.length % BS_TEAM_PALETTE.length]});
  el.value='';
  renderBattleStrategy();
  if(typeof renderSetup==='function') renderSetup();
  syncQueuePush();
  toast('Team added to '+bsAllianceName(allianceId));
}
function bsAddTeam(){
  const el=document.getElementById('bsNewTeamName'); if(!el) return;
  const name=(el.value||'').trim() || ('Team '+bsNextTeamNumber());
  bsEnsureAlliances();
  bsEnsureTeamColors();
  S.teams.push({id:uid(),name:name,alliance:(S.alliances[0]?S.alliances[0].id:null),color:BS_TEAM_PALETTE[S.teams.length % BS_TEAM_PALETTE.length]});
  el.value='';
  if(typeof renderSetup==='function') renderSetup();
  renderBattleStrategy();
  syncQueuePush();
  toast('Team added');
}
function renderBsSidebar(){
  const el=document.getElementById('bsSidebar'); if(!el) return;
  if(document.getElementById('bsAddPlayerId')) return;
  el.innerHTML=
    '<div class="side-brand"><div style="font-family:var(--head);font-weight:700;letter-spacing:.06em;font-size:16px;color:var(--accent2)">KINGDOM·1057</div><div style="font-size:11px;color:var(--text3)">Battle Strategy</div></div>'+
    '<div class="side-sec"><h3>➕ Add Rally Leader</h3>'+
      '<div style="margin-bottom:8px"><label style="display:block;font-size:10px;color:var(--text2);margin-bottom:3px">Player ID</label><div style="display:flex;gap:6px"><input id="bsAddPlayerId" placeholder="158134757" style="flex:1"><button class="btn btn-ghost btn-sm" onclick="bsLookupPlayer()">Look up</button></div></div>'+
      '<div id="bsAddPreview" style="margin-bottom:8px"></div>'+
      '<div style="display:flex;gap:6px;align-items:flex-end"><div style="width:80px"><label style="display:block;font-size:10px;color:var(--text2);margin-bottom:3px">March (s)</label><input type="number" id="bsAddMarch" min="0" placeholder="35" style="width:100%"></div><button class="btn btn-primary btn-sm" style="flex:1" onclick="bsAddLeaderById()">+ Add Leader</button></div>'+
    '</div>'+
    '<div class="side-sec"><h3>⚔️ Alliance</h3>'+
      '<div style="background:rgba(201,165,92,.1);border:2px solid var(--accent);border-radius:8px;padding:10px;margin-bottom:10px">'+
        '<label style="display:block;font-size:11px;font-weight:700;color:var(--accent2);margin-bottom:5px">＋ Add New Alliance</label>'+
        '<div style="display:flex;gap:6px"><input id="bsNewAllianceName" placeholder="e.g. Attack 2" style="flex:1"><button class="btn btn-primary" onclick="bsAddAlliance()">+ Add</button></div>'+
      '</div>'+
      '<div id="bsAllianceList"></div>'+
    '</div>'+
    '<div class="side-sec"><h3>🛡️ Team</h3>'+
      '<div style="background:rgba(201,165,92,.06);border:2px solid var(--border2);border-radius:8px;padding:10px;margin-bottom:10px">'+
        '<label style="display:block;font-size:11px;font-weight:700;color:var(--text);margin-bottom:5px">＋ Add New Team</label>'+
        '<div style="display:flex;gap:6px"><input id="bsNewTeamName" placeholder="e.g. Team 5" style="flex:1"><button class="btn btn-primary" onclick="bsAddTeam()">+ Add</button></div>'+
      '</div>'+
      '<div id="bsTeamList"></div>'+
    '</div>'+
    '<div class="side-sec"><h3>👥 Rally Leaders</h3><div id="bsLeaderOverview"></div></div>';
}
function renderBsTeamList(){
  var el=document.getElementById('bsTeamList'); if(!el) return;
  bsEnsureTeamColors();
  if(!S.teams.length){ el.innerHTML='<div style="color:var(--text3);font-size:12px">No teams yet.</div>'; return; }
  el.innerHTML=S.teams.map(function(t){
    return '<div style="display:flex;align-items:center;gap:7px;margin-bottom:6px">'+
      '<span style="width:10px;height:10px;border-radius:50%;background:'+t.color+';flex-shrink:0"></span>'+
      '<input value="'+(t.name||'').replace(/"/g,'&quot;')+'" onchange="bsRenameTeamInput(\\''+t.id+'\\',this.value)" style="flex:1;font-size:12px;padding:4px 7px">'+
      '<span onclick="bsDeleteTeam(\\''+t.id+'\\')" style="cursor:pointer;color:var(--text3);font-size:14px;padding:6px 8px" title="Remove team">✕</span>'+
    '</div>';
  }).join('');
}
function bsRenameTeamInput(teamId, val){
  var t=S.teams.find(function(x){return x.id===teamId;}); if(!t) return;
  var name=(val||'').trim(); if(!name) return;
  if(!name){ t.customName=false; if(typeof bsAutoNameTeams==='function') bsAutoNameTeams(); }
  else { t.name=name; t.customName=true; }
  renderBattleStrategy(); if(typeof renderSetup==='function') renderSetup(); syncQueuePush();
  toast('Team renamed');
}
function bsOnDrop(e,slotType,slotId){
  e.preventDefault();
  document.querySelectorAll('.bs-slot,.bs-team-zone,#bsLeaderPool').forEach(z=>z.classList.remove('drag-over'));
  if(!bsDragLeaderId) return;
  const l=S.leaders.find(x=>x.id===bsDragLeaderId); if(!l) return;

l.bsSlot={slotType,slotId};
  renderBattleStrategy();
  syncQueuePush();
}

// ── TEAM BOX DRAG (move whole team between alliances) ──
let bsDragTeamId=null;
function bsTeamDragStart(e,teamId){
  e.stopPropagation();
  bsDragTeamId=teamId;
  e.dataTransfer.effectAllowed='move';
  const el=document.getElementById('bsteam-'+teamId);
  if(el) el.style.opacity='0.4';
}
function bsTeamDragEnd(e){
  const el=bsDragTeamId?document.getElementById('bsteam-'+bsDragTeamId):null;
  if(el) el.style.opacity='1';
  bsDragTeamId=null;
  document.querySelectorAll('.bs-alliance-zone,#bsUnassignedZone').forEach(z=>z.classList.remove('drag-over'));
}
function bsAllianceDragOver(e){
  e.preventDefault(); e.stopPropagation();
  if(bsDragTeamId) e.currentTarget.classList.add('drag-over');
}
function bsAllianceDragLeave(e){ e.currentTarget.classList.remove('drag-over'); }
function bsAllianceDrop(e,alliance){
  e.preventDefault(); e.stopPropagation();
  document.querySelectorAll('.bs-alliance-zone,#bsUnassignedZone').forEach(z=>z.classList.remove('drag-over'));
  if(!bsDragTeamId) return;
  const t=S.teams.find(x=>x.id===bsDragTeamId); if(!t) return;
  t.alliance=alliance;
  renderBattleStrategy(); renderSetup();
  toast(\`\${t.name} moved to \${alliance==='garrison'?'Garrison':alliance==='attack'?'Attacking':'Unassigned'}\`);
  syncQueuePush();
}

// ── AUTO-SCROLL WHILE DRAGGING ──
let bsAutoScrollRAF=null;
function bsAutoScroll(e){
  const margin=90, speed=14;
  const y=e.clientY;
  const h=window.innerHeight;
  if(y<margin) window.scrollBy(0,-speed);
  else if(y>h-margin) window.scrollBy(0,speed);
}
document.addEventListener('dragover',bsAutoScroll);

// ── Auto team names: "Leader1 & Leader2 & Leader3", unless manually renamed (customName) ──
function bsAutoNameTeams(){
  let changed=false;
  S.teams.forEach(function(t){
    if(t.customName) return;
    const members=S.leaders.filter(function(l){return l.bsSlot&&l.bsSlot.slotType==='team'&&l.bsSlot.slotId===t.id;});
    if(!members.length) return;
    const auto=members.map(function(l){return l.name;}).join(' & ');
    if(t.name!==auto){ t.name=auto; changed=true; }
  });
  if(changed && typeof syncQueuePush==='function') syncQueuePush();
}

function renderBattleStrategy(){
  // init bsSlot
  S.leaders.forEach(l=>{ if(!l.bsSlot) l.bsSlot={slotType:'pool',slotId:null}; });
  bsSortLeaders();
  bsAutoNameTeams();

  // ── ALLIANCE NAMES (from Team Setup) ──
  bsEnsureAlliances();
  const gTitle=document.getElementById('bsGarrisonTitle');
  const aTitle=document.getElementById('bsAttackTitle');
  if(gTitle) gTitle.textContent=(S.alliances[0]||{}).name||'Garrison Alliance';
  if(aTitle) aTitle.textContent=(S.alliances[1]||{}).name||'Attacking Alliance';

  // ── TURRETS ──
const turretGrid=document.getElementById('bsTurretGrid');
  if(turretGrid){
    turretGrid.innerHTML=BS_TURRETS.map((t,i)=>{
      const occupants=S.leaders.filter(l=>l.bsSlot&&l.bsSlot.slotType==='turret'&&l.bsSlot.slotId===i);
      return \`<div>
        <div class="bs-slot-label">🗼 \${t.name}</div>
        <div class="bs-slot" style="display:flex;flex-direction:column;gap:8px">
          \${occupants.length?occupants.map(o=>bsLeaderCardHTML(o)).join(''):'<div style="color:var(--text3);font-size:11px;text-align:center;padding:6px 0">No leaders yet.</div>'}
          <button class="btn btn-ghost btn-sm" style="width:100%;font-size:11px" onclick="bsOpenAddModal('turret',\${i})">+ Add leader</button>
        </div>
      </div>\`;
    }).join('');
  }

  renderBsAllianceZones();

  // ── POOL (unassigned leaders) ──
  const poolEl=document.getElementById('bsLeaderPool');
  if(poolEl){
    const poolLeaders=S.leaders.filter(l=>l.bsSlot&&l.bsSlot.slotType==='pool');
    poolEl.innerHTML=poolLeaders.length?poolLeaders.map(l=>bsLeaderCardHTML(l)).join(''):'<div style="color:var(--text3);font-size:12px">No unassigned leaders. Add new ones with a Player ID in the "Add Rally Leader" panel.</div>';
  }

bsRenderTeamButtons();
if(typeof renderPetPlans==='function') renderPetPlans();
  if(typeof renderBsSidebar==='function') renderBsSidebar();
  if(typeof renderBsAllianceList==='function') renderBsAllianceList();
  if(typeof renderBsTeamList==='function') renderBsTeamList();
  if(typeof renderBsLeaderOverview==='function') renderBsLeaderOverview();
}
renderBattleStrategy();

// ════════════ BATTLE STRATEGY — SHARED SETUP & FINAL CALCULATION ════════════
const BS_CALC = { offsetSec: null, selectedTeamId: null, frozen: null };
// Multi-team rally pop-up state. Declared here, next to BS_CALC, because
// bsTickClock() runs immediately below and reads it. A const declared further
// down would still be in its temporal dead zone, and typeof on it throws
// rather than reading as undefined.
const BS_MULTI = { open:false, teamIds:[], calc:null, preview:null, fired:{} };
let _bsFrozenSig = null; // guards against rebuilding the frozen panel on every patch
let _bsMultiSig = null;  // same guard for the multi-team schedule

function bsTickClock(){
  const hh=document.getElementById('bsClockHH');
  if(!hh) return;
  const n=new Date(nowSync());
  document.getElementById('bsClockHH').textContent=String(n.getUTCHours()).padStart(2,'0');
  document.getElementById('bsClockMM').textContent=String(n.getUTCMinutes()).padStart(2,'0');
  document.getElementById('bsClockSS').textContent=String(n.getUTCSeconds()).padStart(2,'0');
  // Live-recalculate launch times every second so they never show a past time.
  // If a copied schedule is frozen, show countdowns against it instead of re-sliding the times.
  if(BS_CALC.offsetSec!==null && BS_CALC.selectedTeamId!==null){
    if(BS_CALC.frozen && BS_CALC.frozen.teamId===BS_CALC.selectedTeamId) bsRenderFrozen();
    else bsCalcTeam(BS_CALC.selectedTeamId, BS_CALC.offsetSec, false);
  }
  var prev=document.getElementById('bsOffsetPreview');
  if(prev){
    if(BS_CALC.offsetSec!==null){
      var lbl=BS_CALC.offsetSec<60?BS_CALC.offsetSec+'s':Math.floor(BS_CALC.offsetSec/60)+'m';
      prev.textContent='Marker +'+lbl+' → first launch at '+s2hms(nowUTCSec()+BS_CALC.offsetSec)+' UTC';
    } else prev.textContent='';
  }
  if(typeof bsRenderStickyBar==='function') bsRenderStickyBar();
  if(BS_MULTI.open) bsMultiRender();
}
onEachSecond(bsTickClock, 'strategy'); bsTickClock();

function nowUTCSec(){
  return Math.floor(nowSync()/1000);
}
function s2hms(totalSec){
  // Convert absolute UTC seconds to HH:MM:SS string
  const s=((totalSec%86400)+86400)%86400; // normalise to 0–86399
  const h=Math.floor(s/3600),m=Math.floor((s%3600)/60),ss=s%60;
  return String(h).padStart(2,'0')+':'+String(m).padStart(2,'0')+':'+String(ss).padStart(2,'0');
}

function bsClearOffsetHighlight(){
  document.querySelectorAll('#page-strategy [id^="bsOffsetBtn-"]').forEach(function(b){
    b.style.background=''; b.style.color=''; b.style.boxShadow=''; b.style.transform='';
  });
  var wrap=document.getElementById('bsCustomOffsetWrap');
  if(wrap){ wrap.style.borderColor='var(--border2)'; wrap.style.background='var(--bg3)'; }
}
function bsDurChanged(){
  if(typeof bsRenderResults==='function') bsRenderResults();
  BS_CALC.frozen=null; _bsFrozenSig=null;
  if(BS_CALC.selectedTeamId!==null && BS_CALC.offsetSec!==null) bsCalcTeam(BS_CALC.selectedTeamId, BS_CALC.offsetSec, false);
  syncQueuePush();
}
function bsSetOffsetManual(){
  const el=document.getElementById('bsOffsetManual'); if(!el) return;
  const v=parseInt(el.value,10);
  if(isNaN(v)||v<0){ toast('Enter seconds (0 or more)'); return; }
  BS_CALC.offsetSec=v;
  BS_CALC.frozen=null; _bsFrozenSig=null;
  syncQueuePush();
  bsClearOffsetHighlight();
  var wrap=document.getElementById('bsCustomOffsetWrap');
  if(wrap){ wrap.style.borderColor='var(--gold)'; wrap.style.background='rgba(217,166,72,.15)'; }
  if(BS_CALC.selectedTeamId!==null) bsCalcTeam(BS_CALC.selectedTeamId, v, true);
  else toast('Offset set to '+(v<60?v+'s':Math.floor(v/60)+'m'+(v%60?' '+(v%60)+'s':''))+' — now click a team');
}
function bsSetOffset(sec){
  BS_CALC.offsetSec=sec;
  BS_CALC.frozen=null; _bsFrozenSig=null;
  syncQueuePush();
  bsClearOffsetHighlight();
  var btn=document.getElementById('bsOffsetBtn-'+sec);
  if(btn){ btn.style.background='var(--gold)'; btn.style.color='#1a1206'; btn.style.boxShadow='0 0 0 3px rgba(217,166,72,.35)'; }
  if(BS_CALC.selectedTeamId!==null) bsCalcTeam(BS_CALC.selectedTeamId, sec, true);
  else toast(\`Offset set to +\${sec<60?sec+'s':Math.floor(sec/60)+'m'} — now click a team\`);
}

// Per-team rally state (transient, not synced — driven by the land timer in the rally flow)
let bsTeamRally = {};
function bsTeamRallying(id){ return !!(bsTeamRally[id] && bsTeamRally[id].landEnd && bsTeamRally[id].landEnd>nowSync()); }
function bsRenderTeamButtons(){
  const el=document.getElementById('bsTeamButtons'); if(!el) return;
  if(!S.teams.length){
    el.innerHTML='<div style="color:var(--text3);font-size:13px">No teams created yet. Add teams in Team Setup.</div>';
    return;
  }
el.innerHTML=S.teams.map(t=>{
    const allianceColor=t.alliance==='garrison'?'btn-garrison':t.alliance==='attack'?'btn-attack':'btn-ghost';
    const selected=BS_CALC.selectedTeamId===t.id?'outline:2px solid var(--accent2)':'';
    const leaderCount=S.leaders.filter(l=>l.bsSlot&&l.bsSlot.slotType==='team'&&l.bsSlot.slotId===t.id).length;
    const rallying=bsTeamRallying(t.id);
    const dot='<span class="team-dot '+(rallying?'rallying':'free')+'"></span>';
    let meta='<span style="opacity:.6;font-size:11px">('+leaderCount+')</span>';
    if(rallying){ const rem=(bsTeamRally[t.id].landEnd-nowSync())/1000; meta='<span class="mono" style="color:#ff7070;font-size:12px;margin-left:2px">lands '+bsFmtLand(rem)+'</span>'; }
    // An empty team has nothing to schedule, so it is not selectable.
    if(!leaderCount){
      return '<button class="btn btn-ghost" disabled title="No rally leaders in this team yet" '+
        'style="opacity:.4;cursor:not-allowed">'+dot+t.name+' <span style="opacity:.6;font-size:11px">(0)</span></button>';
    }
    return \`<button class="btn \${allianceColor}" style="\${selected}" onclick="bsSelectTeam('\${t.id}')">\${dot}\${t.name} \${meta}</button>\`;
  }).join('');
}
function bsSelectTeam(teamId){
  if(BS_CALC.frozen && BS_CALC.frozen.teamId!==teamId){ BS_CALC.frozen=null; _bsFrozenSig=null; }
  BS_CALC.selectedTeamId=teamId;
  syncQueuePush();
  bsRenderTeamButtons();
  if(BS_CALC.offsetSec!==null) bsCalcTeam(teamId, BS_CALC.offsetSec, true);
  else {
    document.getElementById('bsFinalResult').innerHTML='<div style="color:var(--text3);font-size:13px">Now click an offset button above (+30s, +1m, etc).</div>';
  }
}

function bsCalcTeam(teamId, offsetSec, logToast){
  const t=S.teams.find(x=>x.id===teamId); if(!t) return;
  const dur=parseInt(document.getElementById('bsDur').value)||300;
  const leaders=S.leaders.filter(l=>l.bsSlot&&l.bsSlot.slotType==='team'&&l.bsSlot.slotId===teamId).sort((a,b)=>a.march-b.march);
  if(!leaders.length){
    document.getElementById('bsFinalResult').innerHTML='<div style="color:var(--text3);font-size:13px">This team has no leaders dropped into it yet — drag leaders into the team box above.</div>';
    return;
  }
  // offsetSec = how far in the future the first (longest march) leader launches.
  // The leader with the LONGEST march launches at baseLaunch = now + offset.
  // Leaders with shorter marches launch LATER so they all arrive together.
  const baseLaunch=nowUTCSec()+offsetSec;
  const maxMarch=Math.max(...leaders.map(l=>l.march));
  const results=leaders.map(l=>({
    name:l.name,
    march:l.march,
    launchSec:baseLaunch+(maxMarch-l.march),
    landSec:baseLaunch+maxMarch
  })).sort((a,b)=>a.launchSec-b.launchSec);
  const landSec=baseLaunch+maxMarch;

  const header=\`\${t.name}\`;
  const resultEl=document.getElementById('bsFinalResult');
  resultEl._bsFrzSig=null;   // shell replaced — invalidate the frozen fast path
  resultEl.innerHTML=\`<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:14px 16px">
    <div style="display:flex;align-items:center;gap:8px;font-weight:600;font-size:13px;color:var(--text);margin-bottom:10px">\${header}</div>
    \${results.map((r,i)=>\`
      <div class="copy-line" style="margin-bottom:5px" onclick="copyText('\${r.name} | Time: \${s2hms(r.launchSec)}')">
        <span>
          <strong style="color:var(--text)">\${r.name}</strong>
          <span style="color:var(--text3);margin:0 8px">|</span>
          <span style="font-size:12px;color:var(--text2)">Time:</span>
          <span class="mono" style="color:var(--gold);font-size:16px;margin-left:6px">\${s2hms(r.launchSec)}</span>
          <span style="color:var(--text3);font-size:11px;margin-left:8px">(march \${r.march}s)</span>
        </span>
        <span style="font-size:10px;color:var(--text3)">click to copy</span>
      </div>\`).join('')}
  </div>
  <button class="btn btn-gold" style="margin-top:10px" onclick="bsCopyTeamResult('\${t.id}')">📋 Copy for in-game chat</button><span id="bsCopyMsg" style="margin-left:10px;font-size:12px;font-weight:600"></span>\`;

  t._bsLastCalc={header,results,dur,landSec,maxMarch};
  // Show the persistent quick-copy button above the result

  if(logToast) toast(\`\${t.name} — rally times calculated!\`);
  if(logToast && window.innerWidth<=900){
    var _r=document.getElementById('bsFinalResult');
    if(_r && _r.scrollIntoView) _r.scrollIntoView({behavior:'smooth',block:'nearest'});
  }
}

function bsCopySelectedTeam(){
  if(!BS_CALC.selectedTeamId){ toast('Select a team first.'); return; }
  bsCopyTeamResult(BS_CALC.selectedTeamId);
}

function bsCopyTeamResult(teamId){
  const t=S.teams.find(x=>x.id===teamId);
  if(!t||!t._bsLastCalc){ toast('Calculate a team first!'); return; }
  const {results}=t._bsLastCalc;
  const lines=[t.name, ...results.map(r=>\`\${r.name} | Time: \${s2hms(r.launchSec)}\`)];
  copyText(lines.join('\\n'), true).then(function(){ bsCopyFeedback(true); }).catch(function(){ bsCopyFeedback(false); });
  
  // Start (or reset) this team's land timer: rally duration + longest march + marker (= selected offset)
  const dur=t._bsLastCalc.dur||300, mm=t._bsLastCalc.maxMarch||0, mk=(BS_CALC.offsetSec!=null?BS_CALC.offsetSec:0);
  bsTeamRally[teamId]={landEnd:nowSync()+(dur+mm+mk)*1000};
  syncQueuePush();
  // Freeze the copied schedule so the screen matches what was pasted in chat,
  // and switch the result panel to live per-leader launch countdowns.
  BS_CALC.frozen={teamId:teamId, results:results.map(function(r){ return {name:r.name, march:r.march, launchSec:r.launchSec, _fired:false}; })};
  _bsFrozenSig=null; // ours is authoritative — let the next inbound patch re-evaluate
  syncQueuePush();   // share the copied schedule with everyone
  bsRenderFrozen();
  if(typeof bsRenderTeamButtons==='function') bsRenderTeamButtons();
}
// ── Team color dot (matches the leader-card accent) ──
function bsTeamColorDot(teamId){
  if(typeof bsEnsureTeamColors==='function') bsEnsureTeamColors();
  var t=S.teams.find(function(x){return x.id===teamId;});
  if(!t||!t.color) return '';
  return '<span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:'+t.color+';flex-shrink:0;margin-right:2px"></span>';
}

// ── Frozen (copied) schedule with live per-leader launch countdowns ──
// Perf: the shell is built once per schedule. Each second only the countdown
// cells are touched, so a live rally does ~4 text writes instead of a full
// innerHTML teardown of the panel.
function bsFrzState(r, now){
  var rem = r.launchSec - now;
  if(rem > 10) return { cls:'', html:'<span class="mono" style="color:var(--text2);font-size:13px">in ' + rem + 's</span>' };
  if(rem > 0)  return { cls:'bs-launch-soon', html:'<span class="mono" style="color:#ff7070;font-size:14px;font-weight:700">in ' + rem + 's</span>' };
  if(!r._fired){ r._fired = true; if(navigator.vibrate){ try{ navigator.vibrate([200,100,200]); }catch(e){} } }
  return { cls:'bs-launch-go', html:'<span style="color:var(--green);font-size:13px;font-weight:700">GO!</span>' };
}
function bsRenderFrozen(){
  var f = BS_CALC.frozen; if(!f) return;
  var el = document.getElementById('bsFinalResult'); if(!el) return;
  var now = nowUTCSec();
  var sig = f.teamId + '|' + f.results.map(function(r){ return r.launchSec; }).join(',');

  // Fast path — shell already on screen, just repaint the countdown cells.
  if(el._bsFrzSig === sig){
    for(var k = 0; k < f.results.length; k++){
      var cell = document.getElementById('bsFrzS' + k); if(!cell) continue;
      var st = bsFrzState(f.results[k], now);
      if(cell._h !== st.html){ cell.innerHTML = st.html; cell._h = st.html; }
      var row = cell.parentNode;
      if(row && row._c !== st.cls){
        row.className = 'copy-line' + (st.cls ? ' ' + st.cls : '');
        row._c = st.cls;
      }
    }
    return;
  }

  var t = S.teams.find(function(x){ return x.id === f.teamId; });
  var rows = f.results.map(function(r, k){
    var st = bsFrzState(r, now);
    return '<div class="copy-line' + (st.cls ? ' ' + st.cls : '') + '" style="margin-bottom:5px;display:flex;justify-content:space-between;align-items:center">' +
      '<span><strong style="color:var(--text)">' + r.name + '</strong>' +
      '<span style="color:var(--text3);margin:0 8px">|</span>' +
      '<span class="mono" style="color:var(--gold);font-size:16px">' + s2hms(r.launchSec) + '</span>' +
      '<span style="color:var(--text3);font-size:11px;margin-left:8px">(march ' + r.march + 's)</span></span>' +
      '<span id="bsFrzS' + k + '">' + st.html + '</span></div>';
  }).join('');

  el.innerHTML = '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:14px 16px">' +
    '<div style="display:flex;align-items:center;gap:8px;font-weight:600;font-size:13px;color:var(--text);margin-bottom:10px">' + (t ? t.name : '') +
    '<span style="color:var(--gold);font-size:11px;font-weight:600">● LOCKED — copied schedule</span></div>' + rows +
    '<div style="margin-top:10px;display:flex;gap:8px;align-items:center;flex-wrap:wrap">' +
    '<button class="btn btn-gold btn-sm" onclick="bsCopyTeamResult(&quot;' + f.teamId + '&quot;)">📋 Copy again</button>' +
    '<span id="bsCopyMsg" style="font-size:12px;font-weight:600"></span></div></div>';
  el._bsFrzSig = sig;
}
// ═══════════════ MULTI-TEAM RALLY (in-page pop-up card) ═══════════════
// Rare case: 2+ teams must land together. Rendered as an overlay card so the
// normal Final Calculation card keeps its size — it is NOT a browser popup.
function bsMultiVisible(){
  var v = document.getElementById('bsMultiView');
  return !!(v && v.style.display !== 'none');
}
function bsMultiShow(on){
  var single = document.getElementById('bsSingleView');
  var multi  = document.getElementById('bsMultiView');
  if(!single || !multi) return;
  single.style.display = on ? 'none' : '';
  multi.style.display  = on ? '' : 'none';
  BS_MULTI.open = !!on;
}
function bsMultiOpen(){
  if(!BS_MULTI.teamIds.length && BS_CALC.selectedTeamId) BS_MULTI.teamIds = [BS_CALC.selectedTeamId];
  bsMultiShow(true);
  bsMultiRefresh();
  bsMultiRender();
}
function bsMultiClose(){ bsMultiShow(false); }

// Only coordinators get the picker. A future view-only role falls through to
// read-only automatically, because it will not satisfy isRallyLeader().
function bsMultiCanEdit(){
  return typeof isRallyLeader !== 'function' || isRallyLeader();
}
function bsMultiToggle(teamId){
  if(!bsMultiCanEdit()) return;
  var i = BS_MULTI.teamIds.indexOf(teamId);
  if(i >= 0) BS_MULTI.teamIds.splice(i,1); else BS_MULTI.teamIds.push(teamId);
  // Selection changed, so any schedule already sent is stale. Same rule the
  // single-team flow uses when you pick a different team or offset.
  if(BS_MULTI.calc){ BS_MULTI.calc = null; syncQueuePush(); }
  bsMultiRefresh();
  bsMultiRender();
}

// The live, local-only preview. Never synced — only Copy shares a schedule.
function bsMultiRefresh(){ BS_MULTI.preview = bsMultiCompute(true); }
function bsMultiCurrent(){ return BS_MULTI.calc || BS_MULTI.preview; }

// One shared landing time across every selected team: the single longest march
// in the whole selection sets the convergence point, everyone else waits.
function bsMultiCompute(silent){
  function fail(m){ if(!silent) toast(m); return null; }
  if(BS_CALC.offsetSec === null) return fail('Pick a launch offset first.');
  var picked = S.teams.filter(function(t){ return BS_MULTI.teamIds.indexOf(t.id) >= 0; });
  if(picked.length < 2) return fail('Select at least two teams.');

  var all = [];
  picked.forEach(function(t){
    S.leaders.forEach(function(l){
      if(l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === t.id) all.push(l);
    });
  });
  if(!all.length) return fail('None of those teams have leaders assigned.');

  var prev = BS_MULTI.calc || BS_MULTI.preview;   // keep delays across a recompute
  var landSec = nowUTCSec() + BS_CALC.offsetSec + Math.max.apply(null, all.map(function(l){ return l.march; }));

  return {
    landSec: landSec,
    teams: picked.map(function(t){
      var old = prev && prev.teams ? prev.teams.find(function(x){ return x.id === t.id; }) : null;
      var delay = old ? (old.delay || 0) : 0;
      var mem = S.leaders.filter(function(l){ return l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === t.id; });
      var rows = mem.map(function(l){
          return { name:l.name, march:l.march, launchSec: landSec - l.march + delay, playerId: l.playerId || null };
        }).sort(function(a,b){ return a.launchSec - b.launchSec; });
      return { id:t.id, name:t.name, color:t.color || '#d9a648', delay:delay,
               dur: Math.max.apply(null, mem.map(function(l){ return l.dur || 300; })), rows:rows };
    }).filter(function(t){ return t.rows.length; })
  };
}

// Stagger one team behind the others. Its launch times shift later by the delay
// in seconds, so it arrives that many seconds after the rest.
function bsMultiSetDelay(teamId, delta){
  if(!bsMultiCanEdit()) return;
  var c = bsMultiCurrent(); if(!c) return;
  var t = c.teams.find(function(x){ return x.id === teamId; }); if(!t) return;
  var d = Math.max(0, Math.min(60, (t.delay || 0) + delta));
  if(d === (t.delay || 0)) return;
  t.delay = d;
  t.rows.forEach(function(r){ r.launchSec = c.landSec - r.march + d; });
  t.rows.sort(function(a,b){ return a.launchSec - b.launchSec; });
  if(BS_MULTI.calc === c){        // already live — re-share and re-arm the timers
    BS_MULTI.fired = {};
    bsMultiArmTeamTimers(c);
    syncQueuePush();
    if(typeof bsRenderTeamButtons === 'function') bsRenderTeamButtons();
  }
  bsMultiRender();
}

// Light the same green/red team dot the single-team flow uses, so a multi rally
// is visible on the normal Final Calculation buttons too.
function bsMultiArmTeamTimers(c){
  c.teams.forEach(function(t){
    bsTeamRally[t.id] = { landEnd: (c.landSec + (t.delay || 0) + (t.dur || 300)) * 1000 };
  });
}

function bsMultiClear(){
  if(!bsMultiCanEdit()) return;
  var c = BS_MULTI.calc;
  if(c) c.teams.forEach(function(t){ delete bsTeamRally[t.id]; });
  BS_MULTI.calc = null;
  BS_MULTI.preview = null;
  BS_MULTI.fired = {};
  syncQueuePush();
  bsMultiRefresh();
  bsMultiRender();
  if(typeof bsRenderTeamButtons === 'function') bsRenderTeamButtons();
}

// Copy = activate, mirroring the single-team "Copy Launch Times" button:
// calculate, freeze, share to every device, start the team land timers, copy.
function bsMultiCopyAll(){
  if(!bsMultiCanEdit()){ bsMultiCopyText(BS_MULTI.calc); return; }
  var c = bsMultiCompute(false);
  if(!c) return;
  BS_MULTI.calc = c;
  BS_MULTI.preview = c;
  BS_MULTI.fired = {};
  bsMultiArmTeamTimers(c);
  _bsMultiSig = null;          // ours is authoritative for the next inbound patch
  syncQueuePush();
  bsMultiCopyText(c);
  bsMultiRender();
  if(typeof bsRenderTeamButtons === 'function') bsRenderTeamButtons();
}

function bsMultiCopyText(c, teamId){
  if(!c) return;
  var lines = ['Multi Rally.', ''];
  c.teams.forEach(function(t){
    if(teamId && t.id !== teamId) return;
    t.rows.forEach(function(r){ lines.push(r.name + ' | Time: ' + s2hms(r.launchSec)); });
  });
  copyText(lines.join('\\n'), true)
    .then(function(){ toast('Copied'); })
    .catch(function(){ toast('Copy failed'); });
}
function bsMultiCopy(teamId){ bsMultiCopyText(bsMultiCurrent(), teamId); }

function bsMultiRender(){
  var el = document.getElementById('bsMultiView');
  if(!el || !bsMultiVisible()) return;
  var now = nowUTCSec();
  var me = (typeof AUTH !== 'undefined' && AUTH.pid) ? String(AUTH.pid) : ((typeof verifiedPlayer !== 'undefined' && verifiedPlayer && verifiedPlayer.id) ? String(verifiedPlayer.id) : null);
  var canEdit = bsMultiCanEdit();
  var c = bsMultiCurrent();

  var head = '<div class="bsMultiHead">' +
    '<button class="btn btn-ghost btn-sm" onclick="bsMultiClose()">&#8592; Back</button>' +
    '<strong style="color:var(--gold);font-family:var(--head);letter-spacing:.03em">&#9889; Multi-team rally</strong>' +
    (canEdit ? '' : '<span style="font-size:11px;color:var(--text3)">view only</span>') +
    '</div>';

  var picker = '';
  if(canEdit){
    var chips = S.teams.map(function(t){
      var on = BS_MULTI.teamIds.indexOf(t.id) >= 0;
      var n = S.leaders.filter(function(l){ return l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === t.id; }).length;
      if(!n) return '<div class="bsMultiChip" style="opacity:.35;cursor:not-allowed" title="No rally leaders in this team yet">' +
        '<span style="width:9px;height:9px;border-radius:50%;background:var(--text3)"></span>' + t.name + ' <span style="opacity:.6;font-size:11px">(0)</span></div>';
      return '<div class="bsMultiChip' + (on ? ' on' : '') + '" onclick="bsMultiToggle(&quot;' + t.id + '&quot;)">' +
        '<span style="width:9px;height:9px;border-radius:50%;background:' + (t.color || 'var(--text3)') + '"></span>' +
        t.name + ' <span style="opacity:.6;font-size:11px">(' + n + ')</span></div>';
    }).join('') || '<div style="color:var(--text3);font-size:12px">No teams yet.</div>';
    var offLbl = BS_CALC.offsetSec === null ? 'no offset set'
      : ('offset +' + (BS_CALC.offsetSec < 60 ? BS_CALC.offsetSec + 's' : Math.floor(BS_CALC.offsetSec / 60) + 'm'));
    picker = '<div class="bs4lbl">Teams launching together <span style="color:var(--text3);font-weight:400">&#183; ' + offLbl + '</span></div>' +
      '<div class="bsMultiPick">' + chips + '</div>';
  }

  var body = '';
  if(c){
    body += '<div class="bsMultiGrid" style="margin-top:12px">' + c.teams.map(function(t){
      var rows = t.rows.map(function(r){
        var rem = r.launchSec - now, st;
        if(rem > 10) st = '<span class="mono" style="color:var(--text2);font-size:12px">in ' + rem + 's</span>';
        else if(rem > 0) st = '<span class="mono" style="color:#ff7070;font-size:13px;font-weight:700">in ' + rem + 's</span>';
        else st = '<span style="color:var(--green);font-size:12px;font-weight:700">GO!</span>';
        var mine = me && r.playerId && String(r.playerId) === me;
        if(mine && rem <= 0){
          var key = t.id + ':' + r.launchSec;
          if(!BS_MULTI.fired[key]){ BS_MULTI.fired[key] = true; if(navigator.vibrate){ try{ navigator.vibrate([200,100,200]); }catch(e){} } }
        }
        return '<div class="bsMultiRow' + (mine ? ' me' : '') + '"><span>' +
          (mine ? '<span style="color:var(--gold);font-size:10px;margin-right:5px">YOU</span>' : '') +
          '<strong style="color:var(--text)">' + r.name + '</strong>' +
          '<span class="mono" style="color:var(--gold);margin-left:8px">' + s2hms(r.launchSec) + '</span>' +
          '<span style="color:var(--text3);font-size:11px;margin-left:6px">(' + r.march + 's)</span></span>' + st + '</div>';
      }).join('');
      var dly = t.delay || 0;
      var dlyUI = canEdit
        ? '<span class="bsMultiDelay">' +
            '<button onclick="bsMultiSetDelay(&quot;' + t.id + '&quot;,-1)" title="1s earlier">&#8722;</button>' +
            '<span class="' + (dly ? 'on' : '') + '">' + (dly ? '+' + dly + 's' : 'on time') + '</span>' +
            '<button onclick="bsMultiSetDelay(&quot;' + t.id + '&quot;,1)" title="1s later">+</button>' +
          '</span>'
        : (dly ? '<span class="bsMultiDelay"><span class="on">+' + dly + 's</span></span>' : '');
      return '<div class="bsMultiTeam"><div class="bsMultiTeamH">' +
        '<span style="width:10px;height:10px;border-radius:50%;background:' + t.color + '"></span>' + t.name + dlyUI +
        '<button class="btn btn-ghost btn-sm" style="margin-left:auto;font-size:11px" onclick="bsMultiCopy(&quot;' + t.id + '&quot;)">Copy</button>' +
        '</div>' + rows + '</div>';
    }).join('') + '</div>';
    if(canEdit){
      body += '<div style="margin-top:12px;display:flex;gap:8px;align-items:center;flex-wrap:wrap">' +
        '<button class="btn btn-gold btn-sm" onclick="bsMultiCopyAll()">&#128203; Copy all teams</button>' +
        '<button class="btn btn-ghost btn-sm" onclick="bsMultiClear()">Clear</button>' +
        (BS_MULTI.calc ? '<span style="font-size:11px;color:var(--green);font-weight:600">&#9679; sent to all</span>'
                       : '<span style="font-size:11px;color:var(--text3)">Copy sends it to everyone</span>') +
        '</div>';
    } else {
      body += '<div style="margin-top:12px"><button class="btn btn-gold btn-sm" onclick="bsMultiCopy(null)">&#128203; Copy</button></div>';
    }
  } else {
    body += '<div style="color:var(--text3);font-size:13px;margin-top:12px">' +
      (canEdit
        ? 'Pick two or more teams, then calculate. Every selected leader gets a launch time that converges on one shared landing moment, and the schedule appears on their phone too.'
        : 'No multi-team rally is running right now.') + '</div>';
  }

  el.innerHTML = head + '<div class="bsMultiBody">' + picker + body + '</div>';
}

function bsUnfreezeSchedule(){
  BS_CALC.frozen=null;
  var _r=document.getElementById('bsFinalResult'); if(_r) _r._bsFrzSig=null;
  if(BS_CALC.selectedTeamId!==null && BS_CALC.offsetSec!==null) bsCalcTeam(BS_CALC.selectedTeamId, BS_CALC.offsetSec, false);
}

// ── Collapsible "How to use" card (state remembered) ──
// ── Battle Strategy design 4a — tab switcher. Presentation only: it shows/hides
//    the two panes and re-runs the existing renderers. No state, no auth, no maths.
function bsShowTab(tab){
  try {
    var setup  = document.getElementById('bs4PaneSetup');
    var launch = document.getElementById('bs4PaneLaunch');
    var tS     = document.getElementById('bs4TabSetup');
    var tL     = document.getElementById('bs4TabLaunch');
    if(!setup || !launch) return;
    var onSetup = (tab !== 'launch');
    setup.style.display  = onSetup ? '' : 'none';
    launch.style.display = onSetup ? 'none' : '';
    if(tS) tS.classList.toggle('active', onSetup);
    if(tL) tL.classList.toggle('active', !onSetup);
    if(onSetup){
      if(typeof renderBattleStrategy==='function') renderBattleStrategy();
    } else {
      if(typeof bsRenderTeamButtons==='function') bsRenderTeamButtons();
      if(typeof renderPetPlans==='function') renderPetPlans();
      if(typeof bsTickClock==='function') bsTickClock();
    }
  } catch(e) {}
}

function bsToggleHowTo(){
  var body=document.getElementById('bsHowToBody');
  var chev=document.getElementById('bsHowToChevron');
  if(!body) return;
  var collapsed = body.style.display==='none';
  body.style.display = collapsed ? '' : 'none';
  if(chev) chev.textContent = collapsed ? String.fromCharCode(9660) : String.fromCharCode(9654);
  try{ localStorage.setItem('bsHowToCollapsed', collapsed ? '0' : '1'); }catch(e){}
}
(function(){
  try{
    if(localStorage.getItem('bsHowToCollapsed')==='1'){
      var body=document.getElementById('bsHowToBody');
      var chev=document.getElementById('bsHowToChevron');
      if(body) body.style.display='none';
      if(chev) chev.textContent=String.fromCharCode(9654);
    }
  }catch(e){}
})();

// ── Mobile sticky quick bar: current team + offset + copy, pinned at the bottom ──
function bsRenderStickyBar(){
  var bar=document.getElementById('bsStickyBar'); if(!bar) return;
  var pg=document.getElementById('page-strategy');
  var show = pg && pg.classList.contains('active') && window.innerWidth<=900 && BS_CALC.selectedTeamId!==null && BS_CALC.offsetSec!==null;
  bar.style.display = show ? 'flex' : 'none';
  if(!show) return;
  var t=S.teams.find(function(x){return x.id===BS_CALC.selectedTeamId;});
  var info=document.getElementById('bsStickyInfo'); if(!info) return;
  var lbl=BS_CALC.offsetSec<60?BS_CALC.offsetSec+'s':Math.floor(BS_CALC.offsetSec/60)+'m';
  var txt=(t?t.name:'')+' +'+lbl;
  if(BS_CALC.frozen && BS_CALC.frozen.teamId===BS_CALC.selectedTeamId){
    var now=nowUTCSec(); var next=null;
    BS_CALC.frozen.results.forEach(function(r){ var rem=r.launchSec-now; if(rem>0 && (next===null||rem<next)) next=rem; });
    txt += next!==null ? ' — next launch in '+next+'s' : ' — all launched';
  }
  info.textContent=txt;
}

function bsCopyFeedback(ok){
  const el=document.getElementById('bsCopyMsg'); if(!el) return;
  el.textContent=ok?'Copied ✓':'Copy failed ✗';
  el.style.color=ok?'var(--green)':'#ff7070';
  clearTimeout(el._t); el._t=setTimeout(function(){ el.textContent=''; },2000);
}
function bsFmtLand(sec){ sec=Math.max(0,Math.ceil(sec)); if(sec>=60){ const m=Math.floor(sec/60), s=sec%60; return m+':'+String(s).padStart(2,'0'); } return sec+'s'; }
function bsTickRally(){
  const now=nowSync(); let changed=false;
  Object.keys(bsTeamRally).forEach(function(id){ if(bsTeamRally[id]&&bsTeamRally[id].landEnd&&bsTeamRally[id].landEnd<=now){ delete bsTeamRally[id]; changed=true; } });
  if(changed || Object.keys(bsTeamRally).length){ if(typeof bsRenderTeamButtons==='function') bsRenderTeamButtons(); }
}
onEachSecond(bsTickRally, 'strategy');

// ════════════ MINISTER SPOTS ════════════
const MS_CATEGORIES = ['general','training','construction','research'];
const MS_CATEGORY_LABELS = {general:'General Speedup',training:'Soldier Training Speedup',construction:'Construction Speedup',research:'Research Speedup'};
const MS_CATEGORY_ICONS = {general:'⏱️',training:'⚔️',construction:'🏗️',research:'🔬'};
const MS_TOTAL_SLOTS = 48;
const MS_MIN_SLOTS_PICKED = 4;
const MS_POSITION_ID = 'noble_advisor_day4';
const MS_RANK_CATEGORY = 'training'; // Noble Advisor ranks by Training hours only

// ── 3-BOARD MINISTER SPOTS ──
const MS_BOARDS = ['buildings','research','troops'];
const MS_BOARD_META = {
  buildings: { label:'Construction', icon:'🏛️', color:'#6ab0ff', unit:'pts', blurb:'Construction speedups + TrueGold', cats:['construction','general'], hasTG:true },
  research:  { label:'Research',  icon:'🔬', color:'#c084fc', unit:'pts', blurb:'Research speedups + TrueGold Dust', cats:['research','general'], hasDust:true },
  troops:    { label:'Troops',    icon:'⚔️', color:'#f5b833', unit:'h',   blurb:'Training speedups', cats:['training','general'] }
};
const MS_PTS = { perMin: 30, truegold: 2000, dust: 1000 }; // 1 min speedup = 30pts; 1 TG = 2000; 1 Dust = 1000
// commit c = { construction, research, training, general (all in MINUTES), truegold, dust (counts) }
// returns the board's ranking score: points for buildings/research, minutes for troops (hours = /60)
function msBoardScore(board, c){
  c = c || {};
  if(board==='buildings') return (c.construction||0)*MS_PTS.perMin + (c.general||0)*MS_PTS.perMin + (c.truegold||0)*MS_PTS.truegold;
  if(board==='research')  return (c.research||0)*MS_PTS.perMin + (c.general||0)*MS_PTS.perMin + (c.dust||0)*MS_PTS.dust;
  if(board==='troops')    return (c.training||0) + (c.general||0); // minutes
  return 0;
}
function msBoardScoreLabel(board, score){
  if(board==='troops') return (score/60).toFixed(1)+'h';
  return score.toLocaleString()+' pts';
}


const MS_UNIT_TO_HOURS = { seconds:1/3600, minutes:1/60, hours:1, days:24 };

function msSlotLabel(i){
  const totalMin=i*30;
  const h=Math.floor(totalMin/60), m=totalMin%60;
  const h2=Math.floor((totalMin+30)/60)%24, m2=(totalMin+30)%60;
  return \`\${String(h).padStart(2,'0')}:\${String(m).padStart(2,'0')}-\${String(h2).padStart(2,'0')}:\${String(m2).padStart(2,'0')}\`;
}

// Slot label carrying the board's real calendar date, e.g. "13 Jul 2026, 14:00-14:30 UTC".
function msSlotDateTimeLabel(board, slotIdx){
  var s = msSchedule(Date.now());
  var dStart = (s.boards[board] ? s.boards[board].dayStart : s.day1);
  return fmtUTCDate(dStart)+', '+msSlotLabel(slotIdx)+' UTC';
}

// One row of the KvK schedule strip.  tone: 'done' | 'open' | 'closed'
function msSchedChip(icon, label, val, tone){
  var col = tone==='done' ? 'var(--green)' : (tone==='closed' ? '#ff8080' : '#ff9d4d');
  var bg  = tone==='done' ? 'rgba(46,204,113,.08)' : (tone==='closed' ? 'rgba(224,58,58,.08)' : 'rgba(255,157,77,.08)');
  var bd  = tone==='done' ? 'rgba(46,204,113,.3)' : (tone==='closed' ? 'rgba(224,58,58,.3)' : 'rgba(255,157,77,.3)');
  return '<div style="display:flex;align-items:center;gap:10px;background:'+bg+';border:1px solid '+bd+';border-radius:7px;padding:8px 12px">'+
    '<span style="font-size:15px;width:20px;text-align:center">'+icon+'</span>'+
    '<span style="flex:1;font-size:12px;color:var(--text2)">'+label+'</span>'+
    '<span class="mono" style="font-size:12px;font-weight:600;color:'+col+'">'+val+'</span>'+
  '</div>';
}
// Read-only KvK schedule on the Minister page — same per-board design as Manage Spots,
// embedded subtly in the intro card. All times UTC.
function msRenderScheduleStrip(){
  var el = document.getElementById('msScheduleStrip'); if(!el) return;
  var blocks = (typeof msBoardTimerBlocksHTML==='function') ? msBoardTimerBlocksHTML() : '';
  if(!blocks){ el.style.display='none'; return; }
  var now = Date.now(), openMsg = '';
  try{
    var s = msSchedule(now);
    if(now >= s.openAt && now < s.boards.buildings.deadline) openMsg = '<span style="color:var(--green);font-weight:600">✅ Submissions are open</span> · ';
  }catch(e){}
  el.style.display = 'block';
  el.innerHTML =
    '<div style="font-size:11px;color:var(--text3);margin-bottom:8px">'+openMsg+'🗓️ KvK Schedule — all times UTC</div>'+
    '<div style="display:flex;gap:8px;flex-wrap:wrap">'+blocks+'</div>';
}

function msInit(){
  if(typeof msRenderScheduleStrip==='function') msRenderScheduleStrip();
  if(MS._unlockedStep===undefined) MS._unlockedStep=1;
  const pid = verifiedPlayer ? String(verifiedPlayer.id) : null;
  // Restore the member's OWN submission for display only.
  // A local copy must NEVER re-add itself to the shared submissions —
  // otherwise an admin "Clear all" gets undone when members sign back in.
  // The shared backend (synced state) is the single source of truth.
  if(pid && !MS._submittedEntry) {
    const fromState = MS.submissions.find(s => String(s.playerId) === pid);
    if(fromState) {
      MS._submittedEntry = fromState;
      lsSet('ms_submitted_' + pid, fromState);
    } else {
      const staleLocal = lsGet('ms_submitted_' + pid);
      if(staleLocal) { lsClear('ms_submitted_' + pid); }
      MS._submittedEntry = null;
    }
  }
  
  // Auto-fill identity from verified player session
  const vp = verifiedPlayer || (() => { try { const s = sessionStorage.getItem('verifiedPlayer'); return s ? JSON.parse(s) : null; } catch(e) { return null; } })();
  const alliance = (typeof AUTH !== 'undefined' && AUTH.alliance) ? AUTH.alliance : (lsGet ? lsGet('alliance') : null);
  const nameEl = document.getElementById('msIdentityName');
  const allianceEl = document.getElementById('msIdentityAlliance');
  const avatarEl = document.getElementById('msIdentityAvatar');
  const msAllianceEl = document.getElementById('msAlliance');
  const msIGNEl = document.getElementById('msIGN');
  if (vp) {
    if (nameEl) nameEl.textContent = vp.name || '—';
    if (allianceEl) allianceEl.textContent = alliance ? alliance + ' · Level ' + (vp.level||'') : 'Level ' + (vp.level||'');
    if (avatarEl && vp.avatar) { avatarEl.src = vp.avatar; avatarEl.style.display = 'block'; }
    if (msAllianceEl) msAllianceEl.value = alliance || '';
    if (msIGNEl) msIGNEl.value = vp.name || '';
  }
  // If member has existing submission, show overview directly (same for R4/R5 — their
  // only extra capability is the separate Manage Spots tab, not a different landing flow)
  if(MS._submittedEntry && !MS._editing) {
    const tab0 = document.getElementById('msStepTab0');
    if(tab0) tab0.style.display = '';
    msGoStep(0);
    msRenderOverview(MS._submittedEntry);
    msRenderStepTabs();
    msUpdateDeadlineBanners();
    return;
  }
  // Restore an unfinished draft (survives refresh/navigation; expires after 7 days)
  if(!MS._submittedEntry && !MS._editing && !(MS.draft && MS.draft.boards && MS.draft.boards.length) && !MS._draftRestoreTried){
    MS._draftRestoreTried = true;
    const _saved = pid ? lsGet('ms_draft_' + pid) : null;
    if(_saved && _saved.draft && _saved.draft.boards && _saved.draft.boards.length && (Date.now() - (_saved.ts||0)) < 7*86400000){
      MS.draft = _saved.draft;
      MS._unlockedStep = _saved.unlocked || 1;
      MS._currentStep = _saved.step || 1;
      MS._completedSteps = _saved.completed || [];
      toast('Draft restored — continuing where you left off ✓');
    }
  }
  // Board-pick gate: applying fresh must choose boards first — identical for R4/R5
  if(!MS._editing && !(MS.draft && MS.draft.boards && MS.draft.boards.length)){
    msShowBoardPick();
    msRenderStepTabs();
    msUpdateDeadlineBanners();
    return;
  }
  msGoStep(MS._currentStep||1);
  msRenderVerifyGrid();
  msRenderSliderGrid();
  msRenderSlotGrid();
  msRenderResultsSummary();
  msRenderStepTabs();
  msUpdateDeadlineBanners();
}

function msSaveDraft(){
  try {
    const pid = verifiedPlayer ? String(verifiedPlayer.id) : 'anon';
    lsSet('ms_draft_' + pid, { draft: MS.draft, unlocked: MS._unlockedStep||1, step: MS._currentStep||1, completed: MS._completedSteps||[], ts: Date.now() });
  } catch(e) {}
}
function msMarkStepComplete(n){
  MS._unlockedStep=Math.max(MS._unlockedStep||1, n+1);
  MS._completedSteps=MS._completedSteps||[];
  if(MS._completedSteps.indexOf(n)<0) MS._completedSteps.push(n);
  msRenderStepTabs();
  msSaveDraft();
}

function msRenderStepTabs(){
  const isR4 = msCanAccessResults();
  const hasSubmission = !!MS._submittedEntry;
  const hasBoards = !!(MS.draft && MS.draft.boards && MS.draft.boards.length);
  // Until minister spots are picked (Step 1), the later steps stay locked.
  const unlocked = hasSubmission ? 0 : (hasBoards ? (MS._unlockedStep||1) : 0);
  const tabA = document.getElementById('msStepTabA');
  if(tabA){
    const doneA = hasBoards || hasSubmission;
    // Design 2a: the button holds a dot + a label span. Write into them rather than
    // replacing the button's children with a text node (that wiped out the stepper).
    const labA = tabA.querySelector('.ms2lab');
    const dotA = tabA.querySelector('.ms2dot');
    if(labA && dotA){
      labA.textContent = 'Apply';
      dotA.innerHTML = doneA ? '✓' : '1';
      tabA.classList.toggle('done', doneA && !tabA.classList.contains('active'));
      tabA.style.color = '';
    } else {
      tabA.textContent = (doneA?'✓ ':'')+'1. Apply';
      if(doneA && !tabA.classList.contains('active')) tabA.style.color='var(--green)';
      else tabA.style.color='';
    }
  }

  // Step 0 (overview) - shown whenever the person has submitted, same for everyone
  const tab0 = document.getElementById('msStepTab0');
  if(tab0) tab0.style.display = hasSubmission ? '' : 'none';

  // Step 5 (Manage Spots) - the one extra capability R4/R5 has over regular members
  const tab5 = document.getElementById('msStepTab5');
  if(tab5) tab5.style.display = isR4 ? '' : 'none';

  const baseLabels={1:'2. Upload',2:'3. Verify',3:'4. Commitment',4:'5. Timeslots & Submit'};
  const stepShort={1:'Upload',2:'Verify',3:'Commit',4:'Timeslots'};
  const stepNum={1:'2',2:'3',3:'4',4:'5'};
  for(let i=1;i<=4;i++){
    const tab=document.getElementById('msStepTab'+i);
    if(!tab) continue;
    const isLocked=i>unlocked;
    tab.disabled=isLocked;
    tab.style.opacity=isLocked?'0.4':'1';
    tab.style.cursor=isLocked?'not-allowed':'pointer';
    tab.title=isLocked?'Complete the previous step first':'';
    const done=(MS._completedSteps||[]).indexOf(i)>=0;
    // Design 2a: write into the dot + label spans, not over the button's children.
    const lab=tab.querySelector('.ms2lab');
    const dot=tab.querySelector('.ms2dot');
    if(lab && dot){
      lab.textContent=stepShort[i];
      dot.innerHTML=done?'✓':stepNum[i];
      tab.classList.toggle('done', done && !tab.classList.contains('active'));
      tab.style.color='';
    } else {
      tab.textContent=(done?'✓ ':'')+baseLabels[i];
      if(done && !tab.classList.contains('active')) tab.style.color='var(--green)';
      else if(!isLocked) tab.style.color='';
    }
  }
}

function msGoStep(n){
  const isR4 = msCanAccessResults();
  const hasSubmission = !!MS._submittedEntry;
const unlocked = (hasSubmission && !MS._editing) ? 0 : (MS._unlockedStep||1);

  // Block step 5 for non-R4/R5 — the one extra capability R4/R5 has over regular members
  if(n===5 && !isR4){ toast('Results are only visible to R4/R5.'); return; }
  // If they've submitted, steps 1-4 are locked (must click Edit) — same for everyone
if(hasSubmission && !MS._editing && n>=1 && n<=4){ toast('Click "Edit my submission" to make changes.'); n=0; }
  // Step 1 (Apply) comes first: no wizard steps until minister spots are picked
  if(n>=1 && n<=4 && !hasSubmission && !(MS.draft && MS.draft.boards && MS.draft.boards.length)){
    toast('Step 1 first — pick which minister spots you are applying for.');
    msShowBoardPick();
    return;
  }
  // Normal step lock — same for everyone
  if(n>1 && n>unlocked && !hasSubmission){ toast('Please complete the previous step first.'); n=unlocked; }

  MS._currentStep=n;
  var _bpEl=document.getElementById('msBoardPick'); if(_bpEl) _bpEl.style.display='none';
  var _taEl=document.getElementById('msStepTabA'); if(_taEl) _taEl.classList.remove('active');
  // Show/hide step panels (0-5)
  for(let i=0;i<=5;i++){
    const el=document.getElementById('msStep'+i);
    const tab=document.getElementById('msStepTab'+i);
    if(el) el.style.display=(i===n)?'block':'none';
    if(tab) tab.classList.toggle('active', i===n);
  }
  if(n===2) msRenderVerifyGrid();
  if(n===3) msRenderSliderGrid();
  if(n===4) msRenderSlotGrid();
  if(n===5){
    var _bp=document.getElementById('msBoardPick'); if(_bp) _bp.style.display='none';
    var _s5=document.getElementById('msStep5'); if(_s5) _s5.style.display='block';
    msRenderResultsSummary(); msInitResultsTab(); if(typeof msShowManagePanel==='function') msShowManagePanel();
  }
  msRenderStepTabs();
}

// ── STEP 1: UPLOAD + OCR ──
let msUploadedImageData=null;
document.addEventListener('change',function(e){
  if(e.target && e.target.id==='msFileInput'){
    const file=e.target.files[0]; if(!file) return;
    const reader=new FileReader();
    reader.onload=function(ev){
      msUploadedImageData=ev.target.result;
      const img=document.getElementById('msImgPreview');
      const wrap=document.getElementById('msImgPreviewWrap');
      if(img&&wrap){ img.src=msUploadedImageData; wrap.style.display='block'; }
      var z=document.getElementById('msUploadZone');
      if(z){
        var fn=String(file.name||'screenshot').replace(/[<>&"]/g,'');
        z.innerHTML='<div style="font-size:20px">✅</div><div style="font-size:13px;color:var(--green);font-weight:600;margin-top:4px">'+fn+'</div><div style="font-size:11px;color:var(--text3);margin-top:2px">Tap to choose a different screenshot</div>';
        z.style.borderColor='var(--green)';
      }
    };
    reader.readAsDataURL(file);
  }
});

function msValidateIdentity(){
  const alliance=document.getElementById('msAlliance').value.trim();
  const ign=document.getElementById('msIGN').value.trim();
  const errEl=document.getElementById('msIdentityError');
  const allianceInput=document.getElementById('msAlliance');
  const ignInput=document.getElementById('msIGN');
  if(!alliance||!ign){
    if(errEl) errEl.style.display='block';
    if(allianceInput) allianceInput.style.borderColor=alliance?'var(--border2)':'#ff7070';
    if(ignInput) ignInput.style.borderColor=ign?'var(--border2)':'#ff7070';
    return null;
  }
  if(errEl) errEl.style.display='none';
  if(allianceInput) allianceInput.style.borderColor='var(--border2)';
  if(ignInput) ignInput.style.borderColor='var(--border2)';
  return {alliance,ign};
}

async function msRunOCR(){
  const identity=msValidateIdentity();
  if(!identity) return;
  const {alliance,ign}=identity;
  if(!msUploadedImageData){ toast('Upload a screenshot first, or tap "Skip — enter manually".'); return; }
  MS.draft.alliance=alliance; MS.draft.ign=ign;

  const statusEl=document.getElementById('msOCRStatus');
  const pctEl=document.getElementById('msOCRPct');
  const barEl=document.getElementById('msOCRBar');
  const wrapEl=document.getElementById('msOCRProgressWrap');
  const btnEl=document.getElementById('msScanBtn');

  wrapEl.style.display='block';
  statusEl.textContent='🤖 Reading screenshot with AI…'; statusEl.style.color='var(--text2)';
  pctEl.textContent=''; barEl.style.width='60%';
  btnEl.disabled=true; btnEl.style.opacity='0.5'; btnEl.style.cursor='not-allowed';

  try {
    // ── PRIMARY: Cloudflare Workers AI Vision ──
    // Convert image file to base64
const base64 = msUploadedImageData.split(',')[1];

    const res = await fetch('/ocr-speedups', {
      method: 'POST',
      headers: (typeof stateHeaders==='function' ? stateHeaders({ 'Content-Type': 'application/json' }) : { 'Content-Type': 'application/json' }),
      body: JSON.stringify({ image: base64 })
    });

    if (res.ok) {
      const data = await res.json();
      if (data.ok && data.values) {
        // AI returned clean values — fill them directly
        const { general, training, construction, research } = data.values;
        const vals = [general, training, construction, research];
        MS_CATEGORIES.forEach((cat, idx) => {
          const h = vals[idx] || 0;
          MS.draft.verify[cat] = {
            amount: Math.round(h * 100) / 100,
            unit: 'hours', hours: h,
            ocrAmount: Math.round(h * 100) / 100,
            ocrRaw: 'AI Vision'
          };
        });
        statusEl.textContent = '✅ AI scan complete — review the results below';
        statusEl.style.color = 'var(--green)';
        pctEl.textContent = '100%'; barEl.style.width = '100%';
        btnEl.disabled=false; btnEl.style.opacity='1'; btnEl.style.cursor='pointer';
        msMarkStepComplete(1);
        msGoStep(2);
        return;
      }
    }

    // ── FALLBACK: Tesseract.js ──
    statusEl.textContent = 'AI unavailable — falling back to local OCR…';
    await msRunOCRTesseract(statusEl, pctEl, barEl);

  } catch(err) {
    // ── FALLBACK on network error ──
    console.warn('AI OCR failed, falling back to Tesseract:', err.message);
    statusEl.textContent = 'Falling back to local OCR…';
    try {
      await msRunOCRTesseract(statusEl, pctEl, barEl);
    } catch(err2) {
      statusEl.textContent = '⚠ OCR failed — please enter values manually on the next step';
      statusEl.style.color = '#ff7070';
      barEl.style.background = 'var(--enemy)';
      MS_CATEGORIES.forEach(c => { if(!MS.draft.verify[c]) MS.draft.verify[c]={amount:0,unit:'hours',hours:0,ocrAmount:null,ocrRaw:null}; });
    }
  }

  btnEl.disabled=false; btnEl.style.opacity='1'; btnEl.style.cursor='pointer';
  msMarkStepComplete(1);
  msGoStep(2);
}

// Lazy-load Tesseract.js only when OCR fallback is actually needed (saves ~2MB on every page load)
function ensureTesseract(){
  if (typeof Tesseract !== 'undefined') return Promise.resolve();
  if (window._tessLoading) return window._tessLoading;
  window._tessLoading = new Promise(function(resolve){
    var s = document.createElement('script');
    s.src = 'https://cdn.jsdelivr.net/npm/tesseract.js@4.1.1/dist/tesseract.min.js';
    s.onload = function(){ resolve(); };
    s.onerror = function(){
      var s2 = document.createElement('script');
      s2.src = 'https://cdnjs.cloudflare.com/ajax/libs/tesseract.js/4.1.1/tesseract.min.js';
      s2.onload = function(){ resolve(); };
      s2.onerror = function(){ resolve(); };
      document.head.appendChild(s2);
    };
    document.head.appendChild(s);
  });
  return window._tessLoading;
}

async function msRunOCRTesseract(statusEl, pctEl, barEl) {
  await ensureTesseract();
  if(typeof Tesseract==='undefined'){
    statusEl.textContent='⚠ OCR engine not available — please enter values manually';
    statusEl.style.color='#ff7070';
    MS_CATEGORIES.forEach(c=>{ if(!MS.draft.verify[c]) MS.draft.verify[c]={amount:0,unit:'hours',hours:0,ocrAmount:null,ocrRaw:null}; });
    return;
  }
  const stageLabels={
    'loading tesseract core':'Loading OCR engine…',
    'initializing tesseract':'Initializing…',
    'loading language traineddata':'Loading language data…',
    'initializing api':'Preparing scan…',
    'recognizing text':'Reading screenshot…'
  };
  const worker=await Tesseract.createWorker({
    workerPath: 'https://cdn.jsdelivr.net/npm/tesseract.js@4.1.1/dist/worker.min.js',
    corePath: 'https://cdn.jsdelivr.net/npm/tesseract.js-core@4.0.4',
    langPath: 'https://tessdata.projectnaptha.com/4.0.0',
    logger: m => {
      if(m.status){
        const label=stageLabels[m.status]||m.status;
        const pct=Math.round((m.progress||0)*100);
        statusEl.textContent=label;
        if(pctEl) pctEl.textContent=pct+'%';
        if(barEl) barEl.style.width=pct+'%';
      }
    }
  });
  await worker.loadLanguage('eng');
  await worker.initialize('eng');
  await worker.setParameters({ tessedit_pageseg_mode: '6' });
  statusEl.textContent = 'Pre-processing image…';
  const processedBlob = await msPreprocessImage(msUploadedImageData);
  const result=await worker.recognize(processedBlob || msUploadedImageData);
  await worker.terminate();
  msParseOCRText(result.data.text||'');
  statusEl.textContent='✓ Scan complete — review the results below';
  statusEl.style.color='var(--green)';
  if(pctEl) pctEl.textContent='100%';
  if(barEl) barEl.style.width='100%';
}

function msSkipToManual(){
  const identity=msValidateIdentity();
  if(!identity) return;
  MS.draft.alliance=identity.alliance; MS.draft.ign=identity.ign;
  MS_CATEGORIES.forEach(c=>{ if(!MS.draft.verify[c]) MS.draft.verify[c]={amount:0,unit:'hours',hours:0,ocrAmount:null,ocrRaw:null}; });
  msMarkStepComplete(1);
  msGoStep(2);
}

function msParseOCRText(text){
  // Smart merge: join continuation lines that are just time units (possibly with noise)
  // e.g. "min(s)" or "eacip min(s)" or ")peedup min(s)" → join to previous line
  const UNIT_ONLY = /^[^0-9]{0,20}(?:min|hr|day|sec)[^0-9]{0,10}$/i;
  const rawLines = text.split(/\\n/);
  const lines = [];
  rawLines.forEach(line => {
    line = line.trim();
    if (!line) return;
    if (lines.length && UNIT_ONLY.test(line)) {
      lines[lines.length-1] = lines[lines.length-1] + ' ' + line;
    } else { lines.push(line); }
  });

  function normalizeOCR(s) {
    s = s.replace(/(\\d),(\\d{3})/g, '$1$2');
    s = s.replace(/(\\d),(\\d{3})/g, '$1$2');
    // Fix I/l/! → 1 when used as a digit
    s = s.replace(/\\bI\\b(?=\\s*[a-zA-Z\\(])/g, '1');
    s = s.replace(/(\\d)I(?=\\s)/g, '$11');
    s = s.replace(/(\\d)!(?=\\s)/g, '$11');
    s = s.replace(/\\)!/g, ')1');              // "day(s)! hr" → "day(s)1 hr"
    s = s.replace(/!(?=\\s*(?:hr|min|day))/gi, '1'); // "! hr(s)" → "1 hr(s)"
    return s;
  }

  function parseDurationToHours(s) {
    s = normalizeOCR(s);
    let total = 0, matched = false;
    // Match: number followed by optional noise (up to 15 chars) then a time unit word
    // This handles "49 eacip min(s)" → 49 minutes, and "26 day(s)20 hr(s)49 min(s)"
    const re = /(\\d+(?:\\.\\d+)?)\\s*[^0-9]{0,15}?(day\\(?s?\\)?|hr\\(?s?\\)?|hour|min\\(?s?\\)?|minute|sec\\(?s?\\)?)/gi;
    let m;
    while ((m = re.exec(s)) !== null) {
      const n = parseFloat(m[1]);
      const u = m[2].toLowerCase();
      if (/^d/.test(u))      { total += n*24; matched = true; }
      else if (/^h/.test(u)) { total += n;    matched = true; }
      else if (/^m/.test(u)) { total += n/60; matched = true; }
      else if (/^s/.test(u)) { total += n/3600; matched = true; }
    }
    return matched ? total : null;
  }

  const BOUNDARY = /learning|soldier\\s*heal|healing/i;
  const blocks = [];
  for (const line of lines) {
    if (BOUNDARY.test(line)) break;
    const h = parseDurationToHours(line);
    if (h !== null && h > 0 && h < 100000) blocks.push(h);
  }

  MS_CATEGORIES.forEach((cat, idx) => {
    if (idx < blocks.length) {
      const hours = blocks[idx];
      MS.draft.verify[cat] = { amount: Math.round(hours*100)/100, unit:'hours', hours, ocrAmount: Math.round(hours*100)/100, ocrRaw:'' };
    } else {
      MS.draft.verify[cat] = { amount:0, unit:'hours', hours:0, ocrAmount:null, ocrRaw:null };
    }
  });
}

// Pre-process image with Canvas: crop right 65% and middle 50% vertically
// This strips phone UI chrome, social overlays (Snapchat etc), and category label column
async function msPreprocessImage(file) {
  return new Promise((resolve) => {
    const img = new window.Image();
    img.onload = () => {
      const W = img.naturalWidth, H = img.naturalHeight;
      const x1 = Math.floor(W * 0.35);
      const y1 = Math.floor(H * 0.33);
      const y2 = Math.floor(H * 0.82);
      const canvas = document.createElement('canvas');
      canvas.width = W - x1; canvas.height = y2 - y1;
      const ctx = canvas.getContext('2d');
      ctx.filter = 'contrast(180%) saturate(0%)';
      ctx.drawImage(img, -x1, -y1);
      canvas.toBlob(blob => resolve(blob), 'image/png');
    };
    img.src = URL.createObjectURL(file);
  });
}

// ── STEP 2: VERIFY ──
function msActiveCats(){
  var boards=(MS.draft&&MS.draft.boards&&MS.draft.boards.length)?MS.draft.boards:MS_BOARDS;
  var set={};
  boards.forEach(function(b){ (MS_BOARD_META[b]&&MS_BOARD_META[b].cats||[]).forEach(function(c){ set[c]=1; }); });
  return MS_CATEGORIES.filter(function(c){ return set[c]; });
}
function msShowBoardPick(){
  MS.draft = MS.draft || {alliance:'',ign:'',verify:{},commit:{},picks:[],boards:[]};
  MS.draft.boards = MS.draft.boards || [];
  // The Apply step lives INSIDE the wizard now — keep the step tabs visible so
  // R4/R5/Admin can always reach 👑 Manage Spots without filling out the form.
  var pt=document.querySelector('#page-minister .phase-tabs'); if(pt) pt.style.display='';
  document.querySelectorAll('#page-minister .ms-step').forEach(function(el){ el.style.display='none'; });
  var bp=document.getElementById('msBoardPick'); if(bp) bp.style.display='block';
  document.querySelectorAll('#page-minister .ms-step-tab').forEach(function(t){ t.classList.remove('active'); });
  var ta=document.getElementById('msStepTabA'); if(ta) ta.classList.add('active');
  msRenderBoardPick();
  if(typeof msRenderStepTabs==='function') msRenderStepTabs();
}
function msRenderBoardPick(){
  var el=document.getElementById('msBoardPickGrid'); if(!el) return;
  MS.draft.boards = MS.draft.boards || [];
  // Can't apply fresh to a board whose deadline already passed — drop any that slipped in.
  MS.draft.boards = MS.draft.boards.filter(function(b){ return !msBoardClosed(b); });
  el.innerHTML=MS_BOARDS.map(function(b){
    var m=MS_BOARD_META[b]; var on=MS.draft.boards.indexOf(b)>=0;
    if(msBoardClosed(b)){
      var dd=msBoardDeadline(b);
      return '<div style="opacity:.55;cursor:not-allowed;border:2px solid var(--border);background:var(--bg3);border-radius:10px;padding:14px 16px;display:flex;align-items:center;gap:12px">'+
        '<div style="font-size:26px;filter:grayscale(1)">'+m.icon+'</div>'+
        '<div style="flex:1"><div style="font-family:var(--head);font-weight:600;font-size:16px;color:var(--text3)">'+m.label+'</div><div style="font-size:12px;color:var(--text3)">🔒 Closed'+(dd?' — deadline '+fmtUTCDateTime(dd):'')+'</div></div>'+
        '<div style="font-size:13px;color:#ff8080">closed</div>'+
      '</div>';
    }
    return '<div onclick="msToggleBoardPick('+"'"+b+"'"+')" style="cursor:pointer;border:2px solid '+(on?m.color:'var(--border)')+';background:'+(on?'rgba(201,165,92,.06)':'var(--bg3)')+';border-radius:10px;padding:14px 16px;display:flex;align-items:center;gap:12px">'+
      '<div style="font-size:26px">'+m.icon+'</div>'+
      '<div style="flex:1"><div style="font-family:var(--head);font-weight:600;font-size:16px;color:'+(on?m.color:'var(--text)')+'">'+m.label+'</div><div style="font-size:12px;color:var(--text3)">'+m.blurb+'</div></div>'+
      '<div style="font-size:18px;color:'+(on?m.color:'var(--text3)')+'">'+(on?'✓':'○')+'</div>'+
    '</div>';
  }).join('');
}
function msToggleBoardPick(b){
  if(msBoardClosed(b)){ toast('That minister spot is closed.'); return; }
  MS.draft = MS.draft || {}; MS.draft.boards = MS.draft.boards || [];
  var i=MS.draft.boards.indexOf(b);
  if(i>=0) MS.draft.boards.splice(i,1); else MS.draft.boards.push(b);
  msRenderBoardPick();
}
function msBoardPickContinue(){
  var picked=((MS.draft&&MS.draft.boards)?MS.draft.boards:[]).filter(function(b){ return !msBoardClosed(b); });
  if(!picked.length){ toast('Pick at least one open minister spot'); return; }
  MS.draft.boards = picked;
  var bp=document.getElementById('msBoardPick'); if(bp) bp.style.display='none';
  var pt=document.querySelector('#page-minister .phase-tabs'); if(pt) pt.style.display='';
  msGoStep(1);
}
function msGoApply(){
  if(MS._submittedEntry && !MS._editing){ toast('Click "Edit my submission" to make changes.'); msGoStep(0); return; }
  msShowBoardPick();
}
// Manage Spots opens directly for R4/R5/Admin — it must NEVER be gated behind picking
// boards or completing the signup, since leaders use it without applying themselves.
function msOpenManage(){
  if(!msCanAccessResults()){ toast('Manage Spots is for R4/R5 and Admin.'); return; }
  var bp=document.getElementById('msBoardPick'); if(bp) bp.style.display='none';
  var pt=document.querySelector('#page-minister .phase-tabs'); if(pt) pt.style.display='';
  MS._currentStep=5;
  for(var i=0;i<=5;i++){
    var el=document.getElementById('msStep'+i);
    if(el) el.style.display=(i===5)?'block':'none';
  }
  document.querySelectorAll('#page-minister .ms-step-tab').forEach(function(t){ t.classList.remove('active'); });
  var t5=document.getElementById('msStepTab5'); if(t5) t5.classList.add('active');
  msRenderResultsSummary(); msInitResultsTab();
  if(typeof msShowManagePanel==='function') msShowManagePanel();
  msRenderStepTabs();
}
function msChangeBoards(){ msGoApply(); }
function msRenderVerifyGrid(){
  const grid=document.getElementById('msVerifyGrid'); if(!grid) return;
  const CATS=msActiveCats();
  CATS.forEach(c=>{ if(!MS.draft.verify[c]) MS.draft.verify[c]={amount:0,unit:'hours',hours:0,ocrAmount:null,ocrRaw:null}; });
  grid.innerHTML=CATS.map(cat=>{
    const v=MS.draft.verify[cat];
    const flagged=v.ocrAmount!==null && v.amount>0 && Math.abs(v.amount-v.ocrAmount)/Math.max(v.ocrAmount,1)>0.2;
    return \`<div class="ms-verify-field">
    <label>\${MS_CATEGORY_ICONS[cat]} \${MS_CATEGORY_LABELS[cat]}</label>
      \${v.ocrRaw?\`<div style="font-size:11px;color:var(--text3);margin-bottom:6px">OCR read: "\${v.ocrRaw}" → \${v.ocrAmount}h</div>\`:v.ocrAmount===null&&v.hasOwnProperty('ocrRaw')?\`<div style="font-size:11px;color:#ff9d4d;margin-bottom:6px">⚠ Not detected — enter manually</div>\`:''}
      <div style="display:flex;gap:6px">
        <input type="number" min="0" step="0.1" value="\${v.amount}" style="width:90px" id="msVerifyAmt-\${cat}" oninput="msUpdateVerify('\${cat}')">
        <select id="msVerifyUnit-\${cat}" style="width:90px" onchange="msUpdateVerify('\${cat}')">
          <option value="seconds" \${v.unit==='seconds'?'selected':''}>Seconds</option>
          <option value="minutes" \${v.unit==='minutes'?'selected':''}>Minutes</option>
          <option value="hours" \${v.unit==='hours'?'selected':''}>Hours</option>
          <option value="days" \${v.unit==='days'?'selected':''}>Days</option>
        </select>
      </div>
      <div style="margin-top:6px;font-size:12px;color:var(--text2)">= <span class="mono" id="msVerifyHours-\${cat}" style="color:var(--gold)">\${v.hours.toFixed(1)}</span> hours</div>
      \${flagged?'<div style="color:#ff9d4d;font-size:11px;margin-top:4px">⚠ Differs from OCR by more than 20% — please double-check</div>':''}
    </div>\`;
  }).join('');
  // ── TrueGold / TrueGold Dust inventory (only for boards that use them) ──
  var _vb=(MS.draft&&MS.draft.boards)?MS.draft.boards:[];
  var _vx='';
  if(_vb.indexOf('buildings')>=0) _vx+='<div class="ms-verify-field"><label>🟨 TrueGold (you own)</label>'+
    '<div style="display:flex;gap:6px;align-items:center"><input type="number" min="0" value="'+(MS.draft.tgOwned||0)+'" style="width:90px" id="msVerifyTG" oninput="msUpdateTGOwned(this.value)"><span style="font-size:12px;color:var(--text3)">pieces</span></div>'+
    '<div style="margin-top:6px;font-size:11px;color:var(--text3)">Worth <span class="mono" style="color:var(--gold)">2,000 pts</span> each on the Construction board.</div></div>';
  if(_vb.indexOf('research')>=0) _vx+='<div class="ms-verify-field"><label>🔺 TrueGold Dust (you own)</label>'+
    '<div style="display:flex;gap:6px;align-items:center"><input type="number" min="0" value="'+(MS.draft.dustOwned||0)+'" style="width:90px" id="msVerifyDust" oninput="msUpdateDustOwned(this.value)"><span style="font-size:12px;color:var(--text3)">pieces</span></div>'+
    '<div style="margin-top:6px;font-size:11px;color:var(--text3)">Worth <span class="mono" style="color:var(--gold)">1,000 pts</span> each on the Research board.</div></div>';
  if(_vx) grid.innerHTML += _vx;
}
function msUpdateVerify(cat){
  clearTimeout(window._msDraftT); window._msDraftT = setTimeout(msSaveDraft, 400);
  const amt=parseFloat(document.getElementById('msVerifyAmt-'+cat).value)||0;
  const unit=document.getElementById('msVerifyUnit-'+cat).value;
  const hours=amt*MS_UNIT_TO_HOURS[unit];
  MS.draft.verify[cat]={...MS.draft.verify[cat],amount:amt,unit,hours};
  const hEl=document.getElementById('msVerifyHours-'+cat);
  if(hEl) hEl.textContent=hours.toFixed(1);
}

// ── STEP 3: COMMITMENT SLIDERS ──
function msRenderSliderGrid(){
  const grid=document.getElementById('msSliderGrid'); if(!grid) return;
  grid.innerHTML=msActiveCats().map(cat=>{
    const hours=MS.draft.verify[cat]?MS.draft.verify[cat].hours:0;
    const pct=MS.draft.commit[cat]!==undefined?MS.draft.commit[cat]:50;
    const committedHours=hours*pct/100;
    const committedDays=committedHours/24;
    return \`<div class="ms-slider-row">
      <div style="display:flex;justify-content:space-between;margin-bottom:4px">
        <strong style="font-size:14px">\${MS_CATEGORY_ICONS[cat]} \${MS_CATEGORY_LABELS[cat]}</strong>
        <span style="font-size:12px;color:\${hours>0?'var(--text3)':'#ff9d4d'}">\${hours>0?hours.toFixed(1)+'h available':'0h — set this in Step 3 (Verify) first'}</span>
      </div>
      <input type="range" min="0" max="100" value="\${pct}" id="msSlider-\${cat}" oninput="msUpdateSlider('\${cat}')">
      <div style="display:flex;justify-content:space-between;font-size:12px">
        <span class="mono" style="color:var(--accent2)" id="msSliderPct-\${cat}">\${pct}%</span>
        <span class="mono" style="color:var(--gold)" id="msSliderDays-\${cat}">\${committedDays.toFixed(1)} days (\${committedHours.toFixed(1)}h)</span>
      </div>
    </div>\`;
  }).join('');
var _b=(MS.draft&&MS.draft.boards)?MS.draft.boards:[];
  var _extra='';
  if(_b.indexOf('buildings')>=0){
    var _tgOwn=(MS.draft.tgOwned||0);
    if(_tgOwn>0){
      var _tgPct=(MS.draft.tgPct!==undefined?MS.draft.tgPct:50);
      MS.draft.truegold=Math.round(_tgOwn*_tgPct/100);
      _extra+='<div class="ms-slider-row">'+
        '<div style="display:flex;justify-content:space-between;margin-bottom:4px"><strong style="font-size:14px">🟨 TrueGold</strong><span style="font-size:12px;color:var(--text3)">'+_tgOwn+' available</span></div>'+
        '<input type="range" min="0" max="100" value="'+_tgPct+'" id="msSlider-tg" oninput="msUpdateTGPct(this.value)">'+
        '<div style="display:flex;justify-content:space-between;font-size:12px"><span class="mono" style="color:var(--accent2)" id="msSliderPct-tg">'+_tgPct+'%</span><span class="mono" style="color:var(--gold)" id="msSliderCnt-tg">'+MS.draft.truegold+' pieces ('+(MS.draft.truegold*2000).toLocaleString()+' pts)</span></div>'+
      '</div>';
    } else {
      _extra+='<div class="ms-slider-row" style="display:flex;align-items:center;gap:12px;justify-content:space-between;flex-wrap:wrap"><strong style="font-size:14px">🟨 TrueGold to use</strong><span style="display:flex;align-items:center;gap:8px"><input type="number" min="0" value="'+(MS.draft.truegold||0)+'" style="width:100px" oninput="msUpdateTG(this.value)"><span style="font-size:11px;color:var(--text3)">tip: enter what you own in Step 3 (Verify) to get a slider</span></span></div>';
    }
  }
  if(_b.indexOf('research')>=0){
    var _dOwn=(MS.draft.dustOwned||0);
    if(_dOwn>0){
      var _dPct=(MS.draft.dustPct!==undefined?MS.draft.dustPct:50);
      MS.draft.dust=Math.round(_dOwn*_dPct/100);
      _extra+='<div class="ms-slider-row">'+
        '<div style="display:flex;justify-content:space-between;margin-bottom:4px"><strong style="font-size:14px">🔺 TrueGold Dust</strong><span style="font-size:12px;color:var(--text3)">'+_dOwn+' available</span></div>'+
        '<input type="range" min="0" max="100" value="'+_dPct+'" id="msSlider-dust" oninput="msUpdateDustPct(this.value)">'+
        '<div style="display:flex;justify-content:space-between;font-size:12px"><span class="mono" style="color:var(--accent2)" id="msSliderPct-dust">'+_dPct+'%</span><span class="mono" style="color:var(--gold)" id="msSliderCnt-dust">'+MS.draft.dust+' pieces ('+(MS.draft.dust*1000).toLocaleString()+' pts)</span></div>'+
      '</div>';
    } else {
      _extra+='<div class="ms-slider-row" style="display:flex;align-items:center;gap:12px;justify-content:space-between;flex-wrap:wrap"><strong style="font-size:14px">🔺 TrueGold Dust to use</strong><span style="display:flex;align-items:center;gap:8px"><input type="number" min="0" value="'+(MS.draft.dust||0)+'" style="width:100px" oninput="msUpdateDust(this.value)"><span style="font-size:11px;color:var(--text3)">tip: enter what you own in Step 3 (Verify) to get a slider</span></span></div>';
    }
  }
  if(_extra) grid.innerHTML += _extra;
  grid.innerHTML += '<div id="msGeneralSplitWrap" class="ms-slider-row" style="display:none;border-top:1px solid var(--border);padding-top:14px;margin-top:4px"></div>';
  if(typeof msRenderGeneralSplit==='function') msRenderGeneralSplit();
}
// ── General Speedup split (fixes double-counting when 2+ applied boards share "General Speedup") ──
function msGeneralSplitBoards(){
  return ((MS.draft&&MS.draft.boards)||[]).filter(function(b){ var m=MS_BOARD_META[b]; return m && m.cats && m.cats.indexOf('general')>=0; });
}
function msGeneralCommittedHours(){
  var hours = (MS.draft.verify && MS.draft.verify.general) ? MS.draft.verify.general.hours : 0;
  var pct = (MS.draft.commit && MS.draft.commit.general!==undefined) ? MS.draft.commit.general : 50;
  return hours*pct/100;
}
// Normalize the split so it ALWAYS sums exactly to the committed General hours — the same
// hour can never be counted toward two boards. Pass a boards array to normalize over a
// specific set (msSubmitEntry uses the open/frozen board list), otherwise the draft's.
function msNormalizeGeneralSplit(boardsOpt){
  var genBoards = boardsOpt || msGeneralSplitBoards();
  var committedH = msGeneralCommittedHours();
  MS.draft.generalSplit = MS.draft.generalSplit || {};
  var gs = {}, sum = 0;
  genBoards.forEach(function(b){ var v=parseFloat(MS.draft.generalSplit[b]); if(isNaN(v)||v<0)v=0; gs[b]=v; sum+=v; });
  if(genBoards.length){
    if(sum<=0){ var each=committedH/genBoards.length; genBoards.forEach(function(b){ gs[b]=each; }); }
    else if(Math.abs(sum-committedH)>0.001){ var f=committedH/sum; genBoards.forEach(function(b){ gs[b]=gs[b]*f; }); }
  }
  // Round to 0.1h and push the rounding remainder onto the largest share so the total stays exact.
  var rounded={}, rSum=0, maxB=null;
  genBoards.forEach(function(b){ rounded[b]=Math.round(gs[b]*10)/10; rSum+=rounded[b]; if(maxB===null||gs[b]>gs[maxB]) maxB=b; });
  if(maxB!==null){ rounded[maxB]=Math.round((rounded[maxB]+(committedH-rSum))*10)/10; if(rounded[maxB]<0) rounded[maxB]=0; }
  MS.draft.generalSplit = rounded;
  return rounded;
}
function msRenderGeneralSplit(){
  var host = document.getElementById('msGeneralSplitWrap'); if(!host) return;
  var genBoards = msGeneralSplitBoards();
  var committedH = msGeneralCommittedHours();
  if(genBoards.length<2 || committedH<=0){ host.style.display='none'; host.innerHTML=''; return; }
  msNormalizeGeneralSplit();
  host.style.display='block';
  var max = Math.round(committedH*10);
  var rows = genBoards.map(function(b){
    var m=MS_BOARD_META[b];
    return '<div style="margin-bottom:2px;display:flex;justify-content:space-between;font-size:12px"><span style="color:'+m.color+';font-weight:600">'+m.icon+' '+m.label+'</span><span class="mono" style="color:var(--gold)" id="msGenSplitVal-'+b+'"></span></div>'+
      '<input type="range" min="0" max="'+max+'" step="1" value="'+Math.round((MS.draft.generalSplit[b]||0)*10)+'" id="msGenSplitSlider-'+b+'" oninput="msSetGeneralSplit('+"'"+b+"'"+',this.value/10)" style="margin-bottom:10px">';
  }).join('');
  host.innerHTML =
    '<div style="display:flex;justify-content:space-between;margin-bottom:4px"><strong style="font-size:14px">⏱️ Where does your General Speedup go?</strong><span class="mono" style="font-size:12px;color:var(--gold)" id="msGenSplitTotal"></span></div>'+
    '<div style="font-size:11.5px;color:var(--text3);margin-bottom:10px">You applied for '+genBoards.length+' boards that can use General Speedup. Slide to divide your committed hours between them — the split always adds up automatically, so the same hours are never counted toward two boards.</div>'+
    rows+
    '<button class="btn btn-ghost btn-sm" onclick="msSplitGeneralEvenly()">⚖️ Split evenly</button>';
  msUpdateGeneralSplitLabels();
}
function msUpdateGeneralSplitLabels(){
  var genBoards = msGeneralSplitBoards();
  var committedH = msGeneralCommittedHours();
  genBoards.forEach(function(b){
    var h=(MS.draft.generalSplit||{})[b]||0;
    var pct=committedH>0?Math.round(h/committedH*100):0;
    var vEl=document.getElementById('msGenSplitVal-'+b); if(vEl) vEl.textContent=h.toFixed(1)+'h ('+pct+'%)';
    var sEl=document.getElementById('msGenSplitSlider-'+b); if(sEl && document.activeElement!==sEl) sEl.value=Math.round(h*10);
  });
  var tEl=document.getElementById('msGenSplitTotal'); if(tEl) tEl.textContent=committedH.toFixed(1)+'h committed';
}
// Move one board's share; the other boards automatically absorb the difference so the
// total always equals the committed hours — over-budget or unassigned states cannot exist.
function msSetGeneralSplit(board, val){
  clearTimeout(window._msDraftT); window._msDraftT = setTimeout(msSaveDraft, 400);
  var genBoards = msGeneralSplitBoards();
  var committedH = msGeneralCommittedHours();
  var v = Math.round((parseFloat(val)||0)*10)/10; if(v<0) v=0; if(v>committedH) v=Math.round(committedH*10)/10;
  MS.draft.generalSplit = MS.draft.generalSplit || {};
  MS.draft.generalSplit[board]=v;
  var others = genBoards.filter(function(b){ return b!==board; });
  var rest = Math.max(0, committedH - v);
  var oSum = others.reduce(function(a,b){ return a+(parseFloat(MS.draft.generalSplit[b])||0); },0);
  var acc = 0;
  others.forEach(function(b, idx){
    var share;
    if(idx===others.length-1) share = rest-acc;
    else if(oSum>0) share = Math.round((parseFloat(MS.draft.generalSplit[b])||0)/oSum*rest*10)/10;
    else share = Math.round(rest/others.length*10)/10;
    if(share<0) share=0;
    MS.draft.generalSplit[b]=Math.round(share*10)/10;
    acc+=MS.draft.generalSplit[b];
  });
  msUpdateGeneralSplitLabels();
}
function msSplitGeneralEvenly(){
  clearTimeout(window._msDraftT); window._msDraftT = setTimeout(msSaveDraft, 400);
  MS.draft.generalSplit = {};
  msNormalizeGeneralSplit();
  msRenderGeneralSplit();
}
function msUpdateTG(v){ clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400); MS.draft=MS.draft||{}; var n=parseInt(v,10); if(isNaN(n)||n<0)n=0; var mx=MS.draft.tgOwned||0; if(mx>0&&n>mx)n=mx; MS.draft.truegold=n; }
function msUpdateDust(v){ clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400); MS.draft=MS.draft||{}; var n=parseInt(v,10); MS.draft.dust=(isNaN(n)||n<0)?0:n; }
function msUpdateDustPct(v){
  clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400);
  MS.draft=MS.draft||{}; var p=parseInt(v,10); if(isNaN(p)||p<0)p=0; if(p>100)p=100;
  MS.draft.dustPct=p;
  MS.draft.dust=Math.round((MS.draft.dustOwned||0)*p/100);
  var a=document.getElementById('msSliderPct-dust'); if(a)a.textContent=p+'%';
  var b=document.getElementById('msSliderCnt-dust'); if(b)b.textContent=MS.draft.dust+' pieces ('+(MS.draft.dust*1000).toLocaleString()+' pts)';
}
function msUpdateTGPct(v){
  clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400);
  MS.draft=MS.draft||{}; var p=parseInt(v,10); if(isNaN(p)||p<0)p=0; if(p>100)p=100;
  MS.draft.tgPct=p;
  MS.draft.truegold=Math.round((MS.draft.tgOwned||0)*p/100);
  var a=document.getElementById('msSliderPct-tg'); if(a)a.textContent=p+'%';
  var b=document.getElementById('msSliderCnt-tg'); if(b)b.textContent=MS.draft.truegold+' pieces ('+(MS.draft.truegold*2000).toLocaleString()+' pts)';
}
function msUpdateTGOwned(v){ clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400); MS.draft=MS.draft||{}; var n=parseInt(v,10); MS.draft.tgOwned=(isNaN(n)||n<0)?0:n; if(MS.draft.tgOwned>0) MS.draft.truegold=Math.round(MS.draft.tgOwned*((MS.draft.tgPct!==undefined?MS.draft.tgPct:50))/100); }
function msUpdateDustOwned(v){ clearTimeout(window._msDraftT); window._msDraftT=setTimeout(msSaveDraft,400); MS.draft=MS.draft||{}; var n=parseInt(v,10); MS.draft.dustOwned=(isNaN(n)||n<0)?0:n; if(MS.draft.dustOwned>0) MS.draft.dust=Math.round(MS.draft.dustOwned*((MS.draft.dustPct!==undefined?MS.draft.dustPct:50))/100); }
function msUpdateSlider(cat){
  clearTimeout(window._msDraftT); window._msDraftT = setTimeout(msSaveDraft, 400);
  const pct=parseInt(document.getElementById('msSlider-'+cat).value);
  MS.draft.commit[cat]=pct;
  const hours=MS.draft.verify[cat]?MS.draft.verify[cat].hours:0;
  const committedHours=hours*pct/100;
  document.getElementById('msSliderPct-'+cat).textContent=pct+'%';
  document.getElementById('msSliderDays-'+cat).textContent=(committedHours/24).toFixed(1)+' days ('+committedHours.toFixed(1)+'h)';
  if(cat==='general' && typeof msRenderGeneralSplit==='function') msRenderGeneralSplit();
}

// ── STEP 4: TIMESLOTS ──
function msAppliedBoardsList(){ var b=(MS.draft&&MS.draft.boards&&MS.draft.boards.length)?MS.draft.boards:MS_BOARDS; return b.slice(); }
function msActiveBoard(){ MS.draft=MS.draft||{}; var b=msAppliedBoardsList(); if(!MS.draft._activeBoard||b.indexOf(MS.draft._activeBoard)<0) MS.draft._activeBoard=b[0]; return MS.draft._activeBoard; }
function msPicks(){ MS.draft.picksByBoard=MS.draft.picksByBoard||{}; var ab=msActiveBoard(); if(!MS.draft.picksByBoard[ab]) MS.draft.picksByBoard[ab]=[]; return MS.draft.picksByBoard[ab]; }
function msFavs(){ MS.draft.favByBoard=MS.draft.favByBoard||{}; var ab=msActiveBoard(); if(!MS.draft.favByBoard[ab]) MS.draft.favByBoard[ab]=[]; return MS.draft.favByBoard[ab]; }
// Every board has its own timeslot selection — "apply to all" was removed so slots are
// always chosen per board. The empty sync keeps old call sites harmless and force-clears
// the flag on drafts saved before this change.
function msApplyAllSync(){ if(MS.draft) MS.draft.applyAll=false; }
function msSwitchBoard(b){ MS.draft._activeBoard=b; msRenderSlotGrid(); }
function msToggleApplyAll(){ msApplyAllSync(); msRenderSlotGrid(); }
function msRenderBoardSwitcher(){
  if(MS.draft) MS.draft.applyAll=false;
  var el=document.getElementById('msBoardSwitcher'); if(!el) return;
  var boards=msAppliedBoardsList(), ab=msActiveBoard();
  var hint=document.getElementById('msPerBoardHint'); if(hint) hint.style.display=(boards.length<2?'none':'block');
  if(boards.length<2){ el.style.display='none'; return; }
  el.style.display='flex';
  el.innerHTML=boards.map(function(b){ var m=MS_BOARD_META[b]; var on=b===ab;
    var picked=((MS.draft.picksByBoard||{})[b]||[]).length;
    var badge=msBoardClosed(b)?' 🔒':(picked>=MS_MIN_SLOTS_PICKED?' ✓':(' ('+picked+'/'+MS_MIN_SLOTS_PICKED+')'));
    return '<button class="btn btn-sm'+(on?'':' btn-ghost')+'" onclick="msSwitchBoard('+"'"+b+"'"+')" style="'+(on?'border-color:'+m.color+';color:'+m.color:'')+'">'+m.icon+' '+m.label+badge+'</button>';
  }).join('');
}
function msRenderSignupSummary(){
  var el=document.getElementById('msSignupSummary'); if(!el) return;
  var rows=msActiveCats().map(function(c){
    var v=MS.draft.verify[c]?MS.draft.verify[c].hours:0;
    var pct=MS.draft.commit[c]!==undefined?MS.draft.commit[c]:50;
    var committed=v*pct/100, left=v-committed;
    return '<div style="display:flex;justify-content:space-between;font-size:12px;padding:3px 0"><span style="color:var(--text2)">'+MS_CATEGORY_ICONS[c]+' '+MS_CATEGORY_LABELS[c]+'</span><span class="mono"><span style="color:var(--gold)">'+committed.toFixed(1)+'h</span> committed · <span style="color:var(--text3)">'+left.toFixed(1)+'h left</span></span></div>';
  }).join('');
  var b=msAppliedBoardsList();
  if(b.indexOf('buildings')>=0) rows+='<div style="display:flex;justify-content:space-between;font-size:12px;padding:3px 0"><span style="color:var(--text2)">🟨 TrueGold</span><span class="mono" style="color:var(--gold)">'+(MS.draft.truegold||0)+'</span></div>';
  if(b.indexOf('research')>=0) rows+='<div style="display:flex;justify-content:space-between;font-size:12px;padding:3px 0"><span style="color:var(--text2)">🔺 TrueGold Dust</span><span class="mono" style="color:var(--gold)">'+(MS.draft.dust||0)+'</span></div>';
  el.innerHTML='<div style="font-size:11px;color:var(--text3);margin-bottom:6px;font-weight:600">Your commitment</div>'+rows;
}
function msRenderSlotGrid(){
  const grid=document.getElementById('msSlotGrid'); if(!grid) return;
  // Locked board (deadline passed): show frozen picks read-only, no interaction.
  var _ab = msActiveBoard();
  if(msBoardClosed(_ab)){
    var _m = MS_BOARD_META[_ab] || {label:_ab, icon:''};
    var _dd = msBoardDeadline(_ab);
    var _src = (MS._submittedEntry && MS._submittedEntry.picksByBoard && MS._submittedEntry.picksByBoard[_ab]) || (MS.draft.picksByBoard && MS.draft.picksByBoard[_ab]) || [];
    var _frozen = _src.slice().sort(function(a,b){ return a-b; });
    var _chips = _frozen.length
      ? _frozen.map(function(i){ return '<span class="mono" style="display:inline-block;background:var(--bg4);border:1px solid var(--border2);border-radius:5px;padding:4px 8px;margin:3px;font-size:11px;color:var(--text2)">'+msSlotLabel(i)+'</span>'; }).join('')
      : '<span style="color:var(--text3);font-size:12px">No timeslots on record for this board.</span>';
    grid.innerHTML =
      '<div style="background:rgba(224,58,58,.08);border:1px solid rgba(224,58,58,.35);border-radius:8px;padding:12px 14px;margin-bottom:12px">'+
        '<div style="font-weight:600;color:#ff8080">🔒 '+_m.icon+' '+_m.label+' is closed'+(_dd?' — deadline '+fmtUTCDateTime(_dd):'')+'</div>'+
        '<div style="font-size:12px;color:var(--text2);margin-top:4px">This board is locked and can no longer be changed. Use the switcher above to edit any boards that are still open.</div>'+
      '</div>'+
      '<div style="font-size:11px;color:var(--text3);margin-bottom:4px">Your locked timeslots for '+_m.label+':</div>'+
      '<div>'+_chips+'</div>';
    if(typeof msRenderBoardSwitcher==='function') msRenderBoardSwitcher();
    if(typeof msRenderSignupSummary==='function') msRenderSignupSummary();
    return;
  }
  const takenSlots=new Set();

// Flexibility-weighted demand: each player contributes 1 / (slots they picked).
  // Someone who picked only 4 slots pushes hard (0.25 each); someone who picked
  // 24 barely registers (0.04 each). So a slot only "heats up" when constrained
  // players cluster on it — not just when many flexible people list it.
  const weighted = new Array(MS_TOTAL_SLOTS).fill(0);
  MS.submissions.forEach(sub => {
    const picks = sub.picks || [];
    const w = picks.length > 0 ? (1 / picks.length) : 0;
    picks.forEach(p => { weighted[p] += w; });
  });

  // Map a weighted score to a colour band + honest label.
  // Thresholds are tuned for a kingdom with contested slots; easy to adjust.
  function band(score){
    if(score <= 0)    return {bg:'var(--bg4)', fg:'var(--text2)', bd:'1px solid var(--border)', label:'free'};
    if(score < 0.75)  return {bg:'#97C459', fg:'#173404', bd:'1px solid #639922', label:'wide open'};
    if(score < 1.75)  return {bg:'#EF9F27', fg:'#412402', bd:'1px solid #BA7517', label:'some interest'};
    return {bg:'#E24B4A', fg:'#fff', bd:'1px solid #A32D2D', label:'high demand'};
  }

  const groups=[
    {label:'· 00:00–06:00 UTC', start:0, end:12},
    {label:'· 06:00–12:00 UTC', start:12, end:24},
    {label:'· 12:00–18:00 UTC', start:24, end:36},
    {label:'· 18:00–24:00 UTC', start:36, end:48}
  ];

grid.innerHTML = groups.map(g=>{
    const cells = Array.from({length:g.end-g.start},(_,k)=>{
      const i=g.start+k;
      const selected=msPicks().includes(i);
      const taken=takenSlots.has(i)&&!selected;
      const score=weighted[i];
      let bg,fg,bd,sub;
      if(selected){ const c=band(score); bg='var(--accent)'; fg='#fff'; bd='1px solid var(--accent2)'; sub='you · '+c.label; }
      else if(taken){ bg='rgba(120,120,120,.25)'; fg='var(--text3)'; bd='1px solid var(--border)'; sub='taken'; }
      else { const c=band(score); bg=c.bg; fg=c.fg; bd=c.bd; sub=c.label; }
      const click = taken ? '' : 'onclick="msTogglePick('+i+')"';
      const isFav = msFavs().includes(i);
      const starBtn = selected ? '<span onclick="msToggleFav('+i+',event)" style="position:absolute;top:2px;right:4px;font-size:13px;cursor:pointer;line-height:1" title="Star as favourite">'+(isFav?'⭐':'☆')+'</span>' : '';
      return '<button class="ms-slot-btn" '+click+' style="position:relative;padding:10px 3px;border-radius:6px;font-family:var(--mono);font-size:13px;line-height:1.35;cursor:'+(taken?'not-allowed':'pointer')+';background:'+bg+';color:'+fg+';border:'+bd+';text-align:center">'+starBtn+msSlotLabel(i)+'<br><span style="font-size:11px;opacity:.85">'+sub+'</span></button>';
    }).join('');
    return '<div style="font-size:14px;font-weight:700;color:var(--gold);margin:16px 0 8px;letter-spacing:.05em;border-bottom:1px solid var(--border);padding-bottom:5px">'+g.label+'</div>'+
           '<div style="display:grid;grid-template-columns:repeat(6,1fr);gap:6px">'+cells+'</div>';
  }).join('');
  msUpdateSlotCount();
  msRenderBoardSwitcher();
  msRenderSignupSummary();
  const trainingHours=(MS.draft.verify.training?MS.draft.verify.training.hours:0)*((MS.draft.commit.training!==undefined?MS.draft.commit.training:50)/100);
  const elH=document.getElementById('msYourTrainingHours'); if(elH) elH.textContent=trainingHours.toFixed(1)+'h';

msFillRangeDropdowns();
}

function msSelectRange(){
  const fromSel=document.getElementById('msRangeFrom'), toSel=document.getElementById('msRangeTo');
  let a=parseInt(fromSel.value,10), b=parseInt(toSel.value,10);
  if(isNaN(a)||isNaN(b)) return;
  if(b<a){ const t=a; a=b; b=t; }
  const P=msPicks();
  for(let i=a;i<=b;i++){ if(!P.includes(i)) P.push(i); }
  msApplyAllSync();
  msRenderSlotGrid();
}

function msClearPicks(){
  const P=msPicks(); P.length=0;
  const F=msFavs(); F.length=0;
  msApplyAllSync();
  msRenderSlotGrid();
}

function msTogglePick(i){
  clearTimeout(window._msDraftT); window._msDraftT = setTimeout(msSaveDraft, 400);
  const P=msPicks();
  const idx=P.indexOf(i);
  if(idx>=0){
    P.splice(idx,1);
    const F=msFavs(); const fi=F.indexOf(i); if(fi>=0) F.splice(fi,1);
  } else {
    P.push(i);
  }
  msApplyAllSync();
  msRenderSlotGrid();
}

function msToggleFav(i, ev){
  if(ev){ ev.stopPropagation(); }
  if(!msPicks().includes(i)) return;
  const F=msFavs();
  const f=F.indexOf(i);
  if(f>=0){ F.splice(f,1); }
  else {
    if(F.length>=2){ toast('You can star up to 2 favourites. Un-star one first.'); return; }
    F.push(i);
  }
  msApplyAllSync();
  msRenderSlotGrid();
}

function msUpdateSlotCount(){
  const el=document.getElementById('msSlotPickCount'); if(!el) return;
  const n=msPicks().length;
  el.textContent=n+' slot'+(n===1?'':'s')+' selected '+(n<MS_MIN_SLOTS_PICKED?'(need at least '+MS_MIN_SLOTS_PICKED+')':'✓');
  el.style.color=n<MS_MIN_SLOTS_PICKED?'#ff9d4d':'var(--green)';
  msUpdateSubmitState();
}
function msUpdateSubmitState(){
  var btn=document.getElementById('msSubmitBtn');
  var hint=document.getElementById('msSubmitHint');
  if(!btn) return;
  var boards=(typeof msAppliedBoardsList==='function')?msAppliedBoardsList():[];
  if(!boards.length){ btn.disabled=false; btn.style.opacity='1'; if(hint) hint.textContent=''; return; }
  var open=boards.filter(function(b){ return !msBoardClosed(b); });
  if(!open.length){
    btn.disabled=true; btn.style.opacity='0.5';
    if(hint){ hint.style.color='#ff7070'; hint.textContent='🔒 All boards you applied for are closed — submissions are locked.'; }
    return;
  }
  btn.disabled=false; btn.style.opacity='1';
  var pbb=MS.draft.picksByBoard||{}; var short=[];
  open.forEach(function(b){
    var nn=(pbb[b]||[]).length;
    if(nn<MS_MIN_SLOTS_PICKED){ var m=MS_BOARD_META[b]; short.push((m?m.label:b)+': pick '+(MS_MIN_SLOTS_PICKED-nn)+' more'); }
  });
  if(hint){
    if(short.length){ hint.style.color='#ff9d4d'; hint.textContent='⏳ '+short.join(' · '); }
    else { hint.style.color='var(--green)'; hint.textContent='✓ Ready to submit'; }
  }
}

function msFillRangeDropdowns(){
  try {
    const fromSel=document.getElementById('msRangeFrom'), toSel=document.getElementById('msRangeTo');
    if(!fromSel || !toSel) return;
    if(fromSel.options.length) return;
    for(let i=0;i<MS_TOTAL_SLOTS;i++){
      const h=Math.floor((i*30)/60), m=(i*30)%60;
      const t=String(h).padStart(2,'0')+':'+String(m).padStart(2,'0');
      fromSel.add(new Option(t,i));
      toSel.add(new Option(t,i));
    }
    fromSel.value=14; toSel.value=44;
  } catch(e){ console.error('msFillRangeDropdowns failed:', e); }
}

// ── Minister Spots design 2a — header sync. Read-only: it mirrors the identity
//    that msStep1 already renders and formats the deadline msBoardDeadline() already
//    computes. No state is written, no logic branches on it.
function ms2SyncHeader(){
  try {
    var who = document.getElementById('ms2Who');
    if(who){
      var n = document.getElementById('msIdentityName');
      var a = document.getElementById('msIdentityAlliance');
      var nm = (n && n.textContent && n.textContent !== '—') ? n.textContent : '';
      var al = (a && a.textContent && a.textContent !== '—') ? a.textContent : '';
      who.innerHTML = nm ? ('Signed in as <b>' + nm + '</b>' + (al ? ' · ' + al : '')) : 'Kingdom 1057';
    }

    var box = document.getElementById('ms2Deadline');
    var lab = document.getElementById('ms2DlLabel');
    var val = document.getElementById('ms2DlValue');
    var ico = document.getElementById('ms2DlIcon');
    if(!box || !val) return;

    // Earliest live board deadline; falls back to the manual global override.
    var dl = null;
    try {
      var boards = (MS.draft && MS.draft.boards && MS.draft.boards.length) ? MS.draft.boards : null;
      if(boards){
        boards.forEach(function(b){
          var d = msBoardDeadline(b);
          if(d != null && (dl == null || d < dl)) dl = d;
        });
      }
    } catch(e){}
    if(dl == null){ var g = msGetDeadline(); dl = g ? g.getTime() : null; }

    if(dl == null){
      box.classList.remove('closed');
      if(lab) lab.textContent = 'Submissions';
      val.textContent = 'Deadline not set';
      if(ico) ico.innerHTML = '&#8987;';
      return;
    }
    var rem = dl - Date.now();
    if(rem <= 0){
      box.classList.add('closed');
      if(lab) lab.textContent = 'Submissions are';
      val.textContent = 'CLOSED';
      if(ico) ico.innerHTML = '&#128274;';
      return;
    }
    box.classList.remove('closed');
    if(lab) lab.textContent = 'Submissions close in';
    if(ico) ico.innerHTML = '&#8987;';
    var s = Math.floor(rem/1000);
    var d = Math.floor(s/86400), h = Math.floor(s%86400/3600), m = Math.floor(s%3600/60), sec = s%60;
    var p = function(x){ return String(x).padStart(2,'0'); };
    val.textContent = (d ? d + 'd ' : '') + p(h) + ':' + p(m) + ':' + p(sec);
  } catch(e) {}
}
onEachSecond(ms2SyncHeader, 'minister');

// ── Deadline management ──
function msGetDeadline() {
  try { return MS.deadline ? new Date(MS.deadline) : null; } catch(e) { return null; }
}
function msIsDeadlinePassed() {
  const d = msGetDeadline();
  return d ? Date.now() > d.getTime() : false;
}
// ── Per-board deadlines (Phase 2) ──
// Effective deadline (epoch ms) for a board: an admin's manual global override wins if set,
// otherwise the computed schedule deadline (36h01m before that board's KvK day).
// Deadline for a board, in resolution order:
//   1. that board's own admin override   (per-board — the normal case now)
//   2. the legacy global override         (kept so old state still works)
//   3. the computed KvK schedule          (24h before the board's day)
function msBoardDeadline(board){
  try {
    var per = MS.boardDeadlines && MS.boardDeadlines[board];
    if(per){ var t = new Date(per).getTime(); if(!isNaN(t)) return t; }
  } catch(e){}
  var man = null;
  try { man = MS.deadline ? new Date(MS.deadline).getTime() : null; } catch(e){ man = null; }
  if(man!=null && !isNaN(man)) return man;
  try { var bs = msSchedule(Date.now()).boards[board]; return bs ? bs.deadline : null; } catch(e){ return null; }
}
// Automatic-assignment time for a spot: admin override, else the computed schedule.
// The server resolves this the same way in msBoardAllocAtSrv - keep them in step.
function msBoardAllocAt(board){
  try {
    var per = MS.boardAllocAt && MS.boardAllocAt[board];
    if(per){ var t = new Date(per).getTime(); if(!isNaN(t)) return t; }
  } catch(e){}
  try { var bs = msSchedule(Date.now()).boards[board]; return bs ? bs.allocAt : null; } catch(e){ return null; }
}
// Computed (non-overridden) values, used for the "default" hints and the reset.
function msBoardDefault(board, which){
  try {
    var bs = msSchedule(Date.now()).boards[board];
    return bs ? (which === 'alloc' ? bs.allocAt : bs.deadline) : null;
  } catch(e){ return null; }
}

// datetime-local <-> UTC. The fields are labelled UTC, so they are read and
// written as UTC rather than the browser's local zone.
function _msDTin(ms){
  if(ms == null || isNaN(ms)) return '';
  var d = new Date(ms), p = function(n){ return String(n).padStart(2,'0'); };
  return d.getUTCFullYear()+'-'+p(d.getUTCMonth()+1)+'-'+p(d.getUTCDate())+'T'+p(d.getUTCHours())+':'+p(d.getUTCMinutes());
}
function _msDTout(v){
  var m = /^(\\d{4})-(\\d{2})-(\\d{2})T(\\d{2}):(\\d{2})/.exec(v || '');
  return m ? Date.UTC(+m[1], +m[2]-1, +m[3], +m[4], +m[5], 0) : null;
}

// A spot's timing is only sane if allocation lands AFTER submissions close.
// Otherwise a late entry - the whale submitting two minutes before the deadline -
// is ranked before it ever arrived. Returns the gap and whether it is valid.
function msSpotOrder(board){
  var dl = msBoardDeadline(board), al = msBoardAllocAt(board);
  if(dl == null || al == null) return { known:false };
  var gap = al - dl;
  return { known:true, deadline:dl, alloc:al, gap:gap, ok:(gap > 0) };
}
function msFmtGap(ms){
  var sec = Math.round(Math.abs(ms) / 1000);
  if(sec < 60)    return sec + ' sec';
  if(sec < 3600)  return Math.round(sec / 60) + ' min';
  if(sec < 86400) return (sec / 3600).toFixed(1).replace(/[.]0$/, '') + ' hr';
  return (sec / 86400).toFixed(1).replace(/[.]0$/, '') + ' days';
}
function msHM(ms){
  var d = new Date(ms);
  return String(d.getUTCHours()).padStart(2,'0') + ':' + String(d.getUTCMinutes()).padStart(2,'0');
}
// The one sentence an officer needs: what happens, in the order it happens.
function msOrderLineHTML(board, size){
  var o = msSpotOrder(board);
  if(!o.known) return '';
  size = size || '11px';
  if(o.ok){
    return '<div style="font-size:' + size + ';color:var(--text3);margin-top:3px;line-height:1.5">' +
      'Submissions close <strong class="mono" style="color:var(--text2)">' + msHM(o.deadline) + '</strong>' +
      ', allocation runs <strong class="mono" style="color:var(--text2)">' + msHM(o.alloc) + '</strong>' +
      ' &mdash; ' + msFmtGap(o.gap) + ' later</div>';
  }
  return '<div style="font-size:' + size + ';color:#ff7070;font-weight:600;margin-top:3px;line-height:1.5">' +
    '&#9888; Allocation runs ' + msFmtGap(o.gap) + ' BEFORE submissions close &mdash; ' +
    'anyone submitting near the deadline would not be counted.</div>';
}

function msRenderSpotSchedule(){
  var el = document.getElementById('msSpotSchedule'); if(!el) return;
  var rows = MS_BOARDS.map(function(b){
    var meta = MS_BOARD_META[b] || {};
    var aOv = !!(MS.boardAllocAt && MS.boardAllocAt[b]);
    var dOv = msBoardIsOverridden(b);
    function cell(which, cur, isOv){
      var def = msBoardDefault(b, which);
      return '<td><input type="datetime-local" value="' + _msDTin(cur) + '" ' +
        'onchange="msSetSpotTime(&quot;' + b + '&quot;,&quot;' + which + '&quot;,this.value)">' +
        (isOv ? '<div class="msSpotOv">overridden - default was ' + (def ? fmtUTCDateTime(def) : 'n/a') + '</div>'
              : '<div class="msSpotDef">on the KvK schedule</div>') + '</td>';
    }
    return '<tr><td class="msSpotName">' + (meta.icon || '') + ' ' + (meta.label || b) + '</td>' +
      cell('alloc', msBoardAllocAt(b), aOv) +
      cell('deadline', msBoardDeadline(b), dOv) +
      '<td style="min-width:240px">' + msOrderLineHTML(b) + '</td>' +
      '<td><button class="btn btn-ghost btn-sm" ' + ((aOv || dOv) ? '' : 'disabled style="opacity:.4;cursor:not-allowed" ') +
        'onclick="msResetSpot(&quot;' + b + '&quot;)">Default</button></td></tr>';
  }).join('');

  el.innerHTML =
    '<div style="font-size:12px;font-weight:600;color:var(--text);margin-bottom:8px">&#128337; Spot timings (UTC)</div>' +
    '<table class="msSpotTbl"><tr><th>Spot</th><th>Automatic assignment</th><th>Submission deadline</th>' +
    '<th>What happens, in order</th><th></th></tr>' +
    rows + '</table>' +
    '<div style="font-size:11px;color:var(--text3);margin-top:8px">Admin only. Blank a field to fall back to the KvK schedule. ' +
    'Setting a deadline in the future is what <em>reopens</em> a closed spot. Moving an assignment time forward lets that spot allocate again.</div>' +
    '<div style="margin-top:8px"><button class="btn btn-ghost btn-sm" onclick="msResetAllSpots()">&#8617; Reset all spots to default</button></div>';
}

function msSetSpotTime(board, which, value){
  var ms = _msDTout(value);
  if(value && ms == null){ toast('Could not read that date/time.'); return; }
  var store = (which === 'alloc') ? 'boardAllocAt' : 'boardDeadlines';
  MS[store] = MS[store] || {};
  if(ms == null) delete MS[store][board];
  else MS[store][board] = new Date(ms).toISOString();
  if(which === 'deadline') MS.deadline = null;   // per-spot is the source of truth
  syncQueuePush();
  msRenderSpotSchedule();
  if(typeof msUpdateDeadlineBanners === 'function') msUpdateDeadlineBanners();
  if(typeof msRenderScheduleStrip === 'function') msRenderScheduleStrip();
  if(typeof msRenderBoardTimers === 'function') msRenderBoardTimers();
  var label = (MS_BOARD_META[board] || {}).label || board;
  var ord = msSpotOrder(board);
  if(ord.known && !ord.ok){
    toast(label + ': allocation now runs BEFORE submissions close. Late entries will not count.');
  } else {
    toast(ms == null
      ? (label + ' ' + (which === 'alloc' ? 'assignment' : 'deadline') + ' back on the KvK schedule')
      : (label + ' ' + (which === 'alloc' ? 'assignment' : 'deadline') + ': ' + fmtUTCDateTime(ms)));
  }
}

function msResetSpot(board){
  var label = (MS_BOARD_META[board] || {}).label || board;
  var dDef = msBoardDefault(board, 'deadline');
  var willClose = (dDef != null) && (Date.now() >= dDef);
  if(!confirm('Reset ' + label + ' to the computed KvK schedule?' +
    (willClose ? '\\n\\nHeads up: that deadline has already passed, so this spot will CLOSE again.' : ''))) return;
  if(MS.boardAllocAt) delete MS.boardAllocAt[board];
  if(MS.boardDeadlines) delete MS.boardDeadlines[board];
  syncQueuePush();
  msRenderSpotSchedule();
  if(typeof msUpdateDeadlineBanners === 'function') msUpdateDeadlineBanners();
  if(typeof msRenderScheduleStrip === 'function') msRenderScheduleStrip();
  if(typeof msRenderBoardTimers === 'function') msRenderBoardTimers();
  toast(label + ' reset to default');
}

function msResetAllSpots(){
  var closing = MS_BOARDS.filter(function(b){
    var d = msBoardDefault(b, 'deadline'); return d != null && Date.now() >= d;
  }).map(function(b){ return (MS_BOARD_META[b] || {}).label || b; });
  if(!confirm('Reset all spots to the computed KvK schedule?' +
    (closing.length ? '\\n\\nHeads up: the deadline has already passed for ' + closing.join(', ') + ' - those will CLOSE again.' : ''))) return;
  MS.boardAllocAt = {};
  MS.boardDeadlines = {};
  MS.deadline = null;
  syncQueuePush();
  msRenderSpotSchedule();
  if(typeof msUpdateDeadlineBanners === 'function') msUpdateDeadlineBanners();
  if(typeof msRenderScheduleStrip === 'function') msRenderScheduleStrip();
  if(typeof msRenderBoardTimers === 'function') msRenderBoardTimers();
  toast('All spots reset to default');
}

// True if this board's deadline is an admin override rather than the computed one.
function msBoardIsOverridden(board){
  try { if(MS.boardDeadlines && MS.boardDeadlines[board]) return true; } catch(e){}
  return !!MS.deadline;
}
function msBoardClosed(board){
  var d = msBoardDeadline(board);
  return (d!=null) ? Date.now() >= d : false;
}
function msOpenBoardsList(list){ return (list||MS_BOARDS).filter(function(b){ return !msBoardClosed(b); }); }
function msClosedBoardsList(list){ return (list||MS_BOARDS).filter(function(b){ return msBoardClosed(b); }); }
function msAnyBoardOpen(list){ return msOpenBoardsList(list).length>0; }
function _msTargetBoards(){
  var sel = document.getElementById('msDeadlineBoard');
  var v = sel ? sel.value : 'all';
  return (v === 'all') ? MS_BOARDS.slice() : [v];
}
function _msBoardNames(list){
  return list.map(function(b){ return (MS_BOARD_META[b]||{}).label || b; }).join(', ');
}
function msSetDeadline() {
  const input = document.getElementById('msDeadlineInput');
  if (!input || !input.value) { toast('Pick a date and time first.'); return; }
  const iso = new Date(input.value).toISOString();
  const targets = _msTargetBoards();
  const names = _msBoardNames(targets);
  if (!confirm('⚠️ Override the computed schedule for ' + names + '?\\n\\nSubmissions for ' + (targets.length>1 ? 'these boards' : 'this board') + ' will close at ' + new Date(iso).toUTCString() + '. Members see them locked once that time passes. Continue?')) return;
  MS.boardDeadlines = MS.boardDeadlines || {};
  targets.forEach(function(b){ MS.boardDeadlines[b] = iso; });
  MS.deadline = null;   // per-board is now the source of truth; drop the legacy global
  syncQueuePush();
  msUpdateDeadlineBanners();
  if (typeof msRenderScheduleStrip==='function') msRenderScheduleStrip();
  if (typeof msRenderBoardTimers==='function') msRenderBoardTimers();
  toast('Deadline set for ' + names + ': ' + new Date(iso).toUTCString());
}
// Clears the admin override and hands the board back to the computed KvK schedule.
// NOTE: this does NOT "reopen" anything — if the KvK deadline has already passed,
// the board goes straight back to CLOSED. To open a closed board, Set Deadline to a
// future time instead.
function msReopenSubmissions() {
  const targets = _msTargetBoards();
  const names = _msBoardNames(targets);

  // Work out, per board, what clearing the override would actually leave it as.
  const outcome = targets.map(function(b){
    var comp = null;
    try { comp = msSchedule(Date.now()).boards[b].deadline; } catch(e){}
    var label = (MS_BOARD_META[b]||{}).label || b;
    var willClose = (comp != null) && (Date.now() >= comp);
    return { board:b, label:label, willClose:willClose, comp:comp };
  });
  const closing = outcome.filter(function(o){ return o.willClose; });

  var msg = 'Clear the admin override for ' + names + '?\\n\\n'
          + (targets.length>1 ? 'They go' : 'It goes') + ' back to the computed KvK schedule.';
  if (closing.length) {
    msg += '\\n\\n⚠️ Heads up — the KvK deadline has ALREADY PASSED for: '
         + closing.map(function(o){ return o.label; }).join(', ')
         + '.\\nClearing the override will CLOSE ' + (closing.length>1 ? 'these boards' : 'this board') + ' again.'
         + '\\n\\nTo keep ' + (closing.length>1 ? 'them' : 'it') + ' open, use "Set Deadline" with a future time instead.';
  }
  if (!confirm(msg)) return;

  MS.boardDeadlines = MS.boardDeadlines || {};
  targets.forEach(function(b){ delete MS.boardDeadlines[b]; });
  if (targets.length === MS_BOARDS.length) MS.deadline = null;
  syncQueuePush();
  msUpdateDeadlineBanners();
  if (typeof msRenderScheduleStrip==='function') msRenderScheduleStrip();
  if (typeof msRenderBoardTimers==='function') msRenderBoardTimers();

  const nowClosed = outcome.filter(function(o){ return o.willClose; }).map(function(o){ return o.label; });
  toast(nowClosed.length
    ? ('Override cleared — now CLOSED: ' + nowClosed.join(', '))
    : ('Override cleared — back on the KvK schedule: ' + names));
}
function msUpdateDeadlineBanners() {
  if(typeof msUpdateSubmitState==='function') msUpdateSubmitState();
  var applied = msAppliedBoardsList();
  var openB = msOpenBoardsList(applied);
  var closedB = msClosedBoardsList(applied);
  var lbl = function(b){ var mm=MS_BOARD_META[b]; return (mm?mm.icon+' '+mm.label:b); };
  // Member banner (Step 4) — status of the board currently being edited
  var memberBanner = document.getElementById('msDeadlineBanner');
  var submitBtn = document.getElementById('msSubmitBtn');
  if (memberBanner) {
    var ab = msActiveBoard();
    var m = MS_BOARD_META[ab] || {label:ab, icon:''};
    var dd = msBoardDeadline(ab);
    if (msBoardClosed(ab)) {
      memberBanner.style.display = 'block';
      memberBanner.innerHTML = '<div style="background:rgba(224,58,58,.1);border:1px solid rgba(224,58,58,.4);border-radius:7px;padding:10px 14px;color:var(--enemy)">🔒 '+m.icon+' '+m.label+' submissions are closed'+(dd?' (deadline '+fmtUTCDateTime(dd)+')':'')+'. This board is locked — your other open boards can still be edited.</div>';
    } else if (dd) {
      memberBanner.style.display = 'block';
      memberBanner.innerHTML = '<div style="background:rgba(255,157,77,.08);border:1px solid rgba(255,157,77,.3);border-radius:7px;padding:10px 14px;font-size:12px;color:#ff9d4d">⏰ '+m.icon+' '+m.label+' closes: <strong>'+fmtUTCDateTime(dd)+'</strong></div>';
    } else {
      memberBanner.style.display = 'none';
    }
    if (submitBtn) {
      var allClosed = openB.length===0;
      submitBtn.disabled = allClosed;
      submitBtn.style.opacity = allClosed ? '0.4' : '';
    }
  }
  // Admin banner (Step 5) — which boards are open vs closed
  var adminBanner = document.getElementById('msDeadlineAdminBanner');
  if (adminBanner) {
    if (closedB.length) {
      adminBanner.style.display = 'block';
      adminBanner.innerHTML = '<strong style="color:#ff9d4d">⏰ Board status</strong> — Closed: '+(closedB.map(lbl).join(', ')||'none')+' · Open: '+(openB.map(lbl).join(', ')||'none');
    } else {
      adminBanner.style.display = 'none';
    }
  }
  if (typeof msRenderSpotSchedule === 'function') msRenderSpotSchedule();
  // Pre-fill the manual (global override) deadline input if one is set
  var dlInput = document.getElementById('msDeadlineInput');
  var man = null; try { man = MS.deadline ? new Date(MS.deadline) : null; } catch(e){ man = null; }
  if (dlInput && man) {
    var local = new Date(man.getTime() - man.getTimezoneOffset()*60000).toISOString().slice(0,16);
    dlInput.value = local;
  }
}

function msSubmitEntry(){
  var _prev = MS._submittedEntry || null;
  var _applied = msAppliedBoardsList();
  // A board counts for this entry if it's still open, OR it's already closed but has a frozen
  // result from a previous submission (which we preserve). Closed boards with no history are dropped.
  var _boards = _applied.filter(function(b){ return !msBoardClosed(b) || (_prev && _prev.scores && _prev.scores[b]!==undefined); });
  if(!_boards.length){ toast('All the minister spots you applied for are closed.'); return; }
  var _pbb=MS.draft.picksByBoard||{};
  // Only open boards need fresh valid picks; closed boards reuse their frozen picks.
  var _openForCheck = _boards.filter(function(b){ return !msBoardClosed(b); });
for(var _bi=0;_bi<_openForCheck.length;_bi++){
    var _bp=_pbb[_openForCheck[_bi]]||[];
    if(_bp.length<MS_MIN_SLOTS_PICKED){
      toast('Pick at least '+MS_MIN_SLOTS_PICKED+' timeslots for '+(MS_BOARD_META[_openForCheck[_bi]]?MS_BOARD_META[_openForCheck[_bi]].label:_openForCheck[_bi])+'.');
      if(typeof msSwitchBoard==='function') msSwitchBoard(_openForCheck[_bi]);
      msUpdateSubmitState();
      return;
    }
  }
// Automatic double-count prevention: normalize the split so it sums EXACTLY to the
  // committed General hours — the same hour can never score points on two boards.
  var _genBoards = _boards.filter(function(b){ var m=MS_BOARD_META[b]; return m && m.cats && m.cats.indexOf('general')>=0; });
  if(_genBoards.length>=2 && typeof msNormalizeGeneralSplit==='function') msNormalizeGeneralSplit(_genBoards);

  const committedHours={};
  MS_CATEGORIES.forEach(cat=>{
    const hours=MS.draft.verify[cat]?MS.draft.verify[cat].hours:0;
    const pct=MS.draft.commit[cat]!==undefined?MS.draft.commit[cat]:50;
    committedHours[cat]=hours*pct/100;
  });

  const pid = verifiedPlayer ? String(verifiedPlayer.id) : null;
  const entry={
    id: uid(),
    playerId: pid,
    alliance: MS.draft.alliance,
    ign: MS.draft.ign,
    verify: JSON.parse(JSON.stringify(MS.draft.verify)),
    commit: JSON.parse(JSON.stringify(MS.draft.commit)),
    picks: (function(){ var u={}; _boards.forEach(function(b){ (_pbb[b]||[]).forEach(function(s){ u[s]=1; }); }); return Object.keys(u).map(Number).sort(function(a,b){return a-b;}); })(),
    picksByBoard: JSON.parse(JSON.stringify(_pbb)),
    favByBoard: JSON.parse(JSON.stringify(MS.draft.favByBoard||{})),
    favourites: [...(MS.draft.favourites||[])],
    committedHours,
    boards: _boards.slice(),
    truegold: MS.draft.truegold||0,
    dust: MS.draft.dust||0,
    tgOwned: MS.draft.tgOwned||0,
    dustOwned: MS.draft.dustOwned||0,
    dustPct: (MS.draft.dustPct!==undefined?MS.draft.dustPct:50),
    tgPct: (MS.draft.tgPct!==undefined?MS.draft.tgPct:50),
    generalSplit: (_genBoards.length>=2) ? JSON.parse(JSON.stringify(MS.draft.generalSplit||{})) : null,
    scores: (function(){
      var splitMode = _genBoards.length>=2;
      var gSplit = MS.draft.generalSplit||{};
      var s={};
      _boards.forEach(function(b){
        var gHours = splitMode ? (parseFloat(gSplit[b])||0) : (committedHours.general||0);
        var cm={construction:(committedHours.construction||0)*60,research:(committedHours.research||0)*60,training:(committedHours.training||0)*60,general:gHours*60,truegold:MS.draft.truegold||0,dust:MS.draft.dust||0};
        s[b]=msBoardScore(b,cm);
      });
      return s;
    })(),
submittedAt: new Date().toISOString()
  };

  // ── Freeze: any closed board keeps its previous frozen contribution unchanged ──
  if(_prev){
    _boards.forEach(function(b){
      if(!msBoardClosed(b)) return;
      if(_prev.scores && _prev.scores[b]!==undefined) entry.scores[b] = _prev.scores[b];
      if(_prev.picksByBoard && _prev.picksByBoard[b]) entry.picksByBoard[b] = _prev.picksByBoard[b].slice();
      if(_prev.favByBoard && _prev.favByBoard[b]) entry.favByBoard[b] = _prev.favByBoard[b].slice();
      // Troops allocation ranks on committedHours.training, so freeze that too.
      if(b==='troops' && _prev.committedHours && _prev.committedHours.training!==undefined) entry.committedHours.training = _prev.committedHours.training;
    });
    // Rebuild the flat picks union after restoring frozen boards
    entry.picks = (function(){ var u={}; _boards.forEach(function(b){ (entry.picksByBoard[b]||[]).forEach(function(s){ u[s]=1; }); }); return Object.keys(u).map(Number).sort(function(a,b){return a-b;}); })();
  }
  entry.frozenBoards = _boards.filter(function(b){ return msBoardClosed(b); });

  // Store keyed by Player ID if available, otherwise by IGN
  if(pid) {
    MS.submissionsByPlayer = MS.submissionsByPlayer || {};
    MS.submissionsByPlayer[pid] = entry;
    // Keep submissions array in sync (for allocation)
    MS.submissions = Object.values(MS.submissionsByPlayer);
  } else {
    MS.submissions = MS.submissions.filter(s => !(s.alliance===entry.alliance && s.ign===entry.ign));
    MS.submissions.push(entry);
  }

  // Save to localStorage so it survives navigation
  if(pid) {
    lsSet('ms_submitted_' + pid, entry);
    lsClear('ms_draft_' + pid);
  }

  syncQueuePush();
  toast('Entry submitted! ✅');

  // Show overview tab
  msShowOverview(entry);
}

function msShowOverview(entry) {
  // Show overview tab, hide steps 1-4
  const tab0 = document.getElementById('msStepTab0');
  if(tab0) tab0.style.display = '';
  MS._submittedEntry = entry;
  MS._editing = false;
  MS._unlockedStep = 0; // lock steps 1-4
  msGoStep(0);
  msRenderOverview(entry);
}

function msRenderOverview(entry) {
  const el = document.getElementById('msOverviewContent');
  if(!el || !entry) return;
  const totalH = MS_CATEGORIES.reduce((s,c) => s + (entry.committedHours[c]||0), 0);

  // Allocation status box (member's own result, per board applied to)
  let statusHtml = '';
  const myBoards = (entry.boards && entry.boards.length) ? entry.boards : MS_BOARDS;
  const byBoard = MS._allocByBoard || {};
  const anyRun = myBoards.some(function(b){ return !!byBoard[b]; });
  if(anyRun){
    statusHtml = '<div style="display:flex;flex-direction:column;gap:8px;margin-bottom:14px">';
    myBoards.forEach(function(b){
      const alloc = byBoard[b]; const m = MS_BOARD_META[b];
      if(!alloc){
        var _ra = msBoardAllocAt(b);
        var _runInfo = (_ra != null) ? '<div style="font-size:12px;color:var(--text3);margin-top:3px">Allocation runs: <strong class="mono" style="color:#ff9d4d">'+fmtUTCDateTime(_ra)+'</strong></div>' : '';
        statusHtml += '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:12px 14px">'+
      '<div style="font-size:13px;color:var(--text2)">⏳ '+m.icon+' '+m.label+' — Allocation pending.</div>'+_runInfo+'</div>';
        return;
      }
      const mine = alloc.assignments.find(function(a){ return a.entry.ign===entry.ign && a.entry.alliance===entry.alliance; });
      if(mine){
        statusHtml += '<div style="background:rgba(46,204,113,.1);border:1px solid rgba(46,204,113,.4);border-radius:8px;padding:12px 14px">'+
          '<div style="font-weight:600;color:var(--green)">✅ '+m.icon+' '+m.label+' — you got a slot!</div>'+
          '<div style="font-size:13px;color:var(--text);margin-top:4px">Time: <strong class="mono" style="color:var(--gold)">'+msSlotDateTimeLabel(b, mine.slot)+'</strong></div>'+
        '</div>';
      } else {
        const wasRejected = alloc.rejected.some(function(r){ return r.ign===entry.ign && r.alliance===entry.alliance; });
        statusHtml += '<div style="background:rgba(255,157,77,.08);border:1px solid rgba(255,157,77,.35);border-radius:8px;padding:12px 14px">'+
          '<div style="font-weight:600;color:#ff9d4d">'+m.icon+' '+m.label+' — '+(wasRejected?'No slot this round':'Result pending for this board')+'</div>'+  
        '</div>';
      }
    });
    statusHtml += '</div>';
  } else {
    statusHtml = '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:12px 14px;margin-bottom:14px">'+
      '<div style="font-size:13px;color:var(--text2)">✅ Your submission has been received. Allocation results will appear here once each board you applied for has been processed.</div>'+
    '</div>';
  }

  let html = statusHtml + '<div class="grid2" style="margin-bottom:14px">';
  html += '<div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">IGN</div><div style="font-weight:600">' + (entry.ign||'—') + '</div></div>';
  html += '<div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">Alliance</div><div style="font-weight:600">' + (entry.alliance||'—') + '</div></div>';
  html += '<div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">Total committed hours</div><div style="font-weight:600;color:var(--gold)">' + totalH.toFixed(1) + 'h</div></div>';
  html += '<div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">Submitted</div><div style="font-size:12px">' + (entry.submittedAt ? new Date(entry.submittedAt).toLocaleString() : '—') + '</div></div>';
  html += '</div>';
  // Minister spots applied for + computed score
  if(entry.boards && entry.boards.length){
    html += '<div style="margin-bottom:14px"><div style="font-size:12px;font-weight:600;margin-bottom:8px;color:var(--text)">Minister Spots Applied For</div><div style="display:flex;flex-direction:column;gap:8px">';
    entry.boards.forEach(function(b){
      var m=MS_BOARD_META[b]; if(!m) return;
      var sc=(entry.scores&&entry.scores[b]!==undefined)?entry.scores[b]:0;
      var _lk=((entry.frozenBoards&&entry.frozenBoards.indexOf(b)>=0)||msBoardClosed(b));
      html += '<div style="display:flex;align-items:center;gap:10px;background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:9px 12px">'+
        '<span style="font-size:18px">'+m.icon+'</span>'+
        '<span style="flex:1;font-weight:600;color:'+m.color+'">'+m.label+(_lk?' <span style="font-size:11px;color:#ff8080;font-weight:500">🔒 locked</span>':'')+'</span>'+
        '<span class="mono" style="color:var(--gold)">'+msBoardScoreLabel(b,sc)+'</span>'+
      '</div>';
    });
    html += '</div></div>';
  }
  // Speedup breakdown
  html += '<div style="margin-bottom:14px"><div style="font-size:12px;font-weight:600;margin-bottom:8px;color:var(--text)">Speedup Commitment</div>';
  html += '<div style="display:flex;flex-wrap:wrap;gap:8px">';
  MS_CATEGORIES.forEach(cat => {
    const v = entry.verify[cat];
    const h = entry.committedHours[cat]||0;
    const pct = entry.commit[cat]||50;
    html += '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:8px 12px;min-width:140px">' +
      '<div style="font-size:11px;color:var(--text3)">' + MS_CATEGORY_ICONS[cat] + ' ' + MS_CATEGORY_LABELS[cat] + '</div>' +
      '<div style="font-weight:600;color:var(--accent2)">' + h.toFixed(1) + 'h</div>' +
      '<div style="font-size:11px;color:var(--text3)">' + pct + '% of ' + (v?v.hours.toFixed(1):0) + 'h total</div>' +
      '</div>';
  });
  html += '</div></div>';
  // Slot picks
  html += '<div><div style="font-size:12px;font-weight:600;margin-bottom:8px;color:var(--text)">Preferred Timeslots (' + (entry.picks||[]).length + ')</div>';
  html += '<div style="display:flex;flex-wrap:wrap;gap:6px">';
  (entry.picks||[]).sort((a,b)=>a-b).forEach(s => {
    html += '<span style="background:rgba(201,165,92,.15);color:var(--accent2);border:1px solid var(--accent);border-radius:5px;padding:3px 8px;font-size:12px;font-family:monospace">' + msSlotLabel(s) + '</span>';
  });
  html += '</div></div>';
  // What happens next
  var _nextClose = null;
  (entry.boards || []).forEach(function(b){
    var d = (typeof msBoardDeadline==='function') ? msBoardDeadline(b) : null;
    if (d && d > Date.now() && (_nextClose === null || d < _nextClose)) _nextClose = d;
  });
  html += '<div style="margin-top:14px;background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:10px 14px;font-size:12px;color:var(--text2)">📅 <strong style="color:var(--text)">What happens next:</strong> ' +
    (_nextClose ? 'You can still edit this submission until <span class="mono" style="color:var(--gold)">' + new Date(_nextClose).toUTCString().replace('GMT','UTC') + '</span>. ' : '') +
    'After each board closes, the leaders run the allocation — your result will appear right here, so check back after the deadline.</div>';
  el.innerHTML = html;
}

function msEditSubmission() {
  if(!confirm("This will let you edit your submission. Your current submission stays saved and visible until you submit a new one. Continue?")) return;
  MS._editing = true;
  // Pre-fill the draft from the existing submission so nothing is lost
  const cur = MS._submittedEntry;
  if(cur){
    MS.draft = {
      alliance: cur.alliance||'', ign: cur.ign||'',
      verify: JSON.parse(JSON.stringify(cur.verify||{})),
      commit: JSON.parse(JSON.stringify(cur.commit||{})),
      picks: (cur.picks||[]).slice(),
      boards: (cur.boards||[]).slice(),
      truegold: cur.truegold||0, dust: cur.dust||0,
      tgOwned: cur.tgOwned||0, dustOwned: cur.dustOwned||0, dustPct: (cur.dustPct!==undefined?cur.dustPct:50), tgPct: (cur.tgPct!==undefined?cur.tgPct:50),
      picksByBoard: JSON.parse(JSON.stringify(cur.picksByBoard||{})),
      favByBoard: JSON.parse(JSON.stringify(cur.favByBoard||{})),
      generalSplit: JSON.parse(JSON.stringify(cur.generalSplit||{})),
      applyAll: false
    };
  } else {
    MS.draft = {alliance:'', ign:'', verify:{}, commit:{}, picks:[], boards:[], truegold:0, dust:0, picksByBoard:{}, favByBoard:{}, applyAll:false};
  }
  MS._unlockedStep = 4; // all steps unlocked since they already completed them
  // Keep the overview tab visible so they can still see their current submission
  const tab0 = document.getElementById('msStepTab0');
  if(tab0) tab0.style.display = '';
  msRenderStepTabs();
  msShowBoardPick(); // land on "Which minister spots are you applying for?" with current picks pre-checked
}

// ── STEP 5: ALLOCATION ──
function msFmtCountdown(ms){
  var totalMin = Math.max(0, Math.floor(ms/60000));
  var days = Math.floor(totalMin/1440);
  var hours = Math.floor((totalMin%1440)/60);
  return days+'d '+hours+'h';
}
// A board's allocation only counts as "Already run" if the stored result belongs to the
// CURRENT KvK cycle. Stamped results (runAt) are checked against the cycle window; legacy
// results without a stamp are only trusted once the scheduled allocation time has passed.
// This fixes "Already run" showing while the allocation date is still in the future.
function msAllocIsCurrent(b, sched){
  var a = MS._allocByBoard && MS._allocByBoard[b];
  if(!a) return false;
  try{ sched = sched || msSchedule(Date.now()); }catch(e){ return true; }
  if(a.runAt !== undefined) return a.runAt >= sched.clearAt;
  var at = msBoardAllocAt(b);
  if(at == null) at = sched.boards[b] ? sched.boards[b].allocAt : 0;
  return Date.now() >= at;
}
function msBoardTimerBlocksHTML(){
  var now = Date.now();
  var sched;
  try { sched = msSchedule(now); } catch(e){ return ''; }
  return MS_BOARDS.map(function(b){
    var m = MS_BOARD_META[b];
    var bs = sched.boards[b];

    // The deadline the board is ACTUALLY judged by — admin override wins.
    var dl = msBoardDeadline(b);
    if(dl == null) dl = bs.deadline;
    var dlMs = dl - now;
    var allocOv = !!(MS.boardAllocAt && MS.boardAllocAt[b]);
    var overridden = msBoardIsOverridden(b) || allocOv;

    // Allocation status comes from whether a result actually exists, never the clock.
    var res = (MS._allocByBoard || {})[b] || null;
    var ranThisCycle = msAllocIsCurrent(b, sched);
    var allocAt = msBoardAllocAt(b);
    if(allocAt == null) allocAt = bs.allocAt;
    var allocMs = allocAt - now;
    var allocStr, allocCol;
    if(ranThisCycle && res){
      var placed = (res.winners && res.winners.length) || 0;
      allocStr = 'Run — ' + placed + '/' + MS_TOTAL_SLOTS + ' placed';
      allocCol = placed > 0 ? 'var(--green)' : 'var(--text2)';
    } else if(allocMs > 0){
      allocStr = 'Happens in ' + msFmtCountdown(allocMs);
      allocCol = '#ff9d4d';
    } else {
      allocStr = 'Not run yet';
      allocCol = '#ff7070';
    }

    var dlStr = dlMs > 0 ? ('Closes in ' + msFmtCountdown(dlMs)) : 'Closed';
    var dlCol = dlMs > 0 ? '#ff9d4d' : '#ff7070';
    var tag = overridden
      ? '<div style="font-size:10.5px;color:var(--gold);margin-top:3px">✎ Admin override — not the KvK schedule</div>'
      : '';
    var ord = msSpotOrder(b);
    if(ord.known && !ord.ok){
      tag += '<div style="font-size:10.5px;color:#ff7070;font-weight:700;margin-top:3px">' +
        '&#9888; Allocation runs BEFORE submissions close</div>';
    }

    return '<div style="flex:1;min-width:220px;background:var(--bg4);border:1px solid '+(overridden?'rgba(217,166,72,.45)':'var(--border)')+';border-radius:8px;padding:10px 12px">'+
      '<div style="font-weight:700;color:'+m.color+';font-size:13px;margin-bottom:4px">'+m.icon+' '+m.label+' Minister Spot</div>'+
      '<div style="font-size:12px;color:var(--text2)">⚙️ Automatic assignment: <strong style="color:'+allocCol+'">'+allocStr+'</strong></div>'+
      '<div style="font-size:12px;color:var(--text2)">⏰ Submission deadline: <strong style="color:'+dlCol+'">'+dlStr+'</strong></div>'+
      tag+
    '</div>';
  }).join('');
}
function msRenderBoardTimers(){
  var host = document.getElementById('msBoardTimersPanel'); if(!host) return;
  host.innerHTML = msBoardTimerBlocksHTML();
}
function msRenderResultsSummary(){
  document.getElementById('msTotalSubs').textContent=MS.submissions.length;
  document.getElementById('msWinnerCount').textContent=(MS._lastAllocation?MS._lastAllocation.winners.length:0);
  document.getElementById('msRejectedCount').textContent=(MS._lastAllocation?MS._lastAllocation.rejected.length:0);
  msRenderBoardTimers();
}

function msRunAllocationForBoard(board, prev){
  const pinned = new Map();
  if(prev){ prev.assignments.forEach(a => { if(a.pinned) pinned.set(a.slot, a.entry); }); }
  const pinnedIGNs = new Set([...pinned.values()].map(e => e.ign));
  const takenSlots = new Set(pinned.keys());
  const assignments = [];
  pinned.forEach((entry, slot) => { assignments.push({entry, slot, pinned:true}); });

  // only players who applied for this board (board-less legacy entries count everywhere)
  const applied = MS.submissions.filter(e => !e.boards || !e.boards.length || e.boards.indexOf(board)>=0);
  const candidates = applied.filter(e => !pinnedIGNs.has(e.ign));

  // Troops = current structure (Training hours). Buildings/Research = points score.
  const scoreOf = (board==='troops')
    ? (e => (e.committedHours && e.committedHours.training) || 0)
    : (e => (e.scores && e.scores[board]) || 0);
  const timeOf  = e => e.submittedAt ? new Date(e.submittedAt).getTime() : 0;
  const picksOf = e => (e.picksByBoard && e.picksByBoard[board]) || e.picks || [];
  const favsOf  = e => (e.favByBoard && e.favByBoard[board]) || e.favourites || [];

  // PASS 1 — protect the constrained (fewest picks first)
  const byConstraint = [...candidates].sort((a,b) => {
    const pa=picksOf(a).length, pb=picksOf(b).length;
    if(pa!==pb) return pa-pb;
    if(scoreOf(a)!==scoreOf(b)) return scoreOf(b)-scoreOf(a);
    return timeOf(a)-timeOf(b);
  });
  const placed = new Set();
  const CONSTRAINED_MAX_PICKS = MS_MIN_SLOTS_PICKED;
  byConstraint.forEach(entry => {
    if(picksOf(entry).length > CONSTRAINED_MAX_PICKS) return;
    if(takenSlots.size >= MS_TOTAL_SLOTS) return;
    const favs = favsOf(entry).filter(s => !takenSlots.has(s));
    const pick = favs.length ? favs[0] : picksOf(entry).find(s => !takenSlots.has(s));
    if(pick !== undefined){ takenSlots.add(pick); assignments.push({entry, slot:pick}); placed.add(entry.ign); }
  });

  // PASS 2 — place the flexible by score
  const remaining = candidates.filter(e => !placed.has(e.ign)).sort((a,b) => {
    if(scoreOf(a)!==scoreOf(b)) return scoreOf(b)-scoreOf(a);
    return timeOf(a)-timeOf(b);
  });
  const rejected = [], unassigned = [], rejectReasons = {};
  remaining.forEach(entry => {
    if(takenSlots.size >= MS_TOTAL_SLOTS){ rejectReasons[entry.ign]='all-full'; rejected.push(entry); return; }
    const favs = favsOf(entry).filter(s => !takenSlots.has(s));
    const pick = favs.length ? favs[0] : picksOf(entry).find(s => !takenSlots.has(s));
    if(pick !== undefined){ takenSlots.add(pick); assignments.push({entry, slot:pick}); placed.add(entry.ign); }
    else unassigned.push(entry);
  });
  // Philosophy B: you ONLY get a slot you actually picked.
  unassigned.forEach(entry => { rejectReasons[entry.ign]='picks-taken'; rejected.push(entry); });

  assignments.sort((a,b) => a.slot - b.slot);
  const winners = assignments.map(a => a.entry);
  return {winners, rejected, assignments, rejectReasons, board};
}

function msBoardsInPlay(){
  // Each minister type runs on its own KvK day, so R4/R5 need access to all three
  // regardless of whether anyone has submitted for a given board yet.
  return MS_BOARDS.slice();
}

function msRunAllocation(){
  if(!MS.submissions.length){ toast('No submissions yet.'); return; }
  var boardsPreview = msBoardsInPlay();
  var already = boardsPreview.filter(function(b){ return MS._allocByBoard && MS._allocByBoard[b]; });
  var warnMsg = '⚙️ Run allocation now for: '+boardsPreview.map(function(b){var m=MS_BOARD_META[b];return m?m.icon+' '+m.label:b;}).join(', ')+'?\\n\\n'+
    'Unpinned players may be reassigned. Pinned/locked slots are kept.'+
    (already.length ? '\\n\\nThis will OVERWRITE the existing result for: '+already.map(function(b){var m=MS_BOARD_META[b];return m?m.label:b;}).join(', ')+' (including any already run automatically).' : '')+
    '\\n\\nContinue?';
  if(!confirm(warnMsg)) return;
  MS._allocByBoard = MS._allocByBoard || {};
  var boards = msBoardsInPlay();
  var _runNow = Date.now(), _d1 = null; try{ _d1 = msSchedule(_runNow).day1; }catch(e){}
  boards.forEach(function(b){ var _r = msRunAllocationForBoard(b, MS._allocByBoard[b]); _r.runAt = _runNow; if(_d1) _r.day1 = _d1; MS._allocByBoard[b] = _r; });
  if(boards.indexOf(MS._manageBoard)<0) MS._manageBoard = boards[0];
  msSetManageBoard(MS._manageBoard);
  // Flag this push as a bulk reallocation (server requires Admin for this specific
  // action) as distinct from a single manage-board assign/swap/pin, which R4/R5
  // may still do and save normally. Push immediately (not debounced) so the hint
  // is read by the server while it's still set, then clear it right after.
  MS._pendingAction = 'runAllocation';
  if(typeof syncPushNow==='function'){ syncPushNow().then(function(){ MS._pendingAction = null; }); }
  else { syncQueuePush(); MS._pendingAction = null; }
  var total = boards.reduce(function(s,b){ return s + MS._allocByBoard[b].winners.length; }, 0);
  toast('Allocation complete — '+total+' placed across '+boards.length+' board'+(boards.length===1?'':'s')+'.');
}

function msSetManageBoard(board){
  MS._allocByBoard = MS._allocByBoard || {};
  MS._manageBoard = board;
  var res = MS._allocByBoard[board] || {winners:[],rejected:[],assignments:[],rejectReasons:{}};
  if(res.rejectReasons){ res.rejected.forEach(function(e){ e._rejectReason = res.rejectReasons[e.ign]; }); }
  MS._lastAllocation = res;
  _msSelected = null;   // drop any half-finished assign when switching boards
  msRenderManageBoardTabs();
  msRenderResultsSummary();
  msRenderFinalSchedule();
  msRenderRejectedList();
  if(typeof msRenderBench==='function') msRenderBench();
  if(typeof msRenderBoard==='function') msRenderBoard();   // ← redraw the 48 slots for THIS board
}

function msRenderManageBoardTabs(){
  var el=document.getElementById('msManageBoardTabs'); if(!el) return;
  var boards=msBoardsInPlay();
  el.style.display='flex';
  el.innerHTML=boards.map(function(b){ var m=MS_BOARD_META[b]; var on=b===MS._manageBoard;
    var n=(MS._allocByBoard&&MS._allocByBoard[b])?MS._allocByBoard[b].winners.length:0;
    var style = on
      ? 'background:'+m.color+'29;border:1.5px solid '+m.color+';color:'+m.color+';font-weight:700;'
      : 'background:rgba(255,255,255,.05);border:1.5px solid rgba(255,255,255,.14);color:var(--text2);font-weight:600;';
    return '<button onclick="msSetManageBoard('+"'"+b+"'"+')" style="'+style+'font-family:var(--head);font-size:13px;padding:7px 14px;border-radius:6px;cursor:pointer;transition:all .15s;letter-spacing:.03em">'+m.icon+' '+m.label+' <span style="opacity:.75">('+n+'/48)</span></button>';
  }).join('');
}

function msRenderFinalSchedule(){
  const el=document.getElementById('msFinalSchedule'); if(!el) return;
  if(!MS._lastAllocation || !MS._lastAllocation.assignments.length){
    el.innerHTML='<div style="color:var(--text3);font-size:13px">Run allocation to generate the schedule.</div>';
    return;
  }
  const canEdit = msCanAccessResults();
  const bySlot = {};
  MS._lastAllocation.assignments.forEach((a,i)=>{ bySlot[a.slot] = {a, i}; });

  let emptyCount = 0;
  const rows = [];
  for(let slot=0; slot<MS_TOTAL_SLOTS; slot++){
    const hit = bySlot[slot];
    if(hit){
      const a = hit.a, i = hit.i;
      const pinned = a.pinned ? true : false;
      const dragAttrs = canEdit ? 'draggable="true" ondragstart="msDragStart(event,'+i+')" ondragover="msDragOver(event)" ondrop="msDrop(event,'+i+')" ondragleave="msDragLeave(event)"' : '';
      rows.push('<div class="ms-rank-row winner" data-idx="'+i+'" '+dragAttrs+' style="cursor:'+(canEdit?'grab':'default')+';user-select:none;transition:opacity .15s">'+
        '<span class="ms-rank-num mono">'+msSlotLabel(a.slot)+'</span>'+
        '<strong>'+a.entry.ign+'</strong>'+
        '<span style="color:var(--text3);font-size:12px">'+a.entry.alliance+'</span>'+
        '<span style="margin-left:auto" class="mono" style="color:var(--gold)">'+a.entry.committedHours[MS_RANK_CATEGORY].toFixed(1)+'h</span>'+
        (canEdit?'<button onclick="msTogglePin('+i+')" title="'+(pinned?'Unpin slot':'Pin slot')+'" style="margin-left:8px;background:none;border:none;cursor:pointer;font-size:14px;padding:2px">'+(pinned?'🔒':'🔓')+'</button>':'')+
      '</div>');
    } else {
      emptyCount++;
      rows.push('<div class="ms-rank-row" style="opacity:.55">'+
        '<span class="ms-rank-num mono">'+msSlotLabel(slot)+'</span>'+
        '<span style="color:var(--text3);font-style:italic">— empty (nobody picked this slot) —</span>'+
        (canEdit?'<span style="margin-left:auto;font-size:11px;color:#ff9d4d">assign manually if needed</span>':'')+
      '</div>');
    }
  }

  const header = (canEdit ? '<div style="font-size:11px;color:var(--text3);margin-bottom:10px">🔒 Pinned slots are preserved when re-running allocation. Drag slots to swap. Click 🔒 to toggle pin.</div>' : '') +
    (emptyCount>0 ? '<div style="font-size:12px;color:#ff9d4d;margin-bottom:10px">⚠ '+emptyCount+' slot'+(emptyCount>1?'s are':' is')+' empty — nobody picked '+(emptyCount>1?'them':'it')+'. Left open on purpose.</div>' : '');

  el.innerHTML = header + rows.join('');
}

async function msAddPlayerById(){
  var input = document.getElementById('msAddPlayerId');
  var hint = document.getElementById('msBoardHint');
  if(!input) return;
  var pid = (input.value||'').trim();
  if(!pid){ if(hint) hint.textContent='Enter a Player ID first.'; return; }

  // Already on the bench or placed?
  var st = msPanelState();
  var exists = (MS.submissions||[]).some(function(s){ return String(s.playerId)===pid || String(s.id)===pid; });
  if(exists){ if(hint) hint.innerHTML='<span style="color:#ff9d4d">That player is already in the system.</span>'; return; }

  if(hint) hint.textContent='Looking up player '+pid+'…';
  var p = await doPlayerLookup(pid);

  var name, alliance;
  if(p && p.name){
    // kingshot.net gave us the player
    name = p.name;
    alliance = (p.alliance || prompt('Alliance for '+name+' (FIR/LOC/LYL/KNG/KOV/TLA):','') || '').toUpperCase().trim();
  } else {
    // kingshot.net down or player not found → manual fallback
    name = (prompt('Kingshot.net could not verify this ID. Enter the player IGN manually:','') || '').trim();
    if(!name){ if(hint) hint.textContent='Cancelled.'; return; }
    alliance = (prompt('Alliance for '+name+' (FIR/LOC/LYL/KNG/KOV/TLA):','') || '').toUpperCase().trim();
  }
  if(!alliance){ if(hint) hint.textContent='Alliance required — cancelled.'; return; }

  // Build a submission-shaped entry with zero picks (leader places manually)
  var entry = {
    id: 'manual_'+pid+'_'+Date.now(),
    playerId: String(pid),
    alliance: alliance,
    ign: name,
    verify: { training:{amount:0,unit:'hours',hours:0} },
    commit: { training:100 },
    picks: [],
    favourites: [],
    committedHours: { general:0, training:0, construction:0, research:0 },
    submittedAt: new Date().toISOString(),
    _addedManually: true
  };

  MS.submissionsByPlayer = MS.submissionsByPlayer || {};
  MS.submissionsByPlayer[entry.playerId] = entry;
  MS.submissions = Object.values(MS.submissionsByPlayer);
  // Make sure they show as unplaced (on the bench)
  if(MS._lastAllocation){ MS._lastAllocation.rejected = MS._lastAllocation.rejected || []; MS._lastAllocation.rejected.push(entry); }

  msLogAction('added player '+name+' ('+alliance+') to bench');
  input.value='';
  syncQueuePush();
  msRefreshManagePanel();
  if(hint) hint.innerHTML='<span style="color:var(--green)">✓ Added '+name+' ('+alliance+') to the bench. Now assign them to a slot.</span>';
}

// ═══════════ MANAGE SPOTS — interactive leader panel ═══════════
var _msSelected = null;        // {src:'bench'|'slot', player, slot?}
var _msUndoStack = [];

function msPanelState(){
  // Returns {assignments:[{slot,entry,pinned}], bench:[entries]} derived from allocation + submissions
  var alloc = MS._lastAllocation || {assignments:[], rejected:[]};
  var placedIgns = {};
  alloc.assignments.forEach(function(a){ placedIgns[a.entry.ign+'|'+a.entry.alliance]=true; });
  // Bench = everyone not currently placed (rejected + any submission not assigned + manually added)
  var bench = [];
  (MS.submissions||[]).forEach(function(s){
    if(!placedIgns[s.ign+'|'+s.alliance]) bench.push(s);
  });
  return { assignments: alloc.assignments, bench: bench };
}

function msSnapshot(){
  _msUndoStack.push(JSON.stringify(MS._lastAllocation||{assignments:[],rejected:[]}));
  if(_msUndoStack.length>30) _msUndoStack.shift();
}

function msSelectedPicks(){
  return (_msSelected && _msSelected.player && _msSelected.player.picks) ? _msSelected.player.picks : [];
}

function msRenderBench(){
  var el = document.getElementById('msBenchList'); if(!el) return;
  var st = msPanelState();
  var q = (document.getElementById('msBenchSearch')||{value:''}).value.toLowerCase();
  var list = st.bench.filter(function(p){ return p.ign.toLowerCase().indexOf(q)>=0; });
  var html = '';
  if(!list.length){ html = '<div style="font-size:12px;color:var(--text3);padding:6px 0">No unplaced players.</div>'; }
  list.forEach(function(p){
    var sel = _msSelected && _msSelected.src==='bench' && _msSelected.player.ign===p.ign && _msSelected.player.alliance===p.alliance;
    var reason = '', reasonFull = '';
    if(p._addedManually){ reason='added'; reasonFull='Added manually by a leader — no picks, place anywhere.'; }
    else if(MS._lastAllocation && MS._lastAllocation.rejected){
      var r = MS._lastAllocation.rejected.find(function(x){ return x.ign===p.ign && x.alliance===p.alliance; });
      if(r){
        if((p.picks||[]).length < MS_MIN_SLOTS_PICKED){ reason='too few'; reasonFull='Picked fewer than the minimum '+MS_MIN_SLOTS_PICKED+' slots.'; }
        else if(r._rejectReason==='all-full'){ reason='all full'; reasonFull='All 48 slots were filled before this player could be placed.'; }
        else { reason='picks taken'; reasonFull='Every slot this player picked was taken by higher-priority players.'; }
      }
    }
    var hrs = (p.committedHours && p.committedHours[MS_RANK_CATEGORY]) ? p.committedHours[MS_RANK_CATEGORY].toFixed(0) : '0';
    var reasonTag = reason ? '<span title="'+reasonFull.replace(/"/g,'&quot;')+'" style="cursor:help">'+reason+' ⓘ</span>' : '';
    html += '<div onclick="msBenchClick('+"'"+encodeURIComponent(p.ign)+"','"+encodeURIComponent(p.alliance)+"'"+')" style="display:flex;align-items:center;gap:6px;padding:5px 8px;border-radius:6px;cursor:pointer;min-width:0;border:1px solid '+(sel?'var(--accent)':'var(--border)')+';background:'+(sel?'rgba(201,165,92,.12)':'var(--bg3)')+'">'+
      '<div style="min-width:0;flex:1"><div style="font-size:12px;font-weight:600;color:var(--text);white-space:nowrap;overflow:hidden;text-overflow:ellipsis">'+p.ign+'</div>'+
      '<div style="font-size:10px;color:var(--text3)">'+hrs+'h'+(reasonTag?' · '+reasonTag:'')+'</div></div>'+
      msAllianceChip(p.alliance)+
    '</div>';
  });
  el.innerHTML = html;
}

var MS_ALLIANCE_COLORS = {FIR:'#e0663a', LOC:'#3d8ef0', LYL:'#9b6ef0', KNG:'#e0a53a', KOV:'#2ecc71', TLA:'#e04b6a'};
function msAllianceChip(a){
  var c = MS_ALLIANCE_COLORS[a] || '#888';
  return '<span style="font-size:10px;font-weight:600;color:'+c+';background:'+c+'22;border:1px solid '+c+'55;padding:1px 5px;border-radius:4px;flex-shrink:0">'+(a||'—')+'</span>';
}

function msRenderBoard(){
  var el = document.getElementById('msBoard'); if(!el) return;
  var st = msPanelState();
  var bySlot = {};
  st.assignments.forEach(function(a){ bySlot[a.slot]=a; });
  var picks = msSelectedPicks();
  var html = '';
  for(var slot=0; slot<MS_TOTAL_SLOTS; slot++){
    var a = bySlot[slot];
    var empty = !a;
    var isPick = picks.indexOf(slot)>=0;
    var selecting = !!_msSelected;
    var locked = a && a.pinned;
    var border = locked ? 'var(--gold)' : (isPick ? 'var(--accent)' : 'var(--border)');
    var mid, chip='';
    if(empty){
      mid = '<span style="font-size:12px;color:var(--text3);font-style:italic;flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">'+(selecting?(isPick?'their pick — tap':'tap to place'):'empty')+'</span>';
    } else {
      mid = '<span style="font-size:13px;font-weight:600;color:var(--text);flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">'+a.entry.ign+'</span>';
      chip = msAllianceChip(a.entry.alliance);
    }
    var dot = isPick ? '<span style="width:5px;height:5px;border-radius:50%;background:var(--accent);flex-shrink:0"></span>' : '<span style="width:5px;flex-shrink:0"></span>';
    var lockIcon = locked ? '🔒' : '🔓';
    var lockBtn = '<span onclick="event.stopPropagation();msPanelToggleLock('+slot+')" title="lock" style="cursor:pointer;font-size:12px;flex-shrink:0;color:'+(locked?'var(--gold)':'var(--text3)')+';opacity:'+(locked?'1':'.3')+'">'+lockIcon+'</span>';
    html += '<div onclick="msBoardClick('+slot+')" style="border-radius:6px;padding:5px 9px;border:1px solid '+border+';background:'+(empty?'var(--bg2)':'var(--bg3)')+';display:flex;align-items:center;gap:7px;cursor:'+(selecting?'copy':'default')+'">'+
      dot+'<span style="font-family:var(--mono);font-size:10px;color:var(--text3);flex-shrink:0;min-width:34px">'+msSlotLabel(slot)+'</span>'+mid+chip+lockBtn+
    '</div>';
  }
  el.innerHTML = html;
  msRenderPanelCounter();
}
function msRenderPanelCounter(){
  var el = document.getElementById('msPanelCounter'); if(!el) return;
  var st = msPanelState();
  el.textContent = st.bench.length+' on bench · '+st.assignments.length+'/'+MS_TOTAL_SLOTS+' filled';
}

function msCopyByAlliance(){
  if(!MS._lastAllocation || !MS._lastAllocation.assignments.length){ toast('Run allocation first.'); return; }
  var filter = (document.getElementById('msCopyFilter')||{value:''}).value;
  var rows = MS._lastAllocation.assignments
    .filter(function(a){ return !filter || a.entry.alliance===filter; })
    .sort(function(x,y){ return x.slot - y.slot; });
  if(!rows.length){ toast('No players in '+filter+'.'); return; }
  var board = MS._manageBoard || 'troops';
  var m = MS_BOARD_META[board] || {label:board};
  var dayNum = {buildings:1, research:2, troops:4}[board] || '?';
  var sched = (function(){ try { return msSchedule(Date.now()).boards[board]; } catch(e){ return null; } })();
  var FULL_MON = ['January','February','March','April','May','June','July','August','September','October','November','December'];
  var dateStr = sched ? (function(){ var dt=new Date(sched.dayStart); return dt.getUTCDate()+' '+FULL_MON[dt.getUTCMonth()]+' '+dt.getUTCFullYear(); })() : '—';
  var lines = ['Day '+dayNum+' – '+m.label+' Minister Spot', 'Date: '+dateStr, ''];
  rows.forEach(function(a){
    var range = msSlotLabel(a.slot).replace('-','–');
    lines.push(range+' — '+a.entry.ign);
  });
  copyText(lines.join('\\n'));
  var msg = document.getElementById('msCopiedMsg');
  if(msg){ msg.style.opacity='1'; setTimeout(function(){ msg.style.opacity='0'; }, 1500); }
}

function msRenderAuditFeed(){
  var el = document.getElementById('msAuditFeed'); if(!el) return;
  var log = MS.auditLog || [];
  if(!log.length){ el.innerHTML='<div style="color:var(--text3)">No changes yet.</div>'; return; }
  var now = Date.now();
  function ago(t){
    var s = Math.floor((now-t)/1000);
    if(s<60) return s+'s ago';
    if(s<3600) return Math.floor(s/60)+'m ago';
    if(s<86400) return Math.floor(s/3600)+'h ago';
    return Math.floor(s/86400)+'d ago';
  }
  el.innerHTML = log.slice(0,25).map(function(e){
    return '<div style="padding:4px 0;border-bottom:1px solid rgba(255,255,255,.04)">'+
      '<strong style="color:var(--text2)">'+(e.who||'leader')+'</strong> '+
      '<span style="color:var(--text3)">'+(e.action||'')+'</span> '+
      '<span style="color:var(--text3);opacity:.7;font-size:10px">· '+ago(e.when||now)+'</span>'+
    '</div>';
  }).join('');
}

function msBenchClick(ignEnc, allEnc){
  var ign = decodeURIComponent(ignEnc), alliance = decodeURIComponent(allEnc);
  var st = msPanelState();
  var p = st.bench.find(function(x){ return x.ign===ign && x.alliance===alliance; });
  if(!p) return;
  if(_msSelected && _msSelected.src==='bench' && _msSelected.player.ign===ign && _msSelected.player.alliance===alliance){ _msSelected=null; }
  else { _msSelected = {src:'bench', player:p}; }
  msRenderBench(); msRenderBoard();
}

function msBoardClick(slot){
  var st = msPanelState();
  var bySlot = {}; st.assignments.forEach(function(a){ bySlot[a.slot]=a; });

  // Nothing selected yet: if this slot has a player, pick them up (select them)
  if(!_msSelected){
    if(bySlot[slot]){
      _msSelected = { src:'slot', player: bySlot[slot].entry, fromSlot: slot };
      msRenderBench(); msRenderBoard();
      var h0 = document.getElementById('msBoardHint');
      if(h0) h0.innerHTML = '<span style="color:var(--accent)">Selected '+bySlot[slot].entry.ign+' from '+msSlotLabel(slot)+' — tap another slot to move or swap.</span>';
    }
    return;
  }

  var moving = _msSelected.player;
  var fromSlot = _msSelected.src==='slot' ? _msSelected.fromSlot : null;

  // Tapping the same slot again = deselect
  if(fromSlot===slot){ _msSelected=null; msRenderBench(); msRenderBoard(); return; }

  var mismatch = moving.picks && moving.picks.length>0 && moving.picks.indexOf(slot)<0;
  if(mismatch){
    if(!confirm(moving.ign+' did NOT pick '+msSlotLabel(slot)+' — they may be unavailable then. Place anyway?')) return;
  }

  msSnapshot();
  if(!MS._lastAllocation) MS._lastAllocation = {assignments:[], rejected:[]};
  var A = MS._lastAllocation;
  var occ = bySlot[slot];

  // Remove moving from its current assignment + from rejected
  A.assignments = A.assignments.filter(function(a){ return !(a.entry.ign===moving.ign && a.entry.alliance===moving.alliance); });
  A.rejected = (A.rejected||[]).filter(function(r){ return !(r.ign===moving.ign && r.alliance===moving.alliance); });

  if(occ){
    // Remove the occupant from the target slot
    A.assignments = A.assignments.filter(function(a){ return a.slot!==slot; });
    if(fromSlot!==null){
      // SLOT → SLOT: swap — put the occupant into the slot 'moving' came from
      A.assignments.push({ entry: occ.entry, slot: fromSlot, pinned: true });
      msLogAction('swapped '+moving.ign+' ('+msSlotLabel(slot)+') with '+occ.entry.ign+' ('+msSlotLabel(fromSlot)+')');
    } else {
      // BENCH → occupied slot: bump occupant to bench
      A.rejected.push(occ.entry);
      msLogAction('assigned '+moving.ign+' → '+msSlotLabel(slot)+' (bumped '+occ.entry.ign+')');
    }
  } else {
    msLogAction((fromSlot!==null?'moved ':'assigned ')+moving.ign+' → '+msSlotLabel(slot)+(mismatch?' (not their pick)':''));
  }

  A.assignments.push({ entry: moving, slot: slot, pinned: true });
  _msSelected = null;
  syncQueuePush();
  msRefreshManagePanel();
  var hint = document.getElementById('msBoardHint');
  if(hint) hint.innerHTML = (mismatch?'<span style="color:#ff9d4d">⚠ ':'<span style="color:var(--green)">✓ ')+'Done: '+moving.ign+' → '+msSlotLabel(slot)+'.</span>';
}

function msPanelToggleLock(slot){
  if(!MS._lastAllocation) return;
  var a = MS._lastAllocation.assignments.find(function(x){ return x.slot===slot; });
  if(!a) return;
  msSnapshot();
  a.pinned = !a.pinned;
  msLogAction((a.pinned?'locked ':'unlocked ')+msSlotLabel(slot)+' ('+a.entry.ign+')');
  syncQueuePush();
  msRefreshManagePanel();
}

function msUndoLast(){
  if(!_msUndoStack.length){ var h=document.getElementById('msBoardHint'); if(h) h.textContent='Nothing to undo.'; return; }
  MS._lastAllocation = JSON.parse(_msUndoStack.pop());
  msLogAction('undid last change');
  syncQueuePush();
  msRefreshManagePanel();
}

function msRefreshManagePanel(){
  msRenderBench();
  msRenderBoard();
  msRenderAuditFeed();
  if(typeof msRenderFinalSchedule==='function') msRenderFinalSchedule();
  if(typeof msRenderRejectedList==='function') msRenderRejectedList();
  if(typeof msRenderResultsSummary==='function') msRenderResultsSummary();
}

function msShowManagePanel(){
  var panel = document.getElementById('msManagePanel');
  if(!panel) return;
  if(msCanAccessResults()){
    panel.style.display = 'block';
    msRenderBench();
    msRenderBoard();
    msRenderAuditFeed();
  } else {
    panel.style.display = 'none';
  }
}

let _msDragSrcIdx = null;
function msDragStart(e, idx) {
  _msDragSrcIdx = idx;
  e.dataTransfer.effectAllowed = 'move';
  e.target.style.opacity = '0.4';
}
function msDragOver(e) {
  e.preventDefault(); e.dataTransfer.dropEffect = 'move';
  e.currentTarget.style.background = 'rgba(201,165,92,.15)';
}
function msDragLeave(e) { e.currentTarget.style.background = ''; }
function msDrop(e, targetIdx) {
  e.preventDefault();
  e.currentTarget.style.background = '';
  if (_msDragSrcIdx === null || _msDragSrcIdx === targetIdx) return;
  const assignments = MS._lastAllocation.assignments;
  // Swap the entries (preserve slots, swap who fills them)
  const srcEntry = assignments[_msDragSrcIdx].entry;
  const tgtEntry = assignments[targetIdx].entry;
  assignments[_msDragSrcIdx].entry = tgtEntry;
  assignments[targetIdx].entry = srcEntry;
  // Pin both swapped slots
  assignments[_msDragSrcIdx].pinned = true;
  assignments[targetIdx].pinned = true;
  _msDragSrcIdx = null;
  msRenderFinalSchedule();
  syncQueuePush();
  toast('Slots swapped and pinned.');
}

function msTogglePin(idx) {
  const a = MS._lastAllocation.assignments[idx];
  a.pinned = !a.pinned;
  msRenderFinalSchedule();
  syncQueuePush();
  toast(a.pinned ? 'Slot pinned — protected from re-allocation.' : 'Slot unpinned.');
}

function msRenderRejectedList(){
  const el=document.getElementById('msRejectedList'); if(!el) return;
  if(!MS._lastAllocation || !MS._lastAllocation.rejected.length){
    el.innerHTML='<div style="color:var(--text3);font-size:13px">—</div>';
    return;
  }
  const canEdit = msCanAccessResults();
  function reasonFor(entry){
    const picks=(entry.picks||[]).length;
    if(picks < MS_MIN_SLOTS_PICKED) return 'Picked fewer than the minimum '+MS_MIN_SLOTS_PICKED+' slots';
    if(entry._rejectReason==='all-full') return 'All 48 slots were filled before this player could be placed';
    return 'Every slot this player picked was taken by higher-priority players';
  }
  el.innerHTML=MS._lastAllocation.rejected.map(function(entry,i){
    const reason = reasonFor(entry);
    const info = canEdit ? '<span title="'+reason.replace(/"/g,'&quot;')+'" style="cursor:help;margin-left:6px;opacity:.7;font-size:12px">ⓘ why</span>' : '';
    return '<div class="ms-rank-row rejected">'+
      '<span class="ms-rank-num mono">#'+(MS_TOTAL_SLOTS+i+1)+'</span>'+
      '<strong>'+entry.ign+'</strong>'+
      '<span style="color:var(--text3);font-size:12px">'+entry.alliance+'</span>'+
      '<span style="margin-left:auto" class="mono">'+entry.committedHours[MS_RANK_CATEGORY].toFixed(1)+'h training</span>'+
      info+
    '</div>';
  }).join('');
}

function msCopySchedule(){
  if(!MS._lastAllocation || !MS._lastAllocation.assignments.length){ toast('Run allocation first!'); return; }
  const lines=['=== Noble Advisor — Day 4 Schedule ===',
    ...MS._lastAllocation.assignments.map(a=>\`\${msSlotLabel(a.slot)} | \${a.entry.ign} (\${a.entry.alliance})\`)];
  copyText(lines.join('\\n'));
  toast('Schedule copied!');
}

function msClearAllSubs(){
  if(!confirm('⚠️ Admin action: clear ALL Minister Spots submissions for every board? This cannot be undone.')) return;
  MS.submissions=[];
  MS.submissionsByPlayer={};
  MS._pendingReplace=['msSubmissionsByPlayer','msAllocByBoard']; // wipe, don't merge (one-shot)
  MS._lastAllocation=null;
  MS._submittedEntry=null;
  MS._allocByBoard={};   // clear every board's ranked winners too — otherwise stale
  MS._auto=null;         // results (e.g. "2/48", instant slot on resubmit) survive the wipe
  try {
    for(let i=localStorage.length-1; i>=0; i--){
      const k=localStorage.key(i);
      if(k && (k.indexOf('ks1057_ms_submitted_')===0 || k.indexOf('ks1057_ms_progress_')===0)) localStorage.removeItem(k);
    }
  } catch(e){}
  msRenderResultsSummary();
  if(typeof msRenderFinalSchedule==='function') msRenderFinalSchedule();
  if(typeof msRenderRejectedList==='function') msRenderRejectedList();
  if(typeof msRenderSlotGrid==='function') msRenderSlotGrid();
  // Save immediately (not debounced) so the clear reaches the backend before any sign-out
  if(typeof syncPushNow==='function') syncPushNow(); else syncQueuePush();
  if(typeof toast==='function') toast('All submissions cleared.');
}
</script>
<script id="newSystemsJS">

// ════════════════════════════════════════════════════════
// AUTH & PASSWORD SYSTEM
// ════════════════════════════════════════════════════════
// ════════════════════════════════════════════════════════
// AUTH SYSTEM v2 — 3 roles: member, rallyleader, r4r5, admin
// ════════════════════════════════════════════════════════

// Admin is bound to this one Player ID. Server /auth enforces the same rule.
const ADMIN_PLAYER_ID = '158134757';

const AUTH = {
  pid: null,         // the player id the server issued this token for
  verified: false,   // did the KingShot lookup actually confirm it?
  role: null,        // 'member' | 'rallyleader' | 'r4r5' | 'admin'
  alliance: null,    // 'FIR'|'LOC'|'LYL'|'KNG'|'KOV'|'TLA' | null
  playerVerified: false,
  token: null        // signed server token (never a password)
};

const AUTH_DEFAULTS = {
  rallyleader: '',
  r4r5: '',
  admin: ''
};

let loadedPasswords = { rallyleader: null, r4r5: null, admin: null };

const ALLIANCES = ['FIR','LOC','LYL','KNG','KOV','TLA'];

// ── Token handling (server-issued, never a password) ──
function authSaveToken(t){ AUTH.token = t; try { if(t) localStorage.setItem('ks1057_token', t); else localStorage.removeItem('ks1057_token'); sessionStorage.removeItem('auth_token'); } catch(e){} }
function authLoadToken(){ try { AUTH.token = localStorage.getItem('ks1057_token'); } catch(e){} return AUTH.token; }
function stateHeaders(extra){ var h = extra || {}; if(AUTH.token) h['Authorization'] = 'Bearer ' + AUTH.token; return h; }
// Ask the Worker to verify a password/player and issue a token. Returns role or null.
async function msAuthLogin(role, opts){
  opts = opts || {};
  try {
    const res = await fetch('/auth', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ role: role, password: opts.password, playerId: opts.playerId }) });
    const d = await res.json();
    if (res.ok && d.ok && d.token){
      authSaveToken(d.token);
      AUTH.pid = d.pid || null;
      AUTH.verified = !!d.verified;
      return d.role;
    }
  } catch(e) {}
  return null;
}

async function loadPasswords() { /* passwords are server-side only now — never sent to the client */ }

function getPassword(type) { return null; }
function checkPassword(type, input) { return false; }

function sessionSetAuth(role, alliance) {
  try {
    sessionStorage.setItem('auth_role', role);
    if (alliance) sessionStorage.setItem('auth_alliance', alliance);
  } catch(e) {}
}
function sessionGetAuth() {
  try {
    return {
      role: sessionStorage.getItem('auth_role'),
      alliance: sessionStorage.getItem('auth_alliance')
    };
  } catch(e) { return {}; }
}

// Role checks
function isAdmin()       { return AUTH.role === 'admin'; }
function isR4R5()        { return AUTH.role === 'r4r5' || isAdmin(); }
function isRallyLeader() { return AUTH.role === 'rallyleader' || isR4R5(); }
function isMember()      { return AUTH.role === 'member' || isRallyLeader(); }

function msCanAccessResults() {
  return typeof AUTH !== 'undefined' && isR4R5();
}

function msShowAdminActions() {
  const guard = document.getElementById('msAdminGuard');
  const actions = document.getElementById('msAdminActions');
  const r4Notice = document.getElementById('msR4NoticeBanner');
  if (guard) guard.style.display = 'none';
  if (isAdmin()) {
    if (actions) actions.style.display = 'block';
    if (r4Notice) r4Notice.style.display = 'none';
  } else {
    // R4/R5 (non-admin): can still manage/assign players, but not run the
    // destructive/global controls — those are Admin-only.
    if (actions) actions.style.display = 'none';
    if (r4Notice) r4Notice.style.display = 'block';
  }
  msUpdateDeadlineBanners();
}

function msInitResultsTab() {
  if (msCanAccessResults()) {
    msShowAdminActions();
    var boards = msBoardsInPlay();
    if (!MS._manageBoard || boards.indexOf(MS._manageBoard) < 0) MS._manageBoard = boards[0];
    if (MS._allocByBoard && MS._allocByBoard[MS._manageBoard]) {
      MS._lastAllocation = MS._allocByBoard[MS._manageBoard];
    }
    msRenderManageBoardTabs();
  } else {
    const guard = document.getElementById('msAdminGuard');
    const actions = document.getElementById('msAdminActions');
    if (guard) guard.style.display = 'block';
    if (actions) actions.style.display = 'none';
  }
}

async function msUnlockAdmin() {
  // Shared admin passwords are gone: admin rights come from the login (Player ID + PIN).
  const err = document.getElementById('msAdminPwErr');
  if (isAdmin()) { msShowAdminActions(); return; }
  if (err) { err.style.display = 'block'; err.textContent = 'Sign in as admin with your Player ID and PIN.'; }
}

// ═══════════════════════════════════════
// LOGIN — Player ID against our own roster; leaders add a personal PIN (lg2*)
// ═══════════════════════════════════════
const LG2 = { pid: null, player: null, role: null, mode: null, pin: '', first: '', busy: false, pending: null };
const LG2_PANES = ['lg2Id','lg2Member','lg2Pin','lg2Unknown','lg2Forgot','lg2Locked'];

function lg2Show(pane, withCard) {
  LG2_PANES.forEach(function(id){ var el = document.getElementById(id); if (el) el.style.display = (id === pane) ? 'block' : 'none'; });
  var card = document.getElementById('lg2Card');
  if (card) card.style.display = withCard ? 'flex' : 'none';
}
function lg2Esc(s) { return String(s == null ? '' : s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
const LG2_ROLE_LABEL = { member: 'Member', rallyleader: 'Rally Leader', r4r5: 'R4/R5', admin: 'Admin' };

function lg2RenderCard(p, role) {
  var card = document.getElementById('lg2Card'); if (!card || !p) return;
  var av = p.avatar ? '<img class="lgAv" src="' + lg2Esc(p.avatar) + '" alt="">' : '<div class="lgAv">' + lg2Esc((p.name || '?').charAt(0).toUpperCase()) + '</div>';
  card.innerHTML = av + '<div style="flex:1;min-width:0"><div class="lgFoundName">' + lg2Esc(p.name) + '</div>'
    + '<div class="lgFoundId">' + (p.tag ? '[' + lg2Esc(p.tag) + '] · ' : '') + lg2Esc(LG2_ROLE_LABEL[role] || 'Member') + ' · ID ' + lg2Esc(p.id) + '</div></div>'
    + '<button class="lgLnk" style="color:var(--text3)" onclick="lg2Reset()">Not me</button>';
}

async function lg2Post(path, body) {
  try {
    const res = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    return await res.json();
  } catch (e) { return { ok: false, status: 'network' }; }
}

async function lg2Look() {
  if (LG2.busy) return;
  var inp = document.getElementById('lg2Pid'); var msg = document.getElementById('lg2Msg');
  var pid = ((inp && inp.value) || '').replace(/[^0-9]/g, '');
  if (pid.length < 4) { if (msg) msg.textContent = 'Enter the number from your in-game profile.'; return; }
  if (msg) msg.textContent = '';
  LG2.busy = true; lg2Busy(true);
  const d = await lg2Post('/auth', { playerId: pid });
  LG2.busy = false; lg2Busy(false);
  LG2.pid = pid;
  lg2Handle(d);
}
function lg2Busy(on) { var b = document.getElementById('lg2LookBtn'); if (b) { b.disabled = on; b.textContent = on ? 'Looking up...' : 'Continue'; } }

function lg2Handle(d) {
  var msg = document.getElementById('lg2Msg');
  if (d && d.player) { LG2.player = d.player; LG2.role = d.role || 'member'; lg2RenderCard(d.player, LG2.role); }
  var st = d && d.status;
  if (d && d.ok && d.token) {
    if (LG2.role === 'member') { LG2.pending = d; lg2Show('lg2Member', true); return; }
    return lg2Finish(d);
  }
  if (st === 'pin-required' || st === 'pin-setup' || st === 'bad-pin') return lg2OpenPin(st, d);
  if (st === 'locked') { var lk = document.getElementById('lg2LockedMsg'); if (lk) lk.textContent = 'Too many wrong PINs. Try again in ' + Math.max(1, Math.ceil(((d.until || 0) - Date.now()) / 60000)) + ' min.'; lg2Show('lg2Locked', !!LG2.player); return; }
  if (st === 'not-found') { var u = document.getElementById('lg2UnknownId'); if (u) u.textContent = LG2.pid; lg2Show('lg2Unknown', false); return; }
  lg2Show('lg2Id', false);
  if (msg) msg.textContent = (st === 'network') ? 'No connection. Try again.' : 'Something went wrong (' + (st || d && d.error || 'error') + '). Try again.';
}

function lg2OpenPin(st, d) {
  if (st === 'pin-setup') { LG2.mode = 'setup'; LG2.first = ''; }
  else if (st === 'pin-required') { LG2.mode = 'enter'; }
  LG2.pin = '';
  var t = document.getElementById('lg2PinTitle'), h = document.getElementById('lg2PinHint'), f = document.getElementById('lg2ForgotBtn');
  if (LG2.mode === 'setup') {
    if (t) t.textContent = LG2.first ? 'Repeat your new PIN' : 'Choose your personal PIN';
    if (h) h.textContent = 'You have the ' + (LG2_ROLE_LABEL[LG2.role] || 'leader') + ' role. Pick 6 digits only you know.';
  } else {
    if (t) t.textContent = 'Enter your PIN';
    if (h) h.textContent = (st === 'bad-pin') ? ('Wrong PIN. ' + (d.left != null ? d.left + ' tries left before a 15 min lock.' : '')) : '5 wrong tries locks the account for 15 minutes.';
  }
  if (f) f.style.display = (LG2.mode === 'enter') ? '' : 'none';
  if (st === 'bad-pin') lg2Shake();
  lg2Dots(); lg2Show('lg2Pin', true);
}
function lg2Dots() {
  var row = document.getElementById('lg2Dots'); if (!row) return;
  var h = ''; for (var i = 0; i < 6; i++) h += '<span class="lg2Dot' + (i < LG2.pin.length ? ' on' : '') + '"></span>';
  row.innerHTML = h;
}
function lg2Shake() { var row = document.getElementById('lg2Dots'); if (!row) return; row.classList.remove('shake'); void row.offsetWidth; row.classList.add('shake'); }

function lg2Key(k) {
  if (LG2.busy) return;
  if (k === 'del') { LG2.pin = LG2.pin.slice(0, -1); return lg2Dots(); }
  if (!/^[0-9]$/.test(k) || LG2.pin.length >= 6) return;
  LG2.pin += k; lg2Dots();
  if (LG2.pin.length === 6) setTimeout(lg2PinDone, 180);
}
async function lg2PinDone() {
  var pin = LG2.pin;
  if (LG2.mode === 'setup' && !LG2.first) { LG2.first = pin; return lg2OpenPin('repeat', {}); }
  if (LG2.mode === 'setup' && LG2.first !== pin) {
    LG2.first = ''; lg2OpenPin('pin-setup', {});
    var h = document.getElementById('lg2PinHint'); if (h) h.textContent = 'PINs did not match. Start again.';
    return lg2Shake();
  }
  LG2.busy = true;
  const body = (LG2.mode === 'setup') ? { playerId: LG2.pid, newPin: pin } : { playerId: LG2.pid, pin: pin };
  const d = await lg2Post('/auth', body);
  LG2.busy = false;
  lg2Handle(d);
}
function lg2EnterMember() { if (LG2.pending) lg2Finish(LG2.pending); }

function lg2Finish(d) {
  authSaveToken(d.token);
  lg2Apply(d.role, d.pid, d.player);
  enterApp(d.role);
}
// Shared by fresh login and /whoami restore.
function lg2Apply(role, pid, p) {
  p = p || {};
  AUTH.role = role; AUTH.pid = String(pid); AUTH.verified = true; AUTH.alliance = p.tag || null;
  verifiedPlayer = { id: String(pid), name: p.name || String(pid), kingdom: 1057, level: p.tc || null, avatar: p.avatar || null, alliance: p.tag || null };
  sessionSetAuth(role, p.tag || null);
  lsSet('player', { id: String(pid), name: verifiedPlayer.name, kingdom: 1057, avatar: verifiedPlayer.avatar });
}

async function lg2Forgot() {
  await lg2Post('/auth/forgot', { playerId: LG2.pid });
  lg2Show('lg2Forgot', true);
}
function lg2Reset() {
  LG2.pid = null; LG2.player = null; LG2.role = null; LG2.pin = ''; LG2.first = ''; LG2.pending = null;
  var inp = document.getElementById('lg2Pid'); if (inp) inp.value = '';
  var msg = document.getElementById('lg2Msg'); if (msg) msg.textContent = '';
  lg2Show('lg2Id', false);
}
function lg2InitKeypad() {
  var pad = document.getElementById('lg2Pad'); if (!pad || pad._wired) return; pad._wired = true;
  pad.addEventListener('click', function(e){ var b = e.target.closest('[data-k]'); if (b) lg2Key(b.getAttribute('data-k')); });
  document.addEventListener('keydown', function(e){
    var pin = document.getElementById('lg2Pin'); if (!pin || pin.style.display === 'none') return;
    if (/^[0-9]$/.test(e.key)) lg2Key(e.key); else if (e.key === 'Backspace') lg2Key('del');
  });
}

// ═══════════════════════════════════════
// PLAYER LOOKUP (lk*) and ROSTER & ROLES (rs*) — read our own roster DB
// ═══════════════════════════════════════
const LK = { players: [], meta: {}, q: '', ally: 'All', sel: null };
function lkPow(v) { v = Number(v) || 0; if (v >= 1e9) return (v / 1e9).toFixed(2) + 'B'; if (v >= 1e6) return (v / 1e6).toFixed(1) + 'M'; if (v >= 1e3) return Math.round(v / 1e3) + 'K'; return v ? String(v) : '—'; }
function lkAgo(ts) { if (!ts) return 'never'; var m = Math.round((Date.now() - ts) / 60000); if (m < 2) return 'just now'; if (m < 60) return m + ' min ago'; var h = Math.round(m / 60); if (h < 48) return h + 'h ago'; return Math.round(h / 24) + 'd ago'; }
function lkRoleChip(r) { return '<span class="lkRole ' + lg2Esc(r || 'member') + '">' + lg2Esc(LG2_ROLE_LABEL[r] || 'Member') + '</span>'; }

async function lkInit() {
  var box = document.getElementById('lkRows'); if (box) box.innerHTML = '<div class="lkEmpty">Loading roster...</div>';
  try {
    const res = await fetch('/roster', { headers: stateHeaders({}) });
    const d = await res.json();
    if (!d.ok) throw new Error(d.error || 'error');
    LK.players = d.players || []; LK.meta = d.meta || {};
  } catch (e) { if (box) box.innerHTML = '<div class="lkEmpty">Could not load the roster.</div>'; return; }
  if (!LK.sel && LK.players.length) LK.sel = (LK.players.find(function(p){ return String(p.id) === String(AUTH.pid); }) || LK.players[0]).id;
  lkRender();
}
function lkFiltered() {
  var q = LK.q.toLowerCase();
  return LK.players.filter(function(p){
    return (LK.ally === 'All' || p.tag === LK.ally) && (!q || String(p.id).indexOf(q) >= 0 || String(p.name || '').toLowerCase().indexOf(q) >= 0);
  }).sort(function(a, b){ return (Number(b.power) || 0) - (Number(a.power) || 0); });
}
function lkRender() {
  var meta = document.getElementById('lkMeta');
  if (meta) meta.textContent = LK.players.length + ' players · synced ' + lkAgo(LK.meta.syncedAt);
  var tags = ['All'].concat(Array.from(new Set(LK.players.map(function(p){ return p.tag; }).filter(Boolean))).sort());
  var chips = document.getElementById('lkChips');
  if (chips) chips.innerHTML = tags.map(function(t){ return '<button class="lkChip' + (t === LK.ally ? ' on' : '') + '" data-ally="' + lg2Esc(t) + '">' + lg2Esc(t) + '</button>'; }).join('');
  var list = lkFiltered(), max = list.reduce(function(m, p){ return Math.max(m, Number(p.power) || 0); }, 0);
  var box = document.getElementById('lkRows'); if (!box) return;
  box.innerHTML = list.length ? list.slice(0, 300).map(function(p){
    var pct = max ? (Number(p.power) || 0) / max * 100 : 0;
    return '<button class="lkRow' + (String(p.id) === String(LK.sel) ? ' on' : '') + '" data-pid="' + lg2Esc(p.id) + '">'
      + '<span class="lkWho"><span class="lkAv">' + lg2Esc((p.name || '?').charAt(0).toUpperCase()) + '</span><span><b>' + lg2Esc(p.name) + '</b><i>' + lg2Esc(p.id) + '</i></span></span>'
      + '<span class="lkTag">' + lg2Esc(p.tag || '—') + '</span>'
      + '<span class="lkPow"><b>' + lkPow(p.power) + '</b><span class="mxScoreBar"><i style="width:' + pct.toFixed(1) + '%"></i></span></span>'
      + '<span class="lkTc">' + (p.tc ? 'TC ' + lg2Esc(p.tc) : '—') + '</span>' + lkRoleChip(p.role) + '</button>';
  }).join('') : '<div class="lkEmpty">No player matches. An admin can add a missing player in Roster.</div>';
  lkDetail();
}
function lkDetail() {
  var el = document.getElementById('lkDetail'); if (!el) return;
  var p = LK.players.find(function(x){ return String(x.id) === String(LK.sel); });
  if (!p) { el.innerHTML = '<div class="lkEmpty">Select a player.</div>'; return; }
  el.innerHTML = '<div class="lkDHead"><span class="lkAv big">' + lg2Esc((p.name || '?').charAt(0).toUpperCase()) + '</span><div><div class="lkDName">' + lg2Esc(p.name) + '</div>'
    + '<div class="lkDSub">' + (p.tag ? '[' + lg2Esc(p.tag) + '] · ' : '') + 'ID ' + lg2Esc(p.id) + '</div></div></div>'
    + '<div class="lkGrid">' + lkStat('Power', lkPow(p.power)) + lkStat('Town Center', p.tc ? 'TC ' + lg2Esc(p.tc) : '—')
    + lkStat('App role', lg2Esc(LG2_ROLE_LABEL[p.role] || 'Member')) + lkStat('Last login', lkAgo(p.lastLogin)) + '</div>'
    + '<div class="lkDSub" style="margin-top:12px">' + (p.source === 'manual' ? 'Added by hand' : 'From roster sync') + (p.left ? ' · no longer in alliance' : '') + ' · updated ' + lkAgo(p.seenAt) + '</div>'
    + '<div id="lkCard" style="margin-top:14px"></div>';
  lkCard(p.id);
}
function lkStat(l, v) { return '<div class="lkStat"><div class="lkStatL">' + l + '</div><div class="lkStatV">' + v + '</div></div>'; }
function lkWire() {
  var q = document.getElementById('lkQ');
  if (q && !q._wired) { q._wired = true; q.addEventListener('input', function(){ LK.q = q.value.trim(); lkRender(); }); }
  var pg = document.getElementById('page-lookup');
  if (pg && !pg._wired) { pg._wired = true; pg.addEventListener('click', function(e){
    var c = e.target.closest('[data-ally]'); if (c) { LK.ally = c.getAttribute('data-ally'); return lkRender(); }
    var r = e.target.closest('[data-pid]'); if (r) { LK.sel = r.getAttribute('data-pid'); lkRender(); }
  }); }
}

// ── Roster & Roles (admin) ──
const RS = { players: [], meta: {}, audit: [], q: '' };
async function rsInit() {
  rsWire();
  try {
    const res = await fetch('/admin/roster', { headers: stateHeaders({}) });
    const d = await res.json();
    if (!d.ok) throw new Error(d.error || 'error');
    RS.players = d.players || []; RS.meta = d.meta || {}; RS.audit = d.audit || [];
  } catch (e) { var b = document.getElementById('rsRows'); if (b) b.innerHTML = '<div class="lkEmpty">Could not load the roster (' + lg2Esc(e.message) + ').</div>'; return; }
  rsRender();
}
async function rsAction(body, okMsg) {
  try {
    const res = await fetch('/admin/roster', { method: 'POST', headers: stateHeaders({ 'Content-Type': 'application/json' }), body: JSON.stringify(body) });
    const d = await res.json();
    if (!d.ok) { toast('Failed: ' + (d.error || 'error')); return false; }
    if (okMsg) toast(okMsg);
    await rsInit(); return true;
  } catch (e) { toast('Failed: network'); return false; }
}
function rsRender() {
  var m = RS.meta || {}, ls = m.lastSync || {};
  var set = function(id, v){ var el = document.getElementById(id); if (el) el.textContent = v; };
  set('rsCount', RS.players.filter(function(p){ return !p.left && !p.blocked; }).length);
  set('rsJoined', '+' + (ls.joined || 0)); set('rsLeft', String(ls.left || 0));
  set('rsSyncInfo', (m.syncedAt ? 'Last sync ' + lkAgo(m.syncedAt) : 'Never synced') + (m.alliances && m.alliances.length ? ' · ' + m.alliances.length + ' alliances: ' + m.alliances.join(', ') : '') + (ls.error ? ' · ' + ls.error : ''));
  var reqs = RS.players.filter(function(p){ return p.resetReq; });
  var rq = document.getElementById('rsReqs');
  if (rq) rq.innerHTML = reqs.map(function(p){
    return '<div class="rsReq"><div style="flex:1 1 220px"><b>PIN reset requested · ' + lg2Esc(p.name) + (p.tag ? ' [' + lg2Esc(p.tag) + ']' : '') + '</b><div class="lkDSub">Confirm it is really them in-game before clearing.</div></div>'
      + '<button class="bstatBtnGold" data-act="clear-pin" data-pid="' + lg2Esc(p.id) + '">Clear PIN</button><button class="bstatBtnGhost" data-act="dismiss" data-pid="' + lg2Esc(p.id) + '">Dismiss</button></div>';
  }).join('');
  rsRows();
  var au = document.getElementById('rsAudit');
  if (au) au.innerHTML = (RS.audit || []).slice(0, 30).map(function(a){ return '<div class="rsAud"><span>' + lg2Esc(a.t) + '</span><span class="mono">' + new Date(a.at).toISOString().slice(5, 16).replace('T', ' ') + '</span></div>'; }).join('') || '<div class="lkEmpty">Nothing yet.</div>';
}
function rsRows() {
  var box = document.getElementById('rsRows'); if (!box) return;
  var q = RS.q.toLowerCase(), roles = ['member', 'rallyleader', 'r4r5'];
  var pinTxt = { set: 'PIN set', waiting: 'Chooses PIN at next login', none: 'No PIN needed' };
  var list = RS.players.filter(function(p){ return !q || String(p.id).indexOf(q) >= 0 || String(p.name || '').toLowerCase().indexOf(q) >= 0; })
    .sort(function(a, b){ var r = { admin: 0, r4r5: 1, rallyleader: 2, member: 3 }; return (r[a.role] - r[b.role]) || String(a.name).localeCompare(String(b.name)); });
  box.innerHTML = list.slice(0, 400).map(function(p){
    var isAdm = p.role === 'admin';
    var rb = isAdm ? '<span class="lkRole admin">Admin</span>' : roles.map(function(r){ return '<button class="rsRoleBtn' + (p.role === r ? ' on' : '') + '" data-act="role" data-role="' + r + '" data-pid="' + lg2Esc(p.id) + '">' + LG2_ROLE_LABEL[r] + '</button>'; }).join('');
    var hint = (p.igRank === 'R4' || p.igRank === 'R5') && p.role === 'member' ? ' <span class="rsHint">in-game ' + p.igRank + ' · suggest R4/R5</span>' : (p.igRank ? ' <span class="rsIg">' + lg2Esc(p.igRank) + '</span>' : '');
    return '<div class="rsRow' + (p.left || p.blocked ? ' dim' : '') + '"><div class="rsWho"><b>' + lg2Esc(p.name) + hint + '</b><i>' + (p.tag ? '[' + lg2Esc(p.tag) + '] · ' : '') + lg2Esc(p.id) + (p.blocked ? ' · blocked' : p.left ? ' · left alliance' : '') + '</i></div>'
      + '<div class="rsRoles">' + rb + '</div><div class="rsPin ' + p.pin + '">' + (pinTxt[p.pin] || '') + '</div><div class="rsActs">'
      + (p.pin === 'set' && !isAdm ? '<button class="bstatBtnGhost" data-act="clear-pin" data-pid="' + lg2Esc(p.id) + '">Reset PIN</button>' : '')
      + (!isAdm ? '<button class="bstatBtnGhost" data-act="' + (p.blocked ? 'unblock' : 'block') + '" data-pid="' + lg2Esc(p.id) + '">' + (p.blocked ? 'Unblock' : 'Block') + '</button>' : '') + '</div></div>';
  }).join('') || '<div class="lkEmpty">No players.</div>';
}
function rsWire() {
  var pg = document.getElementById('rsRoot'); if (!pg || pg._wired) return; pg._wired = true;
  pg.addEventListener('click', function(e){
    var b = e.target.closest('[data-act]'); if (!b) return;
    var act = b.getAttribute('data-act'), pid = b.getAttribute('data-pid');
    if (act === 'role') return rsAction({ action: 'role', pid: pid, role: b.getAttribute('data-role') }, 'Role updated');
    if (act === 'clear-pin') return rsAction({ action: 'clear-pin', pid: pid }, 'PIN cleared — they choose a new one at next login');
    if (act === 'dismiss') return rsAction({ action: 'dismiss-reset', pid: pid });
    if (act === 'block' && confirm('Block this player from logging in?')) return rsAction({ action: 'block', pid: pid }, 'Blocked');
    if (act === 'unblock') return rsAction({ action: 'unblock', pid: pid }, 'Unblocked');
  });
  var q = document.getElementById('rsQ');
  if (q) q.addEventListener('input', function(){ RS.q = q.value.trim(); rsRows(); });
}
async function rsSyncNow() {
  var b = document.getElementById('rsSyncBtn'); if (b) { b.disabled = true; b.textContent = 'Syncing...'; }
  await rsAction({ action: 'sync' }, 'Roster synced');
  if (b) { b.disabled = false; b.textContent = 'Sync now'; }
}
// ═══════════════════════════════════════
// KINGDOM PAGE (kd*) — overview, 26 leaderboards, alliance event results.
// Reads our cached MightPulse copy only.
// ═══════════════════════════════════════
const KD = { tab: 'overview', kingdom: null, alliances: null, board: 'alliance_power', boardData: {}, events: null, evSel: 0, evAlly: null };
const KD_OURS = ['KNG','FIR','KOV','LYL','tla'];
function kdNum(v){ v = Number(v) || 0; if (v >= 1e9) return (v / 1e9).toFixed(2) + 'B'; if (v >= 1e6) return (v / 1e6).toFixed(1) + 'M'; if (v >= 1e3) return (v / 1e3).toFixed(1) + 'K'; return String(v); }
async function kdGet(path){ try { const r = await fetch(path, { headers: stateHeaders({}) }); return await r.json(); } catch(e){ return { ok:false }; } }

async function kdInit(){
  kdWire();
  if (!KD.kingdom){ const d = await kdGet('/mp/kingdom'); if (d.ok){ KD.kingdom = d.kingdom; KD.alliances = d.alliances; } }
  kdShow(KD.tab);
}
function kdShow(tab){
  KD.tab = tab;
  document.querySelectorAll('#page-kingdom .bstatSubtab').forEach(function(t){ t.classList.toggle('active', t.getAttribute('data-p') === tab); });
  document.querySelectorAll('#page-kingdom .kdPane').forEach(function(p){ p.style.display = (p.id === 'kdPane-' + tab) ? '' : 'none'; });
  if (typeof mxRefreshIndicators === 'function') setTimeout(mxRefreshIndicators, 0);
  if (tab === 'overview') kdOverview();
  if (tab === 'boards') kdBoards();
  if (tab === 'events') kdEvents();
}
function kdEmpty(msg){ return '<div class="lkEmpty">' + msg + '</div>'; }

function kdOverview(){
  var el = document.getElementById('kdPane-overview'); if (!el) return;
  var k = KD.kingdom && KD.kingdom.overview;
  if (!k){ el.innerHTML = kdEmpty('No kingdom data yet. An admin can press Sync now on the Admin page.'); return; }
  var tiles = [['Total power', kdNum(k.power), 'world rank ' + (k.power_rank || '—')], ['Players', kdNum(k.player_count), (k.active_7d || 0) + ' active this week'],
    ['Alliances', k.alliance_count || '—', kdNum(k.alliance_power) + ' alliance power'], ['Power gain 7d', '+' + kdNum(k.power_gain_7d), (k.tc_pushers_7d || 0) + ' TC pushers'],
    ['Kills', kdNum(k.kills), kdNum(k.alliance_kills) + ' alliance kills'], ['Age', (k.age_days || '—') + ' days', 'opened ' + (k.opened_on || '—')],
    ['Health', k.health || '—', 'activity rank ' + (k.activity_rank || '—')], ['Active 30d', kdNum(k.active_30d), 'avg power ' + kdNum(k.avg_power)]];
  var parts = [['Troops', k.troop_power], ['Hero total', k.hero_total], ['Research', k.research_power], ['Masters', k.master_power], ['Pets', k.pet_power],
    ['Governor charms', k.governor_charm_power], ['Governor gear', k.governor_gear_power], ['Hero equip', k.hero_equip], ['Buildings', k.building_power]].filter(function(x){ return x[1]; });
  var pmax = parts.reduce(function(m, x){ return Math.max(m, x[1]); }, 1);
  var al = (KD.alliances && KD.alliances.alliances) || [];
  var amax = al.reduce(function(m, a){ return Math.max(m, a.power); }, 1);
  el.innerHTML = '<div class="kdHead">' + lg2Esc(k.name || 'Kingdom 1057') + ' <span class="lkDSub">updated ' + lkAgo(KD.kingdom.at) + '</span></div>'
    + '<div class="kdTiles">' + tiles.map(function(t){ return '<div class="kdTile"><div class="lkStatL">' + t[0].toUpperCase() + '</div><div class="kdTileV">' + lg2Esc(t[1]) + '</div><div class="lkDSub">' + lg2Esc(t[2]) + '</div></div>'; }).join('') + '</div>'
    + '<div class="lkWrap" style="margin-top:16px"><div class="bstatCard lkList"><div class="bstatCardT">Where the power sits</div>'
    + parts.map(function(x){ return kdBar(x[0], kdNum(x[1]), x[1] / pmax, 'def'); }).join('') + '</div>'
    + '<div class="bstatCard lkSide"><div class="bstatCardT">Synced alliances</div>' + (al.length ? al.map(function(a){
        return kdBar((a.rank ? '#' + a.rank + ' ' : '') + '[' + a.tag + '] ' + a.name, kdNum(a.power) + ' · ' + a.count, a.power / amax, KD_OURS.indexOf(a.tag) >= 0 ? '' : 'dim'); }).join('') : kdEmpty('After the next sync.')) + '</div></div>';
}
function kdBar(label, val, frac, cls){
  return '<div class="kdBar"><span class="kdBarL">' + lg2Esc(label) + '</span><span class="mxScoreBar ' + (cls || '') + '"><i style="width:' + Math.max(2, frac * 100).toFixed(1) + '%"></i></span><b>' + lg2Esc(val) + '</b></div>';
}

async function kdBoards(){
  var el = document.getElementById('kdPane-boards'); if (!el) return;
  var list = (KD.kingdom && KD.kingdom.boards) || [];
  if (!list.length){ el.innerHTML = kdEmpty('No leaderboards yet. They arrive with the nightly sync.'); return; }
  el.innerHTML = '<div class="lkChips" style="margin-bottom:14px">' + list.map(function(b){ return '<button class="lkChip' + (b.key === KD.board ? ' on' : '') + '" data-kdboard="' + lg2Esc(b.key) + '">' + lg2Esc(b.name) + '</button>'; }).join('') + '</div><div id="kdBoardBody">' + kdEmpty('Loading...') + '</div>';
  if (!KD.boardData[KD.board]){ const d = await kdGet('/mp/board?key=' + encodeURIComponent(KD.board)); if (d.ok) KD.boardData[KD.board] = d.board; }
  var b = KD.boardData[KD.board], body = document.getElementById('kdBoardBody'); if (!body) return;
  if (!b){ body.innerHTML = kdEmpty('Board not available.'); return; }
  var max = b.rows.length ? b.rows[0].s : 1, ally = b.kind === 'alliance';
  body.innerHTML = '<div class="bstatCard"><div class="bstatCardT">' + lg2Esc(b.name) + ' <span class="bstatHint">top ' + b.rows.length + (b.at ? ' · captured ' + lkAgo(b.at * 1000) : '') + '</span></div>'
    + b.rows.map(function(r){ var ours = KD_OURS.indexOf(r.t) >= 0, me = r.g && String(r.g) === String(AUTH.pid);
      return '<div class="kdRow' + (me ? ' me' : '') + '"><span class="mono">' + r.r + '</span><b class="' + (ours ? 'kdOurs' : '') + '">' + lg2Esc(ally ? '[' + r.t + '] ' + r.n : r.n) + '</b><span class="lkTag">' + (ally ? (r.m ? r.m + ' mem' : '') : lg2Esc(r.t)) + '</span>'
        + '<span class="mxScoreBar ' + (ours ? '' : 'dim') + '"><i style="width:' + Math.max(2, r.s / max * 100).toFixed(1) + '%"></i></span><span class="kdVal">' + kdNum(r.s) + '</span></div>'; }).join('') + '</div>';
}

async function kdEvents(){
  var el = document.getElementById('kdPane-events'); if (!el) return;
  if (!KD.events){ const d = await kdGet('/mp/events'); if (d.ok) KD.events = d.data; }
  var E = (KD.events && KD.events.events) || [];
  if (!E.length){ el.innerHTML = kdEmpty('No event results yet. They arrive with the nightly sync.'); return; }
  var ev = E[KD.evSel] || E[0], tally = {};
  ev.rows.forEach(function(r){ var t = tally[r.t] || (tally[r.t] = { n: 0, best: 999, pts: 0 }); t.n++; t.best = Math.min(t.best, r.r); t.pts += r.s; });
  var tags = Object.keys(tally).sort(function(a, b){ return tally[b].pts - tally[a].pts; });
  if (!KD.evAlly || !tally[KD.evAlly]) KD.evAlly = (verifiedPlayer && verifiedPlayer.alliance && tally[verifiedPlayer.alliance]) ? verifiedPlayer.alliance : tags[0];
  var mine = ev.rows.filter(function(r){ return r.t === KD.evAlly; });
  el.innerHTML = '<div class="lkChips" style="margin-bottom:12px">' + E.map(function(e, i){ return '<button class="lkChip' + (i === KD.evSel ? ' on' : '') + '" data-kdev="' + i + '">' + lg2Esc(e.title) + '</button>'; }).join('') + '</div>'
    + (ev.note ? '<div class="bstatNote" style="margin:0 0 12px">' + lg2Esc(ev.note) + '</div>' : '')
    + '<div class="lkWrap"><div class="bstatCard lkSide"><div class="bstatCardT">Alliances in this event <span class="bstatHint">top ' + ev.rows.length + '</span></div>'
    + tags.map(function(t){ var x = tally[t]; return '<button class="kdAllyRow' + (t === KD.evAlly ? ' on' : '') + '" data-kdally="' + lg2Esc(t) + '"><b class="' + (KD_OURS.indexOf(t) >= 0 ? 'kdOurs' : '') + '">' + lg2Esc(t || '—') + '</b><span>' + x.n + ' placed</span><span>best #' + x.best + '</span><span class="kdVal">' + kdNum(x.pts) + '</span></button>'; }).join('')
    + '</div><div class="bstatCard lkList"><div class="bstatCardT">[' + lg2Esc(KD.evAlly) + '] members who placed <span class="bstatHint">snapshot ' + (ev.minBefore || '?') + ' min before end</span></div>'
    + mine.map(function(r){ var me = String(r.g) === String(AUTH.pid); return '<div class="kdRow' + (me ? ' me' : '') + '"><span class="mono">' + r.r + '</span><b>' + lg2Esc(r.n) + '</b><span></span><span></span><span class="kdVal">' + kdNum(r.s) + '</span></div>'; }).join('')
    + '</div></div>';
}

function kdWire(){
  var pg = document.getElementById('page-kingdom'); if (!pg || pg._wired) return; pg._wired = true;
  pg.addEventListener('click', function(e){
    var t = e.target.closest('[data-p]'); if (t && t.classList.contains('bstatSubtab')) return kdShow(t.getAttribute('data-p'));
    var b = e.target.closest('[data-kdboard]'); if (b){ KD.board = b.getAttribute('data-kdboard'); return kdBoards(); }
    var v = e.target.closest('[data-kdev]'); if (v){ KD.evSel = Number(v.getAttribute('data-kdev')); KD.evAlly = null; return kdEvents(); }
    var a = e.target.closest('[data-kdally]'); if (a){ KD.evAlly = a.getAttribute('data-kdally'); return kdEvents(); }
  });
}

// ── Lookup: full player card from MightPulse (rally leader+, cached 2 h server-side) ──
const LKC = {};
async function lkCard(pid){
  var el = document.getElementById('lkCard'); if (!el) return;
  if (!LKC[pid]){ el.innerHTML = kdEmpty('Loading full profile...'); const d = await kdGet('/mp/player?id=' + encodeURIComponent(pid)); LKC[pid] = d; }
  if (String(LK.sel) !== String(pid)) return;
  var d = LKC[pid]; if (!d.ok){ el.innerHTML = kdEmpty('Full profile unavailable (' + lg2Esc(d.error || 'error') + ').'); return; }
  var c = d.card, b = c.base;
  var h = '<div class="lkGrid">' + lkStat('Kills', kdNum(b.kills)) + lkStat('In-game rank', lg2Esc(b.rank || '—')) + lkStat('Position', 'X ' + b.x + ' · Y ' + b.y) + lkStat('Alliance', '[' + lg2Esc(b.tag) + '] ' + lg2Esc(b.allyName)) + '</div>';
  h += '<div class="lkStatL" style="margin-top:14px">HEROES · ARENA DEFENCE</div>' + (c.heroes.length ? c.heroes.map(function(x){
    var red = x.gear.some(function(g){ return g.red; });
    return '<div class="kdHero"><div><b>' + lg2Esc(x.name) + '</b> <span class="lkDSub">Lv ' + x.level + ' · ' + x.stars + '★ · skills ' + x.skills.join('/') + '</span></div>'
      + (x.widget ? '<div class="lkDSub">Widget ' + lg2Esc(x.widget.name) + ' lv ' + x.widget.level + ': ' + x.widget.attrs.map(function(a){ return lg2Esc(a.label) + ' ' + (typeof rvWidgetPct === 'function' ? rvWidgetPct(x.widget.level, a.value) : a.value); }).join(', ') + '</div>' : '')
      + '<div class="lkDSub">Gear ' + x.gear.map(function(g){ return lg2Esc(g.slot) + ' +' + g.enh + '/r' + g.refine; }).join(' · ') + (red ? ' · <b style="color:#ff8a7a">red</b>' : '') + '</div></div>'; }).join('') : kdEmpty('No heroes on record.'));
  h += '<div class="lkStatL" style="margin-top:14px">KINGDOM RANKINGS</div>' + c.ranks.slice().sort(function(a, b){ return a.rank - b.rank; }).map(function(r){
    return '<div class="rsAud"><span>' + lg2Esc(r.name) + '</span><span><b>#' + r.rank + '</b> <span class="mono">' + lg2Esc(r.label || kdNum(r.value)) + '</span></span></div>'; }).join('');
  h += '<div class="lkStatL" style="margin-top:14px">GOVERNOR GEAR</div>' + (!c.gov ? kdEmpty('—') : c.gov.hidden ? '<div class="lkDSub">Hidden by the player.</div>'
    : c.gov.items.map(function(i){ return '<div class="rsAud"><span>' + lg2Esc(i.slot) + ' ' + lg2Esc(i.name || '') + '</span><span class="mono">T' + i.tier + ' ★' + i.star + ' str ' + i.str + ' · ' + i.gems + ' gems</span></div>'; }).join(''));
  h += '<div class="lkDSub" style="margin-top:10px">MightPulse data ' + Math.round((c.ageS || 0) / 60) + ' min old when fetched · cached 2 h</div>';
  el.innerHTML = h;
}

async function rsMpTest() {
  var b = document.getElementById('rsTestBtn'); if (b) { b.disabled = true; b.textContent = 'Pulling everything (about 20 calls)...'; }
  var txt = '', NL = String.fromCharCode(10);
  try {
    const res = await fetch('/admin/roster', { method: 'POST', headers: stateHeaders({ 'Content-Type': 'application/json' }), body: JSON.stringify({ action: 'mp-test' }) });
    const d = await res.json();
    if (!d.ok) txt = 'Error: ' + (d.error || res.status);
    else {
      var blob = new Blob([JSON.stringify(d, null, 1)], { type: 'application/json' });
      var a = document.createElement('a'); a.href = URL.createObjectURL(blob);
      a.download = 'mightpulse-' + d.pulledAt.slice(0, 16).replace(':', '') + '.json';
      document.body.appendChild(a); a.click(); a.remove();
      txt = 'Saved ' + a.download + ' (' + d.calls + ' responses). Upload that file in the chat.' + NL + NL
        + d.results.map(function(r){ return 'HTTP ' + r.status + '  ' + Math.round(r.bytes / 1024) + ' KB  ' + r.path; }).join(NL);
    }
  } catch (e) { txt = 'Error: network'; }
  var box = document.getElementById('rsTestOut'), ta = document.getElementById('rsTestTxt');
  if (ta) ta.value = txt; if (box) box.style.display = 'block';
  if (b) { b.disabled = false; b.textContent = 'Pull everything from MightPulse'; }
}
function rsCopyTest() { var ta = document.getElementById('rsTestTxt'); if (!ta) return; ta.select(); copyText(ta.value, true); }
async function rsAddPlayer() {
  var id = (document.getElementById('rsAddId').value || '').replace(/[^0-9]/g, '');
  var name = (document.getElementById('rsAddName').value || '').trim();
  var tag = (document.getElementById('rsAddTag').value || '').trim();
  if (id.length < 4 || !name) { toast('Player ID and name are required.'); return; }
  if (await rsAction({ action: 'add', id: id, name: name, tag: tag }, 'Player added')) {
    ['rsAddId', 'rsAddName', 'rsAddTag'].forEach(function(x){ var el = document.getElementById(x); if (el) el.value = ''; });
  }
}

// ── localStorage helpers — remember player across sessions ──
function lsSet(key, val) { try { localStorage.setItem('ks1057_' + key, JSON.stringify(val)); } catch(e) {} }
function lsGet(key) { try { const v = localStorage.getItem('ks1057_' + key); return v ? JSON.parse(v) : null; } catch(e) { return null; } }
function lsClear(key) { try { localStorage.removeItem('ks1057_' + key); } catch(e) {} }

// ── Player lookup ──
let verifiedPlayer = null;

// Upstream returns status:'fail' for BOTH "no such player" and its own
// outages. Only meta.errorKey separates them.
const KS_OUTAGE_KEYS = ['PLAYER_API_UNAVAILABLE','SERVICE_UNAVAILABLE','UPSTREAM_ERROR'];
function _ksIsOutage(d) {
  if (!d) return true;
  if (d.status === 'upstream' || d.status === 'error') return true;
  const k = d.meta && d.meta.errorKey;
  return !!k && KS_OUTAGE_KEYS.indexOf(k) >= 0;
}

async function doPlayerLookup(playerId) {
  try {
    const res = await fetch('/kingshot-player?id=' + encodeURIComponent(playerId), { headers: stateHeaders({}) });
    const data = await res.json();
    if (data.status === 'success' && data.data) return data.data;
    if (data && data.meta && data.meta.errorKey) console.warn('[ks] errorKey:', data.meta.errorKey);
    if (_ksIsOutage(data)) { _ksNetIsDown = true; return { _outage: (data.meta && data.meta.errorKey) || 'UNKNOWN' }; }
  } catch(e) { _ksNetIsDown = true; return { _outage: 'NETWORK' }; }
  return null; // genuine not-found
}
// ════════════════════════════════════════════════════════
// KINGSHOT.NET OUTAGE BYPASS
// ════════════════════════════════════════════════════════
let _ksNetIsDown = false;

// ════════════════════════════════════════════════════════
// ENTER APP — show/hide tabs by role
// ════════════════════════════════════════════════════════
function enterApp(role) {
  AUTH.role = role;
  document.getElementById('page-landing').style.display = 'none';
  document.getElementById('mainNav').style.display = '';
  if(typeof syncFirstPull==='function') syncFirstPull();

  // Tab visibility by role
  const isMemberOnly = role === 'member';
  const isRally = role === 'rallyleader';
  const isR4 = isR4R5();
  const isAdm = isAdmin();

  // Coordinator tabs (Rally Leaders, Team Setup, Battle Strategy)
  ['coordinator','setup','strategy'].forEach(id => {
    const tab = document.querySelector('.nav > .tab[onclick*="' + id + '"]');
    if(tab) tab.style.display = (isRally || isR4 || isAdm) ? '' : 'none';
  });

// Minister Spots — Members, Rally Leaders, R4/R5, and Admin (same experience as Members)
  const msTab = document.querySelector('.nav > .tab[onclick*="minister"]');
  if(msTab) msTab.style.display = (isMemberOnly || isRally || isR4 || isAdm) ? '' : 'none';

  // Attendance (Swordland + Tri Alliance) — rally leaders view, R4/R5 and admin edit
  const atTab = document.getElementById('tabAttendance');
  if(atTab) atTab.style.display = (isRally || isR4 || isAdm) ? '' : 'none';
  // Enemy Scout + Admin — admin only
  ['tabScout','tabAdmin','navSepAdmin'].forEach(id => { const el = document.getElementById(id); if(el) el.style.display = isAdm ? '' : 'none'; });
  const kdTab = document.getElementById('tabKingdom');
  if(kdTab) kdTab.style.display = '';
  const lkTab = document.getElementById('tabLookup');
  if(lkTab) lkTab.style.display = (isRally || isR4 || isAdm) ? '' : 'none';

  // Show user bar
  const stored = verifiedPlayer || (() => { try { const s = sessionStorage.getItem('verifiedPlayer'); return s ? JSON.parse(s) : null; } catch(e) { return null; } })();
  showUserBar(stored, role);

  // Default page by role
showPageDirect('home');
}

function showPage(p) { showPageDirect(p); }

// Pages that only admin may open, whatever the tab state says.
const ADMIN_ONLY_PAGES = ['admin','scout'];

function showPageDirect(p) {
  if (p === 'roster') p = 'admin';
  if (p === 'swordland' || p === 'trialliance') { ATT_TYPE = p === 'swordland' ? 'sw' : 'ta'; p = 'attendance'; }
  if (p === 'lookup' && !isRallyLeader()) { if (typeof toast === 'function') toast('Lookup is for leaders.'); return; }
  if (ADMIN_ONLY_PAGES.indexOf(p) >= 0 && !isAdmin()) {
    if (typeof toast === 'function') toast('That section is admin-only.');
    return;
  }
  document.querySelectorAll('.page').forEach(e => e.classList.remove('active'));
  const pg = document.getElementById('page-' + p);
  if (pg) pg.classList.add('active');
  document.querySelectorAll('.nav > .tab').forEach(e => e.classList.remove('active'));
  const activeTab = document.querySelector('.nav > .tab[onclick*="' + p + '"]');
  if (activeTab) activeTab.classList.add('active');
  if (p === 'strategy')    { if (typeof renderBattleStrategy==='function') renderBattleStrategy(); bsTickClock(); }
  if (p === 'setup')       { if (typeof renderSetup==='function') renderSetup(); }
  if (p === 'coordinator') { if (typeof renderLeaderTable==='function') renderLeaderTable(); }
  if (p === 'minister')    { if (typeof msInit==='function') { msInit(); msRenderStepTabs(); msInitResultsTab(); } }
  if (p === 'attendance')  { attType(ATT_TYPE); }
  if (p === 'scout')       { sc2Init(); }
  if (p === 'lookup')      { lkWire(); lkInit(); }
  if (p === 'kingdom')     { kdInit(); }
  if (p === 'admin')       { if (typeof adminRefreshPasswordDisplay === 'function') adminRefreshPasswordDisplay(); admTab(ADM_TAB); }
}

// Attendance page: one page, Swordland or Tri Alliance.
var ATT_TYPE = 'sw';
function attType(t){
  ATT_TYPE = t === 'ta' ? 'ta' : 'sw';
  document.querySelectorAll('#attTypeTabs .bstatSubtab').forEach(function(x){ x.classList.toggle('active', x.getAttribute('data-p') === ATT_TYPE); });
  ['sw','ta'].forEach(function(k){ var s = document.getElementById('attSec-' + k); if (s) s.classList.toggle('on', k === ATT_TYPE); });
  renderAttendance(ATT_TYPE);
}
// Admin page: Roster and roles / Gift codes / Data reset.
var ADM_TAB = 'roster';
function admTab(t){
  ADM_TAB = t;
  document.querySelectorAll('#admTabs .bstatSubtab').forEach(function(x){ x.classList.toggle('active', x.getAttribute('data-p') === t); });
  document.querySelectorAll('#page-admin .v2Pane').forEach(function(x){ x.classList.toggle('on', x.id === 'admPane-' + t); });
  if (t === 'roster') rsInit();
  if (t === 'gifts' && typeof adminLoadGiftLog === 'function') adminLoadGiftLog();
}

// ════════════════════════════════════════════════════════
// SESSION RESTORE
// ════════════════════════════════════════════════════════

// ── Logout ──
function showUserBar(player, role) {
  const bar = document.getElementById('userBar');
  if (!bar) return;
  bar.style.display = 'flex';
  if (player) {
    const av = document.getElementById('userBarAvatar');
    if (av && player.avatar) { av.src = player.avatar; av.style.display = 'block'; }
    const nm = document.getElementById('userBarName');
    if (nm) nm.textContent = player.name || '';
    const pid = document.getElementById('userBarPlayerId');
    if (pid && player.id) pid.textContent = 'ID: ' + player.id;
    const kg = document.getElementById('userBarKingdom');
    if (kg) kg.textContent = 'Kingdom ' + (player.kingdom || '1057');
  }
  const nmN = document.getElementById('navMeN'), nmR = document.getElementById('navMeR'), nmA = document.getElementById('navAv');
  const roleTxt = { admin: 'ADMIN', r4r5: 'R4/R5', rallyleader: 'RALLY LEADER', member: 'MEMBER' }[role] || 'MEMBER';
  if (nmN) nmN.textContent = (player && player.name) || '';
  if (nmR) nmR.textContent = (player && (player.alliance || player.tag) ? '[' + (player.alliance || player.tag) + '] · ' : '') + roleTxt;
  if (nmA) { if (player && player.avatar) { nmA.innerHTML = ''; const im = document.createElement('img'); im.src = player.avatar; im.alt = ''; nmA.appendChild(im); } else nmA.textContent = ((player && player.name) || '?').charAt(0).toUpperCase(); }
  const rl = document.getElementById('userBarRole');
  if (rl) {
    if (role === 'admin') { rl.textContent = '⚙️ Admin'; rl.style.background = 'rgba(255,200,0,.15)'; rl.style.color = 'var(--gold)'; }
    else if (role === 'r4r5') { rl.textContent = '🛡 R4/R5'; rl.style.background = 'rgba(201,165,92,.15)'; rl.style.color = 'var(--accent2)'; }
    else if (role === 'rallyleader') { rl.textContent = '⚔️ Rally Leader'; rl.style.background = 'rgba(201,165,92,.15)'; rl.style.color = 'var(--accent2)'; }
    else { rl.textContent = '👤 Member'; rl.style.background = 'rgba(46,204,113,.1)'; rl.style.color = 'var(--green)'; }
  }
}

function logOut() {
  if(!confirm('Sign out of Kingdom 1057?')) return;
  try { sessionStorage.clear(); } catch(e) {}
  authSaveToken(null);
  lsClear('role');
  lsClear('alliance');
  AUTH.role = null;
  AUTH.alliance = null;
  AUTH.pid = null;
  verifiedPlayer = null;
  MS._submittedEntry = null;
  MS._unlockedStep = 1;
  document.getElementById('userBar').style.display = 'none';
  document.getElementById('mainNav').style.display = 'none';
  document.querySelectorAll('.page').forEach(p => p.classList.remove('active'));
  const lp = document.getElementById('page-landing');
  if(lp) { lp.style.display = 'flex'; }
  lg2Reset();
}
async function initApp() {
  authLoadToken();
  lg2InitKeypad();
  if (AUTH.token) {
    try {
      const res = await fetch('/whoami', { headers: stateHeaders({}) });
      const d = await res.json();
      if (res.ok && d.ok) { lg2Apply(d.role, d.pid, d.player); enterApp(d.role); return; }
    } catch (e) {}
    authSaveToken(null);
  }
  const lp = document.getElementById('page-landing');
  const mn = document.getElementById('mainNav');
  if (lp) lp.style.display = 'flex';
  if (mn) mn.style.display = 'none';
  const saved = lsGet('player');
  const inp = document.getElementById('lg2Pid');
  if (inp && saved && saved.id) inp.value = saved.id;
  lg2Show('lg2Id', false);
}

// ════════════════════════════════════════════════════════
// ADMIN PANEL
// ════════════════════════════════════════════════════════
function adminRefreshPasswordDisplay() {
  [
    ['currentRallyPw', 'rallyleader'],
    ['currentR4R5Pw', 'r4r5'],
    ['currentAdminPw', 'admin']
  ].forEach(([id, type]) => {
    const el = document.getElementById(id);
    if (el) el.textContent = getPassword(type);
  });
}

// bsRenderResults — called when rally duration dropdown changes
function bsRenderResults() {
  if (typeof renderBattleStrategy === 'function') renderBattleStrategy();
  if (BS_CALC && BS_CALC.offsetSec !== null && BS_CALC.selectedTeamId !== null) {
    bsCalcTeam(BS_CALC.selectedTeamId, BS_CALC.offsetSec, false);
  }
}

async function adminRedeemNow() {
  const statusEl = document.getElementById('giftRedeemStatus');
  const btn = document.getElementById('adminRedeemBtn');
  if (btn && btn.disabled) return; // guard against double-fire
  if (btn) { btn.disabled = true; btn.style.opacity = '0.5'; btn.textContent = '⏳ Running…'; }
  if (statusEl) statusEl.textContent = '⏳ Redeeming… this may take a minute.';
  try {
    const res = await fetch('/admin-redeem', {
      method: 'POST',
      headers: stateHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({})
    });
    const data = await res.json();
    if (statusEl) statusEl.textContent = data.message || 'Done.';
    adminLoadGiftLog();
  } catch(e) {
    if (statusEl) statusEl.textContent = '⚠ Error: ' + e.message;
  }
  if (btn) { btn.disabled = false; btn.style.opacity = '1'; btn.textContent = '🎁 Redeem Now for All Members'; }
}

async function adminLoadGiftLog() {
  const logEl = document.getElementById('giftRedeemLog');
  if (!logEl) return;
  try {
    const res = await fetch('/gift-log', { headers: stateHeaders() });
    const data = await res.json();
    if (!data.log || !data.log.length) {
      logEl.innerHTML = '<div style="color:var(--text3)">No redemptions yet.</div>';
      return;
    }
    logEl.innerHTML = data.log.slice().reverse().map(entry => {
      const results = entry.results || [];
      const okN   = (entry.ok  != null) ? entry.ok  : results.filter(r => r.ok).length;
      const skipN = (entry.skip!= null) ? entry.skip: results.filter(r => !r.ok && (r.err||'').includes("already")).length;
      const failN = (entry.fail!= null) ? entry.fail: results.filter(r => !r.ok && !(r.err||'').includes("already")).length;
      const codes = entry.codes ? entry.codes.join(", ") : (entry.code || "—");
      const when = new Date(entry.time).toLocaleString(undefined,{month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"});
      const src = entry.source === "runner" ? '<span style="color:var(--accent2);font-size:10px">⚙ auto</span> ' : "";
      const detail = results.length
        ? '<div style="margin-top:4px;padding-left:8px;color:var(--text2);font-size:11px">' +
            results.map(r => (r.name||r.id) + " · " + (r.code||"") + " → " +
              (r.ok ? '<span style="color:var(--green)">✓</span>'
                    : '<span style="color:'+(((r.err||'').includes("already"))?'var(--text3)':'var(--enemy)')+'">'+(r.err||"fail")+'</span>')
            ).join("<br>") + '</div>'
        : "";
      return '<div style="border-bottom:1px solid var(--border);padding:8px 0">' +
        '<div style="font-size:12px">' + src +
          '<span style="color:var(--text3)">' + when + '</span> · ' +
          '<strong>' + codes + '</strong> · ' +
          '<span style="color:var(--green)">' + okN + ' ✓</span>' +
          (skipN ? ' <span style="color:var(--text3)">' + skipN + ' already</span>' : '') +
          (failN ? ' <span style="color:var(--enemy)">' + failN + ' ✗</span>' : '') +
        '</div>' + detail +
      '</div>';
    }).join('');
  } catch(e) {
    logEl.innerHTML = '<div style="color:var(--enemy)">Could not load log.</div>';
  }
}

async function adminChangePassword(type) {
  const inputId = { rallyleader:'newRallyPw', r4r5:'newR4R5Pw', admin:'newAdminPw' }[type];
  const displayId = { rallyleader:'currentRallyPw', r4r5:'currentR4R5Pw', admin:'currentAdminPw' }[type];
  const newPw = document.getElementById(inputId).value.trim();
  if (!newPw) { toast('Enter a password first.'); return; }
  const res = await fetch('/state', { cache: 'no-store', headers: stateHeaders() });
  const data = res.ok ? await res.json() : {};
  data['pw_' + type] = newPw;
  await fetch('/state', { method: 'PUT', headers: stateHeaders({ 'Content-Type': 'application/json' }), body: JSON.stringify(data) });
  loadedPasswords[type] = newPw;
  document.getElementById(inputId).value = '';
  const el = document.getElementById(displayId);
  if (el) el.textContent = newPw;
  toast('Password updated.');
}

async function adminLoadMembers() {
  const el = document.getElementById('adminMemberList');
  if (!el) return;
  try {
    const res = await fetch('/player-list', { headers: stateHeaders({}) });
    const data = await res.json();
    window._adminPlayers = Object.values(data.players || {});
    adminRenderMembers();
  } catch(e) { el.innerHTML = '<div style="color:var(--enemy)">Error loading members.</div>'; }
}
function _escHtml(s) { return String(s == null ? '' : s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function adminRenderMembers() {
  const el = document.getElementById('adminMemberList');
  if (!el) return;
  let players = window._adminPlayers || [];
  const cntEl = document.getElementById('adminMemberCount');
  if (cntEl) cntEl.textContent = '(' + players.length + ')';
  const q = (document.getElementById('adminMemberSearch') || {value:''}).value.trim().toLowerCase();
  if (q) players = players.filter(p => String(p.name||'').toLowerCase().indexOf(q) >= 0 || String(p.id||'').indexOf(q) >= 0);
  if (!players.length) { el.innerHTML = '<div style="color:var(--text3)">' + (q ? 'No members match "' + _escHtml(q) + '".' : 'No registered players yet.') + '</div>'; return; }
  const byAlliance = {};
  players.forEach(p => { const a = p.alliance || 'Unknown'; (byAlliance[a] = byAlliance[a] || []).push(p); });
  const roleLabels = { admin:'⚙️ Admin', r4r5:'🛡 R4/R5', rallyleader:'⚔️ Rally Leader', member:'👤 Member' };
  const mobile = window.innerWidth <= 900;
  let html = '';
  Object.keys(byAlliance).sort().forEach(alliance => {
    html += '<div style="margin-bottom:16px">';
    html += '<div class="sec-title" style="margin-bottom:8px">' + _escHtml(alliance) + ' <span style="color:var(--text3);font-weight:400">(' + byAlliance[alliance].length + ')</span></div>';
    if (mobile) {
      html += byAlliance[alliance].map(p => {
        const opts = ALLIANCES.map(a => '<option value="' + a + '"' + (a === p.alliance ? ' selected' : '') + '>' + a + '</option>').join('');
        return '<div style="display:flex;align-items:center;gap:8px;background:var(--bg3);border:1px solid var(--border);border-radius:7px;padding:8px 10px;margin-bottom:6px">' +
          '<div style="flex:1;min-width:0"><div style="font-weight:600;font-size:13px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">' + _escHtml(p.name) + '</div>' +
          '<div class="mono" style="font-size:11px;color:var(--text3)">' + _escHtml(p.id) + ' · ' + (roleLabels[p.role] || '👤 Member') + '</div></div>' +
          '<select onchange="adminChangeAlliance(&quot;' + _escHtml(p.id) + '&quot;,this.value)" style="width:72px;font-size:12px">' + opts + '</select>' +
          '<button class="btn btn-danger btn-sm" style="padding:6px 10px" onclick="adminRemovePlayer(&quot;' + _escHtml(p.id) + '&quot;)">✕</button></div>';
      }).join('');
    } else {
      html += '<table style="min-width:500px"><thead><tr><th>IGN</th><th>Player ID</th><th>Role</th><th>Alliance</th><th></th></tr></thead><tbody>';
      html += byAlliance[alliance].map(p => {
        const opts = ALLIANCES.map(a => '<option value="' + a + '"' + (a === p.alliance ? ' selected' : '') + '>' + a + '</option>').join('');
        return '<tr>' +
          '<td><strong>' + _escHtml(p.name) + '</strong></td>' +
          '<td class="mono" style="color:var(--text3)">' + _escHtml(p.id) + '</td>' +
          '<td>' + (roleLabels[p.role] || '👤 Member') + '</td>' +
          '<td><select onchange="adminChangeAlliance(&quot;' + _escHtml(p.id) + '&quot;,this.value)" style="width:80px">' + opts + '</select></td>' +
          '<td><button class="btn btn-danger btn-sm" onclick="adminRemovePlayer(&quot;' + _escHtml(p.id) + '&quot;)">✕</button></td>' +
          '</tr>';
      }).join('');
      html += '</tbody></table>';
    }
    html += '</div>';
  });
  el.innerHTML = mobile ? html : '<div style="overflow-x:auto">' + html + '</div>';
}

async function adminChangeAlliance(playerId, newAlliance) {
  try {
    await fetch('/update-player', { method: 'POST', headers: stateHeaders({ 'Content-Type': 'application/json' }), body: JSON.stringify({ id: playerId, alliance: newAlliance }) });
    toast('Alliance updated.');
  } catch(e) { toast('Error updating alliance.'); }
}

function msSetMyAlliance(){
  const sel = document.getElementById('msMyAllianceSelect');
  if(!sel || !sel.value){ toast('Pick an alliance first.'); return; }
  const a = sel.value;
  if(typeof AUTH!=='undefined') AUTH.alliance = a;
  lsSet('alliance', a);
  // Fill the alliance field
  const msA=document.getElementById('msAlliance'); if(msA) msA.value=a;
  // Also fill the in-game name from the verified player (so validation passes)
  const vp = verifiedPlayer || (()=>{ try{ const s=sessionStorage.getItem('verifiedPlayer'); return s?JSON.parse(s):null; }catch(e){ return null; } })();
  const msN=document.getElementById('msIGN');
  if(msN && !msN.value && vp && vp.name) msN.value = vp.name;
  toast('Alliance set to '+a+(msN&&msN.value?' · name '+msN.value:'')+' — you can now submit.');
  if(typeof msInit==='function') msInit();
}

async function adminRemovePlayer(playerId) {
  var _p = (window._adminPlayers || []).find(function(x){ return String(x.id) === String(playerId); });
  if (!confirm('Remove ' + (_p ? _p.name + ' (' + playerId + ')' : 'this player') + '? They will need to re-register.')) return;
  try {
    await fetch('/remove-player', { method: 'POST', headers: stateHeaders({ 'Content-Type': 'application/json' }), body: JSON.stringify({ id: playerId }) });
    toast('Player removed.');
    adminLoadMembers();
  } catch(e) { toast('Error removing player.'); }
}

async function adminReset(what) {
  var labels = { ministers:'minister submissions', leaders:'rally leaders', teams:'teams', attendance:'attendance data', all:'EVERYTHING' };
  var nSubs = (MS.submissions||[]).length, nLead = (S.leaders||[]).length, nTeams = (S.teams||[]).length;
  var detail;
  if (what === 'ministers') detail = nSubs + ' submission' + (nSubs===1?'':'s');
  else if (what === 'leaders') detail = nLead + ' leader' + (nLead===1?'':'s');
  else if (what === 'teams') detail = nTeams + ' team' + (nTeams===1?'':'s');
  else if (what === 'attendance') detail = 'all Swordland + Tri Alliance events';
  else detail = nSubs + ' submissions, ' + nLead + ' leaders, ' + nTeams + ' teams and all attendance';
  if (what === 'all') {
    var typed = prompt('⚠️ This wipes ' + detail + '.\\n\\nType RESET to confirm.');
    if (typed !== 'RESET') { toast('Reset cancelled.'); return; }
  } else {
    if (!confirm('Reset ' + labels[what] + '? This deletes ' + detail + '.')) return;
  }
  // Snapshot for one-shot undo (kept in memory for 10 seconds)
  window._adminResetSnapshot = { what: what,
    ms: JSON.parse(JSON.stringify({ subs: MS.submissions||[], byPlayer: MS.submissionsByPlayer||{}, alloc: MS._lastAllocation||null })),
    leaders: JSON.parse(JSON.stringify(S.leaders||[])),
    teams: JSON.parse(JSON.stringify(S.teams||[])),
    att: JSON.parse(JSON.stringify(ATT)) };
  if (what === 'ministers' || what === 'all') { MS.submissions = []; MS.submissionsByPlayer = {}; MS._lastAllocation = null; }
  if (what === 'leaders' || what === 'all') { S.leaders = []; if (typeof renderLeaderTable==='function') renderLeaderTable(); }
  if (what === 'teams' || what === 'all') { S.teams = []; if (typeof renderSetup==='function') renderSetup(); if (typeof renderBattleStrategy==='function') renderBattleStrategy(); }
  if (what === 'attendance' || what === 'all') { ATT.sw = { members:[], events:[] }; ATT.ta = { members:[], events:[] }; }
  syncQueuePush();
  toast('Reset complete.');
  adminShowUndo();
}
function adminShowUndo() {
  var el = document.getElementById('adminResetUndo'); if (!el) return;
  var secs = 10;
  el.innerHTML = '<button class="btn btn-ghost btn-sm" style="border-color:var(--gold);color:var(--gold)" onclick="adminUndoReset()">↩ Undo (' + secs + 's)</button>';
  clearInterval(window._adminUndoTimer);
  window._adminUndoTimer = setInterval(function() {
    secs--;
    var b = el.querySelector('button');
    if (secs <= 0) { clearInterval(window._adminUndoTimer); el.innerHTML = ''; window._adminResetSnapshot = null; return; }
    if (b) b.textContent = '↩ Undo (' + secs + 's)';
  }, 1000);
}
function adminUndoReset() {
  var s = window._adminResetSnapshot; if (!s) { toast('Nothing to undo.'); return; }
  var w = s.what;
  if (w === 'ministers' || w === 'all') { MS.submissions = s.ms.subs; MS.submissionsByPlayer = s.ms.byPlayer; MS._lastAllocation = s.ms.alloc; }
  if (w === 'leaders' || w === 'all') { S.leaders = s.leaders; if (typeof renderLeaderTable==='function') renderLeaderTable(); }
  if (w === 'teams' || w === 'all') { S.teams = s.teams; if (typeof renderSetup==='function') renderSetup(); if (typeof renderBattleStrategy==='function') renderBattleStrategy(); }
  if (w === 'attendance' || w === 'all') { ATT.sw = s.att.sw; ATT.ta = s.att.ta; }
  window._adminResetSnapshot = null;
  clearInterval(window._adminUndoTimer);
  var el = document.getElementById('adminResetUndo'); if (el) el.innerHTML = '';
  syncQueuePush();
  toast('Reset undone ✓');
}
function adminTogglePw(id) {
  var i = document.getElementById(id); if (!i) return;
  i.type = i.type === 'password' ? 'text' : 'password';
}

// ════════════════════════════════════════════════════════
// ════════════ ATTENDANCE DATA ════════════
const ATT = {
  sw: { events: [] },
  ta: { events: [] }
};
// Event structure:
// { id, name, date, alliance, signedUp: [{id,name}], showedUp: [{id,name}] }

// ════════════ SUB-TABS (register / summary) ════════════
function attSwitchTab(prefix, tab) {
  ['register','summary'].forEach(t => {
    const panel = document.getElementById(prefix + 'Panel-' + t);
    const btn = document.getElementById(prefix + 'Tab-' + t);
    if (panel) panel.style.display = t === tab ? '' : 'none';
    if (btn) btn.className = 'attPill' + (t === tab ? ' on' : '');
  });
  if (tab === 'summary') renderAttSummary(prefix);
  if (tab === 'register') renderAttEventList(prefix);
}

function renderAttendance(prefix) {
  attSwitchTab(prefix, 'register');
}

// ════════════ CREATE EVENT ════════════
function attAddEvent(prefix) {
  const nameEl = document.getElementById(prefix + 'EventName');
  const dateEl = document.getElementById(prefix + 'EventDate');
  const name = nameEl ? nameEl.value.trim() : '';
  const date = dateEl ? dateEl.value : '';
  if (!name) { toast('Enter an event name.'); return; }
  const alliance = (typeof AUTH !== 'undefined' && AUTH.alliance) ? AUTH.alliance : 'ALL';
  ATT[prefix].events.push({
    id: uid(), name, alliance,
    date: date || new Date().toLocaleDateString('en-GB'),
    signedUp: [], showedUp: []
  });
  nameEl.value = '';
  if (dateEl) dateEl.value = '';
  renderAttEventList(prefix);
  syncQueuePush();
  toast('Event created.');
}

function attRemoveEvent(prefix, eventId) {
  if (!confirm('Delete this event?')) return;
  ATT[prefix].events = ATT[prefix].events.filter(e => e.id !== eventId);
  renderAttEventList(prefix);
  syncQueuePush();
}

// ════════════ EVENT LIST ════════════
function renderAttEventList(prefix) {
  const el = document.getElementById(prefix + 'EventList');
  if (!el) return;
  const store = ATT[prefix];
  const userAlliance = (typeof AUTH !== 'undefined') ? AUTH.alliance : null;
  const isAdminOrR4 = typeof isR4R5 === 'function' ? isR4R5() : false;
  const isAdm = typeof isAdmin === 'function' ? isAdmin() : false;

  // Filter events by alliance (non-admins only see own alliance)
  const events = isAdm ? store.events :
    store.events.filter(e => !e.alliance || e.alliance === 'ALL' || e.alliance === userAlliance);

  if (!events.length) {
    el.innerHTML = '<div style="color:var(--text3);font-size:13px;padding:12px 0">No events yet. Create one above.</div>';
    return;
  }

  el.innerHTML = events.map(evt => {
    const signedCount = (evt.signedUp||[]).length;
    const showedCount = (evt.showedUp||[]).length;
    const canEdit = isAdm || isAdminOrR4;
    const delBtn = canEdit ? '<button class="btn btn-danger btn-sm" onclick="attRemoveEvent(\\'' + prefix + '\\',\\'' + evt.id + '\\')">Delete</button>' : '';

    return '<div class="card" style="margin-bottom:12px">' +
      '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:12px">' +
      '<div><div class="card-title" style="margin:0">' + evt.name + '</div>' +
      '<div style="font-size:12px;color:var(--text3);margin-top:2px">' + evt.date +
      (evt.alliance ? ' · ' + evt.alliance : '') +
      ' · <span style="color:var(--accent2)">' + signedCount + ' signed up</span>' +
      ' · <span style="color:var(--green)">' + showedCount + ' showed up</span></div></div>' +
      delBtn + '</div>' +
      attRenderEventTabs(prefix, evt, canEdit) +
      '</div>';
  }).join('');
}

function attRenderEventTabs(prefix, evt, canEdit) {
  const tabId = prefix + '_' + evt.id;
  return '<div>' +
    '<div style="display:flex;gap:6px;margin-bottom:10px">' +
    '<button class="btn btn-sm" id="etab-su-' + tabId + '" onclick="attShowEventTab(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'signedUp\\')" ' +
    'style="background:rgba(201,165,92,.2);color:var(--accent2);border:1px solid var(--accent)">Signed up (' + (evt.signedUp||[]).length + ')</button>' +
    '<button class="btn btn-ghost btn-sm" id="etab-sh-' + tabId + '" onclick="attShowEventTab(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'showedUp\\')">Showed up (' + (evt.showedUp||[]).length + ')</button>' +
    '</div>' +
    '<div id="epanel-su-' + tabId + '">' + attRenderEventPanel(prefix, evt, 'signedUp', canEdit) + '</div>' +
    '<div id="epanel-sh-' + tabId + '" style="display:none">' + attRenderEventPanel(prefix, evt, 'showedUp', canEdit) + '</div>' +
    '</div>';
}

function attShowEventTab(prefix, eventId, panel) {
  const tabId = prefix + '_' + eventId;
  ['signedUp','showedUp'].forEach(p => {
    const pEl = document.getElementById('epanel-' + (p==='signedUp'?'su':'sh') + '-' + tabId);
    const tEl = document.getElementById('etab-' + (p==='signedUp'?'su':'sh') + '-' + tabId);
    if (pEl) pEl.style.display = p === panel ? 'block' : 'none';
    if (tEl) {
      tEl.className = p === panel ? 'btn btn-sm' : 'btn btn-ghost btn-sm';
      tEl.style.background = p === panel ? 'rgba(201,165,92,.2)' : '';
      tEl.style.color = p === panel ? 'var(--accent2)' : '';
      tEl.style.border = p === panel ? '1px solid var(--accent)' : '';
    }
  });
}

function attRenderEventPanel(prefix, evt, field, canEdit) {
  const list = (evt[field]||[]);
  const label = field === 'signedUp' ? 'Legion Combatants (Join/Voted names)' : 'Battlefield Details (Ally tab names)';
  const hint = field === 'signedUp'
    ? 'Upload a screenshot of Legion Combatants — names with Join or Voted will be extracted.'
    : 'Upload a screenshot of Battlefield Details — switch to the Ally tab first, then screenshot.';

  let html = '';
  // Name list
  if (list.length) {
    html += '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:8px;margin-bottom:10px;max-height:180px;overflow-y:auto">';
    html += list.map((m,i) =>
      '<div style="display:flex;align-items:center;justify-content:space-between;padding:4px 6px;border-bottom:1px solid var(--border)">' +
      '<span>' + m.name + '</span>' +
      (canEdit ? '<button class="btn btn-danger btn-sm" style="padding:2px 6px" onclick="attRemoveName(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'' + field + '\\',' + i + ')">✕</button>' : '') +
      '</div>'
    ).join('');
    html += '</div>';
  } else {
    html += '<div style="color:var(--text3);font-size:12px;margin-bottom:10px">No names yet.</div>';
  }

  if (canEdit) {
    // Guide for Signed Up tab
    if (field === 'signedUp') {
            html += '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:12px 14px;margin-bottom:10px;font-size:12px">';
      html += '<div style="font-weight:600;color:var(--text);margin-bottom:10px">📸 How to scan signed-up players</div>';
      html += '<div style="display:flex;gap:14px;align-items:flex-start;flex-wrap:wrap">';
      html += '<img src="data:image/jpeg;base64,/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAYEBQYFBAYGBQYHBwYIChAKCgkJChQODwwQFxQYGBcUFhYaHSUfGhsjHBYWICwgIyYnKSopGR8tMC0oMCUoKSj/2wBDAQcHBwoIChMKChMoGhYaKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCj/wAARCAGyARgDASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDp/DvhnSJNKgn1C0N1PKu8sZCAuegAFasfhjw+Sduk9PSVqfoR/wCJHZf9cVptxcSzeK7ewlvZ7XT1uBA3ky+XgY659SccmvMdWblrJ7ndGlFrboH/AAjegKxDaSQfeVqD4d8P/wDQL/8AIzUumX8surXdot1LdWYedY2lfecJnawPrx261o4qXUmtpMp04rdGfH4b8OlgH0zavqJWP9afL4Z8NIcR6dvPr5jAfzq7iil7Wfdi9nHsZv8Awjvh/tpY/wC/zUo8PaB30v8A8jNWjRR7WfcOSPYzj4d8P/8AQLH/AH+ageHtA/6Bf/kZq0RSgUvaz7h7OPYzT4b8PZ50oHPrM1J/wjvh/PGlD/v81W4YxFBpsu+U+dpwuJS7Fhu3EEj047CrwsNRXTlvTZb432ERJIDKFc4UlcY7jvxWrVW7SbZH7u12jI/4R/QMY/sz/wAjNTf+Ee0DH/IL/wDIzVrnSrt9Sso5/ssls139mnW3vPmDbGO0kLwRgEiq1nb339kR3MkMZcRPP5DXA894lJG8LjkdOeM1XJWte7FenexTHh/Qe2mH/v8ANQNB0HOP7NP/AH/atO+trqyt5biYWjJEqSSJFcB5ERzgOVwOP/r1UEaPp+szSG5W8szHJEVkAjKM4UfKOp4bOalKrezdh+5a6RX/ALC0H/oGH/v+1H9gaCf+YYf+/wC1aFulutpPf3sVzcobr7Hb2sEvl7mC7mZm/P8AL3qKzSS6vbz7HEbeyjkjjRtRnCHe4HyZGcnPSny1LJpivC+xV/sDQv8AoGn/AL/tSHw9oOMnTD/3/ati30+/mX/VWsMhleBY5roK7SL1UDBz0J+nNNi02W7v7WC4aIW08FwVlt7rKCVAOGYYwVOeOnX0pqFZvqDlTRjjw7oDddL/APIzUh8N+Hc/8ghf+/rVqR2t4s1vbu9id9usy3P2kGKUcDKkDJOfbuKdcWF1a22oXV7c2Vr9ikRDDJOuGyMklscZBG0d+c0lGv5/eF6Zlf8ACOeHu2kr/wB/WpG8OeHun9kr/wB/WrYNlexrBJ5drKk0qwAxXGQjt03cdPcZpU068l1G0tmktI0uJ2gM0VwsnlugJZMY+/gHA/Op9lVfQrnpmKfDPhw/8wdP+/jUn/CL+Gz/AMwaP/v4a2PsN/Hp11dsbGa3t9+ZkuRiTb97bxgEY6HHNRIdyKw6EA1E4zh8RUWn8Jm/8Ix4b/6A0f8A38NJ/wAIv4b/AOgNH/38atWio5mWZY8M+HB/zB4/+/jU4eG/Dw/5hCf9/WrRoo5mLlRnf8I34eP/ADCl/wC/rU0+GfDn/QIT/v41alFNTktmLki+hljw14dB40lR/wBtWpf+Ea8PYz/ZKkf9dWq+FtjeQDUFZ7Zz5YVT0c9CQOSP5dasX+nW2mWbNeyy3EsjeXa4+Uoeo56Z9Sa0UpvXmIaitLHLeIPDekJpc8thaG1niUuGWQkHHYg0Vp6xu/sO834LeQ2SOmcUV1YarNxd2ZVYJPQXQedDsf8AritJrGkLqN0Z0ltxvYPJFcRllLDGRjBDKcdK2/DWh+Z4e05xPjdAjY29MitIaD/08f8Ajn/165nSnd6G0asUtGcloekrpJZ2nikcIyIkKEKu7qeQMAAnAHtWlW3/AGB/08f+Of8A16X+wf8Ap4/8c/8Ar0vYz7A6sW7tmHRW5/YP/Tx/45/9ej+wf+nj/wAc/wDr0vYT7B7WPcw6K3P7B/6eP/HP/r0n9g/9PH/jn/16PYz7B7WPcw6XNbn9g/8ATx/45/8AXo/sD/p4/wDHP/r0ewn2D2sO5zkrSPp9pbXOl6Vc/Z4Ps6ySSSglfcD86XVNT1Q2NoNtslzb+Sn2pJptm1XXkwjg8A568Zrof7A/6eP/ABz/AOvSjQcHP2j/AMd/+vWydZf0jP8AdGfd6lawfZzpI02a/k1E38otpHaM/u2VnckfKTkcVmtcX/2Yp5Fh9tW1ezjvsvujiY5xs6Ej1zXQ/wBgkZ/0nr/sf/XoGg/9PH/jn/16qU6z2VhJU1uzlpRqE1zfySJZAXlnFZuAz/IsfRgccn2qW8FyY7uK38nyrtI45C+dyhH3ZGODn3rpP7B/6eP/AB3/AOvR/YP/AE8f+Of/AF6hqs3dlJ01oYcUslvHcWxtrW9sbiQTNBcFl2SAY3Kw6ZwKjgeRFnjfTNLe2eaO4W2VpEWORPuuGGSx4Gciug/sH/p4/wDHP/r0f2D/ANPH/jn/ANehe2Ssv0Bum9TmpLjVpLuxupfsLy2t9Jej74DFwRt9gAevtRpL6hpdvBAsNhOsctxL87OoPnEllOB0Ga6X+wf+nj/xz/69H9g/9PH/AI5/9enev/VhfujLttW1GwgjtrOy06KzjhWCKCOSRTEAc5EmMnPp7VVurm8u31GS9sdOmF5JDKUMsgVHjAAPAyw4HHFb39g/9PH/AI5/9eg6AT/y8f8Ajn/16Oav/Vg/dGZfa7qt2EVrSwURzxXA/fyEbkIOAMcA46VmWLahamKRUsS0epyamAWcfM6lSnTphuv6V039gf8ATx/45/8AXpf7B/6eP/HP/r0c1f8AqwfujDsb64sdPu7Wx02wt0uC5P8ApErgF+pKkYY/lTIU8qGOPJOxQuT3wMVvf2B/08f+Of8A16P7A/6eP/HP/r1E41Z/EVGVOOxiUGtz+wf+nj/xz/69H9g/9PH/AI5/9eo9hPsV7WPcwqUVuf2D/wBPH/jn/wBej+wf+nj/AMc/+vR7CfYPax7mHRW5/YP/AE8f+Of/AF6P7A/6eP8Axz/69HsJ9g9rHuYMUj216l1HCk7KpUI5xtz/ABA9j6+1E97ezWs1tcrFdJP/ABPwIj7DuPTvmt3+wP8Ap4/8c/8Ar0f2Bj/l4/8AHP8A69UqdRdBOcGcnrK7NDu0yW2wMMnqeKK3Ne0LbomoMZ87YHP3fQUVvQhKKdzKpJN6Gv4V/wCRa0r/AK9o/wCVatZXhb/kWtL/AOvZP5VavnKhVB4PJrWTtqZpXdiz5qA4Lr+dHmx/31/Osqis/aM09mavmx/89F/OjzY/76/nWVRR7Rh7M1fNj/vr+dJ5sf8AfX86y6TFHtGHs0avmx/31/OjzY/76/nWUaO2aPaMPZo1vNj/AL6/nSebH/fX86ysd6XFHtGHs0anmx/31/OjzY/76/nWXSUe0YezRq+bH/fX86PNj/vr+dZWKMUe0YezRq+dH/fX86PNj/56L+dZJFNZ1V0U9XJA/Dmj2jD2aNjzY/76/nR5sf8AfX86yaKPaMPZo1vNj/vr+dL5sf8AfX86yaKPaMPZo1vNj/vr+dHmx/31/OsnHNGOT7Ue0YezRq+bH/fX86PNj/vr+dZI5oo9ow9mjW82P/nov50vmx/89F/OsnFJR7Rh7NGt50f/AD0X86XzY/76/nWRS0e0YezRrebH/fX86PNj/vr+dZNV7+5Wzs5rhlLCNd20cZOQAPzNHtA9nc3hKh/jX86dXAjX7yLS7fUJrezeCeaSFY1dw4KZznPHb9RXYaXP50SsM7GQOueoBGf6041FJ2CdJxVxniP/AJF/Uv8Ar2k/9BNFJ4l/5F7U/wDr2k/9BNFbIxGeFf8AkWtL/wCvaP8AlU9/99PpUPhf/kW9L/69k/lU9/8AfT6VnPYuG5VxS0UVgbCUUUUAFZniK4u7XSZZrGNpJUIJC/eC9yPpWnTJpUghkllYJGilmY9AB1NBNSHPBxTtfqt0ecSavqWv3FvZWTBptu4OvCqP77Ef5PQVv+L9VFlZ2lrb3+L/AO026ukb4kdSeeOuCKm0zWvDMNpdXthPaxReYPtDohUlj0yMZOecVb+36JNbw6sWtXQuEjufLy27OAAcZzTOLL8FPCqUqs3OT3b8trL+rs4678b3N7GkUcQthJLFIjwT5YJ52wq/HBPpXQaB4qn1PV4rWezihinSZonSXcSY32nIxUtrq3haZL24hksPKiIedvKAyc8N0556e9X9Dl0nULdLzSltnRGZVeOMAoTyw6ZGe9B6JrUUUCkSLRRRQAlV7j/j5tf95v8A0GrNVbn/AI+rT/eb/wBBoGWaKKKACjvS0UCObm1Z0+0LO5iMbESIwwQO2PY+vOfrWN4kn1O10a3aG5FkJZ93k+cIZGjC9Ax4B74rs7iwtbi4hnngSSaH7jEcilvLO2vVVLy3huEByFlQMAfxrko4aUKrqTm5dl2N5VYuKio2OD03xzm2WEAuweGFXnkAlcODliBxkEdqqWfjq807RIlnt47yZYw4lM+SQXIO/wBDx0rr9XufDenXUSaktjFdMo2b4QSFBwOccCl1CXwzp6fZr+PT4fNQSbWhGGGcA8D8q7DI5OfxbqF+1wY3hgtVa1dPKmw+HIzjI5B6H0q1a+NbuJHfUEsyrvchSJcFfL6KR79Ae9dB9q8NSaotgBYtqGAgTyhnjkKDjHHpWm2k6c6kPYWjbm3nMSnLevTrQFzho/Ht7HHd3M1tbSRnyFihWTBVnXOTxyPU+uBXb+H799U0e2vJYfIeVSWj3bsEEjr+FPOk6cQwNjancoQ5iXlR0HTpVqCGK3hWKCNI4kGFRFwB9BQJj6qapbG80+4t1YKZFwCegOQR/KrdFIE7anCDwxqTSpuMSxhmbm4JUbgB9zoOnUDJr0LSk8vEYOQkaoPfAA/pUFWtO/1rf7tFOKi9AqTclqR+Jf8AkXtT/wCvaT/0E0UviP8A5F/Uv+veT/0E0V1o5iPwt/yLWl/9eyfyqxf/AH0+lV/C3/It6X/17J/Krl5E0gDKMkdqzmroqGjKOaM0bW9D+VLg+h/KsDYSijB9D+VG0+h/KgYVDeGUWkxt40lm2HYjnCsfQn0qbafQ/lRg+h/KgDzCHwrrkN1NqIgh8wXUNyttLcBzJszkF8cDngVq6PomoRXVtHd26KsUk+osinMfmvwiZ745J+td1tJ7H8qUKemD+VO4XPMJ/Cuu3j3l01vbwykxOsDXAcSMj7toOPlXHaus8IadeWSalPqMUUE97dGfyYn3LGMAAZ9a6La3ofyo2n0P5UXC4lFLtb0P5UbT6H8qQCUUu0+h/Kk2n0P5UAFVrn/j6tP95v8A0GrOD6H8qQrkjK8jocUALRRg+h/Kl2t6H8qACkpdp9D+VG0+h/KgQlApdp9D+VJg+h/KgDkfHFjrOpNFaadZwS2EgH2hzKqSOAc7AT0HvVa50a81LTNamNqI7u5aOC3hkOPLjjIxyfU7jmu5weOD+VBViOQfypjucDb+GtUj1e2jeG3+xQ6i1/8AahJ87Aj7m3rXeZpcN6H8qTa3ofyoYBRS7T6H8qTB9D+VIBaKMN6H8qNreh/KgBKtaf8A6x/pVYKx7H8qvWURTLMME9qqC1Jm9Cv4l/5F7Uv+veT/ANBoo8Sf8i/qX/Xs/wD6DRXQjAj8Lf8AItaX/wBeyfyq5dXQtyqhDI7DIAOMD1Jqp4W/5FvS/wDr2T+VJrpZYpGjkWNxExV26KecE+wqZOyuOKu7E39oS/8APuP+/n/1qP7Ql/59x/38/wDrVwGleIpoE+zzubm7LxoXlukeHlWO4Oo4B2n5T7VesfFiXCRvJDFEZGgCqZecSZyR64xWfNI19mjsf7QlH/LsP+/n/wBaj+0ZP+fcf9/P/rVw9n4yFwXVbeAtmLy3MpCEOxXLEjgDH61EdSvZfBtlcC4n+0y3qxs8LAuymVgVUn24FHOx+zR3v9oS/wDPuP8Av5/9aj+0Jf8An3H/AH8/+tXCxa9f6XGkGoQmSUBpiZ5AJPKMgRQMDDPzk1YuPFi2108NxbbfId0uSH/1ZBOz67sfrS55B7NHZf2hLj/j3H/fz/61H9oy/wDPuP8Av5/9auNuPFM0d08B08AxQiSXMuCrGPfgDuO2a3tLuJruyjnuIo4jKodVR9w2kAjnA55o55C5Ean9oSf8+4/7+f8A1qP7Ql/59x/38/8ArVVozRzsORFn+0Jf+fcf9/P/AK1L/aMn/PuP+/n/ANaqtFHOw5EWv7Ql/wCfcf8Afz/61H9oS/8APuP+/n/1qq0tHOw5EWf7Rl/59x/38/8ArUn9oyf8+4/7+f8A1qrUUc7DkRZ/tCX/AJ9x/wB/P/rUn9oS/wDPsP8Av5/9aqhMK3ED3SF7VW/eqCRxjrx1x1xWxrNlpNnYh4rdDNMNsOxzknH3s56DrmtI3kr3Idk7WIrW684uHQxlRnrkY+tVY9atpF3RQ3sidmS1cg/Q4p+mA/OGO7CjJ9awtGhkvNT1PSEvPsVhFcNuEScsrN9zzCfkY8AAc4zjtWNSdSy9na77lKEbu5tR61bTRpJDHdNA0ghMxhKork42kn34rT7Vzq6h/aV3pEVnAttoEdwYoI9u1piisQ+P4VBXgHk9TXL2er65/b9xY6lqr2SzCc2jPFE8QVTwxIOeB61pCopq6d7afMTg0elUA1w3hfXr99F1y9uLxdQgtmf7FO8YjaYKhJO0dsjiuduPEniSCIpa6hHfS3FhFehliQG33OAyqOh4PANXcnkZ63RXksPibxJdaZOltcTvJa3bI83kxLK0Yj3cqTtyD6HvXovha/Gp+HdPvBM8/nQhjI6BCx6EkDgc07g42NaikooJFopKKAFpKKKAM3xJ/wAi/qf/AF7Sf+g0UeJP+Re1P/r2k/8AQaKpAM8Lf8i1pf8A17J/KrtzbC4wdwBAxyMgiqXhXnwzpX/Xsn8q1alq4J2Zk/2HAInjWK1WN+SojGCfXGOtRWXh2Gzsra2TyZPIQIsjqC2B74rWumZISyHBBqj9rmz979KhxSLU5MaNEgVSqw2gU8MPLGD3549akXSlRVRRAEU7goXgH1AxTftU39/9KPtU39/9KVoj5pDm0pXdXkEDsvKllyVPtxxSf2QjFi627F+Wyud2OmeOaT7VN/e/Sj7VN/e/SjliHNISTR0lmWWRbZpANu4pk49M46VKNPYABXiAHAAzxUf2qb+9+lH2qb+/+lHLEOZkwsHP/LSP9aT7A/8Az0j/AFqH7XN/f/Sj7XN/f/SjliHNIm+wv/z0j/Wj7A//AD0j/WoftU39/wDSj7XN/f8A0o5YhzMm+wSf89I/1pfsL/8APSP9ag+1Tf3v0pRdTf3/ANKOWIc0iX7C/wDz0j/Wj7C//PSP9ai+1Tf3/wBKT7VN/f8A0o5YhzSJTYORjzI/1qOPSth+VoxgYHJOB6D0FJ9qm/v/AKUfapv7/wClFkHMy/bQiCNhuDO2M46DFYup+HxcsjxzblSZp1tphmLe3VuMMD6HPHOKt/apv7/6Ufapv7/6UNRlHlewk5J3Q3TdIW18mSZleWEERIgKxwg9do9eeWOSarr4R0BZriVdKtg9wpWU4PzAnJ78ZPpVr7VN/e/Sj7VN/f8A0ohGMFyxVkDcm7tlKDwfo1tdW8tnZRQCGXziiDh22lRnPYAmp08KaFHa3NvFpVqkNzjzUC8Ng5H5Gp/tU3979KT7XN/f/Squha9yrN4Q0CWxhs30q2NvCxdEAIwT1Oc55xWza28Npbx29tGkUMahURBgKB2FUftU39/9KPtU39/9Kd0FmzTorM+1Tf3/ANKPtc3979KOZCsadFZn2ub+/wDpR9qm/v8A6Ucwcpp0VDauzwhnOSSeampiM3xJ/wAi9qf/AF7Sf+g0UeJf+Re1P/r2k/8AQTRTQDPCn/IsaV/17R/yrRmlWGGSWQ4SNSzHGeAMms7wp/yLOlf9e0f8qtav/wAgm9/64Sf+gmk9CZu0W0ZH/CX6PLHkNdsjDqLWQgj8qpSeIdLB/dvdke9pJ/hWz4ZcR+FdLY5wLWP+VPkuZXOQzAdgKy95pO/9fec9JYicFLmWq/lf/wAkYP8AwkWnet1/4Cyf4Uf8JFp3966/8BZP8KvDXLUXy2ZvlNyW27AxOCQTgkcA8HrXLp8TtOumVNNS9up97K0YAXaATzuJxzjjH44otLv/AF95pyYj+df+Av8A+SNr/hItO/vXX/gLJ/hR/wAJFp3966/8BZP8KhtPG1hd6nJYpNcxzx25uZPNUqEA6j3IHPGRitfT9Vi1BHazu/N2HDAMQy/UHkfjRaXf+vvDkxH86/8AAX/8kZ3/AAkWnf3rr/wFk/wo/wCEi07+9df+Asn+FbfnS/8APR/zpPPl/wCej/nStLv/AF94cmI/nX/gL/8AkjE/4SLTv711/wCAsn+FH/CRad/euv8AwFk/wrb8+X/no/50CeYdJX/Oi0u/9feHJiP51/4C/wD5Ixf+Eh07+/c/+Asn+FH/AAkOnf3rn/wFk/wrb+0z/wDPZ/zo+0z/APPV/wA6LS7hyYj+df8AgL/+SMT/AISHTv71z/4Cyf4Uf8JFp3966/8AAWT/AArbNxMesr/nSedL/wA9H/Oi0u/9feHJiP51/wCAv/5Ixf8AhItO/vXX/gLJ/hSf8JFp3966/wDAWT/Ctvz5f+ej/nR50v8Az0f86LS7/wBfeHJiP51/4C//AJIxP+Ei071uv/AWT/Cj/hItO/vXX/gLJ/hW358v/PV/zo86X/no/wCdFpd/6+8OTEfzr/wF/wDyRif8JFp3966/8BZP8KX/AISLTv711/4Cyf4VtedL/wA9H/Ojz5f+ej/nRaXf+vvDkxH86/8AAX/8kYn/AAkWnf3rr/wFk/wpf+Ei07+9df8AgLJ/hW150v8Az0f86POl/wCej/nRaXf+vvDkxH86/wDAX/8AJGL/AMJFp3966/8AAWT/AAo/4SLTv711/wCAsn+FbXnS/wDPR/zo8+X/AJ6P+dFn3/r7w5MR/Ov/AAF//JGJ/wAJFp3966/8BZP8KP8AhItO/vXX/gLJ/hW558v/AD0f86Tzpf8Ano/50Wl3/r7w5MR/Ov8AwF//ACRi/wDCRad/euv/AAFk/wAKP+Ei071uv/AWT/Ctrzpf+ej/AJ0vny/89H/Oi0u/9feHJiP51/4C/wD5Iw/+Ei0/+9df+Asn+FPj8RaZn53uwPa0k/wrY86X/no/50+O5lRs7yw9Cadn3/r7w5MR/Ov/AAF//JFaz8T6VPcwWsL3CyStsjD27oCfTJFbtc94icSX3hxh0N+P/QGroBVxb1TJoym5SjNp2fa3RPuzO8Sf8i9qf/XtJ/6CaKPEn/Ivan/17Sf+gmirR0EfhT/kWdK/69o/5Vb1f/kEX3/XB/8A0E1U8J/8ixpX/Xsn8qt6v/yCb3/rg/8A6CaUtiKnwP0M7Q/+RQ0r/r3i/lXL/EzUJdL8Ky3sRLLFIm+LcVEqk4IJHI9fwrp9D/5FDSv+veL+Vcb8YmC+Ar0nGPMj6/71ZrZCw38GPovyOV03wrr8tv5umW6WKTNHcq010DgYyFBXJyd3U1xdxp1x4V1ye21nT/IglHmRSZ3KTt6Kw4PIHHWvojSB/wASixx0NvH/AOgCpbm2guozHdQRTR5B2yKGGR0ODUzgpxcWd2GrvD1FUSvY8H8LeH/FOsPPqen262KXEZiinmfYPLI5wOWIP0rU1tNV8NTJqd/p5FxdTiBJluRiNiOo28kYHGa9oAA6V5l8dZSml6Eqg/NqHb2jaqSWiMpzcpOT3Z6ZHuEaB23MAMtjGT606kHSloJCiiigAooooAKKKKACiiigAooooAKKKKAClpKKAFopKKAFpM84oriPHEGoP4i0ibSSwuYIJ5AOdr4x8h7cjIqZS5Vc3w9FVp8jdt/wVztwQRkEEe1FeUaHrOtafpml29tE8amNXSJ7dnM7tMQylv4cLzXrBpQnzGmKwksNKzd07/gJRRS1ZyFHV/8Aj68O/wDYQ/8AZGrpxXMav/x9eHf+wh/7I1dQOlOG7OSl/Fqeq/JGb4l/5F7U/wDr2k/9BNFJ4l/5F3U/+vaT/wBBNFaI6BnhP/kWNK/69o/5Vb1f/kE33/XB/wD0E1V8Kf8AIs6V/wBe0f8AKrWr/wDIJvf+uD/+gmplsRU+B+hm6H/yKGlf9e8X8q4v4yjPgC+z/fj/APQq7XRP+RQ0r/r3i/lXGfGFox4FvUlZVZ3RUyerZ/8A1n8KiOyFhv4MfRfkdVpHGk2P/XvH/wCgCrRrjNI8d6GmkWIu7oQTCBFdGGdpCgEVevvGekwLF9muI7l3G7aH2hV4yWJ6Hngdz+dD01Zulc6WvOPjZtGj6OzA/wDH+AOM/wADV0g8a6CLSKd79FEihgpB3L7HsD7VwfxX8T6fqmnaTb6fIs6i8EsrdNgCkD+Z/KmhM9Xvbg29oZVTeQVGCcAZIGScHjmmmW733OI7MQ20ZkmnNwTHGeykhfvH0FLqMJu9NmhiIPmx4BB6g9x+FUN11d2aWMlptt4kZEjYbVBJAEjkDDNjPTue2M1hUlKMrrXy/rY0ik0W7fU7ee6ktlLi5iiWWSMoRtDDjnv+FUx4ksd0y+XfbogC6/ZHyoOSCRjpwanksp01lr6B4yHjjgZHB4VWYsQfXniq0mjzPp+rQm6C3GoSEvKF+6hwoUfRRj6mtidCca9p5OnDzmDahg26lDlgehI7D61qVzV/4YabUYby21GWApJCwj8tWCpGCAq8ZHU/nXS0AwooooEJS0UlAC0UUUAFFFFABRRRQBXvb21sUV7y4hgVm2qZHCgn05qIatpxneBb61MyAsyCVcgDqSPasbxj4X/4SKSyfz0j+z7wUkQsrBsehBzxWHqvgYiyunil3yGSaULDF87BkChASfbPNZylNPRHoUaGFnCPPUtJ+W3Y7Bdd0loPPGp2XlZ27/OXGfTrUr6pYCdIDe2wnfGIzKNxz04rzjT/AAbqWq2NyLmU6erz5CNbhPMXywudoPy9PXmlXwjejXbewCTNaK6vLdGAKOIdmVfOcf7NT7SfY6XgcJdr2uqR6FJrmlxRB21K0EZYru85cZHUdaf/AGxppglnF/aGKIgO4lUhSemTXHad8PxbJbma4t5Gicsf3J+ceWUGck885pJ/h4ZLOGJL2JGSKFCPKIV2Qtktg9931p81TsZPD4K9vav7jsjrOmK6I2oWgdxuVTKuSMZz19KhsPEOk38UMlvfwYmYois4VmI7Y9a5seBFVAi3EClTblSIc7fLzkDJ/iz+lRWngWaK40xzfW6iykyrR2+HZd27BOcE/UUc0+wvYYKz/eO/p5enc7HV/wDj68O/9hD/ANkaunFcvq//AB9eHf8AsIf+yNXUVtDdng0v4tT1X5IzfEv/ACLup/8AXtJ/6CaKTxN/yLup/wDXtJ/6CaK0R0DfCn/Is6V/17R/yq1q/wDyCb3/AK4P/wCgmqnhTnwzpX/Xsn8qu6jG82nXUUYy7xOqj1JBApPYiprFozdBUv4Q0sDqLaM/pXPeMvCtn4qt7SG+muIlt5fMUwsBnjBBB4rS0i71mw0qztG8PyuYIljLC6QZwMZp0t/qOSW8PSofa8jH9KyUlZf5M56GJhGnGLT0S+zL/I5hfhn4YAAks5pSOrvcPk/kRWHrXwotceb4du3tZfu+XcsZEwepB6g4+v4V332+/P8AzApv/AyP/Cj+0L//AKAU3/gZH/hRzL+kzX63T7P/AMBl/kcjp3wq8P28UYvftV9OANzvKUX8FXoPzqS9+Fvh65RlgF3aHHBjmLfjhs11X9oX3/QCm/8AAyP/AAo/tC+/6AU3/gZH/hRz/wBWYfWqfZ/+Ay/yLWnWkdhp9taQljHBGsSljk4AxyasCs3+0L4/8wKb/wADI/8ACj7fff8AQCm/8DI/8KOZf0mH1un2f/gMv8jSoNZv9oX3/QCm/wDAyP8Awo+33/8A0Apv/AyP/CjmX9XD63T7P/wGX+Ro0tZv9oX3/QCm/wDAyP8Awo/tC+/6AU3/AIGR/wCFLmX9Jh9bp9n/AOAy/wAjSorN/tC+/wCgFN/4GR/4Uf2hff8AQCm/8DI/8KfMv6uH1un2f/gMv8jSpKzv7Qvv+gFN/wCBkf8AhR/aF9/0Apv/AAMj/wAKOZf0mH1un2f/AIDL/I0aWs3+0L7/AKAU3/gZH/hR/aF9/wBAKb/wMj/wpcy/pMPrdPs//AZf5GjRWd/aF9/0Apv/AAMj/wAKP7Qvv+gFN/4GR/4U+Zf0mH1un2f/AIDL/I0qKzf7Qvv+gFN/4GR/4Uf2hff9AKb/AMDI/wDCjmX9Jh9bp9n/AOAy/wAjSo61m/2hff8AQCm/8DI/8Kz9W8TvpMcbX2j3EayHCkXKNz+Apcy/q5M8dRpxcp3SX92X+R0XfNHbNcpaeNoLtWMGl3DBSFP79eSew+XnoaL7xxbWTotzpdwu9dy/6QpyM4/u+oxijnRn/aeGVNVeb3X1s7ffY6yk71xSfEWwc4TT5yfadf8A4mnN8QrJeDptxn/ruv8AhRzr+rmTzrArR1Pwf+R2dHeuMHxBsg2w6bcZ6489f/ia0NM8Xreqz2ujyOFO0tJdIoz1xyBQ6kVuXSzXC1pKFOV2+iTb/I2NZUrdeG88E3+f/HGrphXGXeo3mo65oUNxpjWQS580M86NvAUg4x1612faqptSu0a0buc5WaTa3TXRdzM8Tf8AIu6p/wBe0n/oJopfEv8AyLup/wDXtJ/6CaK1R0kfhPnwxpX/AF7R/wAq1qyvCf8AyLGlf9e0f8q1qQEVzJ5ULMOvQVzt/qP2aZVMLvu+8w6/X3rev/8Aj3P1FcX4rkuFa0+zSImCWIaLeHx/CRkcHpV04887WvvtuTN8sb3t6lq+8QW1lp0eqP5cmkM/lvcxybjG2cDKAZx/KqcXjbw9KAU1FTn/AKZv/hWPJFba/HdWbRTWclzEhkSJm8qPGPlB6fezweoplh8O0thGf7Tk3jqPIXH869ChRy/lcq85LXRL9dH1MpTr8tlFX/B9jpB4o0fy5JPtZ8uMBnYRPhQemTjim6d4s0LUbtbaz1GGSZvurypJ9BkdaybzwQLmFojqcyKwAYLEAGA7HnmuNvPh1f2epu2m3MUyRqJULnY5PoBz+daxw+VSTvWce19vnoFGWJkvfhr5HshGKBWX4evxe6dEssqNexIFuIwwLI/Q5/KtSvEdr6O51WfUKWkopAGKMUUUAGKKKKAExRS0UAFJS0UAFJilooATFLRRQAmK5zx3eWttockdzGskk3yxKezf3vwrpKr3llbXgUXUEcoXld65xQYYmnKrSlTg7Nq2up5R4R1BLGaaNyI5JQwjlYjarFSOc9O2D2NaHjC4hmsC1rc7rlZRMjMwLeZuLZABOMcAnvXenRNMI/48bf8A74oXQ9MXpYW//fFTy63PKoZdiqOEeE5010dtVrfv3OAfU9Cub9HmtpRZuGunEkRYLcSyK0wCqwJGxSqt2JzVK3vdBuJY3ubBSI7EQpH5TjEokYkuyn5iUK4bsc5r01tF008fYbfH+5Qmi6ao4sbf/vgVpzsp4HEvWUoP/t1/5nlms3thNo9la6cjI8MnmyKYyDkworbmJO5tytyMDBFdV4V+zf2FHFZ6hbSyHMk8Qk2EMccEMCDgADlfXmuo/sPTM/8AHjb/APfFIdB0okE6fbZHfZWdSLn5GuAwM8NiniZ8rdraJqy8tWWPCYt7wvcKsEgtwsUboqkK2CzFSOM5YA4rpqo6Lbw2tisVtEkUYY4VBgVerSnHlikepUk5ycmZviX/AJF3U/8Ar2k/9BNFHiX/AJF3U/8Ar2k/9BNFWiRnhP8A5FjSv+vZP5Vq1leE/wDkWNJ/69Y/5VrUgK1//wAe5+orj/EmDLbIf4g39K7C/wD+Pf8AEVwWuapEuvQwSQO7xEKgBxuLY5966sDUVLERnLZf5BLDVMTTlCkru1+2xseH4vJ05V772/nWlUNqAsbY/vmpqwxT5q835snD60o+iCuJ+I2o/wBnSadmSeOOTfu8kDJxjAz2rtxXN+J4ba8nSOWFnliRijrCJSjdemf9n0rFewv/ALQm49Ut/wCv0Oim6ilelv5lnwjZQWujQSwwiOS5USyE8sSfUnk1tVhaZqtzeeFLfUXUxTON8m9R8q7sFscducVfmEkdvNePqLx6eqkJI1qFeaTHCxqe3qSP6ms3KMJciVvyXzCUZNtyepeorOtL+STU57CWBllhgSUvuG192Rx6cg1lT+KTay3Md5Y+U8TxxL/pClWdwSAW6DAGTVk2OmormL/xbDZrZlrcP9oj835J0IxvC4U/xnJzgdq6egVgooooAKKKKACiiigAooooAKWkooAWkoooAKx7/XIbHWBZXQWKH7Mbk3DuAoAbbjFbBHWuRufCE+oNJNqerSXF0oVYH8hVEYV94yP4uRUyv0MK8qiS9krs0l8T6c18kInh+zNbm4+1eauwfNtx69a1LK9tr+DzrKeOeLJXdG2RkdRXH/8ACApiZjfkyTIwkbyQAWaUSEgZ4HGMV0mi6SulSagUkDrd3JuNoTbsyAMfpSi5X1M6MsQ5fvI6GpRRRVnWaWn/APHuPqas1WsP+PcfU1ZrRbEMzfEv/Iu6n/17Sf8AoJoo8S/8i9qf/XtJ/wCgmimgI/Cf/Ir6T/17R/yrWrJ8J/8AIr6T/wBesf8AKtakBXvz/ox+orlNYaODUbGd0XcA4ViBnOBxXX3Efmwsg6npWBqNjFeRGC6Q4ByMHBUjuD2Na4eqqNVTlsZ1qftabgupQs9Wt1EgnbYNxZSe4q3DqVpMcRTBj7Vlv4YhbP8Apc+PotPt/Dcducx3c4P0Fd9RZdNuXNK78jlSxdOCjBLQt3OtWFucST4OcYAJrgfEvinVZtXuotH066NjGqrNcwviTb/EVGcg4/HiuuuPClvckmS7uMn0xUemeDLCxvZrgXF1L5ybJUd+HGc89648ZTwjp2oSbfnp+h6WW16lKXNiYp/l+aLehQ/aPC8MCxvBG8W1A+c7TyM9+lWFtLt1MM7x+UsbQxkciONiMqgxkHAAySe/rWmAAAFwAOABRXnulGUVF6/11KdRuTl3KUtgDem7hmkjmZY0fGMMiknb+OaqnQbVreZGebzJLn7YJgw3rL2IOOw4x6Vr0GtCLnNv4RsHiVBNdKCjRy7ZB++Vm3ndx3JJ4xXRgAAAdBxS0UDCiiigQUUUUAFFJS0AFFFFABRRRQAtJRmigBaKSlpgFJS0UAJiilpVUswCjJPakBo2H/HuPqasVHbx+VEqHr3qTtWiIZmeJefDuqf9e0n/AKCaKXxL/wAi7qf/AF7Sf+gmimgI/Cf/ACK+k/8AXrH/ACrUlbZE74ztUtj6DNZfhL/kWNJ/69o/5VpXP/HtN/1zb+RpMT2Oc07Wdd1Cxgu7bR7QwzLvUteYOPpilbVtbyQ2jWTf9vef/Zal8LMV8FaZjvCo/U1V1/UG0zTHuVQOQyrz0XJxk+wrCUuWHPJ9L/1oc2FoVK0IP2ju0v5evyHnVNaP/MEsf/Ar/wCxpP7V1rH/ACBLL/wK/wDsa5iDW9StYrO+upoJIL0tiDDBo8EDG4nByeMAfQnvkah8UEtdQbbZZs41IbLjczjsuM59K4cNmVLEfA3e9tkdsstqx/5eP8P/AJE77+1dZ/6All/4Ff8A2NL/AGrrQ/5gllz/ANPf/wBjXEaR8ULbVLh449MuIUjQyPJM2FUflyfYVFd/FTTopxAZVEzEKsaQSMTn3OP5V01sRGjLkk235K/5IUMtrTXMpu3rH/I7z+1NaH/MEsv/AAL/APsaT+1dZ/6Alj/4F/8A2NS6VcSXWnwzTqBIwOcd+etWq1g+eKknozCWFnGTi6j0/wAP+RQ/tTWf+gJZf+Bf/wBjR/ams/8AQEsv/Ar/AOxq/RVWfcX1eX/PyX4f5FD+1NZ/6Alj/wCBX/2NH9q6z/0BLL/wK/8Asav0lFn3D6vL/n5L8P8AIo/2rrP/AEBLL/wK/wDsaP7V1n/oCWX/AIFf/Y1eoos+4fV5f8/Jfh/kUf7V1n/oCWX/AIFf/Y0f2rrP/QEsv/Ar/wCxq9RRZ9w+ry/5+S/D/Io/2rrP/QEsv/Ar/wCxo/tXWf8AoCWX/gV/9jV6iiz7h9Xl/wA/Jf8Akv8AkUf7U1n/AKAll/4Ff/Y0f2rrP/QEsv8AwK/+xq/Riiz7h9Xl/wA/Jfh/kZ/9q6z/ANASy/8AAr/7Gj+1dZ/6All/4Ff/AGNX8UUWfcPq8v8An5L8P8ih/aus/wDQEsv/AAK/+xrJ8R694gsrMXMWn2dtFGf3jBhMT6cYGBXS1zXjuW9GlC2sIHkNwdsjIM7V/wDr0rPuc+LpShRlJVJaLpa/4K5laJ4r12/d5FS0liQMWAjWPGBkkk54Ap2peJvENnLvf7AsJlEQ/dq20k4BJ44965rSIdTsZJIXsbhrWYFZFEfIyCMjPfn8a0PEEt1q+nizi027XBAyYSgAyST94kkk1NpX3PEoVZywTnUlUVVdNddemnbz3L934s8SW5Kyx2pkE8tvsS23NuixvOB/CMjnpVebxv4hhjiMkESCWPzYz9izvT+8Pb3qqupeIjqQu5dNDGOFIdoR0DlZBJ5hIOdxZQW7HGMVHbX3iKBiU09972wtmkG9W2h2cEYOFILEcdRjPSteVfzMbk29KtRfKX+RoHxn4gjsYbx1tRbzOY42NtjcQoYkeowRz0q/pXifxJe2j3ES2bICVVQqRsxGM4BPPWuZ1R9a1KzgtrjTWTyWDB0V8sRGsfQkhRhBwMDOa6DRLyODTorO50nUbYqhG9F8xXPU5GO59RWVTmj8LZvl0KlbF8lSrNQS63V381Y6jw/4j1S61KGw1PTSsrIHaWLogOcFh26V19cN4Flkl1y/L28luFtIVVJFCtgM3OBwOc13FaUW3G8j26L91q97Nq/km7Gb4m/5F3U/+vaT/wBBNFJ4m/5F3VP+vaT/ANBNFbI2G+FP+RY0r/r2j/lWjc/8e03/AFzb+RrO8Kf8izpX/XtH/KtG5/49pv8Arm38jUsUtjA8M/8AIlaX/wBcl/maxfG9/bWmkMs04jmJVo1zjdzjH862vDP/ACJWl/8AXJf5muX+IdhbfYf7UkkkjmtygVgeByRn64Jrlq0p1qXsqdryVtdtSsscVCk5dl+Qnh6KK+1WW3njWSGwtkj2uoZd7cnj8a6hbC0UALaW4AGBiJf8K5nwRo88Kxard3LyzXMC5Vl2n2J9eP8APFdfXPl+GlhqCpTWq3638zrxc4zqtwehXNlbf8+0Gf8ArmP8K83+J+i2zazoE8FuqFZ98jIvZef8P0r1CuS8XySx61pQiKYdJN+5c/KME49DW2JtGlKfLeyvvbbfX0KwbbrRVzqbZBHbRIp4VAOPpUlVtOiMNhAjD5ggJ+p5NWTwOeB71tC/KrqxzS+Ji0lFFUSFFFFABRRRQAUUUUAFFFFAC0UlFMBaSiikAUlLRQA2gDBpa5LXvEx0rX1jybi2NoGWCLblpWk2r83ak5KOrM6tWNJc0tjre31pSa4EeOv9OeRra5WGC2fzbTCbhKsoQ/N7Z+ldXoWrLqsNw32eW2lt5jDJFIQSrDB6jjvSU09DOniadSXLF6mlS0UVR0FPQ/8AkbtT/wCvSH/0Jq6euY0T/kbtT/69If8A0Jq6anT2OTD7S/xS/Nmd4l/5F3U/+vaT/wBBNFJ4l/5F7U/+vaT/ANBNFaI6BnhP/kWNK/69o/5VpXP/AB7Tf9c2/kazvCn/ACLGlf8AXtH/ACrRuf8Aj2m/65t/I0mKWxgeGf8AkStL/wCuS/zNcb8VbqZNPtrL7OXtLttryIMsrAjjHpg5/Cuy8M/8iVpf/XJf5muL+Jep3Fq1tb6fMIrgjzHBcKWTOOCSB2OfqKMOnePLvYeXRUqdNPsvyO3to4YbWCO3mE0KRoqSD+IBQM1LXl/hvxdJqbalaWbO1vbOoEkcRKg45CnuMg/hWpf+JNUsLVRZWU17O78J5LcDjvXI66+srC21fXp33PQeCl7N1U1b1O8rk/GcPmajpzq4RoldifYkAj8awm8VeMh08LTf98f/AF65zUvF19qVxqNtcBtO1qAIojcbCi9SEJOMk7SeelddTCyqQlCMlqrd99HvoRhWoVVJ9D1jUllXw+3n8yJGrsAeGwQcH64waWeC0jtZLuKxtHvXt2eK3TPlwJgbnkyMluRgY449zUfhu8TWfDltJJIJiU8uV16F14JB789xxnpViHSreJ2bLsGJYqxzuOc5Y9W555Jrmq0XGXu7rTX8/Myckm0ynbXE0XiC5spbvNutpC0SsFBViWXr3JxWNLqd7ZRamUv57lBOlnBLLEGEb4zI52L0XOPqK7F4YpJFaSNWZSGBI5yOn5UqKI8iMBQTnCjFamdzzyXxJqMmg6deQX4ybaQuwEatJMp4yrdVx2XnJr0C1d5LWGSVdkjIrMvoSORQYISqAxRnZ93KD5fp6VLQDYUUUUCCiiigBKWiigAooooAKKKKACiiigBCM1iw+FtEhhuI49NgVLjHmjk7sHI5zxzzxW3RSaT3JlTjP4lcxh4Y0VQFGnwhAnl45+6W3EdeeRmtC0sre0e4e2iWNp5DLIRn5m6ZqzSUWQo04R1SQUtJSimWU9E/5G7U/wDr0h/9CaumrmdE/wCRu1L/AK9If/QmrpqdPY5MPtL1l+bMzxMf+Kd1T/r2k/8AQTRS+JR/xT2p/wDXtJ/6CaK1R0DfCn/Is6V/17R/yrQuf+Pab/rm38jWd4U/5FjSv+vaP+VapAYEMMgjBBqRNXRzfhG7s/8AhEtNilurdG8gAhpVBHX3qa4e0JANzaSAdD5qH+tWW8PaIqlm0qywP+mIqhJpOkknZpNgo7fuQaytJJI5aMcRTgoJLRW3f+RKJ7YZ23Fsv0lQf1pRcwDj7VB/3+X/ABqr/ZOlblB07Twx6Awrk1hXOseDYIEl/wCJTIGYoFjhDsSDg8AZwPWj3jW+I7R+9/5HTefbk/8AHzb/APf1f8aRpbRgQ01qc+siH+tZNk3hi9mWG0i0macxGfYsak7AcE/gauppWkyKGj03T2U9CsKkGj3gviO0fvf+RaWe3UALcWwA7CVf8aPtEH/Pzb/9/l/xqt/ZGl/9Ayx/78LR/ZGl/wDQLsf+/C0veC+I7R+9/wCRZ+0Qf8/Fv/39X/Gj7RB/z82//f5f8arf2Rpf/QLsf+/C0v8AY+l/9Ayx/wC/C0e8F8R2j97/AMix9ot/+fm3/wC/y/40fabf/n5t/wDv8v8AjVf+x9L/AOgZY/8AfhaT+x9L/wCgZY/9+Fo94L4jtH73/kWftFv/AM/Nv/3+X/Gj7Rb/APPzb/8Af5f8arf2Ppf/AEDLH/vwtH9j6X/0DLH/AL8LR7wXxHaP3v8AyLP2i3/5+bf/AL/L/jR9ot/+fm3/AO/y/wCNVv7H0v8A6Blj/wB+Fo/sjS/+gZY/9+Fo94L4jtH73/kWftFv/wA/Nv8A9/l/xo+02/8Az82//f5f8arf2Ppf/QMsf+/C0f2Ppf8A0DLH/vwtP3gviO0fvf8AkWftNv8A8/Nv/wB/l/xo+02//Pzb/wDf1f8AGq39j6X/ANAux/78LR/Y+l/9Ayx/78LS94L4jtH73/kWftFv/wA/Nv8A9/V/xo+0W/8Az82//f5f8arf2Rpf/QLsf+/C0f2Rpf8A0DLH/vwtHvBfEdo/e/8AIs/aLf8A5+bf/v8AL/jR9ot/+fm3/wC/q/41WOkaX/0DLH/vwtc7420C1fSjc2cNvavb5dtiBA6+h96PeMq9XE0qcqiinbW13/kdX9ot/wDn4t/+/q/40G4t/wDn4t/+/q/415X4Uhglgu5Z0VljyzHYHYKFJAAIOMkYz9BmpvE2mRRIL1VMEe/BVUUbow5XdgDAbA9MHrU87vY4oZjiJ4NYyMFy9r7a27Hpv2iD/n4g/wC/q/40faIP+fi3/wC/q/415XeeF7mC/wDsqXEZZmZleX5VMJkWOF+ATmRm+gxmq6+HbyRxHHcWZb7It1JvcoIcuyBSSMEkqeRxwfbOnLPsZyzLGxdvYX+Z659og/5+Lf8A7+r/AI1JFNbOfmu7ZR6mZf8AGvGtS0mSw0y1uZpkM7y+W8Kc+WPKSQbjjlsP2yK3fC1nbLpouLi3imlmchRLErjaMAYBI756HtWc5yhujTB5jisViVhfZqMrXd3svuPQdJeJ/GGpGCRJEFnCNyMCPvN6V0dcpoOnG21GBtLjtrWARh7tVjYGTOdqjdyMYzzXWVpSd43PUp0ZUU4zte7enm7mZ4m/5F3VP+vaT/0E0UviX/kXdT/69pP/AEE0VqjQj8J/8ixpX/Xsn8q1qyfCf/IsaT/17R/yrWpAV744tj7kVxnjnV5ND0Nr5HaOJXVJXQAuqtxlQeM5x1rs7/8A49z9RXmvxlXf4AvV/wCmsX/oVS9ylschYS67CZLqytdT1O6klSaOSa2YER7Tk5b1DdAa4jRyNK8QXFpdteWciYfBG1x8ueQ3Pb9a+ktIJbRtPzzi3i/9AFUfEXhjSPESp/a1lHM6EbZPuuB6bhzj2qWrpoqLs7nhWg32qz6xf6ho9hd6hJJG1qv7ov8AKww2SMDOPeuri1u88P30t5I2o2cNxIEitvsxWNnxgK24bR07c163ZWdvYWkdrZQxwW0Y2pFGu1VH0rz745uy6DowBOP7QXj/ALZvTSEejxlzGpkCh8DcFOQD3xTqAMKBRSAKKKWgAooooASilpKACiiigAooooAKKKWgBKKKWgBKwPF+kXes2cVva3CRIG3SBv4vSugpMUGVajCvB057M87tPBWpWcgeG6tt2CCGBIIIwQR3GKu3/hvWL6z8qe7tQOM/fJOOgyxJwMniu2xXEePNW1LStd0h9O8yWIRyyz26niRFxk/UA5H0qZNRV2c+EyHD1E8NTuoy3XNKzsvXyKUHgvWUlSZNWZJo0ESyLK4YIOiA5+6PSnxeDdYjaLy9VZERDGqrK4AUnJXHpnnFQaV43ntNJsFmh+1u0SzTSyy7XYPKUAQY+YivSKIzUtjTEcPUsLK00+v2pf5+h55L4J1WWJIJtSEsMYxGju7KgxjgHpxxW3pml67aWv2Wa5sLq3VdqLLHjb6dBz+VdRRTlFS3Iw2BpYWo6lK6b82/zYeErK4s9Pc3ksck8j8+Wu1FAGAAK3KrWAxbj6mrNaRVlZHU3d3ZmeJf+Re1P/r2k/8AQTRS+JP+Re1P/r2k/wDQTRVIQzwn/wAixpX/AF7R/wAq1ayvCf8AyLGlf9e0f8q1qQFe/wD+Pc/UV5r8ZDt8CXZ/6axf+hV6Vf8A/HufqK81+M65+HmoEdQ8ZA9TuGKl7lLY6vSB/wASix/694//AEAVbrH0LVtOfQdPf7faYNtH96ZQfuDtmr1xqFrBCkkkylHOFK/Nn6Y/OpGWq82+OK7tI0Mdv7RGf+/bV6HJd20UYea4hjQjIZ5AAR+Jrzf4z39lLpGjCK6glf7eG2xyBjjYRng+4poGeh6vK8FjJJGzLswzFeu3Izjg84zSTxJHaPeS3GoC3MZ+zQb1824bGd3A+VB65/oC/UBFJYT/AGmQRw7CXZugA5Ofaq9raXB3tLch4XQplQQfLYg7FHRF4HTt6c1hUUr80dfy+ZcbW1GWt9cDWZ9OuEjxDbRzCVWJLliQcjtyDWHZ+Kru8s7mW3tYmkMTS2sG2TfIA4X0w3XJ29K6G9tLMXQvp5DBIWjQybyu7DHav4k1Avh7TI5pmS3ZTIpU7ZGG0E5O3n5ckZ4xWxOhmSa/qB0pbu3SxkkWb7PJERIjeYWACgEZB5yc11XP41ivZ6Po8EDXJjt4o5jMjzSHmUg/MST8xxnrWqJ4vs/niRTDt37wcjbjOc+mKAZLSVFa3EN2rNbSpKFOG2nODgH+RFTDk4xzQIKSlBBYqDyOoqOKaKVpVidXaJtkgB+6cZwfwIoAfRTJ5o7eFpZ3WONcZZuAMnFSUAJS0lLQAlLRRQAlKASM4Nch4/0bVNYWwXTZJPKjZjKiTeW2cDawJ44rn73QNZsYry/S5kikEk++VrgtiExjHA77s9Bms5Taex30cHTqwTdRJvoen4OM4OKjNrDNMlw8KNLGCquVyVB6gH3rx/TNN1XWrG8j0qMfZRcYUm6YhT5Q5ViRkbufanmLVh4itbA3LtqpdA0izsfKAhxgr0xu53VPtfI6f7LSbSqq6Wv/AAdT1RtJsA8L/YLYG3/1X7ofu+c8ccc1cGTzg15nY+EdZks7SG9afb5rPOpvMg/uyMjHPLYqO48J+Iks1t7WWTy2jga4T7USZJBu34J6dR7HFPnf8pEsHSk7Ouv6fqeogE5GDUcEiTxeZC6yRnOGU5BrzyXwrrG+KffM00ZtlXddn7oBEoOODxge9RWPhXWrafRTBB5K20mZs3mUb58lto5HHGKPaS7E/UqNn++X9K/f5Hrth/x7D6mrNV7H/j3/ABNWK6VseSzN8S/8i9qf/XtJ/wCgmil8Sf8AIvan/wBe0n/oJopoCPwn/wAixpP/AF7R/wAq1ayvCf8AyLGlf9e0f8q1TSAgvhm2b2INcD8Q/DV34p0y2srS9S1jSYSSiRSQ4x7c5FeikZGDyDVKSxycxtgehpNdRpnj7fCOKVFE2u3QbHPlwgL+prJ1n4f+I9GUPot9JqcJG0oD5Uoz7ZwR078Yr3QWD5+8tL9hf+8tLUeh4ppvwmvrmMSa5rckcjKMwW67wvsWJ5p2rfB+aS1EWn64XIO4C4iwM/VTXtP2F/7y0fYX/vLRqGhztzp1wfC76cZhPdG08gyv8u9tuMn0rJ1XT9evo7GNCtmkJw6wXXLcDDZ29sHj3ruPsL/3lpfsL/3lpWY07HmNva6tc6vLFDcTOY23yytK4RiLgEcEYU7ARgdavR6DrLtH9pu3ERljMwW6bMgG/ewP8OcqNo9K9ANlJjG9cfjTfsEn95aLMOY5a4t9Zj8N2trALea/CeXNLLJ90YILKSDlsetVNU0W+m0bTbKyAijhiaOSAXBUHMZVfnA5APPvXZ/YJP7y0v2F/wC8tFmHMcBHomtw3FtJFcAIkwZk88hNmxAeB1PytjtzVXTtL1680dZY5nTz0TKy3T78jdl+23OV+X2r0n7BIP4lpfsL8/Mv60WY+Y8/i0LWUWWZ5PMnl+zmUrdspkCJtdM44yec/hTn0DV1uLiayujbTTtyTcMwC+Rt545O8A5696737C/95aUWD/3losxcx5zL4d1p7OK3knaaMhspLdn5G3KQcgfMMBhg9M13RPNXDYyf3lpPsD/3losw5rlOirn2GT+8tH2F/wC+tFmK5Uoq39hf++v60fYX/vLRZhdFSgirf2GT+8tUdVubLSUjOo3sNuJCdu7POOvQUWJnUjBc0nZD1UKAAAB7UYAYtgZIxmqFprek3bsttqEUpXkhEc4H5U2413R4JWjn1KGN16q6OCP0pGX1yhbm9oreqNHpR2rMPiLQ8gf2tbc+zf4Ui+I9CJ/5C9t+Tf4Uyfr2G/5+R+9Gn7UdKzF8R6E3I1a2x64b/CrVlrGj3O8w36zhBlhFG5wPfjikVHF0JvljNN+qNyyGLcZ7kmrFQWV3bXkCyWkqSJ/snp+HWp60Nb31RneJP+Re1P8A69pP/QTRSeJf+Re1P/r2k/8AQTRTQDPCf/IsaV/17R/yrWFZPhP/AJFjSv8Ar2T+Va1IBkriONmPasqSZ5Dyx+grQv8A/j3P1FZ9vF59zFFkjecEjrjGTj34qXq7DXcaSw7t+dJub+8351BvuXAZIrGFSOI3gMhH1bcCT61NHczRtltO06T3Tch/XNFl3Hd9hQzerfnRub+8350ySe4b/VWmmwD/AK5tIf1IpbYTTStHLFbkiN5RLBGYypUZwwyQQenrmjlXRhcfub+8fzo3N/eP503rzRUjHbm/vH86Nzf3j+dNooAdub+8fzo3N/eP502loAXc394/nRub+8fzpKKAF3H+8fzo3N/eP50lFAC7m/vN+dG5v7zfnSUUAG5v7x/Ol3N/eP50lFAC7m/vH86Tc394/nRSUALub+8fzrmfiDDay6C0l45V42zCe+70rpayte0O21uKJLtpAIySNhx1oOfF05VaE6cEm2ra7Hn3gy5hjF5HIqSSENJHE4yHYI2OO+D2/Krviu1txpv2kC3mZJA4WMgqFLsfLyOxA6ds1ux+BdNjZSktypU5BD4Ip994Y0+bZb3eoXcjnLIks+TjuQDUcutzx6GBxkMA8FKMW1s7vTW/boctJp2hS6qIbe+hWEq10HjlRSElkULEWfgGJNzFep6VWtdL0eW2jkOoSRobLzSwljLTS+YynCtjbgBTtPUEY6Gupj8DaLPH5kM0kkTjhlcEH8akk8BaW4ALz4+orXmT6ESyyrJ+/Rh97/8AkTjNWsdPsdCszaTpPcSybnlEiFmUwofuryihiww3OQa6vwnY3VhocTmBw85MpKhtwBwF+6QRwD69asjwHpgIO+fj/aqzaeErez3fY76+gUggqkvynPt0rKrFz2OnLMBPDYz6zUgkrWVnt57I2tFtlvbuC4lkmLWSgr+8PLuCTu4BOBjqK6Wsrw3p0Om6d5UBkYs5Z3kcszHpkk+1ataU48sbHtVJucrszfE3/Iu6n/17Sf8AoJoo8S8+HdT/AOvaT/0E0VoiBnhP/kWNK/69k/lWtWT4U/5FjSv+vaP+VatICvf/APHsfqKp2O4X9vs5fLY+uxquah/x7H6iqVnKILyKU9EDkj2CMf6UvtD6FW1yLaLdndtGc9c9/wBalqG0Z3gWSb/WSZkbHQEnOP1qapZQYqbT932xivTyJd302/44qDNSWdw9tekpjbLDJGfYhSwP6GnHcUtitPOlvD5j7iuQAFGSSTgAUwXLG48gWl4Zthk2eVg7R1PJwBUWpozaROkYy/l/L7Hsfw61WjvUuNNltIDMrzowml3Ey3Ug4A5O5Y+pwccfXnCpUcHd7fj8jSMbo0o54pW2xyKW2h9ueQD0JHamfbLXdKpuYAYv9YPMHyfXnisn7JNbeIrm9itQY54YYC0eAdwZssfYDFc5beHNUTSdQsZraJzJaSx738s+bKXyrKQNwHc7j1rUmx3MV5bSztDHcQtMvWMOCw/DrU9cnpel3tn4jSWK2aK2be1w8jxuHJUAbMDcORzk11lABRRRQIWiikoAXNFJRQAtFJRQAUUlLQAUtUdV1Ww0qJJNRuordXbapc9TVaPxJo0lzJbrqVsZowzOu7oF5PPTildLqaRo1JLmjFtehrYri/HOj3+pa5o8+l747i1imkWYLldwwQjH0bkVsp4s0JrY3A1KAwq2wtzwcZ9PSpn8SaMl8lm2pW4uJACqbuoIyOenTmpk4yVrnRQjXw8+dQd9ej7W/U4LTZPEthpulWVtBewMI1KRJACjOZjvEhP3QF5FepnrWIfFeg+WZjqlt5QYpuyeSBnHT0pYfFOhy209wmp2zQwkB2BPBPTjvn2pQtHqa4r22Ial7K2r2T6m1RWL/wAJToguI4W1O33yAMoyeQRkfmKj03xbo19Hbsl4kck7lI4nyGJzj/P1quePc5fqta1+R/czsLD/AI9x9TViq9j/AKj8TVitlscrM3xL/wAi9qf/AF7Sf+gmil8S/wDIu6n/ANe0n/oJopoCLwp/yLGlf9e0f8q1qyvCn/IsaV/17R/yrVpAV7//AI9z9RWdGpeeNF6sHUD1JRgB+ZrUu0L27AdRzWQwyMc/Udal6MpbFazu4JrZHSVAqqA2WAKkcEH0NPiuoZiRA/mkdoxu/lUkqeZIZHS1eQ9XktUZj7k45NNvBNdIiSyooTlTHCqEeoyOxrKSnb3bXLXLfUjS+tXOFuIt3oWAP61JFNHJerGjqzJFLI2052jy2GT6ckCpHaRoVhdbRoQNoRrVCAKRF2ReWgijjJ3FIYljDHtnHWqXN1E7FfU7v7Bplxd7N/kRGTbnGcDOKr3ur2GnxQS30yQNcAbcjJPTrjsMjmrl5bR3tpNbThjFMhR9pwcHrzWXJ4as5XgaWa8laE/I0k24gcZXkdOBTDQdL4ksEkMcEySS71QhtyrguEJDYwcE44705/EmlAsRdBgrBBhGJYnOMDHIO08j0rNt/Cqm/klupB9mXPlQxyMduZRJ36DI6D3q/Z+G9PtpY5FE5aNlaPdITsC7tqj/AGRuPFMNCzeag40oX+mpBcxMnmhpJfLXZjOc4NVp9fgttEtr+5R4nuIfNjgYEsTs3beB6d6fdaBaT6ZbaeXuUtrcgoElKk46bj3H1qW+0a2vobaO5kuT5CsqyLKQ5DLtYE98igNCrYeI7S4kjiuGSKeRtscakuT8qkk8cfeAqVfEWlvFJMlyWijwWKxseDnBxjpwefaopPDGnvJCwEw8qQSqPM/iAUD/ANBFVrTwjZrpkMF7JNNOqqGkWU4+XdhQOy/MePegNC2niXTWmmTzX2R+WA4jYiQuMqFwOTimQeJrF7y7t55Fg8lvkdgcOvlhyc44OCeOvFOj8N2McKpE91GU8vYVmIKtGNqsPfHFLP4dsLjd9oWaXe+990hJY+X5eT/wH9aQaEF54q06PT/tFpKLhycCMBgfvKDnjjG4da6A8HFYbeF7AoiF7rCqUJEuC6khsNgcjKg1t/WgBaKKSgQtFFJQBgeKfDMPiB7R5ZzE1vuA/dh1YN1BB+lY2reCI20+5EEssr+bLOsSqqby6BdmewGM5ruaD0qHTizrpY6vSSjGWiPONK8FX2oW90+sXVxaNNLuCDYxZfLCZYLwDxxUP/CF3x1yO1VZjpUbh5JnZAHxFsyAPmB9ulem54oFL2MTf+1a929LPpbb0OO0rwNb2MMC/a2d4nLbvJVSwKFAD64Bzmopfh/aywQxm9lDRRRRq3lqR+7zyR3zuPFdtQafso9jL+0cTzc3Pr8jkF8EwAMgu3UE25BWJRjyiTwPfNMi8EAXOmu2pzlLFiY1EKqdu7dt3DnrXZUUezj2F/aGI/m/Bdrduxp2P/Hv+JqxUNohSBQevWpq3RwGb4l/5F3VP+vaT/0E0UeJf+Rd1P8A69pP/QTRVIBnhP8A5FjSv+vZP5VZ1i8/s7Sb292eZ9nheXZnG7aM4z2qt4T/AORY0r/r2T+VN8Yf8inrX/XnL/6AaiTsmzXDxU6sYy2bX5mVa674lurWG4h8NQGOVBIpOoKMgjI/hqKfU9fDfvPDNsG741Jf/ia3NGcx+GNNYdfssQH/AHwKqXl1DaQNPdSrHGvVmNZ2dt3+H+R2VK9KM5RVGOj7z/8AkjJ/tTXP+hbg/wDBkP8A4ml/tPXCD/xTcHH/AFEh/wDE1SsfGmmXlyRA2bVXVGnkYRjJBIwD24x261wNp8S9Xv5PJVYLQrKQ0iwGQkdVGM4HBAPc0rO1+b8v8iViabdlRj/5P/8AJHpX9qa50/4RuD/wZD/4mj+09c/6FuD/AMGQ/wDia5PRfH89zr1zbXi2wtre0aRnUFN0g5Gd3TPTHrXTaf4t065vpLK5f7LdocbXOVbgHhhx374o5X3/AC/yD6zT/wCfMfvn/wDJE39qa5/0LcH/AIMh/wDE0v8Aamuf9C3B/wCDIf8AxNbRoo5X3/L/ACD6zT/58x++f/yRi/2prn/Qtwf+DIf/ABNH9qa5/wBC3B/4Mh/8TW1S0cr7/l/kH1mn/wA+Y/fP/wCSMP8AtTXP+hbg/wDBkP8A4ml/tTXP+hbg/wDBkP8A4mtuko5X3/L/ACD6zT/58x++f/yRi/2prn/Qtwf+DIf/ABNJ/amuf9C3B/4Mh/8AE1uUUcr7/l/kH1mn/wA+Y/fP/wCSMP8AtTXP+hbg/wDBkP8A4mj+1Nc/6FuD/wAGQ/8Aia26KOV9/wAv8g+s0/8AnzH75/8AyRif2prn/Qtwf+DIf/E0f2prf/Qtwf8AgyH/AMTW3RRyvv8Al/kH1mn/AM+Y/fP/AOSMT+1Nb/6FuD/wZD/4mj+09c/6FuD/AMGQ/wDia26Wjlff8v8AIPrNP/nzH75//JGH/aeuf9C3B/4Mh/8AE0f2nrn/AELcH/gyH/xNblJRyvv+X+QfWaf/AD5j98//AJIxP7U1v/oW4P8AwZD/AOJrP1fxXqOkRxyX3hxAjnaCl/u59/lrq65j4hX8NnoRikjEktwdqAjgY6t+FHK+/wCX+RzYzH06FCdRUoqy68//AMmULPxxd3qsbbw7vKsF2i95J68Db7UuoeObuw2fafDjJv4H+lk85wV+51B4x1rkfDOppZyXEUh8sTqyrLnGwlSvPHTnqOR1rV8R39nPpTR2s6+azhxiQO2/cTu+XgY4A7mo96+/5f5Hj0eIqNTAOu4U1UW69/v0XPfb11Lw+JDHH/FPsOSObsjkdR9zr7UD4kEqWGgggHB/03p/47WPdeJNLl1MST6dKYNpldXjSX/SJJFaZgpOMMq7AeozmmQ63pflwJdaWspjsfs8aG3RliYSM2c7gWypAycEEH1rXk/vfl/kS89i37vsvnz/APyw3R8RZAoY+HztJxu+2cZxnGdvXBHFaOleNb27ikmt/D0IjjO0yTX4UA4z1K4riNW1WzutGsrOxt3g8l/MZDGqgExIh+YElyWUnceefaun8M3GnppEUVtqsSXKBnlSQtEcnk89cYAHQ9KxquUFo/y/yOnLM3+t4z2EoU3FK91z6vsvfZ1Wi+Lbi51630vU9Phs3uIWlhkjuhMHwcY4H1/Kuurznw1dx33xBt3hZJYI9LZUkGCCd4LEHAzycZxXo1aUJSlG8j2swhTjOLpRsnFPS7W773M3xL/yLup/9e0n/oJoo8S/8i7qf/XtJ/6CaK3RwDPCn/Is6V/17R/ypvjD/kU9a/685f8A0A0vhP8A5FfSf+vaP+VJ4w/5FPWv+vOX/wBANTP4Wb4X+PD1X5iaZ/yK2mf9e0P/AKAK4n4u3E1l4JuLu0ZkuoZY2idTgqScH9Miu20z/kV9M/69of8A0AVw3xm/5J/fH/bj/wDQqldArfxJerKVn4Civ9MilvdTuP8ASI452EESRkvtByTznGTxiuP13wVr3hvVku9HaXULOXhjGNsitggblGcjpgjv1xXs2jfNo2nn/p2i/wDQBV0cHIpNJqz2ITad0eQ+HfhXNdW8lx4kv54ri4be8EBBZR2Bc55+gpPH+mXHhWytJ7TU3c3t0IJv3KozptJOWHJPA6Yr1+vM/jtxoejsf+f8f+i2prUTPSkUIiqowqgAD0Ap1RTTJDD5kpwvA4BPJ4AwKi+3ReaIhHcGUgsEED5IHU4x0FS5JO1xpNlqikR1dVZTkMAw+hpdy8/MOOvPSmIzNZvp7aaxtrNYvtF5KY1ebO1AFLE4HJPHArNuvEUlpr9jp1x9lw4RLhlY5DvnbtB7cc/UVuX1tZ38IivEimjB3AMehHcHsfpUS6PpywPEtpF5blWYY6lcYOevGBUSUm9Gd1GrhowSqRbdn9763v0XS26vc5yDxVdFVWa3hSZnlKgZw0aq5BHvuTBpF8W3K2uZraEXKW3mSJuIAcuirz/dIcGukbSLBvK3WkR8oOE4+6Hzux9cmlbSbBnZmtIWLQi3bK5zGOin2qeWfc6frWBb/hf1d+fb8TB1LWtVshqETCxaezWKUsqPtdZDtAxnIIP5irPiTV7vRrWxJNu0spcSv5Tso2oW4UHPb8K04tH0+K1lto7SIQykGRcE7yOmT1OMCrU9rDPJE80au0RYoT/DkYP5g4p8srbmX1nD80XyXSvfZX91Jd7a3fU57T9cvLnVPKmijht47eKeUrGz7dyFj84O0dOMjmqVp4snu9PneFbT7SLiBIwCWURynClsHO4c5FdB/YGl5BFlGCIxFwSPlAwB16YOKkuNG065GJrOJvkVOBj5Qcgcehpcs+5p9ZwV7+zfTtpbfrrfzZnPrVzDo2szSxQG7012jOwny3IAII7jg8j1qbTr3UJ9du7SdrT7PbpHJlI2DMHBIGSccY/GtBNNsksHskto1tHBDRgcNnrn1qWO2hjuJZ441WaRVV2HVgvQfhmqUZaanPKvQ5ZKMNXt/wCS/dtL0uTUlLSVZwhUU9vDcKBPEkgHIDqDipqSgCmNNsh/y6Qf98ClOnWQI/0SD/vgVbrE1DxDBp+svZ3nlxWy2v2gzsx67tu3FJtLczm4QV5aGgdMsS2TaW//AH7FKNPsgf8Aj0g/74FYx8X6d9pTE8P2A25na43HKnfs27cZ61saZqVnqluZ9PnWeIMULLngjqDmhNPYmFSlN2i1cP7Nss/8ekH/AH7FI2mWLfes7c/WMVdpKZryrsYtjGkXxDs0jVUQaVLgKMD/AFortK462/5KPaf9gqX/ANGiuxop9fU68btS/wAK/Nmd4l/5F3U/+vaT/wBBNFJ4m/5FzU8f8+0n/oJorVHEN8J/8ixpX/XrH/KjxYjy+F9XSNWd2tJVVVGSSVPAFcn8J/FVpqWiw6VcTJHqNmPLEbHBkTsR6+lehbW7A/lSkrqxdKfs5qfZ3OE0/wAXWEWi2NrNZ6wskUMaNjT5CMhQD2rI8Y32leJdAn0xxrduJSp8xdMdiMHPSvU/n/2/1oy/+3+tZ8ku/wCB2SxGGk3J0nr/AHv/ALU4Cy8SaXa2dvbiDWmEUax5/s2QZ2gDP6VN/wAJXpn/AD76z/4LpK7n5/8Ab/WjL/7f60cku/4f8EXtsL/z6f8A4F/9qcN/wlemf8++s/8AgukrmvHDaT4qs7K3kbW7YW1wJ9y6W77vlIx29a9e+f8A2/1oy/8At/rRyy7/AIf8EPbYX/n0/wDwL/7U8+vvEemXVtJD5OsruHDf2bIdp6g/gafL4osTY3EUf9vi6uRsmu209zIU/uLwAo+nv35rvfn/ANv9aPn/ANv9al0m3zX19P8Agj+sYZaezf8A4F/9qebW2r6Rb6rcX0UGsq00KRFBpsmPlJwfyIH4VjRJpa2N3BLJrMkl0hSSb+x3EhJcNktnnpjBr2L5/wDb/Wj5/wDb/Wq5Jd/w/wCCL2+G/wCfb/8AAv8A7U8jY6FLpQs57bUmcSbhMmjshC7gxAA4BOMZFdGPFemDgW2s4/7B0ldz8+f4/wBaMv8A7f60cku/4f8ABD2+G/59v/wL/wC1OH/4SvTP+fbWf/BdJR/wlemf8++s/wDgukruPn/2/wBaPn/2/wBaOSXf8P8Agh7fC/8APp/+Bf8A2pw//CV6Z/z7az/4LpKP+Er0z/n31n/wXSV3GX9X/WjL/wC3+tHJLv8Ah/wQ9vhf+fT/APAv/tTh/wDhK9M/599Z/wDBdJR/wlemf8++s/8Agukrucv/ALf60mX9X/Wjkl3/AA/4Ie3wv/Pp/wDgX/2pw/8Awlemf8+2s/8Aguko/wCEr0z/AJ99Z/8ABdJXcZf/AG/1pcv/ALf60cku/wCH/BD2+F/59P8A8C/+1OG/4SvTP+ffWf8AwXSUf8JXpn/PtrP/AILpK7n5/wDb/Wj5/wDb/Wjkl3/D/gh7fC/8+n/4F/8AanDf8JXpn/PvrP8A4LpKP+Er0z/n31n/AMF0ldz8/wDt/rRl/V/1o5Jd/wAP+CHtsL/z6f8A4F/9qcL/AMJVpn/PvrX/AILpK5Z4dIuJJpb678TXNwQohmfTmzCFfcMADB59a9iy/wDt/rR8/wDt/rSdNvd/h/wTKo8HV0nSb/7e/wDtTxd9P0FhLmXxEzTIyyudMbLs0gkLYxxyMYroNJ1fSNMe9aKPXH+1XBuGDaa42kgDA46cV6T8/wDt/rR8/wDt/rSVJrZ/h/wSYRwMHzRou/8Ai/8AtThv+Er0z/n31n/wXSUn/CV6Z/z76z/4LpK7r5/9v9aPn9X/AFquSXf8P+Cb+3wv/Pp/+Bf/AGpwOhXyap49hubW3vUt49OkiZ7i2aL5jIDjn2ru6cQ567j9c0m0+h/KqhHlRlia6rNOMbJK29/0Rm+JP+Re1P8A69pP/QTRXJ/FTxVa6Zo02mQTI+o3a+WI1OTGh6sfTiitEjmPmrxBI8NwkkLtHIp4ZTgj8av2mv6x5SD+1tQxgf8ALy/+NFFBXQurr2r7R/xNb/8A8CH/AMaRte1jH/IVv/8AwJf/ABooqiRq6/rGP+QtqH/gS/8AjQNe1jP/ACFb/wD8CX/xoooEIde1jP8AyFdQ/wDAl/8AGnR69rH/AEFb/wD8CH/xoooGOfXtX/6Ct/8A+BD/AONNOvaxj/kK3/8A4EP/AI0UUCG/29rH/QV1D/wJf/GnLr2sZ/5Ct/8A+BD/AONFFAxW17V/+grf/wDgQ/8AjSDXtXz/AMhW/wD/AAIf/GiigB517V/+grf/APgQ/wDjR/bur/8AQVv/APwIf/GiigAOu6vn/kK3/wD4EP8A40h17V/+grf/APgQ/wDjRRSYIaNe1jP/ACFdQ/8AAl/8am/t3V9v/IVv/wDwIf8AxooqCyJte1f/AKCt/wD+BD/403+3tY/6Cuof+BL/AONFFADjr2sf9BXUP/Al/wDGlGvav/0Fb/8A8CH/AMaKKAD+3tY/6Ct//wCBL/401te1j/oLah/4Ev8A40UUAINf1j/oLah/4Ev/AI0HX9Ywf+JtqH/gS/8AjRRQAv8Ab+sY/wCQtqH/AIEv/jSNr+sf9BbUP/Al/wDGiigBv9v6xn/kLah/4Ev/AI0o17WN3/IV1D/wJf8AxoooAc2vaxg/8TXUP/Al/wDGqlx4g1nYw/tfUMY/5+X/AMaKKBFLw9LJPO8k0jySMeWckk/iaKKKtCZ//9k=" style="width:140px;border-radius:6px;border:1px solid var(--border);flex-shrink:0" alt="Legion Combatants guide">';
      html += '<div style="flex:1;min-width:160px">';
      html += '<ol style="color:var(--text2);line-height:2.1;margin:0;padding-left:16px">';
      html += '<li>Open <strong>Legion Combatants</strong> in-game</li>';
      html += '<li>Take a screenshot — scroll down and take more if needed</li>';
      html += '<li><span style="color:var(--green)">✅ Fully visible rows</span> will be read correctly</li>';
      html += '<li><span style="color:var(--enemy)">❌ Cut-off rows</span> (like the bottom one in the example) cannot be read — scroll down and screenshot again</li>';
      html += '<li>The scanner only looks at the right side: <span style="color:var(--green)"><strong>Join</strong></span> = added, <span style="color:var(--enemy)"><strong>No engagements</strong></span> = skipped</li>';
      html += '</ol>';
      html += '<div style="margin-top:8px;color:var(--text3);font-size:11px">💡 Select multiple screenshots at once — all processed together.</div>';
      html += '</div></div></div>';
    }

    const inputId = 'ocrFile-' + prefix + '-' + evt.id + '-' + field;
    html += '<div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px">';
    html += '<input type="file" accept="image/*" multiple style="display:none" id="' + inputId + '" onchange="attRunOCR(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'' + field + '\\',this)">';
    html += '<button class="btn btn-primary btn-sm" onclick="attOpenScanner(\\'' + inputId + '\\')">📸 Scan Screenshot</button>';
    html += '</div>';
    // Manual add
    html += '<div style="display:flex;gap:6px">' +
      '<input type="text" id="manualName-' + prefix + '-' + evt.id + '-' + field + '" placeholder="Add name manually" style="flex:1;min-width:0" ' +
      'onkeydown="if(event.key===\\'Enter\\')attAddManualName(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'' + field + '\\')">' +
      '<button class="btn btn-ghost btn-sm" onclick="attAddManualName(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'' + field + '\\')">+ Add</button>' +
      '</div>';
    // OCR preview
    html += '<div id="ocrPreview-' + prefix + '-' + evt.id + '-' + field + '" style="display:none;margin-top:10px"></div>';
  }

  return html;
}

// ════════════ NAME MANAGEMENT ════════════
function attRemoveName(prefix, eventId, field, idx) {
  const evt = ATT[prefix].events.find(e => e.id === eventId);
  if (evt) { evt[field].splice(idx, 1); renderAttEventList(prefix); syncQueuePush(); }
}

function attAddManualName(prefix, eventId, field) {
  const inputEl = document.getElementById('manualName-' + prefix + '-' + eventId + '-' + field);
  const name = inputEl ? inputEl.value.trim() : '';
  if (!name) return;
  const evt = ATT[prefix].events.find(e => e.id === eventId);
  if (!evt) return;
  if (evt[field].find(m => m.name.toLowerCase() === name.toLowerCase())) { toast('Already in list.'); return; }
  evt[field].push({ id: uid(), name });
  if (inputEl) inputEl.value = '';
  renderAttEventList(prefix);
  syncQueuePush();
}

// ════════════ OCR FOR NAMES ════════════
// Reset file input so same file can be re-selected, and handle cancel gracefully
function attOpenScanner(inputId) {
  const input = document.getElementById(inputId);
  if (!input) return;
  input.value = ''; // reset so onchange fires even if same file selected again
  input.click();
}

async function attRunOCR(prefix, eventId, field, fileInput) {
  const files = Array.from(fileInput.files || []);
  // Reset input immediately so retry works even with same file
  fileInput.value = '';

  const previewEl = document.getElementById('ocrPreview-' + prefix + '-' + eventId + '-' + field);

  if (!files.length) {
    // User cancelled — clear any previous scanning message
    if (previewEl) previewEl.style.display = 'none';
    return;
  }
  if (previewEl) { previewEl.style.display = 'block'; previewEl.innerHTML = '<div style="color:var(--text3);font-size:12px">🔍 Scanning ' + files.length + ' image(s)…</div>'; }
  try {
    await ensureTesseract();
    if (typeof Tesseract === 'undefined') throw new Error('OCR not loaded');
    let allNames = [];
    if (field === 'signedUp') {
      // Use canvas crop approach for Legion Combatants screen
      for (const file of files) {
        const names = await parseSignedUpNamesFromCanvas(file);
        names.forEach(n => { if (!allNames.includes(n)) allNames.push(n); });
      }
    } else {
      // Standard OCR for Battlefield Details
      const worker = await Tesseract.createWorker({ logger: () => {} });
      await worker.loadLanguage('eng');
      await worker.initialize('eng');
      await worker.setParameters({ tessedit_pageseg_mode: '6' });
      for (const file of files) {
        const { data: { text } } = await worker.recognize(file);
        const names = parseShowedUpNames(text);
        names.forEach(n => { if (!allNames.includes(n)) allNames.push(n); });
      }
      await worker.terminate();
    }
    if (!allNames.length) {
      if (previewEl) previewEl.innerHTML = '<div style="color:var(--enemy);font-size:12px">⚠ No names detected. Try adding manually.</div>';
      return;
    }
    const evt = ATT[prefix].events.find(e => e.id === eventId);
    const existing = (evt ? evt[field] : []).map(m => m.name.toLowerCase());
    const newNames = allNames.filter(n => !existing.includes(n.toLowerCase()));
    const dupNames = allNames.filter(n => existing.includes(n.toLowerCase()));
    if (previewEl) {
      let h = '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:10px;font-size:12px">';
      h += '<div style="font-weight:600;margin-bottom:8px">Found ' + allNames.length + ' name(s) — ' + newNames.length + ' new:</div>';
      h += '<div style="max-height:160px;overflow-y:auto;margin-bottom:10px">';
      newNames.forEach(n => { h += '<div style="padding:2px 0;color:var(--green)">+ ' + n + '</div>'; });
      if (dupNames.length) dupNames.forEach(n => { h += '<div style="padding:2px 0;color:var(--text3)">↩ ' + n + ' (already added)</div>'; });
      h += '</div>';
      if (newNames.length) {
        const safeNames = encodeURIComponent(JSON.stringify(newNames));
        h += '<button class="btn btn-primary btn-sm" onclick="attConfirmOCR(\\''+prefix+'\\',\\''+eventId+'\\',\\''+field+'\\',\\''+safeNames+'\\')">✅ Add ' + newNames.length + ' name(s)</button> ';
      }
      h += '<button class="btn btn-ghost btn-sm" onclick="this.parentElement.style.display=\\'none\\'">Cancel</button></div>';
      previewEl.innerHTML = h;
    }
  } catch(e) {
    if (previewEl) previewEl.innerHTML = '<div style="color:var(--enemy);font-size:12px">⚠ OCR error: ' + e.message + '</div>';
  }
}

function attConfirmOCR(prefix, eventId, field, encodedNames) {
  try {
    const names = JSON.parse(decodeURIComponent(encodedNames));
    const evt = ATT[prefix].events.find(e => e.id === eventId);
    if (!evt) return;
    names.forEach(name => {
      if (!evt[field].find(m => m.name.toLowerCase() === name.toLowerCase())) {
        evt[field].push({ id: uid(), name });
      }
    });
    renderAttEventList(prefix);
    syncQueuePush();
    toast(names.length + ' name(s) added!');
  } catch(e) { toast('Error adding names.'); }
}

// ── Parse Legion Combatants screen (Signed Up) ──
// PSM 11 (sparse text) correctly reads "Join" and "No" as separate isolated lines.
// Logic: find player name → look ahead up to 6 lines for "Join" (✅) or "No" (❌).
// Handles numeric names like "1913", multi-word names like "Lord Help Us",
// and noise prefixes like "i Ride" → "Ride", "pee Lord Help Us" → "Lord Help Us".
async function parseSignedUpNamesFromCanvas(imageFile) {
  return new Promise((resolve) => {
    const img = new window.Image();
    img.onload = async () => {
      const canvas = document.createElement('canvas');
      const W = img.naturalWidth, H = img.naturalHeight;
      const cropX = Math.floor(W * 0.18);
      canvas.width = W - cropX;
      canvas.height = H;
      canvas.getContext('2d').drawImage(img, -cropX, 0);
      canvas.toBlob(async (blob) => {
        try {
          if (typeof Tesseract === 'undefined') { resolve([]); return; }
          const worker = await Tesseract.createWorker({ logger: () => {} });
          await worker.loadLanguage('eng');
          await worker.initialize('eng');
          await worker.setParameters({ tessedit_pageseg_mode: '11' });
          const { data: { text } } = await worker.recognize(blob);
          await worker.terminate();
          resolve(parseSignedUpNames(text));
        } catch(e) { resolve([]); }
      }, 'image/png');
    };
    img.src = URL.createObjectURL(imageFile);
  });
}

function parseSignedUpNames(text) {
  const lines = text.split(/\\n/).map(l => l.trim()).filter(Boolean);

  const HEADER   = /combatant|combata|30\\/|2\\/10|squad|power|substitute|ph\\s*join/i;
  const JOIN_RE  = /^join$/i;
  const NO_RE    = /^no$/i;
  // Power number: has comma+digits pattern like "1,774" or "51,768" or 5+ plain digits
  const POWER_RE = /\\d,\\d{3}|\\d{5,}/;
  // Short pure number = valid player name (like "1913")
  const SHORT_NUM = /^\\d{2,4}$/;
  // Single-word noise tokens (OCR artifacts, UI words)
  const NOISE_W  = /^(voted|join|no|substitute|squad|power|legion|engagements|dispatched|combatants?|ts|im|j|fi|ons|its|fat|ons|pe|bg|ie|sy|sif|par|bn|rr|ic|fe|be|or|le|the|ay|sy|iy|pee|ons|oye|ones|aa|fa|sl|y|f|r|w)$/i;
  const WORD_RE  = /^[A-Za-z][A-Za-z0-9_\\-]{1,}$/;

  function extractName(rawLine) {
    // Strip leading non-alphanumeric chars (symbols, OCR noise)
    let s = rawLine.replace(/^[^A-Za-z0-9]+/, '');
    // Strip leading short noise word (1-3 chars) like "i ", "pee ", "> V"
    s = s.replace(/^[a-zA-Z]{1,3}\\s+/, '').trim();
    if (SHORT_NUM.test(s)) return s;
    const words = s.split(/\\s+/).filter(w =>
      (WORD_RE.test(w) || SHORT_NUM.test(w)) && !NOISE_W.test(w)
    );
    return words.length ? words.join(' ') : null;
  }

  function isPlayerLine(rawLine) {
    const s = rawLine.trim();
    if (HEADER.test(s)) return false;
    if (JOIN_RE.test(s) || NO_RE.test(s)) return false;
    if (POWER_RE.test(s)) return false;
    const name = extractName(s);
    return !!(name && name.length >= 2);
  }

  const results = [];
  for (let i = 0; i < lines.length; i++) {
    if (!isPlayerLine(lines[i])) continue;
    const name = extractName(lines[i]);
    if (!name) continue;

    let status = null;
    for (let j = i + 1; j < Math.min(i + 7, lines.length); j++) {
      const ahead = lines[j].trim();
      if (JOIN_RE.test(ahead)) { status = 'join'; break; }
      if (NO_RE.test(ahead))   { status = 'no';   break; }
      if (isPlayerLine(ahead)) break;
    }
    if (status) results.push({ name, status });
  }

  const seen = new Set();
  return results
    .filter(r => r.status === 'join' && !seen.has(r.name) && seen.add(r.name))
    .map(r => r.name);
}


// ── Parse Battlefield Details screen (Showed Up) ──
// The ally tab shows: rank number | avatar | name | points
// We extract names by stripping leading numbers, trailing numbers, known UI text
function parseShowedUpNames(text) {
  const lines = text.split(/\\n/).map(l => l.trim()).filter(Boolean);
  const SKIP_RE = /^(ranking|governor|personal\\s*relic|ally|enemy|battlefield|leave|rules|vs|\\d+\\/\\d+|\\+\\d+\\/m|squad\\s*power)/i;
  const NUMBER_RE = /^[\\d,./]+$/;
  const names = [];

  lines.forEach(line => {
    if (SKIP_RE.test(line) || NUMBER_RE.test(line.replace(/,/g,''))) return;
    // Strip leading rank number and trailing points number
    let cleaned = line
      .replace(/^\\d+\\s*/, '')           // leading rank
      .replace(/[\\d,]+\\s*$/, '')        // trailing points
      .replace(/\\[.*?\\]/g, '')          // [ALLIANCE] tags
      .replace(/[⚔🛡👑✅🏆⚡💪🔥]/g, '') // game icons
      .trim();
    const clean = cleanName(cleaned);
    if (clean && clean.length >= 2 && !names.includes(clean)) names.push(clean);
  });
  return names;
}

function cleanName(s) {
  return s.replace(/[^\\w\\sÀ-ÿ\\-_.*~∾≺≻]/g, '').replace(/\\s+/g, ' ').trim();
}

// ════════════ SUMMARY ════════════
// ── Fuzzy name similarity (Levenshtein distance) ──
function nameSimilarity(a, b) {
  a = a.toLowerCase(); b = b.toLowerCase();
  if (a === b) return 1;
  const la = a.length, lb = b.length;
  if (!la || !lb) return 0;
  const dp = Array.from({length: la+1}, (_,i) => Array.from({length: lb+1}, (_,j) => i ? j ? 0 : i : j));
  for (let i=1;i<=la;i++) for (let j=1;j<=lb;j++)
    dp[i][j] = a[i-1]===b[j-1] ? dp[i-1][j-1] : 1+Math.min(dp[i-1][j],dp[i][j-1],dp[i-1][j-1]);
  return 1 - dp[la][lb] / Math.max(la, lb);
}

// Find near-matches between signedUp and showedUp lists (similarity >= 0.75 but not exact)
function findMismatches(signedUp, showedUp) {
  const mismatches = [];
  signedUp.forEach(su => {
    const exactMatch = showedUp.find(sh => sh.name.toLowerCase() === su.name.toLowerCase());
    if (!exactMatch) {
      // Find closest match in showedUp
      let bestMatch = null, bestScore = 0;
      showedUp.forEach(sh => {
        const score = nameSimilarity(su.name, sh.name);
        if (score > bestScore && score >= 0.75) { bestScore = score; bestMatch = sh; }
      });
      if (bestMatch) mismatches.push({ suName: su.name, shName: bestMatch.name, score: bestScore });
    }
  });
  return mismatches;
}

function attMergeName(prefix, eventId, fromName, toName) {
  const evt = ATT[prefix].events.find(e => e.id === eventId);
  if (!evt) return;
  // Rename all occurrences of fromName in both lists to toName
  ['signedUp','showedUp'].forEach(field => {
    evt[field].forEach(m => { if (m.name === fromName) m.name = toName; });
  });
  renderAttSummary(prefix);
  syncQueuePush();
  toast('Names merged: "' + fromName + '" → "' + toName + '"');
}

function renderAttSummary(prefix) {
  const el = document.getElementById(prefix + 'SummaryContent');
  if (!el) return;
  const store = ATT[prefix];
  const userAlliance = (typeof AUTH !== 'undefined') ? AUTH.alliance : null;
  const isAdm = typeof isAdmin === 'function' ? isAdmin() : false;
  const events = isAdm ? store.events :
    store.events.filter(e => !e.alliance || e.alliance === 'ALL' || e.alliance === userAlliance);

  if (!events.length) { el.innerHTML = '<div style="color:var(--text3)">No events yet.</div>'; return; }

  // ── Mismatch warnings across all events ──
  let mismatchHTML = '';
  events.forEach(evt => {
    const mismatches = findMismatches(evt.signedUp||[], evt.showedUp||[]);
    if (mismatches.length) {
      mismatchHTML += '<div style="background:rgba(255,157,77,.08);border:1px solid rgba(255,157,77,.4);border-radius:7px;padding:12px 14px;margin-bottom:14px">';
      mismatchHTML += '<div style="font-weight:600;color:#ff9d4d;margin-bottom:8px">⚠ Possible name mismatches in <em>' + evt.name + '</em></div>';
      mismatchHTML += '<div style="font-size:12px;color:var(--text2)">These names look very similar but didn\\'t match exactly — likely OCR errors:</div>';
      mismatches.forEach(m => {
        const pct = Math.round(m.score * 100);
        mismatchHTML += '<div style="display:flex;align-items:center;gap:10px;margin-top:8px;flex-wrap:wrap">' +
          '<span class="mono" style="color:var(--enemy)">"' + m.suName + '"</span>' +
          '<span style="color:var(--text3)">vs</span>' +
          '<span class="mono" style="color:var(--green)">"' + m.shName + '"</span>' +
          '<span style="color:var(--text3);font-size:11px">(' + pct + '% similar)</span>' +
          '<button class="btn btn-gold btn-sm" onclick="attMergeName(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'' +
          m.suName.replace(/'/g,"\\\\'") + '\\',\\'' + m.shName.replace(/'/g,"\\\\'") + '\\')">' +
          'Merge → "' + m.shName + '"</button>' +
          '</div>';
      });
      mismatchHTML += '</div>';
    }
  });

  // ── Member attendance table ──
  const memberMap = {};
  events.forEach(evt => {
    (evt.signedUp||[]).forEach(m => {
      if (!memberMap[m.name]) memberMap[m.name] = { signedUp:0, showedUp:0 };
      memberMap[m.name].signedUp++;
    });
    (evt.showedUp||[]).forEach(m => {
      if (!memberMap[m.name]) memberMap[m.name] = { signedUp:0, showedUp:0 };
      memberMap[m.name].showedUp++;
    });
  });

  const members = Object.entries(memberMap).sort((a,b) => b[1].showedUp - a[1].showedUp);
  let html = mismatchHTML;
  html += '<div style="overflow-x:auto"><table style="min-width:400px"><thead><tr>' +
    '<th>Name</th><th>Signed Up</th><th>Showed Up</th><th>Attendance</th>' +
    '</tr></thead><tbody>';

  members.forEach(([name, s]) => {
    const pct = s.signedUp > 0 ? Math.round(s.showedUp / s.signedUp * 100) : 0;
    const col = pct >= 80 ? 'var(--green)' : pct >= 50 ? 'var(--gold)' : 'var(--enemy)';
    html += '<tr><td><strong>' + name + '</strong></td>' +
      '<td class="mono">' + s.signedUp + '</td>' +
      '<td class="mono">' + s.showedUp + '</td>' +
      '<td><span class="mono" style="color:' + col + ';font-weight:600">' + pct + '%</span></td></tr>';
  });
  html += '</tbody></table></div>';

  // ── Per-event breakdown ──
  html += '<div style="margin-top:16px"><div class="sec-title" style="margin-bottom:8px">Per Event</div>';
  events.forEach(evt => {
    const su = (evt.signedUp||[]).length;
    const sh = (evt.showedUp||[]).length;
    const absent = (evt.signedUp||[]).filter(m =>
      !(evt.showedUp||[]).find(s => s.name.toLowerCase() === m.name.toLowerCase()));
    html += '<div style="background:var(--bg4);border:1px solid var(--border);border-radius:6px;padding:10px 12px;margin-bottom:8px">' +
      '<div style="font-weight:600">' + evt.name + ' <span style="color:var(--text3);font-size:11px">' + evt.date + '</span></div>' +
      '<div style="font-size:12px;margin-top:6px;display:flex;flex-wrap:wrap;gap:10px">' +
      '<span>' + su + ' signed up</span>' +
      '<span style="color:var(--green)">✅ ' + sh + ' showed up</span>' +
      (absent.length ? '<span style="color:var(--enemy)">❌ ' + absent.length + ' absent: ' +
        absent.map(m => '<strong>' + m.name + '</strong>').join(', ') + '</span>' : '<span style="color:var(--green)">🎉 Full attendance!</span>') +
      '</div></div>';
  });
  html += '</div>';
  el.innerHTML = html;
}

// EXTEND SYNC to include ATT data and passwords
// ════════════════════════════════════════════════════════
const _origSyncSerialize = syncSerialize;
syncSerialize = function() {
  const base = JSON.parse(_origSyncSerialize());
  if (typeof ATT !== 'undefined') { base.att_sw = ATT.sw; base.att_ta = ATT.ta; }
  if (typeof loadedPasswords !== 'undefined') {
    if (loadedPasswords.rallyleader) base.pw_rallyleader = loadedPasswords.rallyleader;
    if (loadedPasswords.r4r5) base.pw_r4r5 = loadedPasswords.r4r5;
    if (loadedPasswords.admin) base.pw_admin = loadedPasswords.admin;
  }
  return JSON.stringify(base);
};

const _origSyncApplyRemote = syncApplyRemote;
syncApplyRemote = function(data) {
  _origSyncApplyRemote(data);
  if (typeof ATT !== 'undefined') {
    if (data.att_sw) ATT.sw = data.att_sw;
    if (data.att_ta) ATT.ta = data.att_ta;
  }
  if (typeof loadedPasswords !== 'undefined') {
    if (data.pw_rallyleader) loadedPasswords.rallyleader = data.pw_rallyleader;
    if (data.pw_r4r5) loadedPasswords.r4r5 = data.pw_r4r5;
    if (data.pw_admin) loadedPasswords.admin = data.pw_admin;
  }
  const active = document.querySelector('.page.active');
  if (active && active.id === 'page-attendance') renderAttendance(ATT_TYPE);
};

document.addEventListener('DOMContentLoaded', initApp);

</script>


<script>
// ═══════════════════════════════════════
// ENEMY SCOUT (sc2*) — any kingdom, read from MightPulse. One upstream call per
// scout (server caches 6 h); alliance rosters and player cards cost 1 call each.
// Our own side comes from the nightly cache, so comparing costs nothing.
// ═══════════════════════════════════════
var SC2 = { kid: '', view: 'overview', board: 'personal_power', sel: null, open: '', all: false,
  data: null, ours: null, recent: [], allies: {}, cards: {}, brief: {}, busy: false };
var SC2_WHALE = 700e6;   // governor power that counts as a whale
var SC2_RALLY = 2700;    // Mystic Trial score that marks a rally-capable governor
var SC2_BOARDS = [['personal_power', 'Governor power'], ['kills', 'Kills'], ['mystic_trial', 'Mystic Trial'],
  ['single_hero', 'Single hero'], ['hero_total', 'Hero total'], ['pet_power', 'Pet power'], ['troop_power', 'Troop power'], ['town_center', 'Town Center']];
var SC2_VIEWS = [['overview', 'Threat overview', 'verdict · pulse · brief'], ['alliances', 'Alliances', 'blocs · rosters'],
  ['players', 'Players', 'top 100 · re-rank'], ['h2h', 'Head-to-head', 'them vs 1057']];

function sc2Esc(s){ return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
function sc2Fmt(v){ v = Number(v) || 0; if (v >= 1e9) return (v / 1e9).toFixed(2) + 'B'; if (v >= 1e6) return (v / 1e6).toFixed(1) + 'M'; return Math.round(v).toLocaleString('en-US'); }
function sc2B(v){ return v ? (Number(v) / 1e9).toFixed(1) : '-'; }
function sc2F(v, pre){ return Number(v) ? (pre || '') + sc2Fmt(v) : '-'; }
function sc2Time(ts){ if (!ts) return '-'; var d = new Date(ts); return String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0') + ' UTC'; }
function sc2Get(path, opt){ return fetch(path, Object.assign({ headers: stateHeaders({ 'Content-Type': 'application/json' }) }, opt || {})).then(function(r){ return r.json(); }); }
function sc2El(id){ return document.getElementById(id); }

function sc2Board(side, key){ var bs = (side && side.boards) || []; for (var i = 0; i < bs.length; i++) if (bs[i].key === key) return bs[i]; return null; }
function sc2Rows(side, key){ var b = sc2Board(side, key); return b ? b.rows : []; }
function sc2Avg(rows, n){ var r = rows.slice(0, n); return r.length ? r.reduce(function(s, x){ return s + x.s; }, 0) / r.length : 0; }

// Numbers we compare on, computed from one side's boards + overview.
function sc2Analyze(side){
  if (!side) return null;
  var pw = sc2Rows(side, 'personal_power'), my = sc2Rows(side, 'mystic_trial'), sh = sc2Rows(side, 'single_hero'), ov = side.overview || {};
  return { ov: ov, top: pw.length ? pw[0].s : 0, topName: pw.length ? pw[0].n : '-', top10: sc2Avg(pw, 10),
    whales: pw.filter(function(r){ return r.s >= SC2_WHALE; }).length,
    rally: my.filter(function(r){ return r.s >= SC2_RALLY; }).length,
    hero: sc2Avg(sh, 20), power: Number(ov.power) || 0, active: Number(ov.active_7d) || 0 };
}
function sc2Verdict(E, O){
  if (!O || !O.top || !O.power) return { label: 'NO BASELINE', col: 'var(--text3)', gap: 0, tot: 0 };
  var gap = E.top / O.top, tot = E.power / O.power, s = Math.max(gap, tot);
  var v = s >= 1.5 ? ['DANGEROUS', '#ff7a6b'] : s >= 1.1 ? ['STRONGER', '#e08d5e'] : s >= 0.9 ? ['EVEN', 'var(--gold)'] : ['WEAKER', '#6fe0a5'];
  return { label: v[0], col: v[1], gap: gap, tot: tot };
}
function sc2Allies(side){
  var my = sc2Rows(side, 'mystic_trial'), rally = {};
  my.forEach(function(r){ if (r.s >= SC2_RALLY && r.t) rally[r.t] = (rally[r.t] || 0) + 1; });
  return sc2Rows(side, 'alliance_power').slice(0, 10).map(function(a){ return { tag: a.t, name: a.n, power: a.s, members: a.m, rally: rally[a.t] || 0 }; });
}
function sc2Call(V, allies){
  var a1 = allies[0] ? allies[0].tag : 'their top alliance';
  var soft = allies.slice(1, 5).filter(function(a){ return !a.rally; }).map(function(a){ return a.tag; }).slice(0, 2).join(' and ');
  if (V.label === 'DANGEROUS') return 'Their top end outweighs ours. Hold the castle, avoid open-field trades with ' + a1 + ', and counter-rally when their top 3 are committed.';
  if (V.label === 'STRONGER') return 'They are heavier overall. Avoid ' + a1 + (soft ? ' and pressure ' + soft + ', who have no rally-capable leaders' : '') + '.';
  if (V.label === 'EVEN') return 'Close match. Rally discipline decides it; watch ' + a1 + (soft ? ' and farm ' + soft : '') + '.';
  if (V.label === 'WEAKER') return 'We outweigh them. Press early and keep rallies on ' + a1 + '.';
  return 'Our own kingdom has no synced data yet. Run Admin, Sync now, to compare.';
}

// ── load ──
function sc2Init(){ sc2Wire(); if (SC2.data) return sc2Render(); sc2Get('/scout/recent').then(function(d){ SC2.recent = (d && d.recent) || []; sc2Render(); }).catch(function(){ sc2Render(); }); }
function sc2Run(kid, fresh){
  kid = String(kid || '').replace(/[^0-9]/g, '');
  if (!kid) { toast('Enter a kingdom number.'); return; }
  if (SC2.busy) return;
  SC2.busy = true; SC2.kid = kid; SC2.sel = null; SC2.open = ''; SC2.all = false;
  sc2El('sc2Head').innerHTML = ''; sc2El('sc2Tabs').innerHTML = '';
  sc2El('sc2Body').innerHTML = '<div class="bstatCard"><div class="lkEmpty"><div class="sc2Spin"></div>Scouting Kingdom ' + sc2Esc(kid) + ' on MightPulse...</div></div>';
  sc2Get('/scout/kingdom?kid=' + kid + (fresh ? '&fresh=1' : '')).then(function(d){
    SC2.busy = false;
    if (!d || !d.ok) { sc2El('sc2Body').innerHTML = '<div class="bstatCard"><div class="lkEmpty">Could not scout Kingdom ' + sc2Esc(kid) + ': ' + sc2Esc(sc2Err(d && d.error)) + '</div></div>'; return; }
    SC2.data = d.enemy; SC2.ours = d.ours; SC2.recent = d.recent || SC2.recent; SC2.meta = { cached: d.cached, calls: d.calls };
    sc2Render();
  }).catch(function(e){ SC2.busy = false; sc2El('sc2Body').innerHTML = '<div class="bstatCard"><div class="lkEmpty">Scout failed: ' + sc2Esc(e.message) + '</div></div>'; });
}
function sc2Err(e){
  if (e === 'http-404') return 'MightPulse does not know that kingdom.';
  if (e === 'rate-limited') return 'MightPulse rate limit hit. Try again in a minute.';
  return e || 'unknown error';
}

// ── render ──
function sc2Render(){
  var rc = sc2El('sc2Recent');
  if (rc) rc.innerHTML = SC2.recent.length ? '<span class="sc2Lbl">RECENT</span>' + SC2.recent.map(function(r){
    return '<button class="sc2Chip" data-sc="recent" data-kid="' + sc2Esc(r.kid) + '">' + sc2Esc(r.kid) + (r.name ? ' · ' + sc2Esc(r.name) : '') + '</button>'; }).join('') : '';
  var tabs = sc2El('sc2Tabs'), body = sc2El('sc2Body'), head = sc2El('sc2Head');
  if (!SC2.data) { if (tabs) tabs.innerHTML = ''; head.innerHTML = ''; body.innerHTML = '<div class="bstatCard"><div class="lkEmpty">Enter a kingdom number and press Scout. One scout costs 1 MightPulse call and is kept for 6 hours.</div></div>'; return; }
  var E = sc2Analyze(SC2.data), O = sc2Analyze(SC2.ours), V = sc2Verdict(E, O);
  tabs.innerHTML = SC2_VIEWS.map(function(v){ return '<div class="bstatSubtab' + (SC2.view === v[0] ? ' active' : '') + '" data-sc="view" data-v="' + v[0] + '">' + v[1] + '<i>' + v[2] + '</i></div>'; }).join('');
  var view = SC2.view === 'alliances' ? sc2ViewAllies(E, O) : SC2.view === 'players' ? sc2ViewPlayers(E, O) : SC2.view === 'h2h' ? sc2ViewH2H(E, O) : sc2ViewOverview(E, O, V);
  head.innerHTML = sc2Status() + sc2Head(E, V);
  body.innerHTML = view;
}
function sc2Status(){
  var at = SC2.data.at || 0;
  return '<div class="sc2Status"><span><i class="sc2Live"></i>Fetched ' + sc2Time(at) + ' from MightPulse' + (SC2.meta && SC2.meta.cached ? ' (cached)' : '') + '</span>'
    + '<span>Kept until ' + sc2Time(at + 6 * 3600000) + '</span><span>This scout: <b>' + (SC2.meta && SC2.meta.cached ? '0 calls' : '1 call') + '</b> · alliance roster +1 · player card +1</span>'
    + '<button class="bstatBtnGhost" data-sc="fresh">Re-scout now</button></div>';
}
function sc2Head(E, V){
  var ov = E.ov, chips = [];
  if (ov.player_count) chips.push(Number(ov.player_count).toLocaleString('en-US') + ' players');
  if (ov.alliance_count) chips.push(ov.alliance_count + ' alliances');
  if (ov.age_days) chips.push(ov.age_days + ' days old');
  return '<div class="sc2Hero"><div class="sc2HeroL"><div class="sc2Shield">' + sc2Esc(SC2.kid) + '</div><div><div class="sc2Name">' + sc2Esc(ov.name || ('Kingdom ' + SC2.kid)) + '</div><div class="sc2Chips">'
    + chips.map(function(c){ return '<span>' + sc2Esc(c) + '</span>'; }).join('') + (ov.health ? '<span class="h">Health ' + sc2Esc(ov.health) + '</span>' : '') + '</div></div></div>'
    + '<div class="sc2HeroR"><div><div class="sc2K">THREAT</div><div class="sc2Verdict" style="color:' + V.col + '">' + V.label + '</div></div>'
    + (V.gap ? '<div><div class="sc2Big" style="color:' + V.col + '">' + V.gap.toFixed(1) + 'x</div><div class="sc2Sub">their #1 vs our #1</div></div>'
      + '<div><div class="sc2Big" style="color:' + V.col + '">' + V.tot.toFixed(2) + 'x</div><div class="sc2Sub">total power vs 1057</div></div>' : '') + '</div></div>';
}
function sc2ViewOverview(E, O, V){
  var allies = sc2Allies(SC2.data), o = O || {};
  var grades = [['WHALES', E.whales, o.whales, 'governors over 700M'], ['RALLY-CAPABLE', E.rally, o.rally, 'Mystic Trial ' + SC2_RALLY.toLocaleString('en-US') + '+'],
    ['HERO DEPTH', sc2Fmt(E.hero), O ? sc2Fmt(o.hero) : '-', 'avg single hero, top 20'], ['ACTIVE 7 DAYS', E.active, O ? o.active : '-', 'players seen this week']];
  var g = '<div class="bstatCard"><div class="bstatCardT">Threat read <span class="bstatHint">computed from their boards · enemy vs 1057</span></div><div class="sc2Grades">'
    + grades.map(function(x){ return '<div class="sc2Grade"><div class="sc2K">' + x[0] + '</div><div><b class="e">' + x[1] + '</b> <span>vs</span> <b class="o">' + (x[2] == null ? '-' : x[2]) + '</b></div><div class="sc2Sub">' + x[3] + '</div></div>'; }).join('')
    + '</div><div class="sc2Call"><span>CALL</span>' + sc2Esc(sc2Call(V, allies)) + '</div></div>';
  var P = [['Troops', 'troop_power'], ['Hero total', 'hero_total'], ['Research', 'research_power'], ['Masters', 'master_power'], ['Pets', 'pet_power'], ['Gov. gear', 'governor_gear_power']];
  var eo = E.ov, oo = o.ov || {}, max = 1;
  P.forEach(function(p){ max = Math.max(max, Number(eo[p[1]]) || 0, Number(oo[p[1]]) || 0); });
  var parts = '<div class="bstatCard"><div class="bstatCardT">Where their power sits <span class="bstatHint">billions · enemy / ours</span></div>'
    + P.filter(function(p){ return Number(eo[p[1]]) || Number(oo[p[1]]); }).map(function(p){ var e = Number(eo[p[1]]) || 0, w = Number(oo[p[1]]) || 0;
      return '<div class="sc2Part"><span>' + p[0] + '</span><div><i class="e" style="width:' + (e / max * 100).toFixed(1) + '%"></i><i class="o" style="width:' + (w / max * 100).toFixed(1) + '%"></i></div><b><em class="e">' + sc2B(e) + '</em> / <em class="o">' + sc2B(w) + '</em></b></div>'; }).join('') + '</div>';
  var K = [['TOTAL POWER', sc2F(eo.power), sc2F(oo.power)], ['POWER GAIN 7D', sc2F(eo.power_gain_7d, '+'), sc2F(oo.power_gain_7d, '+')], ['KILLS', sc2F(eo.kills), sc2F(oo.kills)],
    ['TC PUSHERS 7D', eo.tc_pushers_7d || '-', oo.tc_pushers_7d || '-'], ['ACTIVE 30D', eo.active_30d || '-', oo.active_30d || '-'], ['HEALTH', eo.health || '-', oo.health || '-']];
  var pulse = '<div class="bstatCard"><div class="bstatCardT">Kingdom pulse <span class="bstatHint">enemy / ours</span></div><div class="sc2Pulse">'
    + K.map(function(k){ return '<div><div class="sc2K">' + k[0] + '</div><b class="e">' + sc2Esc(k[1]) + '</b> <b class="o sm">/ ' + sc2Esc(k[2]) + '</b></div>'; }).join('') + '</div></div>';
  var br = SC2.brief[SC2.kid];
  var brief = '<div class="bstatCard"><div class="bstatCardT">Tactical brief</div>' + (br && br.text ? '<div class="sc2Brief">' + sc2Esc(br.text) + '</div>'
    : '<div class="sc2Row"><button class="bstatBtnGold" data-sc="brief"' + (br && br.busy ? ' disabled' : '') + '>' + (br && br.busy ? 'Writing...' : 'Generate brief') + '</button><span class="sc2Sub">' + sc2Esc((br && br.err) || 'Writes a short war plan from the numbers above.') + '</span></div>') + '</div>';
  return g + '<div class="sc2Two">' + parts + pulse + '</div>' + brief;
}
function sc2ViewAllies(){
  var allies = sc2Allies(SC2.data), max = allies.length ? allies[0].power : 1;
  if (!allies.length) return '<div class="bstatCard"><div class="lkEmpty">No alliance board in this scout.</div></div>';
  return '<div class="bstatCard"><div class="bstatCardT">Alliance blocs <span class="bstatHint">alliance power board · open one to load its roster (+1 call, kept 6 h)</span></div>'
    + allies.map(function(a, i){ var open = SC2.open === a.tag, r = SC2.allies[a.tag];
      var inner = !open ? '' : !r ? '<div class="sc2Roster"><div class="sc2Sub">Loading roster...</div></div>' : r.error ? '<div class="sc2Roster"><div class="sc2Sub">Roster unavailable: ' + sc2Esc(sc2Err(r.error)) + '</div></div>'
        : '<div class="sc2Roster"><div class="sc2K">ROSTER · TOP 8 OF ' + (r.count || r.members.length) + ' · LOADED ' + sc2Time(r.at) + '</div>' + r.members.slice(0, 8).map(function(m){
          return '<div class="sc2RosterRow"><span>' + sc2Esc(m.name) + '</span><b>' + sc2Fmt(m.power) + '</b><i>' + sc2Esc(m.igRank || '') + '</i></div>'; }).join('') + '</div>';
      return '<button class="sc2Ally' + (open ? ' on' : '') + '" data-sc="ally" data-tag="' + sc2Esc(a.tag) + '"><span class="r">' + (i + 1) + '</span><span class="t">' + sc2Esc(a.tag) + '</span>'
        + '<span class="mxScoreBar' + (i ? ' dim' : '') + '"><i style="width:' + (a.power / max * 100).toFixed(1) + '%"></i></span><b>' + sc2Fmt(a.power) + '</b><span>' + (a.members || '-') + ' mem</span><span class="rl">' + a.rally + ' leaders</span><span>' + (open ? '-' : '+') + '</span></button>' + inner; }).join('')
    + '<div class="sc2Sub" style="margin-top:8px">Leaders = governors with Mystic Trial ' + SC2_RALLY.toLocaleString('en-US') + '+ on the board.</div></div>';
}
function sc2PlayerMap(){
  var m = {};
  SC2_BOARDS.forEach(function(b){ sc2Rows(SC2.data, b[0]).forEach(function(r){ var k = r.g || r.n; (m[k] = m[k] || { n: r.n, t: r.t, g: r.g })[b[0]] = r.s; }); });
  return m;
}
function sc2ViewPlayers(E, O){
  var map = sc2PlayerMap(), rows = sc2Rows(SC2.data, SC2.board), ourTop = O ? O.top : 0;
  var chips = SC2_BOARDS.filter(function(b){ return sc2Board(SC2.data, b[0]); }).map(function(b){ return '<button class="lkChip' + (SC2.board === b[0] ? ' on' : '') + '" data-sc="board" data-b="' + b[0] + '">' + b[1] + '</button>'; }).join('');
  var lim = SC2.all ? rows.length : Math.min(25, rows.length), label = (SC2_BOARDS.filter(function(b){ return b[0] === SC2.board; })[0] || [0, 'Score'])[1];
  var tr = rows.slice(0, lim).map(function(r){ var p = map[r.g || r.n] || {}, pw = p.personal_power || 0, ratio = ourTop && pw ? pw / ourTop : 0;
    return '<tr class="sc2Tr' + (SC2.sel === String(r.g || r.n) ? ' on' : '') + '" data-sc="player" data-id="' + sc2Esc(r.g || r.n) + '"><td class="mono">' + r.r + '</td><td><b>' + sc2Esc(r.n) + '</b></td><td class="t">' + sc2Esc(r.t) + '</td>'
      + '<td class="num g">' + (SC2.board === 'mystic_trial' || SC2.board === 'town_center' ? Number(r.s).toLocaleString('en-US') : sc2Fmt(r.s)) + '</td><td class="num">' + (pw ? sc2Fmt(pw) : '-') + '</td>'
      + '<td class="num">' + (ratio ? '<span class="sc2Ratio ' + (ratio >= 1 ? 'hi' : 'lo') + '">' + ratio.toFixed(ratio >= 1 ? 1 : 2) + 'x</span>' : '-') + '</td></tr>'; }).join('');
  var table = '<div class="bstatCard lkList"><div class="lkChips" style="margin-bottom:12px">' + chips + '</div><div class="sc2TblWrap"><table class="sc2Tbl"><thead><tr><th>#</th><th>PLAYER</th><th>ALLY</th><th class="num">' + sc2Esc(label.toUpperCase()) + '</th><th class="num">POWER</th><th class="num">VS OUR #1</th></tr></thead><tbody>' + tr + '</tbody></table></div>'
    + (rows.length > 25 ? '<button class="bstatBtnGhost" data-sc="all" style="margin-top:10px">' + (SC2.all ? 'Top 25 only' : 'Show all ' + rows.length) + '</button>' : '') + '</div>';
  return '<div class="lkWrap">' + table + '<div class="bstatCard lkSide sc2Card">' + sc2PlayerCard(map) + '</div></div>';
}
function sc2PlayerCard(map){
  var p = SC2.sel && map[SC2.sel];
  if (!p) return '<div class="lkEmpty">Click a player for their card.</div>';
  var c = p.g && SC2.cards[p.g], stat = function(l, v){ return '<div class="lkStat"><div class="lkStatL">' + l + '</div><div class="lkStatV">' + v + '</div></div>'; };
  var h = '<div class="sc2K">PLAYER CARD</div><div class="lkDName">' + sc2Esc(p.n) + '</div><div class="lkDSub">[' + sc2Esc(p.t || '-') + '] · K' + sc2Esc(SC2.kid) + (p.g ? ' · ID ' + sc2Esc(p.g) : '') + '</div>'
    + '<div class="lkGrid">' + stat('POWER', p.personal_power ? sc2Fmt(p.personal_power) : '-') + stat('KILLS', p.kills ? sc2Fmt(p.kills) : '-')
    + stat('MYSTIC TRIAL', p.mystic_trial ? Number(p.mystic_trial).toLocaleString('en-US') : '-') + stat('PET POWER', p.pet_power ? sc2Fmt(p.pet_power) : '-') + '</div>';
  if (!p.g) return h;
  if (!c) return h + '<button class="sc2Load" data-sc="card" data-id="' + sc2Esc(p.g) + '">Load heroes and gear · 1 call</button>';
  if (c.busy) return h + '<div class="sc2Sub" style="margin-top:12px">Loading card...</div>';
  if (c.error) return h + '<div class="sc2Sub" style="margin-top:12px">Card unavailable: ' + sc2Esc(sc2Err(c.error)) + '</div>';
  var heroes = (c.heroes || []).slice(0, 5);
  return h + '<div class="sc2K" style="margin-top:14px">HEROES</div>' + heroes.map(function(x){ var g = x.gear || [], red = g.filter(function(i){ return i.red; }).length;
    return '<div class="kdHero"><b>' + sc2Esc(x.name) + '</b> <span class="sc2Sub">lv ' + (x.level || '-') + (x.stars != null ? ' · ' + x.stars + ' stars' : '') + (g.length ? ' · gear ' + red + '/' + g.length + ' red' : '') + '</span></div>'; }).join('')
    + (c.base && c.base.tc ? '<div class="sc2Sub" style="margin-top:8px">Town Center ' + c.base.tc + '</div>' : '') + '<div class="sc2Sub" style="margin-top:8px">Loaded ' + sc2Time(c.at) + ' · kept 2 h</div>';
}
function sc2ViewH2H(E, O){
  if (!O) return '<div class="bstatCard"><div class="lkEmpty">Our own kingdom has no synced data yet. Run Admin, Sync now, then scout again.</div></div>';
  var eo = E.ov, oo = O.ov;
  var H = [['TOTAL POWER', E.power, O.power, 1], ['#1 GOVERNOR', E.top, O.top, 1], ['TOP 10 AVG', E.top10, O.top10, 1], ['KILLS', eo.kills, oo.kills, 1], ['TROOPS', eo.troop_power, oo.troop_power, 1],
    ['HERO TOTAL', eo.hero_total, oo.hero_total, 1], ['PETS', eo.pet_power, oo.pet_power, 1], ['WHALES', E.whales, O.whales, 0], ['RALLY-CAPABLE', E.rally, O.rally, 0], ['ACTIVE 7D', E.active, O.active, 0]];
  return '<div class="bstatCard"><div class="sc2H2HTop"><div><b class="e">K' + sc2Esc(SC2.kid) + ' ' + sc2Esc(eo.name || '') + '</b><div class="sc2Sub">scouted ' + sc2Time(SC2.data.at) + '</div></div><div class="sc2Vs">VS</div>'
    + '<div class="r"><b class="o">K1057 ' + sc2Esc(oo.name || '') + '</b><div class="sc2Sub">nightly copy · ' + sc2Time(SC2.ours.at) + '</div></div></div>'
    + H.map(function(r){ var e = Number(r[1]) || 0, o = Number(r[2]) || 0, m = Math.max(e, o, 1), ew = e > o, f = function(v){ return r[3] ? sc2Fmt(v) : String(v); };
      return '<div class="sc2H2H"><div class="l"><b class="' + (ew ? 'e' : 'n') + '">' + f(e) + '</b><span class="bar rtl"><i class="' + (ew ? 'e' : 'n') + '" style="width:' + (e / m * 100).toFixed(1) + '%"></i></span></div><div class="m">' + r[0] + '</div>'
        + '<div class="l"><span class="bar"><i class="' + (!ew ? 'o' : 'n') + '" style="width:' + (o / m * 100).toFixed(1) + '%"></i></span><b class="' + (!ew ? 'o' : 'n') + '">' + f(o) + '</b></div></div>'; }).join('') + '</div>';
}

// ── actions ──
function sc2LoadAlly(tag){
  if (SC2.allies[tag]) return;
  sc2Get('/scout/alliance?kid=' + SC2.kid + '&tag=' + encodeURIComponent(tag)).then(function(d){ SC2.allies[tag] = d && d.ok ? d.alliance : { error: (d && d.error) || 'error' }; sc2Render(); })
    .catch(function(e){ SC2.allies[tag] = { error: e.message }; sc2Render(); });
}
function sc2LoadCard(id){
  SC2.cards[id] = { busy: true }; sc2Render();
  sc2Get('/scout/player?id=' + encodeURIComponent(id)).then(function(d){ SC2.cards[id] = d && d.ok ? d.card : { error: (d && d.error) || 'error' }; sc2Render(); })
    .catch(function(e){ SC2.cards[id] = { error: e.message }; sc2Render(); });
}
function sc2Brief(){
  var E = sc2Analyze(SC2.data), O = sc2Analyze(SC2.ours), V = sc2Verdict(E, O), kid = SC2.kid;
  SC2.brief[kid] = { busy: true }; sc2Render();
  var payload = { kingdom: kid, name: E.ov.name || '', snapshot: SC2.data.at, threat: V.label, topGap: V.gap ? V.gap.toFixed(2) + 'x' : 'n/a', totalGap: V.tot ? V.tot.toFixed(2) + 'x' : 'n/a',
    enemy: { power: sc2Fmt(E.power), top: E.topName + ' ' + sc2Fmt(E.top), whales: E.whales, rallyCapable: E.rally, active7d: E.active, health: E.ov.health || '' },
    ours: O ? { power: sc2Fmt(O.power), top: O.topName + ' ' + sc2Fmt(O.top), whales: O.whales, rallyCapable: O.rally, active7d: O.active, health: O.ov.health || '' } : null,
    alliances: sc2Allies(SC2.data).slice(0, 6).map(function(a){ return { tag: a.tag, power: sc2Fmt(a.power), members: a.members, rallyCapable: a.rally }; }) };
  sc2Get('/scout/brief', { method: 'POST', body: JSON.stringify({ payload: payload }) }).then(function(d){
    SC2.brief[kid] = d && d.ok ? { text: d.brief } : { err: 'Brief unavailable: ' + ((d && d.error) || 'error') }; sc2Render();
  }).catch(function(e){ SC2.brief[kid] = { err: 'Brief failed: ' + e.message }; sc2Render(); });
}
function sc2Wire(){
  var pg = sc2El('page-scout'); if (!pg || pg._wired) return; pg._wired = true;
  var form = sc2El('sc2Form');
  if (form) form.addEventListener('submit', function(e){ e.preventDefault(); sc2Run(sc2El('sc2Kid').value); });
  pg.addEventListener('click', function(e){
    var b = e.target.closest('[data-sc]'); if (!b) return;
    var a = b.getAttribute('data-sc');
    if (a === 'recent') { sc2El('sc2Kid').value = b.getAttribute('data-kid'); return sc2Run(b.getAttribute('data-kid')); }
    if (a === 'fresh') return sc2Run(SC2.kid, true);
    if (a === 'view') { SC2.view = b.getAttribute('data-v'); return sc2Render(); }
    if (a === 'board') { SC2.board = b.getAttribute('data-b'); return sc2Render(); }
    if (a === 'all') { SC2.all = !SC2.all; return sc2Render(); }
    if (a === 'player') { SC2.sel = b.getAttribute('data-id'); return sc2Render(); }
    if (a === 'card') return sc2LoadCard(b.getAttribute('data-id'));
    if (a === 'brief') return sc2Brief();
    if (a === 'ally') { var t = b.getAttribute('data-tag'); SC2.open = SC2.open === t ? '' : t; sc2Render(); if (SC2.open) sc2LoadAlly(t); }
  });
}

</script>

<div id="page-scout" class="page">
  <div class="sc2Top">
    <div style="flex:1 1 420px"><h1 class="lkTitle">Enemy scout</h1><p class="rvLede">Look up any kingdom on MightPulse and compare it with ours. One scout costs one call and is kept for 6 hours.</p></div>
    <form class="sc2Form" id="sc2Form">
      <div><label for="sc2Kid">KINGDOM NUMBER</label><input id="sc2Kid" inputmode="numeric" autocomplete="off" placeholder="924"></div>
      <button type="submit" class="bstatBtnPrimary" style="height:46px">Scout</button>
      <div class="sc2Recent" id="sc2Recent"></div>
    </form>
  </div>
  <div id="sc2Head"></div>
  <div class="bstatSubtabs" id="sc2Tabs"></div>
  <div id="sc2Body"></div>
</div>


<!-- ADMIN PAGE -->
<!-- ══════════════ KINGDOM (all players) — cached MightPulse data ══════════════ -->
<div id="page-kingdom" class="page">
  <div class="lkHead"><div><h1 class="lkTitle" id="rvKdH1">Kingdom</h1><p class="rvLede">Kingdom 1057 from MightPulse, synced every night. Your alliances are in gold.</p></div><div class="lkSync" id="rvKdSync" style="display:none"><span class="mxLive" aria-hidden="true"></span><span id="rvKdSyncT"></span></div></div>
  <div class="bstatSubtabs">
    <div class="bstatSubtab active" data-p="overview">Overview</div>
    <div class="bstatSubtab" data-p="boards">Leaderboards</div>
    <div class="bstatSubtab" data-p="events">Alliance events</div>
  </div>
  <div class="kdPane" id="kdPane-overview"></div>
  <div class="kdPane" id="kdPane-boards" style="display:none"></div>
  <div class="kdPane" id="kdPane-events" style="display:none"></div>
</div>

<!-- ══════════════ PLAYER LOOKUP (rally leader+) ══════════════ -->
<div id="page-lookup" class="page">
  <div class="lkHead">
    <div><h1 class="lkTitle">Lookup</h1><p class="rvLede">Everyone in Kingdom 1057 from our own roster. Open a player for heroes, gear and kingdom ranks.</p></div>
    <div class="lkSync"><span class="mxLive" aria-hidden="true"></span><span id="lkMeta">Loading...</span></div>
  </div>
  <div class="lkBar">
    <label for="lkQ" class="lkSr">Search by name or Player ID</label>
    <input id="lkQ" type="text" placeholder="Search by name or Player ID" autocomplete="off">
    <div id="lkChips" class="lkChips" role="group" aria-label="Alliance filter"></div>
  </div>
  <div class="lkWrap">
    <div class="bstatCard lkList"><div class="lkCols"><span>PLAYER</span><span>ALLIANCE</span><span>POWER</span><span>TC</span><span>ROLE</span></div><div id="lkRows"></div></div>
    <div class="bstatCard lkSide" id="lkDetail"></div>
  </div>
</div>

<style id="lkCSS">
.lkHead{display:flex;flex-wrap:wrap;align-items:flex-end;gap:14px;justify-content:space-between;margin-bottom:18px}
.lkKick{font-size:11.5px;letter-spacing:.2em;color:var(--gold);font-weight:600}
.lkTitle{font-family:var(--head);font-size:32px;margin-top:4px}
.lkSync{display:flex;align-items:center;gap:6px;padding:8px 14px;border-radius:12px;background:rgba(62,207,130,.08);border:1px solid rgba(62,207,130,.3);font-size:13px}
.lkBar{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:16px}
.lkBar input{flex:1 1 300px;height:46px;border-radius:12px;font-size:15px}
.lkSr{position:absolute;left:-9999px}
.lkChips{display:flex;flex-wrap:wrap;gap:6px}
.lkChip{min-height:40px;min-width:48px;padding:0 12px;border-radius:10px;border:1px solid var(--border2);background:transparent;color:var(--text2);font:700 13px var(--body);cursor:pointer;transition:all .25s}
.lkChip.on{background:var(--gold);border-color:var(--gold);color:#1a0f08}
.lkWrap{display:flex;flex-wrap:wrap;gap:18px;align-items:flex-start}
.lkList,.lkMain{flex:999 1 600px;min-width:0}
.lkMain{display:flex;flex-direction:column;gap:0}
.lkSide,.lkSide2{flex:1 1 300px;min-width:0}
.lkCols,.lkRow{display:grid;grid-template-columns:1.6fr .7fr 1fr .5fr .8fr;gap:10px;align-items:center}
.lkCols{padding:4px 12px 10px;font-size:10.5px;letter-spacing:.14em;color:var(--text3);font-weight:600}
.lkRow{width:100%;padding:8px 12px;margin-bottom:5px;border-radius:10px;border:1px solid transparent;background:rgba(13,10,8,.35);color:var(--text);font-family:var(--body);text-align:left;cursor:pointer;transition:background .2s,border-color .2s}
.lkRow:hover,.lkRow.on{border-color:rgba(217,166,72,.4);background:rgba(217,166,72,.07)}
.lkWho{display:flex;align-items:center;gap:10px;min-width:0}.lkWho b{display:block;font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.lkWho i{display:block;font-style:normal;font-family:var(--mono);font-size:11px;color:var(--text3)}
.lkAv{width:34px;height:34px;flex:0 0 auto;border-radius:10px;display:flex;align-items:center;justify-content:center;background:linear-gradient(135deg,#3a2c1e,#211811);border:1px solid var(--border2);font-family:var(--head);font-weight:700;color:var(--gold)}
.lkAv.big{width:54px;height:54px;font-size:22px;border-radius:14px}
.lkTag{font-weight:700;color:var(--gold)}.lkPow b{font-family:var(--num);font-size:16px}.lkTc{font-family:var(--mono);font-size:12.5px}
.lkRole{font-size:12px;font-weight:700;color:var(--text3)}.lkRole.admin{color:var(--gold)}.lkRole.r4r5{color:var(--accent2)}.lkRole.rallyleader{color:#8cc4ff}
.lkEmpty{padding:22px;text-align:center;color:var(--text3)}
.lkDHead{display:flex;align-items:center;gap:12px}.lkDName{font-family:var(--head);font-size:19px;font-weight:700}.lkDSub{font-size:12.5px;color:var(--text3)}
.lkGrid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:14px}
.lkStat{padding:12px;border-radius:12px;background:rgba(13,10,8,.5)}.lkStatL{font-size:10.5px;letter-spacing:.14em;color:var(--text3);font-weight:600}.lkStatV{font-family:var(--num);font-weight:700;font-size:20px;margin-top:2px}
.rsStats{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;text-align:center}.rsStats div{padding:10px 4px;border-radius:10px;background:rgba(13,10,8,.5)}.rsStats b{display:block;font-size:20px}.rsStats span{font-size:11.5px;color:var(--text3)}
.rsLbl{display:block;font-size:12px;color:var(--text3);margin-bottom:8px}.rsLbl input{display:block;width:100%;margin-top:4px;height:40px}
.rsReq{display:flex;flex-wrap:wrap;align-items:center;gap:10px;padding:14px 16px;margin-bottom:12px;border-radius:12px;background:rgba(184,66,58,.12);border:1px solid rgba(224,141,94,.4)}
.rsRow{display:grid;grid-template-columns:1.3fr 2.2fr 1fr 1fr;gap:10px;align-items:center;padding:8px 12px;margin-bottom:5px;border-radius:10px;background:rgba(13,10,8,.35)}
.rsRow.dim{opacity:.55}.rsWho b{display:block;font-size:14px}.rsWho i{display:block;font-style:normal;font-size:11.5px;color:var(--text3)}
.rsRoles{display:flex;flex-wrap:wrap;gap:4px}
.rsRoleBtn{min-height:34px;padding:0 9px;border-radius:8px;border:1px solid var(--border);background:transparent;color:var(--text3);font:600 12px var(--body);cursor:pointer;transition:all .25s}
.rsRoleBtn.on{border-color:var(--gold);background:rgba(217,166,72,.18);color:var(--text)}
.rsPin{font-size:12px;font-weight:600;color:var(--text3)}.rsPin.set{color:#6fe0a5}.rsPin.waiting{color:var(--gold)}
.rsActs{display:flex;flex-wrap:wrap;gap:6px;justify-content:flex-end}
.rsAud{display:flex;justify-content:space-between;gap:10px;font-size:12.5px;color:var(--text2);padding:3px 0}.rsAud .mono{color:var(--text3);font-size:11.5px}
.kdHead{font-family:var(--head);font-size:20px;font-weight:700;margin-bottom:12px}
#page-kingdom .bstatSubtabs{display:flex;gap:6px;margin-bottom:18px;border-bottom:1px solid var(--border);flex-wrap:wrap}
#page-kingdom .bstatSubtab{font-family:var(--head);font-size:11.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase;padding:10px 16px;cursor:pointer;color:var(--text3);border-bottom:2px solid transparent}
#page-kingdom .bstatSubtab.active{color:var(--gold)}
.kdTiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}
.kdTile{padding:14px;border-radius:14px;background:var(--bg3);border:1px solid var(--border)}.kdTileV{font-family:var(--num);font-weight:700;font-size:26px}
.kdBar{display:grid;grid-template-columns:minmax(120px,1.3fr) 1fr 90px;gap:10px;align-items:center;font-size:13px;margin:6px 0}.kdBar b{text-align:right;font-family:var(--num);font-size:15px}
.kdBarL{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.mxScoreBar.dim i{background:rgba(200,184,156,.35)}
.kdRow{display:grid;grid-template-columns:38px 1.4fr 70px 1fr 80px;gap:10px;align-items:center;padding:6px 10px;margin-bottom:4px;border-radius:9px;background:rgba(13,10,8,.35);font-size:13.5px}
.kdRow.me{background:rgba(217,166,72,.13);border:1px solid rgba(217,166,72,.45)}.kdRow b{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.kdOurs{color:var(--gold)}.kdVal{text-align:right;font-family:var(--num);font-weight:700;font-size:15px}
.kdAllyRow{display:grid;grid-template-columns:52px 1fr 70px 70px;gap:8px;align-items:center;width:100%;padding:8px 10px;margin-bottom:4px;border-radius:9px;border:1px solid transparent;background:rgba(13,10,8,.35);color:var(--text);font:500 13px var(--body);cursor:pointer;text-align:left}
.kdAllyRow.on{border-color:rgba(217,166,72,.5);background:rgba(217,166,72,.1)}
.kdHero{padding:8px 10px;margin-top:6px;border-radius:10px;background:rgba(13,10,8,.45)}
.rsHint{margin-left:6px;padding:1px 7px;border-radius:999px;font-size:10.5px;font-weight:700;background:rgba(240,197,107,.18);color:var(--gold)}
.rsIg{margin-left:6px;font-size:11px;color:var(--text3);font-weight:600}
@media (max-width:700px){.kdRow{grid-template-columns:32px 1fr 70px}.kdRow .mxScoreBar,.kdRow span:nth-child(3){display:none}}
.lg2Dots{display:flex;justify-content:center;gap:14px;margin:16px 0}
.lg2Dots.shake{animation:lg2Shake .35s}
@keyframes lg2Shake{25%{transform:translateX(-6px)}75%{transform:translateX(6px)}}
.lg2Dot{width:14px;height:14px;border-radius:50%;border:1.5px solid rgba(217,166,72,.45);transition:background .15s}
.lg2Dot.on{background:var(--gold);border-color:var(--gold);animation:mxPop .25s ease-out}
.lg2Pad{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}
.lg2Pad button{height:54px;border-radius:13px;border:1px solid var(--border);background:var(--bg3);color:var(--text);font:600 21px var(--body);cursor:pointer;transition:background .15s,transform .1s}
.lg2Pad button:active{transform:scale(.94)}.lg2Pad button:hover{background:var(--bg4)}
@media (max-width:700px){.lkCols{display:none}.lkRow{grid-template-columns:1fr auto;}.lkRow .lkPow,.lkRow .lkTc{display:none}.rsRow{grid-template-columns:1fr}.rsActs{justify-content:flex-start}}
</style>

<div id="page-admin" class="page">
  <div class="lkHead"><div><h1 class="lkTitle">Roster and settings</h1><p class="rvLede">Who can log in and what they can do, gift codes, and resetting data between KvKs.</p></div></div>
  <div class="bstatSubtabs" id="admTabs" role="tablist">
    <div class="bstatSubtab active" data-p="roster" role="tab" onclick="admTab('roster')">Roster and roles</div>
    <div class="bstatSubtab" data-p="gifts" role="tab" onclick="admTab('gifts')">Gift codes</div>
    <div class="bstatSubtab" data-p="reset" role="tab" onclick="admTab('reset')">Data reset</div>
  </div>
  <div class="v2Pane on" id="admPane-roster"><div id="rsRoot">
  <div class="lkWrap">
    <div class="lkSide2">
      <div class="bstatCard">
        <div class="bstatCardT">Roster sync <span class="bstatHint">MightPulse · nightly</span></div>
        <div class="rsStats"><div><b id="rsCount">0</b><span>players</span></div><div><b id="rsJoined" style="color:#6fe0a5">+0</b><span>joined</span></div><div><b id="rsLeft" style="color:#ffb39a">0</b><span>left</span></div></div>
        <div id="rsSyncInfo" class="lkDSub" style="margin:10px 0"></div>
        <button class="bstatBtnGold" id="rsSyncBtn" onclick="rsSyncNow()" style="width:100%">Sync now</button>
        <button class="bstatBtnGhost" id="rsTestBtn" onclick="rsMpTest()" style="width:100%;margin-top:8px">Pull everything from MightPulse</button>
        <div id="rsTestOut" style="display:none;margin-top:10px">
          <textarea id="rsTestTxt" readonly style="width:100%;height:220px;font-family:var(--mono);font-size:11px"></textarea>
          <button class="bstatBtnGhost" onclick="rsCopyTest()" style="width:100%;margin-top:6px">Copy result</button>
        </div>
      </div>
      <div class="bstatCard">
        <div class="bstatCardT">Add a player by hand</div>
        <label class="rsLbl">Player ID<input id="rsAddId" type="text" inputmode="numeric"></label>
        <label class="rsLbl">In-game name<input id="rsAddName" type="text"></label>
        <label class="rsLbl">Alliance tag<input id="rsAddTag" type="text" placeholder="e.g. FIR"></label>
        <button class="bstatBtnPrimary" onclick="rsAddPlayer()" style="width:100%;margin-top:6px">Add to roster</button>
        <div class="lkDSub" style="margin-top:8px">Kept even if the sync does not see them.</div>
      </div>
    </div>
    <div class="lkMain">
      <div id="rsReqs"></div>
      <div class="bstatCard">
        <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:10px"><div class="bstatCardT" style="margin:0;flex:1">Players and roles</div><input id="rsQ" type="text" placeholder="Search" style="max-width:240px"></div>
        <div id="rsRows"></div>
      </div>
      <div class="bstatCard"><div class="bstatCardT">Audit log</div><div id="rsAudit"></div></div>
    </div>
  </div>
  </div></div>
  <div class="v2Pane" id="admPane-gifts">
  <div class="card" style="margin-bottom:14px">
    <h2 class="rvH2">Gift codes</h2><p class="rvSmall" style="margin:4px 0 16px">Active codes are redeemed for every registered member every 30 minutes.</p><div class="rvStats"><div><b id="rvGiftLast">-</b><span>last run</span></div><div><b id="rvGiftCodes">0</b><span id="rvGiftCodesSub">codes in the last run</span></div><div><b id="rvGiftFail" class="rvRed">0</b><span>failed</span></div></div>
    <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:14px">
      <button class="btn btn-primary" id="adminRedeemBtn" onclick="adminRedeemNow()">Redeem now for everyone</button>
      <button class="btn btn-ghost" onclick="adminLoadGiftLog()">Refresh log</button>
    </div>
    <div id="giftRedeemStatus" style="font-size:12px;color:var(--text3);margin-bottom:10px"></div>
    <h3 class="rvH3" style="margin-top:6px">Log</h3><div id="giftRedeemLog" style="font-size:12px;max-height:340px;overflow-y:auto"></div>
  </div>
  </div>
  <div class="v2Pane" id="admPane-reset">
  <div class="card v2Danger">
    <h2 class="rvH2">Reset data</h2><p class="rvSmall" style="margin:4px 0 14px">Use between KvKs. A reset can be undone for 10 seconds afterwards.</p>
    <div class="rvResetRow"><div><b>Minister submissions</b><small>Every player's entry on all three boards.</small></div><button class="btn btn-danger" onclick="adminReset('ministers')">Reset submissions</button></div><div class="rvResetRow"><div><b>Rally leaders</b><small>The leader list in the battle plan.</small></div><button class="btn btn-danger" onclick="adminReset('leaders')">Reset leaders</button></div><div class="rvResetRow"><div><b>Teams</b><small>Every team in the battle plan.</small></div><button class="btn btn-danger" onclick="adminReset('teams')">Reset teams</button></div><div class="rvResetRow"><div><b>Attendance</b><small>Swordland and Tri Alliance events.</small></div><button class="btn btn-danger" onclick="adminReset('attendance')">Reset attendance</button></div><div class="rvResetRow"><div><b>Everything above</b><small>Roster, roles and PINs are kept.</small></div><button class="btn btn-danger" onclick="adminReset('all')">Reset everything</button></div>
    <span id="adminResetUndo"></span>
  </div>
  </div>
</div>

<div id="page-attendance" class="page">
  <div class="lkHead"><div><h1 class="lkTitle">Attendance</h1><p class="rvLede">Track who signed up and who showed up. R4/R5 can edit; rally leaders can look.</p></div>
    <div class="bstatSubtabs" id="attTypeTabs" role="tablist" style="margin:0">
      <div class="bstatSubtab active" data-p="sw" role="tab" onclick="attType('sw')">Swordland</div>
      <div class="bstatSubtab" data-p="ta" role="tab" onclick="attType('ta')">Tri Alliance</div>
    </div>
  </div>
<div id="attSec-sw" class="attSec on">
  <div class="card" style="margin-bottom:14px">
    <div class="card-title" style="font-size:20px">⚔️ Swordland Attendance</div>
    <p style="color:var(--text2);font-size:13px;margin-bottom:14px">Track attendance for Swordland events. R4/R5 manage events and mark attendance.</p>
    <div style="display:flex;gap:8px">
      <button class="attPill on" id="swTab-register" onclick="attSwitchTab('sw','register')">Register</button>
      <button class="attPill" id="swTab-summary" onclick="attSwitchTab('sw','summary')">Season summary</button>
    </div>
  </div>
  <!-- Register Attendance sub-tab -->
  <div id="swPanel-register" class="attReg">
    <div class="rvAttL">
    <div class="card" style="margin-bottom:14px">
      <div class="card-title">New event</div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Create an event, then add which members attended. R4/R5 only.</p>
      <div class="row">
        <div class="field"><label>Event name</label><input type="text" id="swEventName" placeholder="e.g. Swordland Week 3" style="width:200px"></div>
        <div class="field"><label>Date</label><input type="date" id="swEventDate" style="width:150px"></div>
        <button class="btn btn-primary" onclick="attAddEvent('sw')">Create event</button>
      </div>
    </div>
    <div class="card rvEvCard"><h3 class="rvH3">Events</h3><div id="rvEvList-sw" class="rvEvList"></div></div>
    </div>
    <div id="swEventList"></div>
  </div>
  <!-- Summary sub-tab -->
  <div id="swPanel-summary" style="display:none">
    <div class="card">
      <div class="card-title">Season summary</div>
      <div id="swSummaryContent"><div style="color:var(--text3);font-size:13px">No events yet.</div></div>
    </div>
  </div>
</div>

<!-- TRI ALLIANCE -->
<div id="attSec-ta" class="attSec">
  <div class="card" style="margin-bottom:14px">
    <div class="card-title" style="font-size:20px">🤝 Tri Alliance Attendance</div>
    <p style="color:var(--text2);font-size:13px;margin-bottom:14px">Track attendance for Tri Alliance meetings. R4/R5 manage events and mark attendance.</p>
    <div style="display:flex;gap:8px">
      <button class="attPill on" id="taTab-register" onclick="attSwitchTab('ta','register')">Register</button>
      <button class="attPill" id="taTab-summary" onclick="attSwitchTab('ta','summary')">Season summary</button>
    </div>
  </div>
  <!-- Register Attendance sub-tab -->
  <div id="taPanel-register" class="attReg">
    <div class="rvAttL">
    <div class="card" style="margin-bottom:14px">
      <div class="card-title">New event</div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Create an event, then add which members attended. R4/R5 only.</p>
      <div class="row">
        <div class="field"><label>Event name</label><input type="text" id="taEventName" placeholder="e.g. Tri Alliance Meeting 5" style="width:200px"></div>
        <div class="field"><label>Date</label><input type="date" id="taEventDate" style="width:150px"></div>
        <button class="btn btn-primary" onclick="attAddEvent('ta')">Create event</button>
      </div>
    </div>
    <div class="card rvEvCard"><h3 class="rvH3">Events</h3><div id="rvEvList-ta" class="rvEvList"></div></div>
    </div>
    <div id="taEventList"></div>
  </div>
  <!-- Summary sub-tab -->
  <div id="taPanel-summary" style="display:none">
    <div class="card">
      <div class="card-title">Season summary</div>
      <div id="taSummaryContent"><div style="color:var(--text3);font-size:13px">No events yet.</div></div>
    </div>
  </div>
</div>
</div>

<!-- ═══════════ MOTION LAYER (mx*) — presentation only, wraps existing renderers ═══════════ -->
<style id="mxCSS">
:root{--bg:#0f0b09;--bg2:#17110d;--bg3:#201812;--bg4:#2b2017;--text3:#8f7f68;--mono:'JetBrains Mono','Share Tech Mono',monospace;--num:'Barlow Condensed','Barlow',sans-serif;--ease:cubic-bezier(.2,.8,.2,1);--t-fast:.2s;--t-base:.4s;--t-slow:.7s;}
@keyframes mxRise{from{opacity:0;transform:translateY(16px)}to{opacity:1;transform:none}}
@keyframes mxPing{0%{transform:scale(.7);opacity:.9}100%{transform:scale(2.4);opacity:0}}
@keyframes mxDrift{0%,100%{transform:translate(0,0)}50%{transform:translate(40px,-24px)}}
@keyframes mxSheen{from{transform:translateX(-120%)}to{transform:translateX(320%)}}
@keyframes mxGlow{0%,100%{box-shadow:0 0 0 0 rgba(240,197,107,0)}50%{box-shadow:0 0 0 6px rgba(240,197,107,.22)}}
@keyframes mxPop{0%{transform:scale(1)}40%{transform:scale(1.12)}100%{transform:scale(1)}}
@keyframes mxCell{from{opacity:0;transform:scale(.6)}to{opacity:1;transform:none}}
@keyframes mxSpark{0%,100%{transform:scale(.92) rotate(-4deg)}50%{transform:scale(1.18) rotate(4deg)}}
@keyframes mxRing{0%{transform:scale(.8);opacity:.8}100%{transform:scale(2.6);opacity:0}}
@keyframes mxEmber{0%{transform:translateY(0);opacity:0}15%{opacity:.9}100%{transform:translateY(-110vh);opacity:0}}
@keyframes mxShine{0%{transform:translateX(-160%) rotate(20deg)}60%,100%{transform:translateX(260%) rotate(20deg)}}
@keyframes mxBreathe{0%,100%{filter:drop-shadow(0 0 8px rgba(217,166,72,.25))}50%{filter:drop-shadow(0 0 22px rgba(217,166,72,.55))}}
@keyframes mxGrow{from{transform:scaleX(0)}to{transform:scaleX(1)}}

/* ambient glow */
body::before{content:"";position:fixed;z-index:-1;width:720px;height:720px;left:-200px;top:-320px;border-radius:50%;background:radial-gradient(circle,rgba(168,50,44,.22),transparent 65%);animation:mxDrift 18s ease-in-out infinite;pointer-events:none;}
body::after{content:"";position:fixed;z-index:-1;width:640px;height:640px;right:-220px;bottom:-260px;border-radius:50%;background:radial-gradient(circle,rgba(217,166,72,.09),transparent 65%);animation:mxDrift 22s ease-in-out infinite reverse;pointer-events:none;}

/* nav: glass bar + one sliding indicator */
.nav{position:relative;background:rgba(15,11,9,.78);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);border-bottom-color:rgba(217,166,72,.16);}
.nav > .tab{transition:color var(--t-fast),background var(--t-base);}
.nav > .tab.active{border-top-color:transparent;color:#f3e7cf;}
.nav > .tab.active::after{display:none;}
.mxInd{position:absolute;height:2px;border-radius:2px;background:var(--gold);box-shadow:0 0 12px var(--gold);pointer-events:none;transition:transform .45s var(--ease),width .45s var(--ease),opacity .2s;opacity:0;left:0;}
.nav > .mxInd{top:0;}
.mxTabsHost{position:relative;}
.mxTabsHost > .mxInd{bottom:-1px;}
.bs4tab.active{border-bottom-color:transparent!important;}
.mxLive{position:relative;display:inline-block;width:7px;height:7px;margin-right:8px;vertical-align:middle;}
.mxLive::before,.mxLive::after{content:"";position:absolute;inset:0;border-radius:50%;background:#3ecf82;}
.mxLive::after{animation:mxPing 1.6s ease-out infinite;}
.mxKvkRing{flex-shrink:0;}
.mxKvkRing circle.mxArc{transition:stroke-dashoffset .9s linear;}

/* page entrance */
.page.mxEnter .card,.page.mxEnter .bstatCard,.page.mxEnter .bs4card,.page.mxEnter .bs4console,.page.mxEnter .ms2wrap{animation:mxRise var(--t-slow) var(--ease) both;}
.page.mxEnter .card:nth-of-type(2),.page.mxEnter .bstatCard:nth-of-type(2),.page.mxEnter .bs4card:nth-of-type(2){animation-delay:.08s;}
.page.mxEnter .card:nth-of-type(3),.page.mxEnter .bstatCard:nth-of-type(3),.page.mxEnter .bs4card:nth-of-type(3){animation-delay:.16s;}
.page.mxEnter .card:nth-of-type(n+4),.page.mxEnter .bstatCard:nth-of-type(n+4),.page.mxEnter .bs4card:nth-of-type(n+4){animation-delay:.24s;}
.lgTile{transition:transform var(--t-fast) var(--ease),border-color var(--t-fast);}
.lgTile:hover{transform:translateY(-3px);border-color:rgba(217,166,72,.45);}
.btn,.bstatBtnPrimary,.bstatBtnGold,.lgPri{transition:transform var(--t-fast) var(--ease),box-shadow var(--t-fast),filter var(--t-fast);}
.btn:hover,.bstatBtnPrimary:hover,.bstatBtnGold:hover,.lgPri:hover{transform:translateY(-1px);filter:brightness(1.08);}

/* launch console: landing panel */
.mxLand{position:relative;overflow:hidden;display:flex;flex-wrap:wrap;gap:22px;align-items:center;margin:0 0 14px;padding:18px;border-radius:16px;background:linear-gradient(160deg,rgba(126,31,38,.38),rgba(22,19,15,.95) 60%);border:1px solid rgba(217,166,72,.25);animation:mxRise .5s var(--ease) both;}
.mxLand::before{content:"";position:absolute;top:0;bottom:0;width:30%;background:linear-gradient(90deg,transparent,rgba(240,197,107,.07),transparent);animation:mxSheen 5s ease-in-out infinite;pointer-events:none;}
.mxRingBox{position:relative;width:150px;height:150px;flex:0 0 auto;}
.mxRingBox svg{position:absolute;inset:0;}
.mxRingTxt{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;}
.mxRingL{font-size:10.5px;letter-spacing:.18em;color:var(--text2);font-weight:600;}
.mxRingV{font-family:var(--mono);font-size:30px;font-weight:700;color:#f3e7cf;}
.mxRows{flex:1 1 300px;min-width:0;display:flex;flex-direction:column;gap:8px;}
.mxRow{display:grid;grid-template-columns:minmax(90px,170px) 1fr 96px;gap:12px;align-items:center;padding:8px 12px;border-radius:12px;background:rgba(13,10,8,.55);border:1px solid rgba(217,166,72,.12);}
.mxRowN{font-weight:600;font-size:13.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.mxTrack{position:relative;height:9px;border-radius:999px;background:rgba(255,255,255,.06);overflow:hidden;}
.mxFill{position:absolute;left:0;top:0;bottom:0;border-radius:999px;background:linear-gradient(90deg,#b8423a,#f0c56b);transition:width .25s linear;}
.mxChip{text-align:center;padding:6px 0;border-radius:9px;font:700 12.5px var(--mono);color:var(--text2);background:rgba(255,255,255,.04);}
.mxChip.soon{color:#1a0f08;background:#f0c56b;animation:mxGlow 1s ease-in-out infinite;}
.mxChip.go{color:#6fe0a5;background:rgba(62,207,130,.12);}
.mxChip.done{color:var(--text3);}

/* score bars (Kingdom, Lookup) */
.mxScoreBar{height:4px;margin-top:5px;border-radius:999px;background:rgba(255,255,255,.06);overflow:hidden;}
.mxScoreBar i{display:block;height:100%;border-radius:999px;transform-origin:left;background:linear-gradient(90deg,#b8423a,var(--gold));animation:mxGrow .9s var(--ease) both;}
.mxScoreBar.def i{background:linear-gradient(90deg,#2e5c99,#8cc4ff);}

/* ministers */
.ms2stepper .ms-step-tab .ms2line{background:linear-gradient(90deg,var(--gold),var(--gold)) no-repeat left/0% 100%,rgba(201,165,92,.2);transition:background-size .6s var(--ease);}
.ms2stepper .ms-step-tab.done .ms2line,.ms2stepper .ms-step-tab.done + .ms-step-tab .ms2line-l,.ms2stepper .ms-step-tab.active .ms2line-l{background-size:100% 100%,auto;}
.ms2stepper .ms-step-tab .ms2dot{transition:transform var(--t-base) var(--ease),background var(--t-base),box-shadow var(--t-base);}
.ms2stepper .ms-step-tab.active .ms2dot{transform:scale(1.15);box-shadow:0 0 0 5px rgba(240,197,107,.16);}
#ms2DlLabel::before{content:"";display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:7px;vertical-align:middle;background:#e08d5e;box-shadow:0 0 0 0 rgba(224,141,94,.6);animation:mxGlow 1.6s ease-out infinite;}
#msSlotGrid .ms-slot-btn{transition:transform var(--t-fast) var(--ease),background .3s,border-color .3s;}
#msSlotGrid .ms-slot-btn:not([style*="not-allowed"]):hover{transform:translateY(-2px);}
#msSlotGrid.mxRipple .ms-slot-btn{animation:mxCell .45s var(--ease) both;}
#msSlotGrid .ms-slot-btn.mxPop{animation:mxPop .35s ease-out;}

/* landing */
#page-landing{position:relative;overflow:hidden;}
#page-landing .lgWrap{position:relative;z-index:1;animation:mxRise .8s var(--ease) both;background:rgba(32,24,18,.82);-webkit-backdrop-filter:blur(10px);backdrop-filter:blur(10px);}
.lgCrest{overflow:hidden;animation:mxBreathe 4s ease-in-out infinite;}
.lgCrest::after{content:"";position:absolute;top:-20px;bottom:-20px;width:18px;background:linear-gradient(90deg,transparent,rgba(255,240,200,.5),transparent);animation:mxShine 3.5s ease-in-out infinite;pointer-events:none;}
.mxEmber{position:absolute;bottom:-10px;border-radius:50%;background:#f0c56b;box-shadow:0 0 8px #e08d5e;pointer-events:none;z-index:0;}

@media (prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important;}.mxHold{opacity:1;}}
</style>
<style id="v2CSS">
/* ═══ SITE V2 — header, shared cards and sub-tabs, Enemy Scout, Attendance, Admin ═══ */
body{background:radial-gradient(800px 420px at 85% -10%,rgba(168,50,44,.22),transparent 65%),#0d0a08;background-attachment:fixed}
/* header */
.nav{gap:2px;padding:10px 16px;background:rgba(13,10,8,.82);border-bottom:1px solid rgba(217,166,72,.14);flex-wrap:nowrap}
.nav-logo{margin-right:10px;padding:0}
.nav > .tab{display:inline-flex;align-items:center;height:40px;padding:0 12px;border:0;border-radius:10px;font:600 13.5px var(--body);letter-spacing:0;color:#a5947a}
.nav > .tab:hover{color:#f3e7cf}
.nav > .tab.active{color:#f3e7cf;background:rgba(217,166,72,.14);box-shadow:inset 0 -2px 0 #d9a648}
.nav > .mxInd{display:none}
.navGroup{font-size:10px;letter-spacing:.18em;font-weight:700;color:#8f7f68;padding:0 6px 0 10px;white-space:nowrap;flex-shrink:0}
.navSep{width:1px;height:22px;background:rgba(217,166,72,.18);margin:0 6px;flex-shrink:0}
#kvkTimer{flex-direction:column;align-items:flex-start!important;gap:1px!important;max-width:180px;border-radius:999px!important;background:rgba(255,255,255,.04)!important;border:1px solid rgba(217,166,72,.16)!important;padding:5px 16px!important}
#kvkTimer #mxKvkRing{display:none}
#kvkLabel{font-family:var(--body);font-size:10px;letter-spacing:.14em;text-transform:uppercase;font-weight:700;color:#a5947a!important;white-space:nowrap}
#kvkCountdown{font-family:'JetBrains Mono',var(--mono)!important;font-size:13px;color:#f0c56b!important;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:150px}
#syncStatusNav{margin-left:auto;margin-right:10px!important}
#kvkTimer{margin-left:0!important}
.utc-clock{font-family:'JetBrains Mono',var(--mono);font-size:14.5px;color:#eadfc9;letter-spacing:.02em}
.navMe{display:flex;align-items:center;gap:8px;margin-left:10px;padding:4px 6px 4px 4px;border-radius:999px;background:rgba(255,255,255,.04);border:1px solid rgba(217,166,72,.16);flex-shrink:0}
.navAv{width:32px;height:32px;border-radius:50%;background:linear-gradient(135deg,#3a2c1e,#211811);border:1px solid rgba(217,166,72,.35);display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;color:var(--gold);overflow:hidden}
.navAv img{width:100%;height:100%;object-fit:cover}
.navMeN{font-size:13px;font-weight:600;color:var(--text);white-space:nowrap;max-width:110px;overflow:hidden;text-overflow:ellipsis}
.navMeR{font-size:10.5px;color:#a5947a;letter-spacing:.08em;white-space:nowrap}
.navOut{display:flex;align-items:center;justify-content:center;width:32px;height:32px;padding:0;border-radius:50%;border:1px solid rgba(217,166,72,.2);background:transparent;color:#a5947a;font:600 11.5px var(--body);cursor:pointer}
.navOut:hover{color:#f3e7cf;border-color:var(--gold)}
#userBar{display:none!important}
@media (max-width:1600px){.navMe > div:nth-child(2){display:none}}
@media (max-width:1400px){.navGroup{display:none}}
@media (min-width:761px) and (max-width:1180px){.nav{flex-wrap:wrap}}
@media (max-width:760px){.nav{flex-wrap:nowrap;overflow-x:auto}.nav > .tab{flex-shrink:0}}
/* shared cards + sub-tabs (Kingdom, Lookup, Admin, Scout, Attendance) */
.bstatCard{padding:22px;margin-bottom:16px;border-radius:20px;background:rgba(30,22,17,.75);border:1px solid rgba(217,166,72,.14)}
.bstatCardT{display:flex;flex-wrap:wrap;align-items:baseline;gap:10px;font-family:var(--head);font-size:18px;font-weight:700;color:var(--text);margin-bottom:14px}
.bstatHint{font-family:var(--body);font-size:12px;font-weight:400;color:#a5947a;letter-spacing:0}
.bstatNote{padding:12px 14px;border-radius:12px;background:rgba(0,0,0,.25);border:1px solid rgba(217,166,72,.14);font-size:13.5px;line-height:1.5;color:var(--text)}
.bstatBtnPrimary,.bstatBtnGold,.bstatBtnGhost{min-height:44px;padding:0 16px;border-radius:12px;font:700 14px var(--body);cursor:pointer}
.bstatBtnPrimary{border:0;background:linear-gradient(180deg,#b8423a,#8a2621);color:#fff;box-shadow:0 6px 18px rgba(184,66,58,.3)}
.bstatBtnGold{border:0;background:linear-gradient(180deg,#e3c15f,#b8912f);color:#2a1e0a}
.bstatBtnGhost{border:1px solid rgba(217,166,72,.25);background:transparent;color:#f0c56b;font-weight:600}
.bstatBtnGold:disabled,.bstatBtnGhost:disabled,.bstatBtnPrimary:disabled{opacity:.55;cursor:default}
.bstatSubtabs{position:relative;display:inline-flex;flex-wrap:wrap;gap:0;padding:4px;margin-bottom:20px;border-radius:14px;background:rgba(255,255,255,.04);border:1px solid rgba(217,166,72,.14)}
.bstatSubtab{display:flex;flex-direction:column;justify-content:center;min-height:42px;padding:0 20px;border-radius:11px;cursor:pointer;font:600 14px var(--body);color:#a5947a;transition:color .3s,background .3s}
.bstatSubtab:hover{color:#f3e7cf}
.bstatSubtab.active{color:#fff;background:linear-gradient(180deg,#b8423a,#8a2621)}
.bstatSubtab i{font-style:normal;font-size:11px;font-weight:500;opacity:.75}
.bstatSubtabs > .mxInd{display:none}
.bstatSubtabs:empty{display:none}
#page-kingdom .bstatSubtabs{display:inline-flex;gap:0;border-bottom:1px solid rgba(217,166,72,.14)}
#page-kingdom .bstatSubtab{font-family:var(--body);font-size:14px;letter-spacing:0;text-transform:none;padding:0 20px}
#page-kingdom .bstatSubtab.active{color:#fff}
.lkHead{margin-bottom:20px}.lkKick{font-size:12px}.lkTitle{font-size:38px}
.v2Pane{display:none}.v2Pane.on{display:block}
/* Enemy Scout */
.sc2Top{display:flex;flex-wrap:wrap;align-items:flex-end;gap:20px;margin-bottom:20px}
.sc2Form{display:flex;flex-wrap:wrap;align-items:flex-end;gap:10px}
.sc2Form label{display:block;font-size:11px;letter-spacing:.14em;color:#a5947a;font-weight:700;margin-bottom:5px}
.sc2Form input{width:140px;height:46px;padding:0 14px;border-radius:12px;border:1px solid rgba(217,166,72,.3);background:rgba(13,10,8,.7);color:#f3e7cf;font:700 20px 'JetBrains Mono',var(--mono);letter-spacing:.05em}
.sc2Recent{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding-bottom:6px}
.sc2Lbl{font-size:10.5px;letter-spacing:.14em;color:#8f7f68;font-weight:700}
.sc2Chip{height:32px;padding:0 12px;border-radius:999px;border:1px solid rgba(217,166,72,.22);background:transparent;color:#c8b89c;font:600 12.5px 'JetBrains Mono',var(--mono);cursor:pointer}
.sc2Chip:hover{border-color:var(--gold);color:#f3e7cf}
.sc2Status{display:flex;flex-wrap:wrap;align-items:center;gap:10px 18px;padding:10px 16px;margin-bottom:18px;border-radius:14px;background:rgba(30,22,17,.6);border:1px solid rgba(217,166,72,.12);font-size:13px;color:#c8b89c}
.sc2Status b{color:#f0c56b}.sc2Status button{margin-left:auto;min-height:32px;padding:0 12px;font-size:12.5px}
.sc2Live{display:inline-block;width:8px;height:8px;border-radius:50%;background:#3ecf82;margin-right:8px;box-shadow:0 0 0 0 rgba(62,207,130,.6);animation:sc2Ping 1.8s ease-out infinite}
@keyframes sc2Ping{to{box-shadow:0 0 0 8px rgba(62,207,130,0)}}
.sc2Spin{width:26px;height:26px;border:3px solid rgba(217,166,72,.2);border-top-color:var(--gold);border-radius:50%;animation:syncspin .9s linear infinite;margin:0 auto 12px}
.sc2Hero{position:relative;overflow:hidden;display:flex;flex-wrap:wrap;align-items:center;gap:24px;padding:24px;margin-bottom:18px;border-radius:22px;background:linear-gradient(160deg,rgba(126,31,38,.42),rgba(30,22,17,.92) 60%);border:1px solid rgba(224,106,94,.35)}
.sc2Hero::after{content:"";position:absolute;top:0;bottom:0;width:30%;background:linear-gradient(90deg,transparent,rgba(255,154,142,.06),transparent);animation:sc2Sheen 6s ease-in-out infinite;pointer-events:none}
@keyframes sc2Sheen{from{transform:translateX(-120%)}to{transform:translateX(420%)}}
.sc2HeroL{display:flex;align-items:center;gap:16px;flex:1 1 360px}
.sc2HeroR{display:flex;flex-wrap:wrap;gap:26px;align-items:center}
.sc2Shield{width:64px;height:74px;flex-shrink:0;display:flex;align-items:center;justify-content:center;font-family:var(--head);font-weight:700;font-size:18px;color:#f0c56b;background:linear-gradient(180deg,#3a2c1e,#241a10);border:2px solid var(--gold);border-radius:10px 10px 28px 28px}
.sc2Name{font-family:var(--head);font-size:28px;font-weight:700}
.sc2Chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px}
.sc2Chips span{padding:3px 9px;border-radius:8px;font-size:12px;color:#c8b89c;border:1px solid rgba(217,166,72,.2)}
.sc2Chips span.h{color:#6fe0a5;border-color:rgba(111,224,165,.35)}
.sc2K{font-size:11px;letter-spacing:.14em;color:#a5947a;font-weight:700}
.sc2Verdict{font-family:var(--head);font-size:36px;font-weight:700;line-height:1.05}
.sc2Big{font-family:'JetBrains Mono',var(--mono);font-size:30px;font-weight:700}
.sc2Sub{font-size:12px;color:#a5947a;line-height:1.45}
.sc2Grades{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,200px),1fr));gap:12px}
.sc2Grade{padding:14px;border-radius:14px;background:rgba(13,10,8,.55);border:1px solid rgba(217,166,72,.12)}
.sc2Grade > div:nth-child(2){display:flex;align-items:baseline;gap:10px;margin:6px 0 4px}
.sc2Grade b{font-family:'JetBrains Mono',var(--mono);font-weight:700}.sc2Grade b.e{font-size:30px}.sc2Grade b.o{font-size:22px}.sc2Grade span{font-size:12px;color:#a5947a}
b.e,em.e{color:#ff9a8e;font-style:normal}b.o,em.o{color:#6fe0a5;font-style:normal}b.n{color:#c8b89c}
.sc2Call{display:flex;gap:12px;align-items:flex-start;margin-top:14px;padding:12px 14px;border-radius:12px;background:rgba(0,0,0,.25);border:1px solid rgba(217,166,72,.14);font-size:14px;line-height:1.5}
.sc2Call span{flex-shrink:0;padding:2px 8px;border-radius:6px;border:1px solid rgba(217,166,72,.4);color:#f0c56b;font-size:11px;font-weight:700;letter-spacing:.1em}
.sc2Two{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,400px),1fr));gap:0 16px}
.sc2Part{display:grid;grid-template-columns:112px 1fr 116px;gap:12px;align-items:center;font-size:13px;margin-bottom:11px}
.sc2Part > span{color:#c8b89c}.sc2Part > div{display:flex;flex-direction:column;gap:3px}
.sc2Part i{display:block;height:8px;border-radius:999px;transform-origin:left;animation:sc2Grow .9s var(--ease) both}
.sc2Part i.e{background:linear-gradient(90deg,#8a2621,#ff7a6b)}.sc2Part i.o{background:linear-gradient(90deg,#1f7a4c,#6fe0a5)}
.sc2Part b{font-family:'JetBrains Mono',var(--mono);font-weight:500;text-align:right}
@keyframes sc2Grow{from{transform:scaleX(0)}to{transform:scaleX(1)}}
.sc2Pulse{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.sc2Pulse > div{padding:12px;border-radius:12px;background:rgba(13,10,8,.55)}
.sc2Pulse b{font-family:'JetBrains Mono',var(--mono);font-size:20px;font-weight:700}.sc2Pulse b.sm{font-size:13px}
.sc2Row{display:flex;flex-wrap:wrap;align-items:center;gap:12px}
.sc2Brief{font-size:14px;line-height:1.6;white-space:pre-line}
.sc2Ally{width:100%;display:grid;grid-template-columns:34px 64px 1fr 100px 80px 96px 20px;gap:12px;align-items:center;padding:10px 12px;margin-bottom:6px;border-radius:12px;border:1px solid rgba(217,166,72,.1);background:rgba(13,10,8,.5);color:var(--text);cursor:pointer;text-align:left;font:500 13.5px var(--body)}
.sc2Ally:hover,.sc2Ally.on{border-color:rgba(217,166,72,.45);background:rgba(217,166,72,.07)}
.sc2Ally .r{font-family:'JetBrains Mono',var(--mono);color:#a5947a}.sc2Ally .t{font-weight:700;color:#f0c56b}.sc2Ally b{font-family:'JetBrains Mono',var(--mono);text-align:right}
.sc2Ally > span:nth-child(5){text-align:right;color:#c8b89c}.sc2Ally .rl{text-align:right;color:#ff9a8e}
.sc2Roster{margin:0 0 10px 46px;padding:12px 14px;border-radius:12px;background:rgba(13,10,8,.7);border:1px solid rgba(217,166,72,.16)}
.sc2RosterRow{display:grid;grid-template-columns:1fr 110px 50px;gap:12px;padding:5px 0;font-size:13px;border-bottom:1px solid rgba(217,166,72,.07)}
.sc2RosterRow b{font-family:'JetBrains Mono',var(--mono);text-align:right;font-weight:500}.sc2RosterRow i{font-style:normal;text-align:right;color:#a5947a}
.sc2TblWrap{overflow-x:auto}
.sc2Tbl{width:100%;border-collapse:collapse;font-size:13.5px;min-width:520px}
.sc2Tbl th{font-family:var(--body);padding:6px 8px;font-size:11px;letter-spacing:.1em;color:#8f7f68;text-align:left;font-weight:700}
.sc2Tbl td{padding:9px 8px;border-top:1px solid rgba(217,166,72,.08)}
.sc2Tbl .num{text-align:right;font-family:'JetBrains Mono',var(--mono)}.sc2Tbl .g{color:#f0c56b}.sc2Tbl .t{color:#f0c56b;font-weight:700}.sc2Tbl .mono{color:#a5947a;font-family:'JetBrains Mono',var(--mono)}
.sc2Tr{cursor:pointer;transition:background .2s}.sc2Tr:hover{background:rgba(217,166,72,.07)}.sc2Tr.on{background:rgba(224,106,94,.12)}
.sc2Ratio{padding:2px 8px;border-radius:999px;font:700 12px 'JetBrains Mono',var(--mono)}
.sc2Ratio.hi{color:#ff9a8e;background:rgba(224,106,94,.14)}.sc2Ratio.lo{color:#6fe0a5;background:rgba(111,224,165,.12)}
.sc2Card{background:rgba(30,22,17,.9);border-color:rgba(224,106,94,.3)}
.sc2Load{width:100%;min-height:44px;margin-top:14px;border-radius:12px;border:1px dashed rgba(217,166,72,.45);background:rgba(217,166,72,.06);color:#f0c56b;font:600 14px var(--body);cursor:pointer}
.sc2H2HTop{display:grid;grid-template-columns:1fr 120px 1fr;align-items:center;padding:14px;margin-bottom:8px;border-radius:14px;background:rgba(0,0,0,.25)}
.sc2H2HTop b{font-family:var(--head);font-size:20px}.sc2H2HTop .r{text-align:right}
.sc2Vs{text-align:center;font-family:var(--head);font-weight:700;color:var(--gold)}
.sc2H2H{display:grid;grid-template-columns:1fr 160px 1fr;align-items:center;gap:12px;padding:9px 14px;border-bottom:1px solid rgba(217,166,72,.08)}
.sc2H2H .l{display:flex;align-items:center;gap:10px}
.sc2H2H .l b{min-width:76px;font:700 16px 'JetBrains Mono',var(--mono)}.sc2H2H .l:last-child b{text-align:right}
.sc2H2H .m{text-align:center;font-size:12px;letter-spacing:.1em;color:#a5947a;font-weight:700}
.sc2H2H .bar{flex:1;height:6px;border-radius:999px;background:rgba(255,255,255,.05);overflow:hidden;display:flex}
.sc2H2H .bar.rtl{justify-content:flex-end}
.sc2H2H .bar i{display:block;height:100%;border-radius:999px}.sc2H2H i.e{background:#ff7a6b}.sc2H2H i.o{background:#6fe0a5}.sc2H2H i.n{background:rgba(200,184,156,.35)}
@media (max-width:760px){.sc2Ally{grid-template-columns:28px 54px 1fr 80px 20px}.sc2Ally > span:nth-child(5),.sc2Ally .rl{display:none}.sc2H2H{grid-template-columns:1fr 90px 1fr}.sc2Part{grid-template-columns:80px 1fr 96px}}
/* Attendance */
.attSec{display:none}.attSec.on{display:block}
#page-attendance .card,#page-admin .card{padding:22px;margin-bottom:16px!important;border-radius:20px;background:rgba(30,22,17,.75);border:1px solid rgba(217,166,72,.14)}
#page-attendance .card-title,#page-admin .card-title{font-family:var(--head);font-size:18px!important}
.attSec > .card:first-child{background:none!important;border:0!important;padding:0!important;margin-bottom:18px!important}
.attSec > .card:first-child .card-title,.attSec > .card:first-child > p{display:none}
.attPill{min-height:40px;padding:0 18px;margin-right:6px;border-radius:999px;border:1px solid rgba(217,166,72,.2);background:transparent;color:#a5947a;font:600 13.5px var(--body);cursor:pointer;transition:all .25s}
.attPill:hover{color:#f3e7cf}.attPill.on{border-color:var(--gold);background:rgba(217,166,72,.14);color:#f3e7cf}
.attReg{display:grid;grid-template-columns:minmax(0,360px) minmax(0,1fr);gap:16px;align-items:start}
.attReg > .card:first-child .row{flex-direction:column;align-items:stretch}
.attReg > .card:first-child input{width:100%!important}
@media (max-width:860px){.attReg{grid-template-columns:1fr}}
.v2Danger{border-color:rgba(224,106,94,.35)!important;background:rgba(126,31,38,.14)!important}
</style>
<style id="rvCSS">
/* ═══ REVAMP — Archivo content type, panels, controls, motion kit v2. Top bar keeps Barlow/Cinzel/JetBrains. ═══ */
@property --rvAng{syntax:'<angle>';inherits:false;initial-value:0deg}
:root{--body:'Archivo',system-ui,sans-serif;--head:'Archivo',system-ui,sans-serif;--mono:'Archivo',system-ui,sans-serif;--num:'Archivo',system-ui,sans-serif;
  --text3:#8f7f68;--rvS1:rgba(30,22,17,.75);--rvS2:#2b2017;--rvS3:#3a2c1e;--rvWell:rgba(13,10,8,.6);--rvLine:rgba(217,166,72,.14);--rvLine2:rgba(217,166,72,.3);
  --rvTx2:#a5947a;--rvGold2:#f0c56b;--rvInk:#2a1e0a;--rvEase:cubic-bezier(.2,.8,.2,1)}
body{font-family:Archivo,system-ui,sans-serif;font-size:15px;line-height:1.5;font-variant-numeric:tabular-nums}
body::before,body::after{display:none}
.mxEmber{display:none}

/* top bar stays exactly as live */
.nav{position:relative;z-index:3}
.nav-logo{font-family:Cinzel,serif;cursor:pointer;border-radius:10px}
.nav-logo:focus-visible{outline:2px solid var(--gold);outline-offset:3px}
.nav > .tab{font-family:Barlow,sans-serif}
#syncStatusNav{font-family:Cinzel,serif!important}
#kvkLabel,.navMeN,.navMeR,.navOut{font-family:Barlow,sans-serif}
.navAv{font-family:Cinzel,serif}

/* ambient layer */
.rvAmb{position:fixed;inset:0;z-index:0;overflow:hidden;pointer-events:none}
.rvAmb .rvAur{position:absolute;width:70vmax;height:70vmax;border-radius:50%;filter:blur(30px)}
.rvAmb .rvA1{top:-38vmax;right:-22vmax;background:radial-gradient(circle,rgba(168,50,44,.38),transparent 62%);animation:rvDr1 26s ease-in-out infinite alternate}
.rvAmb .rvA2{bottom:-48vmax;left:-26vmax;background:radial-gradient(circle,rgba(217,166,72,.14),transparent 62%);animation:rvDr2 32s ease-in-out infinite alternate}
@keyframes rvDr1{to{transform:translate(-14vmax,9vmax) scale(1.15)}}
@keyframes rvDr2{to{transform:translate(12vmax,-8vmax) scale(1.1)}}
.rvEmber{position:absolute;left:var(--x);bottom:-12px;width:var(--sz);height:var(--sz);border-radius:50%;background:#f6cf7a;box-shadow:0 0 8px 2px rgba(232,120,50,.55);opacity:0;animation:rvEmb var(--d) linear var(--dl) infinite}
@keyframes rvEmb{0%{transform:translate(0,0);opacity:0}8%{opacity:.85}55%{opacity:.45}100%{transform:translate(var(--sx),-105vh);opacity:0}}
.rvHotV{position:absolute;inset:0;opacity:0;transition:opacity .4s;box-shadow:inset 0 0 180px rgba(184,66,58,.5)}
body.rvHot .rvHotV{opacity:1;animation:rvHot 1s ease-in-out infinite}
@keyframes rvHot{50%{box-shadow:inset 0 0 90px rgba(184,66,58,.25)}}
.page,#page-landing{position:relative;z-index:1}
#page-landing{background:transparent!important}
#toast{z-index:9999}

/* page frame + head */
.page{max-width:1360px;padding:28px 32px 56px}
.rvHead{display:flex;flex-wrap:wrap;align-items:flex-end;justify-content:space-between;gap:16px;margin-bottom:22px}
.rvH1,.lkTitle{margin:0;font-family:Archivo,sans-serif;font-size:34px;line-height:1.05;font-weight:800;font-stretch:118%;letter-spacing:-.01em;color:var(--text)}
.rvLede{margin:8px 0 0;max-width:62ch;color:var(--rvTx2);font-size:15px;line-height:1.5}
.rvHeadR{display:flex;flex-wrap:wrap;align-items:flex-end;gap:10px}
.rvSub,.bstatSubtabs{display:inline-flex;flex-wrap:wrap;gap:2px;padding:3px;border-radius:12px;background:var(--rvWell);border:1px solid var(--rvLine)}
.rvSub button,.bstatSubtab{position:relative;display:inline-flex;flex-direction:row;align-items:center;gap:8px;min-height:38px;padding:0 16px;border:0;border-radius:9px;background:transparent;color:var(--rvTx2);font:600 14px Archivo,sans-serif;letter-spacing:0;text-transform:none;cursor:pointer;transition:background .24s var(--rvEase),color .24s}
.rvSub button:hover,.bstatSubtab:hover{color:#f3e7cf}
.rvSub button.on,.bstatSubtab.active{background:var(--rvS2);color:var(--text);box-shadow:inset 0 0 0 1px var(--rvLine2)}
.bstatSubtab i{font-size:12px;opacity:.7}
#page-kingdom .bstatSubtabs{display:inline-flex;gap:2px;border-bottom:1px solid var(--rvLine)}
#page-kingdom .bstatSubtab{font-family:Archivo,sans-serif;font-size:14px;letter-spacing:0;text-transform:none;padding:0 16px;color:var(--rvTx2);border-bottom:0}
#page-kingdom .bstatSubtab.active{color:var(--text)}
.lkHead{margin-bottom:22px;align-items:flex-end}
.lkTitle{margin-top:0}

/* panels: spotlight follows the pointer */
.card,.bs4card,.bs4console,.bstatCard,.ms2head,.rvPanel{position:relative;background:radial-gradient(520px circle at var(--px,-999px) var(--py,-999px),rgba(240,197,107,.06),transparent 42%),var(--rvS1);border:1px solid var(--rvLine);border-radius:20px;padding:22px;box-shadow:none;transition:border-color .35s}
.card:hover,.bs4card:hover,.bs4console:hover,.bstatCard:hover,.rvPanel:hover{border-color:rgba(217,166,72,.24)}
.card,.bs4card,.bs4console{margin-bottom:16px}
#page-attendance .card,#page-admin .card{background:radial-gradient(520px circle at var(--px,-999px) var(--py,-999px),rgba(240,197,107,.06),transparent 42%),var(--rvS1)}
.card-title,.bs4card h3,.bs4console h3,.bstatCardT,.kdHead,.rvH2{font-family:Archivo,sans-serif;font-size:17px;line-height:1.25;font-weight:700;font-stretch:110%;letter-spacing:0;color:var(--text);margin:0 0 12px}
.bs4card h3{margin-bottom:4px}
.bs4card .bs4desc,.bstatHint{font-size:13px;color:var(--rvTx2);font-weight:400}
.bs4card .bs4desc{margin-bottom:16px}
.sec-title,.bs4lbl{font-family:Archivo,sans-serif;font-size:12.5px;font-weight:600;letter-spacing:0;text-transform:none;color:var(--rvTx2);border-left:0;padding-left:0;margin-bottom:6px}
.lkStatL,.sc2Lbl,.sc2Form label{letter-spacing:.02em;text-transform:lowercase}
.lkStatL::first-letter,.sc2Lbl::first-letter,.sc2Form label::first-letter{text-transform:uppercase}
.lkStatL{font-size:12.5px;color:var(--rvTx2)}
.lkKick{display:none}
.sim-info,.lkDSub,.sc2Sub{color:var(--rvTx2)}
.mono{font-variant-numeric:tabular-nums;font-stretch:76%;font-weight:700;letter-spacing:.01em}
.kdTileV,.lkStatV,.sc2Big,.kdVal,.lkPow b,.rsStats b,.sc2Grade b,.sc2Pulse b{font-family:Archivo,sans-serif;font-stretch:74%;font-weight:800;font-variant-numeric:tabular-nums}
.kdTileV{font-size:30px;line-height:1.1}
.kdTile{border-radius:16px;background:var(--rvWell);border:1px solid var(--rvLine);transition:border-color .3s,transform .3s var(--rvEase)}
.kdTile:hover{border-color:rgba(217,166,72,.3);transform:translateY(-2px)}
.lkName,.lkDName,.sc2Name,.sc2Verdict,.sc2H2HTop b,.sc2Shield,.lkAv{font-family:Archivo,sans-serif;font-stretch:112%;font-weight:800}

/* controls */
.btn{display:inline-flex;align-items:center;justify-content:center;gap:8px;min-height:44px;padding:0 18px;border-radius:10px;font:700 14.5px/1.1 Archivo,sans-serif;letter-spacing:0;transition:transform .14s,filter .14s,background .2s,border-color .2s}
.btn{background:var(--rvS2);color:var(--text);border:1px solid var(--rvLine2)}
.btn:hover{border-color:var(--gold)}
.btn:active{transform:scale(.97)}
.btn-sm{min-height:36px;padding:0 12px;font-size:13.5px;border-radius:9px}
.btn-primary,.bstatBtnPrimary{background:linear-gradient(180deg,#b8423a,#8a2621);color:#fff;border:0;box-shadow:0 6px 18px rgba(184,66,58,.25)}
.btn-primary:hover{background:linear-gradient(180deg,#c44c43,#952c26)}
.btn-gold,.bstatBtnGold{background:linear-gradient(180deg,#e3c15f,#b8912f);color:var(--rvInk);border:0;box-shadow:none}
.btn-gold:hover{background:linear-gradient(180deg,#ebcb6c,#c39b37)}
.btn-ghost,.bstatBtnGhost{background:transparent;color:var(--rvGold2);border:1px solid var(--rvLine2)}
.btn-ghost:hover,.bstatBtnGhost:hover{background:var(--rvS2);border-color:var(--rvLine2);color:#f3e7cf}
.btn-danger{background:rgba(184,66,58,.14);color:#ff9a8e;border:1px solid rgba(224,106,94,.35)}
.btn-danger:hover{background:rgba(184,66,58,.26)}
.btn-garrison{background:rgba(42,127,255,.12);color:#8cc4ff;border:1px solid rgba(106,176,255,.35)}
.btn-attack{background:rgba(46,204,113,.1);color:#6fe0a5;border:1px solid rgba(111,224,165,.3)}
.btn:disabled,.btn[disabled]{opacity:.45;cursor:default;transform:none}
.bstatBtnPrimary,.bstatBtnGold,.bstatBtnGhost{border-radius:10px;font-family:Archivo,sans-serif}
input[type=text],input[type=number],input[type=time],input[type=date],input[type=datetime-local],input[type=password],input[type=search],input:not([type]),select{min-height:42px;padding:0 12px;border-radius:12px;border:1px solid var(--rvLine2);background:var(--rvWell);color:var(--text);font-family:Archivo,sans-serif;font-size:15px;transition:border-color .2s,box-shadow .2s}
textarea{border-radius:12px;border:1px solid var(--rvLine2);background:var(--rvWell);color:var(--text);font-family:Archivo,sans-serif;padding:10px 12px}
input:focus,select:focus,textarea:focus{border-color:var(--gold);box-shadow:0 0 0 3px rgba(217,166,72,.14);outline:none}
input::placeholder{color:#8f7f68}
.badge{border-radius:999px;font-family:Archivo,sans-serif;font-weight:700;letter-spacing:0}
.lkChip,.sc2Chip,.attPill,.ally-pill{border-radius:999px;font-family:Archivo,sans-serif}
.lkChip.on{background:rgba(217,166,72,.14);border-color:var(--gold);color:var(--text)}

/* ripple from the tap point, border beam */
.rvRip{position:absolute;inset:0;border-radius:inherit;overflow:hidden;pointer-events:none}
.rvRip i{position:absolute;width:12px;height:12px;margin:-6px 0 0 -6px;border-radius:50%;background:rgba(255,236,200,.38);animation:rvRipple .65s var(--rvEase) forwards}
@keyframes rvRipple{from{transform:scale(0);opacity:1}to{transform:scale(38);opacity:0}}
.rvBeam{position:absolute;inset:0;border-radius:inherit;padding:1.5px;pointer-events:none;background:conic-gradient(from var(--rvAng),transparent 0 68%,rgba(240,197,107,.95) 80%,rgba(184,66,58,.85) 89%,transparent 96%);-webkit-mask:linear-gradient(#000 0 0) content-box,linear-gradient(#000 0 0);-webkit-mask-composite:xor;mask-composite:exclude;animation:rvSpin 3.4s linear infinite}
@keyframes rvSpin{to{--rvAng:360deg}}

/* entrance: blur in, staggered */
@keyframes rvRise{from{opacity:0;transform:translateY(18px) scale(.985);filter:blur(8px)}to{opacity:1;transform:none;filter:none}}
@keyframes rvPop{0%{transform:scale(.6);opacity:0}70%{transform:scale(1.06);opacity:1}100%{transform:scale(1)}}
@keyframes rvFade{from{opacity:0}to{opacity:1}}
.page.mxEnter .rvHead,.page.mxEnter .lkHead{animation:rvRise .75s var(--rvEase) both}
.page.mxEnter .card,.page.mxEnter .bstatCard,.page.mxEnter .bs4card,.page.mxEnter .bs4console,.page.mxEnter .ms2wrap,.page.mxEnter .rvPanel{animation:rvRise .75s var(--rvEase) .1s both}
.page.mxEnter .rvColR .bs4card,.page.mxEnter .rvConvCol,.page.mxEnter .lkSide,.page.mxEnter .rvSide .rvPanel{animation-delay:.2s}

/* ═══ Strategy ═══ */
.bs4app{max-width:none;margin:0;border:0;border-radius:0;overflow:visible;background:none;box-shadow:none}
.bs4top,.bs4tabs,.bs4hint{display:none}
.bs4pane{padding:0}
.rvCols{display:grid;grid-template-columns:minmax(330px,410px) minmax(0,1fr);gap:16px;align-items:start}
.rvCols > div{min-width:0}
.bs-leader-card{position:relative;width:160px;border-radius:14px;background:var(--rvS2);border:1px solid var(--rvLine);padding:9px 10px;box-shadow:0 6px 16px rgba(0,0,0,.25);transition:border-color .2s,box-shadow .2s}
.bs-leader-card:hover{border-color:var(--rvLine2)}
.bs-leader-name{font-size:14px;font-weight:700}
.bs-leader-meta{font-size:12px;color:var(--rvTx2)}
.bs-pet-label{font-family:Archivo,sans-serif;font-size:11.5px;letter-spacing:0}
.bs-slot,.bs-team-zone{border:1px dashed var(--rvLine2);border-radius:14px;background:var(--rvWell)}
.bs-slot-label{font-family:Archivo,sans-serif;font-size:13px;font-weight:700;letter-spacing:0;color:var(--rvTx2);text-align:left}
.bs-slot .bs-leader-card,.bs-team-zone .bs-leader-card{width:100%}
.bs-team-box{border-radius:16px!important;background:var(--rvS2)!important;border:1px solid var(--rvLine)!important}
.bs-team-box > button{border-radius:10px!important;font-family:Archivo,sans-serif!important;letter-spacing:0!important}
.bs-team-header{font-family:Archivo,sans-serif;font-size:15px;letter-spacing:0;color:var(--text)}
#bsAllianceZones .bs4ally{padding:18px}
#bsAllianceZones .card-title{font-size:18px;font-stretch:115%}
/* turret field: four slots round the castle, supply lines marching in */
#bsTurretGrid{position:relative;grid-template-columns:minmax(0,1fr) 150px minmax(0,1fr)!important;grid-template-areas:". n ." "w c e" ". s .";gap:12px!important;align-items:stretch}
#bsTurretGrid > div{position:relative;z-index:1}
#bsTurretGrid > div:nth-of-type(1){grid-area:n}#bsTurretGrid > div:nth-of-type(2){grid-area:e}#bsTurretGrid > div:nth-of-type(3){grid-area:s}#bsTurretGrid > div:nth-of-type(4){grid-area:w}
#bsTurretGrid::before{content:"";grid-area:c;position:relative;z-index:1;min-height:130px;border-radius:16px;background:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 140 140'%3E%3Ccircle cx='70' cy='70' r='30' fill='none' stroke='%23f0c56b' stroke-opacity='.5'%3E%3Canimate attributeName='r' from='26' to='66' dur='2.8s' repeatCount='indefinite'/%3E%3Canimate attributeName='stroke-opacity' from='.6' to='0' dur='2.8s' repeatCount='indefinite'/%3E%3C/circle%3E%3Ccircle cx='70' cy='70' r='30' fill='none' stroke='%23f0c56b' stroke-opacity='.5'%3E%3Canimate attributeName='r' from='26' to='66' dur='2.8s' begin='1.4s' repeatCount='indefinite'/%3E%3Canimate attributeName='stroke-opacity' from='.6' to='0' dur='2.8s' begin='1.4s' repeatCount='indefinite'/%3E%3C/circle%3E%3Cg transform='translate%2838 38%29'%3E%3Cpath d='M14 56V28l6 4V20l6 4V14l6-4 6 4v10l6-4v12l6-4v28z' fill='%232b2017' stroke='%23d9a648' stroke-width='2.2' stroke-linejoin='round'/%3E%3Cpath d='M27 56V44a5 5 0 0 1 10 0v12' fill='%230d0a08' stroke='%23d9a648' stroke-width='2'/%3E%3Cpath d='M32 10V2' stroke='%23d9a648' stroke-width='2'/%3E%3Cpath d='M32 2h12l-3 4 3 4H32z' fill='%23b8423a'%3E%3CanimateTransform attributeName='transform' type='skewY' values='0%3B-8%3B0' dur='1.6s' repeatCount='indefinite'/%3E%3C/path%3E%3C/g%3E%3C/svg%3E") center/120px 120px no-repeat,radial-gradient(circle,rgba(200,68,59,.25),transparent 70%)}
#bsTurretGrid::after{content:"";grid-area:1/1/4/4;position:relative;z-index:0;margin:36px;pointer-events:none;background-image:linear-gradient(180deg,rgba(240,197,107,.55) 50%,transparent 50%),linear-gradient(90deg,rgba(240,197,107,.55) 50%,transparent 50%);background-size:2px 12px,12px 2px;background-repeat:repeat-y,repeat-x;background-position:50% 0,0 50%;animation:rvAnts 1.2s linear infinite}
@keyframes rvAnts{to{background-position:50% 24px,24px 50%}}
#bsTurretGrid .bs-slot{min-height:110px;background:#130f0c}
.bs4row input,#bsAddPlayerId{min-width:0}
.rvFlying{z-index:5;position:relative}

/* ═══ Launch ═══ */
.rvConsole{padding:18px 22px}
.rvConsoleRow{display:flex;flex-wrap:wrap;align-items:flex-end;gap:14px 18px}
.rvField{min-width:0}
.rvGrow{flex:1 1 420px}
.rvSeg{display:inline-flex;flex-wrap:wrap;gap:2px;padding:3px;border-radius:12px;background:var(--rvWell);border:1px solid var(--rvLine)}
.rvSeg .btn{min-height:38px;padding:0 14px;border:0;border-radius:9px;background:transparent;color:var(--rvTx2);font-size:14px;font-weight:600;box-shadow:none}
.rvSeg .btn:hover{color:#f3e7cf;background:transparent}
.rvSeg .btn[style*="--gold"]{background:var(--rvS3)!important;color:var(--text)!important;box-shadow:inset 0 0 0 1px var(--rvLine2)!important}
#bsDur{min-width:130px}
#bsCustomOffsetWrap{margin-top:0!important;padding:0!important;border:0!important;background:none!important;gap:8px!important}
#bsCustomOffsetWrap[style*="--gold"] input{border-color:var(--gold)}
#bsOffsetManual{width:130px!important;font-size:15px!important}
.bs4converge{margin-top:12px;padding-top:0;border-top:0}
#bsOffsetPreview{font-size:13.5px!important;color:var(--rvTx2)!important;font-weight:600}
.rvLaunchGrid{display:grid;grid-template-columns:minmax(240px,300px) minmax(0,1fr);gap:22px;align-items:start}
.rvTeamsCol h3{margin-bottom:10px}
.rvLegend{display:flex;gap:14px;margin-bottom:10px;font-size:12.5px;color:var(--rvTx2)}
.rvSmall{font-size:12.5px;color:var(--rvTx2);margin:6px 0 0}
#bsTeamButtons{display:flex!important;flex-direction:column;gap:8px!important;margin-bottom:12px!important}
#bsTeamButtons .btn{position:relative;width:100%;justify-content:flex-start;min-height:54px;padding:0 14px 0 18px;border-radius:12px;border:1px solid var(--rvLine);background:var(--rvWell);color:var(--text);font-size:14.5px;text-align:left;box-shadow:none;outline:0!important;white-space:normal}
#bsTeamButtons .btn::before{content:"";position:absolute;left:0;top:10px;bottom:10px;width:4px;border-radius:0 4px 4px 0;background:var(--tc,var(--gold))}
#bsTeamButtons .btn:hover{border-color:var(--rvLine2)}
#bsTeamButtons .btn[style*="outline"]{border-color:var(--gold);background:rgba(227,179,76,.08)}
#bsTeamButtons .btn > span:last-child{margin-left:auto}
#bsFinalResult .copy-line{border-radius:12px;background:var(--rvS2);border:1px solid var(--rvLine);padding:10px 14px;font-family:Archivo,sans-serif;transition:border-color .2s}
#bsFinalResult .copy-line:hover{border-color:var(--gold);background:var(--rvS2)}
#bsFinalResult .copy-line .mono{font-size:22px!important;font-stretch:72%;color:var(--rvGold2)!important}
#bsFinalResult > div:first-child{background:none!important;border:0!important;padding:0!important}
#bsFinalResult strong{font-family:Archivo,sans-serif}
/* convergence: one lane per leader, all meeting on the landing line */
.rvConv{position:relative;overflow:hidden;margin:0 0 16px;padding:18px;border-radius:16px;background:rgba(13,10,8,.55);border:1px solid var(--rvLine)}
.rvLand{display:flex;flex-wrap:wrap;align-items:flex-end;justify-content:space-between;gap:14px;margin-bottom:16px}
.rvBig{font-size:56px;line-height:.9;font-weight:800;font-stretch:72%;font-variant-numeric:tabular-nums;color:var(--text)}
.rvSubT{font-size:13px;color:var(--rvTx2)}
.rvRing{position:relative;width:140px;height:140px;flex-shrink:0}
.rvRing svg{position:absolute;inset:0;transform:rotate(-90deg)}
.rvRing .rb{fill:none;stroke:var(--rvS3);stroke-width:8}
.rvRing .rf{fill:none;stroke:url(#rvRgr);stroke-width:8;stroke-linecap:round;stroke-dasharray:364.4;transition:stroke-dashoffset .25s linear;filter:drop-shadow(0 0 6px rgba(240,197,107,.45))}
.rvRing .rn{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center}
.rvRing .rn span{display:inline-block;font-size:38px;line-height:1;font-weight:800;font-stretch:72%;color:var(--rvGold2)}
.rvRing .rn small{font-size:12px;color:var(--rvTx2)}
.rvFlipA{animation:rvFlipA .38s var(--rvEase)}.rvFlipB{animation:rvFlipB .38s var(--rvEase)}
@keyframes rvFlipA{from{transform:translateY(-40%);opacity:.15;filter:blur(3px)}}
@keyframes rvFlipB{from{transform:translateY(-40%);opacity:.15;filter:blur(3px)}}
.rvLane{display:grid;grid-template-columns:minmax(90px,150px) 1fr 104px;gap:14px;align-items:center;margin-bottom:12px}
.rvLane b{display:block;font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.rvLane small{font-size:12px;color:var(--rvTx2)}
.rvTrack{position:relative;height:26px;border-radius:8px;background:var(--rvS2)}
.rvTrack .rz{position:absolute;top:11px;height:4px;border-radius:999px;background:rgba(217,166,72,.18)}
.rvTrack .run{position:absolute;top:9px;height:8px;border-radius:999px;background:linear-gradient(90deg,#b8423a,#f0c56b,#b8423a);background-size:200% 100%;animation:rvFlow 1.1s linear infinite;transition:width .25s linear;box-shadow:0 0 10px rgba(240,197,107,.35)}
.rvTrack .run.rally{background:repeating-linear-gradient(90deg,rgba(240,197,107,.55) 0 6px,rgba(240,197,107,.15) 6px 12px);background-size:24px 100%;box-shadow:none}
@keyframes rvFlow{to{background-position:-200% 0}}
.rvTrack .lt{position:absolute;top:4px;width:18px;height:18px;margin-left:-9px;border-radius:50%;background:#0d0a08;border:3px solid #b8423a;transition:background .3s}
.rvTrack .lt.go{background:#b8423a}
.rvTrack .now{position:absolute;top:-4px;bottom:-4px;width:2px;background:var(--text);opacity:.55;transition:left .25s linear}
.rvTrack .ld{position:absolute;right:0;top:-4px;bottom:-4px;width:3px;border-radius:2px;background:var(--rvGold2);box-shadow:0 0 12px rgba(240,197,107,.7);animation:rvLdp 1.6s ease-in-out infinite}
@keyframes rvLdp{50%{box-shadow:0 0 4px rgba(240,197,107,.3)}}
.rvSt{justify-self:end;min-width:96px;text-align:center;padding:6px 8px;border-radius:9px;font-size:13px;font-weight:700;background:var(--rvS2);color:var(--rvTx2)}
.rvSt.soon{background:var(--gold);color:var(--rvInk);animation:rvBlink 1s ease-in-out infinite}
.rvSt.rally{background:rgba(217,166,72,.14);color:var(--rvGold2)}
.rvSt.go{background:rgba(77,179,132,.16);color:#7fd3a8}.rvSt.done{background:transparent;color:var(--text3)}
@keyframes rvBlink{50%{filter:brightness(1.25)}}
.rvAxis{display:grid;grid-template-columns:minmax(90px,150px) 1fr 104px;gap:14px;font-size:12px;color:var(--text3)}
.rvAxis div{display:flex;justify-content:space-between}
.rvBurst{position:absolute;top:13px;width:0;height:0;z-index:2}
.rvBurst i{position:absolute;left:-15px;top:-15px;width:30px;height:30px;border-radius:50%;border:2px solid #f0c56b;animation:rvRing1 .9s ease-out forwards}
.rvBurst b{position:absolute;left:-2px;top:-2px;width:5px;height:5px;border-radius:50%;background:#ffd98a;box-shadow:0 0 8px #ffb347;animation:rvSpark .85s var(--rvEase) forwards}
@keyframes rvRing1{from{transform:scale(.3);opacity:1}to{transform:scale(2.8);opacity:0}}
@keyframes rvSpark{from{transform:rotate(var(--r)) translateX(0);opacity:1}to{transform:rotate(var(--r)) translateX(38px);opacity:0}}
.rvShock{position:absolute;inset:0;display:grid;place-items:center;pointer-events:none;z-index:3}
.rvShock::before{content:"";position:absolute;top:0;bottom:0;right:122px;width:4px;background:#f0c56b;box-shadow:0 0 40px 18px rgba(240,197,107,.55);animation:rvShockW 1.4s ease-out forwards}
@keyframes rvShockW{from{opacity:1;transform:scaleX(1)}to{opacity:0;transform:scaleX(80)}}
.rvShock b{font-size:72px;font-weight:900;font-stretch:120%;color:#f0c56b;text-shadow:0 0 34px rgba(240,197,107,.6);animation:rvLandTxt 1.5s var(--rvEase) forwards}
@keyframes rvLandTxt{0%{transform:scale(.6);opacity:0}22%{transform:scale(1.05);opacity:1}75%{opacity:1}100%{transform:scale(1.18);opacity:0}}
.rvLive{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:700;background:rgba(217,166,72,.14);color:var(--rvGold2)}
.rvLive.on{background:rgba(184,66,58,.2);color:#ff9a8e}
#bsPetSelChips > span{min-height:32px;display:inline-flex;align-items:center;font-family:Archivo,sans-serif;font-weight:600}

/* ═══ Ministers ═══ */
.ms2head{border-radius:20px;margin-bottom:16px;padding:18px 22px}
.ms2id{margin-bottom:12px}
.ms2crest,.ms2title{display:none}
.ms2who{font-size:13.5px;color:var(--rvTx2)}
.ms2dl{border-radius:14px;padding:12px 16px}
.ms2dl .ms2dlv{font-size:22px;font-weight:800;font-stretch:76%;color:var(--rvGold2)}
.ms2dl .ms2dlt{font-size:12.5px}
#msScheduleStrip{border-top-color:var(--rvLine)!important}
#msScheduleStrip > div:last-child > div{border-radius:14px!important;background:var(--rvWell)!important;transition:transform .3s var(--rvEase),border-color .3s}
#msScheduleStrip > div:last-child > div:hover{transform:translateY(-2px)}
#page-minister.rvManage .ms2stepper{display:none}
#msStepTab5{display:none!important}
.ms-slot-btn{border-radius:10px;font-family:Archivo,sans-serif;font-size:13px;font-weight:600;font-stretch:88%}
.ms-slot-btn.selected{background:rgba(217,166,72,.2);color:var(--rvGold2);border-color:var(--gold)}
#msSlotGrid .ms-slot-btn.rvWave{animation:rvWave .5s var(--rvEase) both}
@keyframes rvWave{0%{transform:scale(.85);box-shadow:0 0 0 0 rgba(240,197,107,.6)}60%{transform:scale(1.05)}100%{transform:none;box-shadow:0 0 0 8px rgba(240,197,107,0)}}
#msBoardPickGrid > *{border-radius:16px!important}
.rvConfetti{position:fixed;inset:0;z-index:9990;pointer-events:none;overflow:hidden}
.rvConfetti i{position:absolute;top:-14px;width:8px;height:13px;border-radius:2px;animation:rvFall var(--d) cubic-bezier(.25,.6,.4,1) var(--dl) forwards}
@keyframes rvFall{to{transform:translate(var(--dx),108vh) rotate(var(--rot));opacity:.9}}

/* ═══ Kingdom, Lookup, Scout, Admin, Attendance ═══ */
.kdRow,.kdAllyRow,.lkRow,.rsRow{border-radius:12px}
.kdRow{animation:rvRise .5s var(--rvEase) both}
.kdRow:nth-child(2){animation-delay:.03s}.kdRow:nth-child(3){animation-delay:.06s}.kdRow:nth-child(4){animation-delay:.09s}.kdRow:nth-child(5){animation-delay:.12s}.kdRow:nth-child(6){animation-delay:.15s}.kdRow:nth-child(7){animation-delay:.18s}.kdRow:nth-child(8){animation-delay:.21s}.kdRow:nth-child(n+9){animation-delay:.24s}
.lkSync{border-radius:999px}
.lkBar input{min-height:46px}
.sc2Form input{font-family:Archivo,sans-serif;font-stretch:80%;font-weight:800}
.sc2Spin{position:relative;width:96px;height:96px;margin:0 auto 14px;border:1px solid rgba(217,166,72,.35);border-radius:50%;background:radial-gradient(circle,transparent 0 30%,rgba(217,166,72,.18) 31% 32%,transparent 33% 62%,rgba(217,166,72,.18) 63% 64%,transparent 65%),conic-gradient(from var(--rvAng),transparent 0 72%,rgba(240,197,107,.05) 75%,rgba(240,197,107,.55) 100%);animation:rvSpin 1.8s linear infinite}
.sc2Spin::after{content:"";position:absolute;left:50%;top:50%;width:6px;height:6px;margin:-3px;border-radius:50%;background:#f0c56b;box-shadow:0 0 10px #f0c56b}
.sc2Hero{border-radius:22px}
.rvScr{position:relative;color:transparent!important}
.rvScr::after{content:attr(data-scr);position:absolute;left:0;top:0;white-space:nowrap;color:#eadfc9}
.rvGauge{display:flex;flex-direction:column;align-items:center}
.rvGauge svg{overflow:visible}
.rvGauge .ndl{transform-origin:60px 60px;transition:transform 1.4s cubic-bezier(.34,1.3,.64,1)}
.attSec > .card:first-child{background:none!important}

/* ═══ Home ═══ */
#page-home .rvSplit{display:grid;grid-template-columns:minmax(0,1fr) 360px;gap:16px;align-items:start}
.rvGrid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,320px),1fr));gap:16px}
.rvPh2{display:flex;flex-wrap:wrap;align-items:baseline;justify-content:space-between;gap:8px;margin-bottom:14px}
.rvPh2 .rvH2{margin:0}
.rvLink{color:var(--rvGold2);font-size:13.5px;font-weight:600;background:none;border:0;cursor:pointer;padding:0;font-family:Archivo,sans-serif}
.rvLink:hover{color:#f3e7cf}
.rvRib{position:relative;display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:6px;padding:4px 0 26px}
.rvRib .d{position:relative;height:10px;border-radius:5px;background:var(--rvS3);transform-origin:left;animation:rvGrow .5s var(--rvEase) both}
.rvRib .d:nth-child(2){animation-delay:.08s}.rvRib .d:nth-child(3){animation-delay:.16s}.rvRib .d:nth-child(4){animation-delay:.24s}.rvRib .d:nth-child(5){animation-delay:.32s}.rvRib .d:nth-child(6){animation-delay:.4s}
.rvRib .d.done{background:rgba(217,166,72,.5)}.rvRib .d.bat{background:rgba(184,66,58,.45)}
.rvRib .d em{position:absolute;top:16px;left:0;font-style:normal;font-size:12.5px;color:var(--text3);white-space:nowrap}
.rvRib .d em.b{color:var(--rvGold2)}
.rvNeedle{position:absolute;top:-2px;width:3px;height:18px;border-radius:2px;background:var(--rvGold2);box-shadow:0 0 0 4px rgba(240,197,107,.18);animation:rvNeedle 1.1s cubic-bezier(.34,1.3,.64,1) .5s both}
@keyframes rvNeedle{from{transform:translateY(-14px) scaleY(.2);opacity:0}}
@keyframes rvGrow{from{transform:scaleX(0)}to{transform:scaleX(1)}}
.rvAgenda{position:relative;padding-left:22px;display:flex;flex-direction:column}
.rvAgenda::before{content:"";position:absolute;left:5px;top:20px;bottom:20px;width:2px;border-radius:2px;background:linear-gradient(180deg,var(--rvGold2),rgba(217,166,72,.15));transform-origin:top;animation:rvLineDown 1.1s var(--rvEase) .2s both}
@keyframes rvLineDown{from{transform:scaleY(0)}}
.rvAg{position:relative;display:grid;grid-template-columns:118px 1fr auto;gap:16px;align-items:center;padding:14px 0;border-bottom:1px solid var(--rvLine)}
.rvAg:last-child{border-bottom:0}
.rvAg::before{content:"";position:absolute;left:-21px;top:50%;width:10px;height:10px;margin-top:-5px;border-radius:50%;background:#0d0a08;border:2px solid var(--gold);animation:rvPop .45s cubic-bezier(.34,1.56,.64,1) both}
.rvAg:nth-child(1)::before{background:var(--rvGold2);animation:rvPop .45s cubic-bezier(.34,1.56,.64,1) .35s both,rvPing2 2s ease-out 1s infinite}
.rvAg:nth-child(2)::before{animation-delay:.55s}.rvAg:nth-child(3)::before{animation-delay:.75s}.rvAg:nth-child(n+4)::before{animation-delay:.95s}
@keyframes rvPing2{70%{box-shadow:0 0 0 10px rgba(240,197,107,0)}0%{box-shadow:0 0 0 0 rgba(240,197,107,.5)}100%{box-shadow:0 0 0 0 rgba(240,197,107,0)}}
.rvAg time{font-size:30px;line-height:1;font-weight:800;font-stretch:72%}
.rvAg time small{display:block;font-size:12px;font-weight:600;font-stretch:100%;color:var(--text3);margin-top:4px}
.rvAg b{display:block;font-size:15px}
.rvAg:first-child time{color:var(--gold)}
.rvAg .rvSubT{display:block}
.rvKv{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
.rvKv b{display:block;font-size:26px;line-height:1.1;font-weight:800;font-stretch:74%}
.rvKv span{font-size:12.5px;color:var(--rvTx2)}
.rvLi{display:flex;align-items:center;gap:10px;padding:9px 0;border-bottom:1px solid var(--rvLine);font-size:14px}.rvLi:last-child{border-bottom:0}
.rvBar{height:8px;border-radius:999px;background:var(--rvS3);overflow:hidden;flex:1}
.rvBar i{display:block;height:100%;border-radius:999px;background:linear-gradient(90deg,#b8423a,#f0c56b);transform-origin:left;animation:rvGrow .7s var(--rvEase) both}
.rvTag{font-weight:700;color:var(--gold)}
.rvAv{width:52px;height:52px;flex-shrink:0;border-radius:50%;display:grid;place-items:center;font-weight:800;font-size:18px;color:var(--rvInk);background:var(--gold);overflow:hidden}
.rvAv img{width:100%;height:100%;object-fit:cover}
.rvPet{display:flex;align-items:center;gap:10px;margin:14px 0;padding:10px 12px;border-radius:12px;background:rgba(180,140,255,.1);color:#cdb6ff}
.rvPill{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:700}
.rvPill.warn{background:rgba(217,166,72,.14);color:var(--rvGold2)}.rvPill.ok{background:rgba(62,207,130,.12);color:#6fe0a5}.rvPill.mute{background:rgba(165,148,122,.14);color:var(--rvTx2)}
.rvEmpty{color:var(--rvTx2);font-size:14px}
.rvTick{display:inline-block;animation:rvFlipA .35s var(--rvEase)}.rvTock{display:inline-block;animation:rvFlipB .35s var(--rvEase)}

/* ═══ Login: crest draws itself, then the app wipes in ═══ */
.lgWrap{border-radius:22px;border-color:var(--rvLine)}
.lgWord{font-family:Archivo,sans-serif;font-weight:900;font-stretch:120%;letter-spacing:-.01em}
.lgKicker,.lgTag{font-family:Archivo,sans-serif;letter-spacing:.02em;text-transform:none}
.lgQ{font-family:Archivo,sans-serif;font-weight:700;font-stretch:110%;color:var(--text)}
.lgPri{border-radius:12px;font-family:Archivo,sans-serif;background:linear-gradient(180deg,#b8423a,#8a2621)}
.lgInput{border-radius:12px;font-family:Archivo,sans-serif;font-weight:700;font-stretch:88%}
.lg2Pad button{font-family:Archivo,sans-serif;font-stretch:80%;font-weight:700}
.lgCrest svg path{stroke-dasharray:240;stroke-dashoffset:240;animation:rvDraw 1.6s var(--rvEase) .2s forwards}
@keyframes rvDraw{to{stroke-dashoffset:0}}
@property --rvWr{syntax:'<length>';inherits:false;initial-value:0px}
.rvWipe{position:fixed;inset:0;z-index:9995;pointer-events:none;background:#0d0a08;-webkit-mask:radial-gradient(circle at var(--wx,50%) var(--wy,50%),transparent var(--rvWr),#000 calc(var(--rvWr) + 1px));mask:radial-gradient(circle at var(--wx,50%) var(--wy,50%),transparent var(--rvWr),#000 calc(var(--rvWr) + 1px));animation:rvWipe .9s cubic-bezier(.6,0,.2,1) forwards}
@keyframes rvWipe{to{--rvWr:160vmax}}

/* ═══ responsive ═══ */
@media (max-width:1100px){.rvCols,.rvLaunchGrid,#page-home .rvSplit{grid-template-columns:minmax(0,1fr)}}
@media (max-width:760px){.page{padding:20px 14px 48px}.rvH1,.lkTitle{font-size:28px}.rvBig{font-size:44px}.rvRing{width:112px;height:112px}.rvRing .rn span{font-size:30px}
  .rvLane,.rvAxis{grid-template-columns:84px 1fr 88px;gap:8px}.rvSt{min-width:84px;font-size:12px}
  #bsTurretGrid{grid-template-columns:minmax(0,1fr) minmax(0,1fr)!important;grid-template-areas:"n e" "w s"}
  #bsTurretGrid::before,#bsTurretGrid::after{display:none}
  .rvAg{grid-template-columns:84px 1fr;gap:12px}.rvAg > :last-child:not(:nth-child(2)){grid-column:2}.rvAg time{font-size:24px}
  .ms2stepper .ms-step-tab .ms2lab{font-size:11px}
  .card,.bs4card,.bs4console,.bstatCard,.ms2head,.rvPanel{padding:16px}
  .rvConv{padding:14px}.rvLand{flex-wrap:nowrap;align-items:center;gap:10px}.rvBig{font-size:36px}.rvRing{width:92px;height:92px}.rvRing .rn span{font-size:24px}.rvRing .rn small{font-size:10.5px}
  .rvLane{grid-template-columns:minmax(0,1fr) auto;row-gap:6px}.rvLane > .rvTrack{grid-column:1/-1;grid-row:2}.rvAxis{grid-template-columns:minmax(0,1fr)}.rvAxis > span{display:none}
  .rvRib .d em{display:none}.rvRib .d em.t{display:block}.rvRib .d:nth-child(n+4) em.t{left:auto;right:0}}
@media (prefers-reduced-motion:reduce){.rvAmb{display:none}.rvBeam{animation:none}}
</style>
<style id="rvSkinCSS">
/* ═══ REVAMP SKIN — Battle plan, Launch, Ministers drawn like the mockups ═══ */
.rvPill.bad{background:rgba(184,66,58,.18);color:#ff9a8e}
.rvEmptyS{display:block;margin:0;font-size:13px;color:var(--text3)}
.rvAvS{width:28px;height:28px;flex-shrink:0;border-radius:50%;display:grid;place-items:center;overflow:hidden;font-weight:800;font-size:12px;color:var(--rvInk);background:var(--tc,var(--gold))}
.rvAvS img{width:100%;height:100%;object-fit:cover}
.rvIcoB{width:30px;height:30px;flex-shrink:0;display:grid;place-items:center;padding:0;border:0;border-radius:8px;background:transparent;color:var(--text3);cursor:pointer;transition:color .2s,background .2s}
.rvIcoB:hover{color:var(--text);background:var(--rvS3)}
.rvPetB{display:inline-flex;align-items:center;gap:4px;height:30px;padding:0 8px;flex-shrink:0;border-radius:8px;border:1px solid var(--rvLine);background:transparent;color:var(--text3);font:600 12px Archivo,sans-serif;font-variant-numeric:tabular-nums;cursor:pointer;white-space:nowrap}
.rvPetB.on{border-color:rgba(180,140,255,.5);color:#cdb6ff;background:rgba(180,140,255,.1)}
.rvPetB.warn{border-color:rgba(217,166,72,.5);color:var(--rvGold2);background:rgba(217,166,72,.1)}
.rvPetB .bs-pet-label{font-family:Archivo,sans-serif;font-size:12px;margin:0;letter-spacing:0;color:inherit}
.rvPetB .bs-pet-label.off{display:none}
.rvAddB{display:inline-flex;align-items:center;justify-content:center;gap:6px;width:100%;min-height:36px;margin-top:2px;border-radius:10px;border:1px dashed var(--rvLine2);background:transparent;color:var(--rvGold2);font:600 13px Archivo,sans-serif;cursor:pointer;transition:border-color .2s,background .2s}
.rvAddB:hover{border-color:var(--gold);background:rgba(217,166,72,.08)}

/* Battle plan: leader list */
#bsLeaderPool,#rvPoolLbl{display:none!important}
.rvLHead{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px;margin:4px 0 10px}
.rvLHead .rvSeg .btn{min-height:34px;padding:0 12px;font-size:13.5px}
.rvSeg .btn.on{background:var(--rvS3);color:var(--text);box-shadow:inset 0 0 0 1px var(--rvLine2)}
.rvLrow{display:grid;grid-template-columns:28px minmax(0,1fr) 58px auto 30px 30px;gap:8px;align-items:center;padding:7px 6px 7px 8px;margin-bottom:6px;border-radius:12px;border:1px solid transparent;background:var(--rvWell);transition:border-color .2s}
.rvLrow:hover{border-color:var(--rvLine2)}
.rvLwho{min-width:0}.rvLwho b{display:block;font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.rvLwho small{display:block;font-size:12px;color:var(--rvTx2);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
input.rvMi{width:58px;min-height:34px;height:34px;padding:0 4px;border-radius:8px;text-align:center;font-weight:700;font-stretch:80%;font-size:14px}
#bsAddPreview > div{border-radius:12px!important;background:var(--rvWell)!important;border-color:var(--rvLine)!important;padding:10px!important}
.rvAddRow{display:flex;gap:8px;align-items:flex-end;flex-wrap:nowrap;margin-bottom:10px}
.rvAddRow > .rvGrowF{flex:1;min-width:0}
.rvAddRow input{width:100%}

/* Battle plan: tokens in turrets and teams */
.rvTok{position:relative;display:flex;align-items:center;gap:6px;width:100%;min-height:38px;padding:3px 3px 3px 3px;border-radius:999px;background:var(--rvS2);border:1px solid var(--rvLine);box-shadow:0 4px 12px rgba(0,0,0,.25);transition:border-color .2s}
.rvTok:hover{border-color:var(--rvLine2)}
.rvTokN{flex:1;min-width:0;font-size:13.5px;font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rvTokN i{font-style:normal;font-weight:500;font-size:12px;color:var(--rvTx2)}
.rvTok .rvPetB{height:28px;padding:0 6px;border-radius:999px}
.rvTok .rvIcoB{width:28px;height:28px;border-radius:50%}
.bs-slot{display:flex!important;flex-direction:column;gap:8px!important;padding:12px!important}
.bs-slot > .bs-slot-label{margin:0 0 2px;text-align:left;font-size:13.5px;color:var(--rvTx2)}
#bsTurretGrid > div > .bs-slot{height:100%}
#bsTurretGrid > div.rvFlyHost{z-index:6}
#bsTurretGrid{grid-template-areas:"n n n" "w c e" "s s s"}
#bsTurretGrid > div:nth-of-type(1),#bsTurretGrid > div:nth-of-type(3){justify-self:center;width:min(100%,340px)}
.rvTeam{display:flex;flex-direction:column;gap:10px;padding:12px!important}
.rvTeam > header{display:flex;align-items:center;gap:8px}
.rvTeam > header b{font-size:15px;font-weight:800;font-stretch:108%;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rvTeam > header .rvSubT{margin-right:auto;white-space:nowrap}
.rvDot{width:10px;height:10px;flex-shrink:0;border-radius:50%;background:var(--tc)}
.rvPills{display:flex;flex-wrap:wrap;gap:6px}
.rvAp{min-height:28px;padding:0 10px;border-radius:999px;border:1px solid var(--rvLine2);background:transparent;color:var(--rvTx2);font:600 12px Archivo,sans-serif;cursor:pointer}
.rvAp.on{border-color:var(--ac);color:var(--text);background:rgba(217,166,72,.1);box-shadow:inset 0 0 0 1px var(--ac)}
.rvTeam .bs-team-zone{min-height:0;margin:0;padding:8px;flex-direction:column;flex-wrap:nowrap;gap:6px;border-radius:12px}
#bsAllianceZones .bs4teamgrid{grid-template-columns:repeat(auto-fit,minmax(min(100%,300px),1fr))}
#bsAllianceZones .bs4ally > div:last-child{gap:8px!important}

/* Launch: one card, teams left, controls + countdown right */
.rvFinalTop{display:grid;grid-template-columns:minmax(240px,300px) minmax(0,1fr);gap:22px;align-items:start;margin-bottom:16px}
.rvFinalTop .rvTeamsH{margin-top:22px}
.rvFinalTop .rvTeamsH{display:flex;align-items:center;justify-content:space-between;gap:10px}
.rvFinalTop .rvTeamsH h3{margin:0}
.rvOffRow{display:flex;flex-wrap:wrap;align-items:flex-end;justify-content:space-between;gap:12px 18px}
.rvOffRow .rvField{min-width:0}
#rvDurField{display:none}
.rvWinSeg .btn{min-height:38px;padding:0 14px;border:0;border-radius:9px;background:transparent;color:var(--rvTx2);font-size:14px;font-weight:600;box-shadow:none}
.rvWinSeg .btn.on{background:var(--rvS3);color:var(--text);box-shadow:inset 0 0 0 1px var(--rvLine2)}
#rvWinWrap{display:none}
#rvWinWrap.on{display:block}
.rvTb{display:flex;flex-direction:column;align-items:flex-start;min-width:0;margin-right:auto}
.rvTb b{font-size:14.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:100%}
.rvTb small{font-size:12.5px;color:var(--rvTx2);font-weight:500}
#bsTeamButtons .btn{gap:10px}
#bsTeamButtons .btn[disabled]{opacity:.55}
#bsFinalResult > div:first-child{display:grid;grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:8px}
#bsFinalResult > div:first-child > div:first-child{grid-column:1/-1;margin:0!important}
#bsFinalResult .copy-line{display:grid!important;grid-template-columns:minmax(0,1fr) auto;align-items:center;margin:0!important;cursor:pointer}
#bsFinalResult .copy-line > span:first-child{display:flex;flex-direction:column;align-items:flex-start;min-width:0}
#bsFinalResult .copy-line > span:first-child > strong{font-size:13.5px;font-weight:600;color:var(--text)!important}
#bsFinalResult .copy-line > span:first-child > span:not(.mono){display:none}
#bsFinalResult .copy-line > span:first-child .mono{margin:2px 0 0!important;font-size:26px!important;line-height:1;font-weight:800}
#bsFinalResult .copy-line > span:last-child:not(:first-child) .mono{font-size:13.5px!important}
#bsFinalResult > div:first-child > div:last-child:not(.copy-line){grid-column:1/-1}
#bsFinalResult .copy-line > span:last-child:not(:first-child){align-self:start;font-size:12.5px!important}
#bsFinalResult .copy-line > span[style*="font-size:10px"]{display:none}
#bsFinalResult .copy-line.bs-launch-soon{border-color:var(--gold);background:rgba(217,166,72,.12)}
#bsFinalResult .copy-line.bs-launch-go{border-color:rgba(111,224,165,.45);background:rgba(62,207,130,.08)}
#bsFinalResult > .btn,#bsFinalResult > div > div:last-child > .btn{margin-top:14px}
#rvTapHint{display:none;margin:8px 0 0}
.rvConvCol:has(.copy-line[onclick]) #rvTapHint{display:block}
#bsMultiView .bsMultiHead > .btn,#bsMultiView .bsMultiHead > strong{display:none}
#bsMultiView .bsMultiChip{min-height:44px;padding:0 14px;border-radius:12px;border:1px solid var(--rvLine);background:var(--rvWell);font-family:Archivo,sans-serif}
.rvChip{display:inline-flex;align-items:center;gap:6px;min-height:34px;padding:0 12px;border-radius:999px;border:1px solid var(--rvLine2);background:transparent;color:var(--rvTx2);font:600 13px Archivo,sans-serif;cursor:pointer;transition:all .2s}
.rvChip:hover{color:var(--text)}
.rvChip.on{border-color:var(--gold);color:var(--text);background:rgba(217,166,72,.14)}
.rvChip.has{color:#cdb6ff}
#bsPetSelChips{gap:8px!important}
.rvPlan{display:flex;flex-wrap:wrap;align-items:center;gap:10px;padding:10px 12px;margin-top:8px;border-radius:12px;background:var(--rvWell);border:1px solid var(--rvLine)}
.rvPlanI{color:var(--gold);display:grid}
.rvPlan b.mono{font-size:20px}
.rvPlanW{flex:1;min-width:0;font-size:14px}

/* Ministers: head, board cards, stepper */
.ms2head{background:none!important;border:0!important;padding:0!important;margin:0 0 18px!important}
.ms2head .ms2id,.ms2head .ms2dl{display:none}
#msScheduleStrip{margin:0!important;padding:0!important;border:0!important}
.rvBoards{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr));gap:12px}
.rvBd{padding:16px;border-radius:16px;border:1px solid var(--rvLine);background:var(--rvS1);transition:border-color .3s,transform .3s var(--rvEase)}
.rvBd:hover{transform:translateY(-2px)}
.rvBd.open{border-color:rgba(77,179,132,.45)}
.rvBdH{display:flex;align-items:center;justify-content:space-between;gap:8px}
.rvBd h3{margin:0;font-size:17px;font-weight:800;font-stretch:110%;color:var(--text)}
.rvBd dl{display:grid;grid-template-columns:auto 1fr;gap:3px 12px;margin:10px 0 0;font-size:13px}
.rvBd dt{color:var(--text3)}.rvBd dd{margin:0}
.rvGoldT{color:var(--rvGold2)}.rvMutedT{color:var(--rvTx2)}
.ms2stepper{display:grid!important;grid-auto-flow:column;grid-auto-columns:minmax(0,1fr);gap:10px!important;padding:0!important;margin:0 0 18px!important}
.ms2stepper .ms-step-tab[style*="display:none"],.ms2stepper .ms-step-tab[style*="display: none"]{display:none!important}
.ms2stepper .ms-step-tab:not([style*="display:none"]):not([style*="display: none"]){display:flex!important}
.ms2stepper .ms-step-tab{flex-direction:column;align-items:flex-start!important;gap:8px!important;min-height:0;padding:4px 4px 4px 0!important;border:0!important;border-radius:0!important;background:none!important;text-align:left}
.ms2stepper .ms-step-tab .ms2bar{position:relative;display:block!important;width:100%;height:4px;border-radius:2px;background:var(--rvS3)}
.ms2stepper .ms-step-tab .ms2bar > *{display:none!important}
.ms2stepper .ms-step-tab .ms2bar::after{content:"";position:absolute;left:0;top:0;bottom:0;width:0;border-radius:2px;background:var(--gold);transition:width .42s var(--rvEase)}
.ms2stepper .ms-step-tab.done .ms2bar::after,.ms2stepper .ms-step-tab.active .ms2bar::after{width:100%}
.ms2stepper .ms-step-tab.active .ms2bar::before{content:"";position:absolute;right:-5px;top:-4px;width:12px;height:12px;border-radius:50%;background:var(--rvGold2);z-index:1;animation:rvStepPing 1.8s ease-out infinite}
@keyframes rvStepPing{0%{box-shadow:0 0 0 0 rgba(240,197,107,.6)}70%{box-shadow:0 0 0 10px rgba(240,197,107,0)}100%{box-shadow:0 0 0 0 rgba(240,197,107,0)}}
.ms2stepper .ms-step-tab .ms2lab{font:600 13.5px Archivo,sans-serif;letter-spacing:0;text-align:left;color:var(--text3)}
.ms2stepper .ms-step-tab.active .ms2lab{color:var(--text)}
.ms2stepper .ms-step-tab.done .ms2lab{color:var(--rvTx2)}
#page-minister.rvManage .ms2stepper,#page-minister.rvManage .ms2head{display:none!important}
#rvMsPill{align-self:center}

/* Ministers: steps */
#page-minister .card-title{font-size:19px}
.rvBpick{display:flex;align-items:center;gap:14px;width:100%;padding:14px 16px;border-radius:14px;border:1px solid var(--rvLine);background:var(--rvWell);cursor:pointer;transition:border-color .2s,background .2s}
.rvBpick:hover{border-color:var(--rvLine2)}
.rvBpick.on{border-color:var(--gold);background:rgba(227,179,76,.08)}
.rvBpick.off{opacity:.55;cursor:default}
.rvCk{width:22px;height:22px;flex-shrink:0;border-radius:6px;border:2px solid var(--rvLine2);display:grid;place-items:center;font-size:14px;font-weight:800;color:var(--rvInk)}
.rvBpick.on .rvCk{background:var(--gold);border-color:var(--gold);animation:rvPop .3s cubic-bezier(.34,1.56,.64,1)}
.rvBpT{flex:1;min-width:0}.rvBpT b{display:block;font-size:15px}.rvBpT small{display:block;font-size:13px;color:var(--rvTx2)}
#msUploadZone{display:flex!important;flex-direction:column;align-items:center;justify-content:center;gap:6px;min-height:180px;border:2px dashed var(--rvLine2)!important;border-radius:16px!important;background:var(--rvWell)!important;transition:border-color .2s}
#msUploadZone:hover{border-color:var(--gold)!important}
#msIdentityDisplay{border-radius:12px!important;background:var(--rvWell)!important}
#msStep1 .card > div[style*="display:flex;gap:14px"]{border-radius:14px!important;background:var(--rvWell)!important;border-color:var(--rvLine)!important}
.ms-verify-field,.ms-slider-row{padding:14px!important;border-radius:14px!important;background:var(--rvWell)!important;border:1px solid var(--rvLine)!important}
.ms-verify-field label{font-size:13.5px;font-weight:700;color:var(--text)}
.ms-slider-row{margin-bottom:10px}
input[type=range]{accent-color:#e3b34c}
#msSignupSummary{border-radius:12px!important;background:var(--rvWell)!important;border-color:var(--rvLine)!important}
.rvLeg{display:flex;flex-wrap:wrap;gap:14px;font-size:12.5px;color:var(--rvTx2);margin-bottom:12px}
.rvLeg i{display:inline-block;width:14px;height:14px;border-radius:4px;vertical-align:-2px;margin-right:6px}
.rvSlotH{margin:16px 0 8px;font-size:13px;font-weight:700;color:var(--rvTx2)}
.rvSlots{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));gap:4px}
.rvSc{position:relative;min-height:46px;padding:4px 2px!important;border-radius:8px!important;border:1px solid transparent!important;font:600 12px Archivo,sans-serif!important;font-stretch:80%!important;color:var(--rvTx2);text-align:center;cursor:pointer;transition:transform .14s,background .2s,border-color .2s}
.rvSc:hover{border-color:var(--rvLine2)!important}
.rvSc:active{transform:scale(.94)}
.rvSc.free{background:var(--rvS2)}
.rvSc.h1{background:rgba(111,224,165,.14);color:#a8e8c6}
.rvSc.h2{background:rgba(108,166,219,.25);color:#cfe3f7}
.rvSc.h3{background:rgba(200,68,59,.35);color:#ffd2cc}
.rvSc.pick{background:var(--gold);color:var(--rvInk);border-color:var(--gold)!important}
.rvSc.taken{background:rgba(120,120,120,.16);color:var(--text3);cursor:not-allowed}
.rvScSub{display:none}
.rvStar{position:absolute;top:1px;right:3px;font-size:12px;line-height:1;color:rgba(42,30,10,.35);cursor:pointer}
.rvStar.on{color:#241806}
#msSubmitBtn{min-width:200px}
.rvChkC{width:44px;height:44px;flex-shrink:0;border-radius:50%;background:rgba(77,179,132,.16);color:#7fd3a8;display:grid;place-items:center;animation:rvPop .5s cubic-bezier(.34,1.56,.64,1)}
.rvChkC path{stroke-dasharray:40;stroke-dashoffset:40;animation:rvDraw .6s .25s var(--rvEase) forwards}
#msStep0 > .card{border-color:rgba(77,179,132,.35)!important}

/* Ministers: manage */
.rvUTabs{display:flex!important;flex-wrap:wrap;gap:2px;margin-bottom:18px;border-bottom:1px solid var(--rvLine)}
.rvUTabs[style*="none"]{display:none!important}
.rvUTab{position:relative;min-height:44px;padding:0 14px;border:0;background:none;color:var(--rvTx2);font:600 14.5px Archivo,sans-serif;cursor:pointer}
.rvUTab.on{color:var(--text)}
.rvUTab.on::after{content:"";position:absolute;left:10px;right:10px;bottom:-1px;height:2px;border-radius:2px;background:var(--gold);transform-origin:left;animation:rvGrow .24s var(--rvEase)}
.rvStats{display:flex;flex-wrap:wrap;gap:28px;margin-bottom:18px}
.rvStats div b{display:block;font-size:34px;line-height:1;font-weight:800;font-stretch:72%;color:var(--text)}
.rvStats div b.rvRed{color:#ff9a8e}
.rvStats div span{font-size:13px;color:var(--rvTx2)}
.rvPanelGrid{display:grid!important;grid-template-columns:300px minmax(0,1fr)!important;gap:16px!important}
.rvPanelGrid > div{padding:14px;border-radius:16px;background:var(--rvWell);border:1px solid var(--rvLine)}
.rvH3{margin:0 0 10px;font-size:15px;font-weight:700;font-stretch:108%}
#msBenchList{display:flex!important;flex-direction:column;gap:6px!important}
.rvLane small{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rvBench{display:flex;align-items:center;gap:10px;padding:8px;border-radius:12px;border:1px solid transparent;background:var(--rvS2);cursor:pointer;transition:border-color .2s,background .2s}
.rvBench:hover{border-color:var(--rvLine2)}
.rvBench.on{border-color:var(--gold);background:rgba(227,179,76,.1)}
.rvBenchW{flex:1;min-width:0}.rvBenchN{font-size:14px;font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#msBoard{display:grid!important;grid-template-columns:repeat(auto-fill,minmax(200px,1fr))!important;gap:6px!important}
.rvSl2{position:relative;display:flex;align-items:center;gap:8px;min-height:44px;padding:0 6px 0 10px;border-radius:10px;border:1px solid var(--rvLine);background:var(--rvS2);transition:border-color .2s}
.rvSl2.empty{background:transparent}
.rvSl2.wish{border-color:rgba(108,166,219,.6);box-shadow:inset 3px 0 0 #6ab0ff}
.rvSl2.locked{border-color:rgba(217,166,72,.5)}
.rvSl2.tgt{cursor:pointer}.rvSl2.tgt:hover{border-color:var(--gold)}
.rvSlDot{display:none}
.rvSlT{flex-shrink:0;min-width:42px;font-size:13px;font-weight:700;font-stretch:78%;color:var(--rvTx2)}
.rvSlW{flex:1;min-width:0;font-size:13.5px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rvSl2.empty .rvSlW{color:var(--text3);font-weight:500}
.rvLk{width:28px;height:28px;flex-shrink:0;display:grid;place-items:center;border-radius:8px;color:var(--text3);opacity:.6;cursor:pointer}
.rvLk:hover{opacity:1;background:var(--rvS3)}
.rvLk.on{color:var(--gold);opacity:1}
.rvFeed{margin-top:16px;padding-top:14px;border-top:1px solid var(--rvLine)}
#msAuditFeed{font-size:13px!important;color:var(--rvTx2)!important}
details.rvAdm{margin-top:16px;border:1px solid var(--rvLine);border-radius:18px;background:var(--rvS1)}
details.rvAdm > summary{display:flex;flex-wrap:wrap;align-items:center;gap:10px;padding:16px 20px;cursor:pointer;list-style:none;font-weight:700;font-size:15px}
details.rvAdm > summary::-webkit-details-marker{display:none}
details.rvAdm > summary .rvSubT{margin-left:auto;font-weight:500}
details.rvAdm[open] > summary{border-bottom:1px solid var(--rvLine)}
.rvAdmBody{padding:16px 20px 20px}
#msBoardTimersPanel{flex-direction:row!important;flex-wrap:wrap;margin-bottom:14px}
#msBoardTimersPanel > div{flex:1 1 220px;border-radius:12px!important;background:var(--rvWell)!important}

@media (max-width:1100px){.rvFinalTop{grid-template-columns:minmax(0,1fr)}.rvPanelGrid{grid-template-columns:minmax(0,1fr)!important}}
@media (max-width:760px){
  #bsTurretGrid{grid-template-areas:"n e" "w s"}
  #bsTurretGrid > div:nth-of-type(1),#bsTurretGrid > div:nth-of-type(3){justify-self:stretch;width:auto}
  .rvSlots{grid-template-columns:repeat(6,minmax(0,1fr))}
  .rvLrow{grid-template-columns:28px minmax(0,1fr) 52px auto 28px 28px;gap:6px}
  .ms2stepper .ms-step-tab .ms2lab{font-size:11.5px}
  .rvStats{gap:18px}.rvStats div b{font-size:28px}
}
/* ═══ REVAMP SKIN 2 — placing, several teams, phones, Attendance, Gift codes, Reset, Kingdom ═══ */
/* Battle plan: tap to place */
.rvPickB{border:0;padding:0;cursor:pointer;font-family:Archivo,sans-serif}
.rvPickB:focus-visible{outline:2px solid var(--gold);outline-offset:2px}
.rvLrow,.rvTok{cursor:pointer}
.rvLrow.rvSel,.rvTok.rvSel{border-color:var(--gold)!important;background:rgba(227,179,76,.1);box-shadow:0 0 0 3px rgba(227,179,76,.14)}
.rvPlaceHint{display:flex;align-items:center;gap:10px;padding:10px 14px;margin-bottom:14px;border-radius:12px;background:rgba(227,179,76,.12);border:1px solid rgba(227,179,76,.4);font-size:14px;animation:rvFade .2s both}
.rvPlaceHint[hidden]{display:none}
.rvPlaceHint > span{flex:1}
.rvPlacing #bsTurretGrid > div > .bs-slot,.rvPlacing .rvTeam{border-style:solid!important;border-color:var(--gold)!important;box-shadow:0 0 0 4px rgba(227,179,76,.12);cursor:pointer;animation:rvGlow 1.4s ease-in-out infinite}
@keyframes rvGlow{50%{box-shadow:0 0 0 7px rgba(227,179,76,.05)}}
.rvHowPop{position:relative;z-index:4;margin:-8px 0 18px;animation:rvFade .2s both}
.rvHowPop[hidden]{display:none}
.rvHowPop > .bs4card{margin:0;border-color:var(--rvLine2)}
#rvHowBtn{align-self:flex-end}
.rvAllyH{display:flex;align-items:center;gap:10px;margin-bottom:12px}
.rvAllyIn{flex:1;min-width:0;min-height:36px!important;height:36px;padding:0 8px!important;border:1px solid transparent!important;background:transparent!important;color:var(--ac,var(--text))!important;font:800 18px Archivo,sans-serif!important;font-stretch:112%!important;box-shadow:none!important}
.rvAllyIn:hover,.rvAllyIn:focus{border-color:var(--rvLine2)!important;background:var(--rvWell)!important}
details.rvAllyEdit{margin:0 0 16px}
details.rvAllyEdit .bs4row{margin-top:4px}

/* Launch: several teams in the same list */
#bsTeamButtons.rvMulti .btn::after{content:"";position:absolute;right:12px;top:50%;width:20px;height:20px;margin-top:-10px;border-radius:6px;border:2px solid var(--rvLine2)}
#bsTeamButtons.rvMulti .btn > .rvPill{margin-right:30px}
#bsTeamButtons.rvMulti .btn.rvPick{border-color:var(--gold);background:rgba(227,179,76,.08)}
#bsTeamButtons.rvMulti .btn.rvPick::after{background:var(--gold) url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%232a1e0a' stroke-width='3.2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M5 12.5l4.5 4.5L19 7.5'/%3E%3C/svg%3E") center/14px no-repeat;border-color:var(--gold)}
.rvStep{display:flex;align-items:center;gap:6px;margin:-2px 0 4px 16px}
.rvStep button{width:30px;height:30px;display:grid;place-items:center;border-radius:8px;border:1px solid var(--rvLine2);background:var(--rvS2);color:var(--text);cursor:pointer}
.rvStep b{min-width:62px;text-align:center;font-size:14px}
#bsMultiView .bsMultiPick,#bsMultiView .bsMultiPick ~ *:empty,#bsMultiView > .bs4lbl,#bsMultiView .bsMultiDelay{display:none!important}
#bsMultiView .bsMultiGrid{margin-top:0!important}
#bsMultiView .bsMultiTeam{border-radius:14px;background:var(--rvWell);border:1px solid var(--rvLine)}
.rvLaneAt{display:none}
.rvLane{cursor:copy}

/* Ministers: step footers, tap mode, hour labels */
.rvStepFoot{display:flex;flex-wrap:wrap;align-items:center;gap:10px;margin-top:22px;padding-top:16px;border-top:1px solid var(--rvLine)}
.rvStepFoot > .rvSubT{margin-left:auto;text-align:right}
#page-minister .card-title > span[onclick]{display:none}
#msSubmitHint:empty{display:none}
.rvSlotBar{display:flex;flex-wrap:wrap;align-items:center;gap:12px;margin:4px 0 14px}
#msSlotGrid{display:grid!important;grid-template-columns:62px minmax(0,1fr)!important;gap:8px 10px!important;align-items:center}
#msSlotGrid > :not(.rvSlotH):not(.rvSlots){grid-column:1/-1}
#msSlotGrid .rvSlotH{margin:0;font-size:13px;font-weight:700;font-stretch:80%;color:var(--text3)}
#msSlotGrid.rvFavMode .rvSc:not(.pick){opacity:.45}
#msSlotGrid.rvFavMode .rvSc.pick{cursor:pointer;box-shadow:0 0 0 2px rgba(240,197,107,.35)}

/* Home: what to do next (phones) */
.rvCta{display:none;align-items:center;gap:12px;margin-bottom:16px;border-color:rgba(227,179,76,.45)!important}
.rvCta > div{flex:1;min-width:0}.rvCta b{display:block;font-size:16px}

/* Login: welcome line on the wipe */
.rvWel{position:absolute;left:50%;top:44%;transform:translate(-50%,-50%);text-align:center;color:var(--text);animation:rvWelOut .9s ease-in forwards}
.rvWel b{display:block;font-size:26px;font-weight:800;font-stretch:115%}
.rvWel span{font-size:14px;color:var(--rvTx2)}
@keyframes rvWelOut{0%,40%{opacity:1}100%{opacity:0;transform:translate(-50%,-56%)}}

/* Attendance: list on the left, open event on the right */
.rvAttL{display:flex;flex-direction:column;min-width:0}
.rvAttL > .card:first-child .row{flex-direction:column;align-items:stretch}
.rvAttL > .card:first-child input{width:100%!important}
.rvAttL > .card:first-child .btn{width:100%}
.rvEvList{display:flex;flex-direction:column;gap:6px}
.rvEvB{display:flex;flex-direction:column;align-items:flex-start;gap:2px;width:100%;padding:10px 12px;border-radius:12px;border:1px solid transparent;background:var(--rvWell);color:var(--text);font:inherit;text-align:left;cursor:pointer;transition:border-color .2s,background .2s}
.rvEvB:hover{border-color:var(--rvLine2)}
.rvEvB.on{border-color:var(--gold);background:rgba(227,179,76,.08)}
.rvEvB b{font-size:14.5px}.rvEvB small{font-size:12.5px;color:var(--rvTx2)}
.rvEvent .card-title{font-size:20px!important}
.rvAttTabs{margin-bottom:12px!important;width:max-content}
.rvAttTabs .btn{min-height:36px;border:0!important;background:transparent!important;color:var(--rvTx2)!important;box-shadow:none}
.rvAttTabs .btn[style*="201,165,92"]{background:var(--rvS3)!important;color:var(--text)!important;box-shadow:inset 0 0 0 1px var(--rvLine2)!important}
.rvNames{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px;max-height:220px;overflow-y:auto}
.rvNm{display:inline-flex;align-items:center;gap:4px;min-height:32px;padding:0 4px 0 12px;border-radius:999px;background:var(--rvS2);border:1px solid var(--rvLine);font-size:13.5px;font-weight:600}
.rvNmX{width:26px;height:26px;display:grid;place-items:center;border:0;border-radius:50%;background:transparent;color:var(--text3);cursor:pointer}
.rvNmX:hover{color:var(--text);background:var(--rvS3)}
.rvDrop{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:6px;width:100%;min-height:150px;padding:18px;border-radius:16px;border:2px dashed var(--rvLine2);background:var(--rvWell);color:var(--text);font:inherit;text-align:center;cursor:pointer;transition:border-color .2s}
.rvDrop:hover{border-color:var(--gold)}
.rvDrop svg{color:var(--gold)}.rvDrop b{font-size:15px}.rvDrop small{font-size:12.5px;color:var(--rvTx2)}
.rvEvent div[style*="background:var(--bg4)"]{border-radius:14px!important;background:var(--rvWell)!important;border-color:var(--rvLine)!important}
.rvTbl{width:100%;border-collapse:collapse;font-size:14px}
.rvTbl th{text-align:left;font-size:12.5px;font-weight:600;color:var(--text3);padding:8px 10px;border-bottom:1px solid var(--rvLine);text-transform:none;letter-spacing:0}
.rvTbl td{padding:9px 10px;border-bottom:1px solid var(--rvLine)}
.rvAttPct{display:flex;align-items:center;gap:10px}.rvAttPct .rvBar{max-width:180px}

/* Admin: gift log, reset rows */
.rvLogRow{padding:10px 0;border-bottom:1px solid var(--rvLine);font-size:13px}
.rvLogRow:last-child{border-bottom:0}
.rvResetRow{display:flex;flex-wrap:wrap;align-items:center;gap:12px;padding:12px 0;border-bottom:1px solid rgba(224,106,94,.18)}
.rvResetRow:last-of-type{border-bottom:0}
.rvResetRow > div{flex:1 1 240px;min-width:0}.rvResetRow b{display:block;font-size:15px}.rvResetRow small{font-size:13px;color:var(--rvTx2)}
.rvResetRow .btn{min-width:170px}

/* Kingdom */
#kdPane-overview .kdHead{display:none}
.rvApRow{display:grid;grid-template-columns:28px 52px minmax(0,1fr) 72px;gap:10px;align-items:center;padding:7px 0;border-bottom:1px solid var(--rvLine);font-size:13.5px}
.rvApRow:last-child{border-bottom:0}
.rvApRow small{grid-column:3/5;margin-top:-6px;font-size:12px;color:var(--text3)}
.rvApRow b{color:var(--rvTx2)}.rvApRow.me b{color:var(--gold)}
.rvApRow .rvBar i{background:rgba(200,184,156,.35)}.rvApRow.me .rvBar i{background:linear-gradient(90deg,#b8423a,#f0c56b)}
.rvApRow > .mono:last-of-type{text-align:right}
.rvKdAcc > .lkSide{flex:1 1 100%!important}
.rvKdAcc .kdAllyRow{position:relative;padding-right:36px}
.rvKdAcc .kdAllyRow::after{content:"";position:absolute;right:14px;top:50%;width:8px;height:8px;margin-top:-6px;border-right:2px solid var(--text3);border-bottom:2px solid var(--text3);transform:rotate(45deg);transition:transform .25s}
.rvKdAcc .kdAllyRow[aria-expanded="true"]::after{transform:rotate(225deg);margin-top:-2px;border-color:var(--gold)}
.rvKdMembers{margin:0 0 10px 14px;padding:4px 0 4px 12px;border-left:2px solid var(--rvLine2);animation:rvFade .25s both}

/* Phones: compact Launch, Home call to action */
@media (max-width:760px){
  .rvCta{display:flex}
  .rvHowPop{margin-top:0}
  #bsTeamButtons{flex-direction:row!important;flex-wrap:nowrap!important;overflow-x:auto;padding-bottom:4px;scroll-snap-type:x mandatory}
  #bsTeamButtons > .btn{flex:0 0 auto;width:auto;min-width:210px;scroll-snap-align:start}
  #bsTeamButtons > .rvStep{flex:0 0 auto;margin:0}
  .rvLegend,#rvModeHint{display:none}
  .rvOffRow .rvSeg{flex-wrap:nowrap;overflow-x:auto;max-width:100%}
  .rvLane{grid-template-columns:minmax(0,1fr) auto auto!important;gap:10px;padding:10px 0;margin:0;border-bottom:1px solid var(--rvLine)}
  .rvLane > .rvTrack,.rvAxis{display:none!important}
  .rvLaneAt{display:block;font-size:22px;color:var(--rvGold2)}
  .rvLane .rvSt{min-width:72px}
  #bsFinalResult .copy-line,#bsFinalResult > div:first-child > div:first-child{display:none!important}
  #rvTapHint{display:block}
  .rvConv{padding:14px}
  #msSlotGrid{grid-template-columns:minmax(0,1fr)!important}
  .rvPlaceHint{position:fixed;left:12px;right:12px;bottom:12px;z-index:70;margin:0;background:#2b2017;box-shadow:0 10px 30px rgba(0,0,0,.5)}
  .rvApRow{grid-template-columns:24px 46px minmax(0,1fr) 60px}
  .rvStepFoot > .rvSubT{order:3;flex-basis:100%;margin:0;text-align:left}
}
/* Corrections round (4 Dec 2026): Profile, Teams strip, Ministers dates and Overview, Scout whales, Kingdom history, Lookup pictures */
/* ── Profile entry points ── */
.crNavMe{cursor:pointer;border-radius:10px;transition:background .2s}
#navMeN.crNavMe,.crNavMe:hover{background:rgba(217,166,72,.08)}
.navAv.crNavMe{position:relative;transition:box-shadow .2s}
.navAv.crNavMe:hover,.navAv.crNavMe:focus-visible{box-shadow:0 0 0 3px rgba(240,197,107,.35)}
.navAv .crAvImg{position:absolute;inset:0}
.crMeBtn{display:flex;align-items:center;gap:12px;padding:8px 16px 8px 8px;border-radius:999px;border:1px solid var(--rvLine2);background:var(--rvS1);color:var(--text);cursor:pointer;font:inherit;text-align:left;transition:border-color .2s,background .2s}
.crMeBtn:hover{border-color:var(--gold);background:rgba(227,179,76,.08)}
.crMeBtn b{display:block;font-size:14.5px;font-weight:700}
.crMeBtn small{display:block;font-size:12px;color:var(--rvTx2);max-width:200px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.crMeAv,.crAvBig{position:relative;flex-shrink:0;border-radius:50%;display:grid;place-items:center;font-weight:800;color:var(--rvInk);background:linear-gradient(135deg,var(--rvGold2),var(--gold));overflow:hidden}
.crMeAv{width:38px;height:38px;font-size:16px}
.crAvBig{width:84px;height:84px;font-size:34px;box-shadow:0 0 0 4px rgba(240,197,107,.14)}
.crAvImg{position:absolute;inset:0;width:100%;height:100%;object-fit:cover}
#page-profile .rvSplit{display:grid;grid-template-columns:minmax(0,1fr) 380px;gap:16px;align-items:start}
@media (max-width:1100px){#page-profile .rvSplit{grid-template-columns:minmax(0,1fr)}}
.prTop{display:flex;align-items:center;gap:18px;margin-bottom:18px}
.prName{font-size:30px;line-height:1.1;font-weight:800;font-stretch:84%;color:var(--text);overflow-wrap:anywhere}
.prChips{display:flex;gap:6px;flex-wrap:wrap;margin-top:8px}
.prKv{grid-template-columns:repeat(4,minmax(0,1fr))}
.prPin{display:grid;grid-template-columns:1fr;gap:10px;margin-bottom:12px}
.prPin label{display:flex;flex-direction:column;gap:4px;font-size:12.5px;color:var(--rvTx2)}
.prPin input{letter-spacing:.3em;font-family:'JetBrains Mono',var(--mono)}
.prRow{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:14px}
.prOk{color:#6fe0a5}.prErr{color:#ff9a8e}
.prOut{width:100%}
#prMin .rvLi,#prBattle .rvLi,#prAtt .rvLi{gap:10px}
/* ── Player card like the MightPulse player page (Lookup, Profile, Scout) ── */
.crCard{display:flex;flex-direction:column}
.crSec{margin:18px 0 8px;font-size:11.5px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--rvGold2)}
.crCard > .crSec:first-child{margin-top:4px}
.crSecS{margin:10px 0 6px;font-size:10.5px;font-weight:700;letter-spacing:.12em;text-transform:uppercase;color:var(--text3)}
.crGrid4{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,180px),1fr));gap:6px}
.crCell{display:grid;grid-template-columns:1fr auto;align-items:baseline;column-gap:10px;padding:9px 12px;border-radius:10px;background:var(--rvWell);border:1px solid var(--rvLine)}
.crCell > span{font-size:12.5px;color:var(--rvTx2)}
.crCell > b{font-size:14px;font-weight:800;color:var(--text);text-align:right;min-width:0;overflow-wrap:anywhere}
.crCell > small{grid-column:1 / -1;text-align:right;font-size:11px;color:var(--text3)}
.crGov{display:flex;flex-wrap:wrap;gap:12px}
.crGv{width:96px;display:flex;flex-direction:column;align-items:center;text-align:center;gap:4px}
.crGv small{font-size:10px;font-weight:700;letter-spacing:.1em;text-transform:uppercase;color:var(--text3)}
.crGv b{font-size:12px;line-height:1.25;color:var(--text)}
.crGvIco{--gc:#e0574c;position:relative;width:56px;height:56px;border-radius:12px;display:grid;place-items:center;color:var(--gc);background:radial-gradient(circle at 50% 35%,color-mix(in srgb,var(--gc) 35%,transparent),transparent 78%),rgba(13,10,8,.7);border:1.5px solid color-mix(in srgb,var(--gc) 70%,transparent)}
.crGvIco em{position:absolute;top:-6px;left:-6px;padding:0 5px;border-radius:6px;font:800 10px/16px 'JetBrains Mono',var(--mono);font-style:normal;color:#fff;background:var(--gc);box-shadow:0 0 0 2px var(--rvS2)}
.crGvIco i{position:absolute;bottom:-7px;left:50%;transform:translateX(-50%);padding:0 5px;border-radius:999px;font:700 9.5px/15px 'JetBrains Mono',var(--mono);font-style:normal;color:var(--rvGold2);background:var(--rvS3);box-shadow:0 0 0 2px var(--rvS2);white-space:nowrap}
.crGems{display:flex;gap:3px;margin-top:6px;min-height:18px}
.crGem{min-width:18px;height:18px;padding:0 3px;border-radius:6px;display:grid;place-items:center;font:700 9.5px 'JetBrains Mono',var(--mono);color:#fff;background:#8d8270}
.crGem.g1{background:#3f84d6}.crGem.g2{background:#3fa86a}.crGem.g3{background:#c99a2e}
.crGemN{font-size:11px;color:var(--rvTx2)}
.crHeroes{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,250px),1fr));gap:10px}
.crHero{padding:12px;border-radius:14px;background:var(--rvWell);border:1px solid var(--rvLine);border-top:2px solid color-mix(in srgb,var(--gold) 55%,transparent)}
.crHeroTop{display:flex;gap:12px}
.crPort{position:relative;width:60px;height:60px;flex-shrink:0;border-radius:14px;display:grid;place-items:center;overflow:hidden;background:radial-gradient(circle at 30% 25%,rgba(240,197,107,.35),transparent 70%),var(--rvS3);border:1px solid var(--rvLine2)}
.crPort > b{font-size:24px;font-weight:800;font-stretch:80%;color:var(--rvGold2)}
.crPimg{position:absolute;inset:0;width:100%;height:100%;object-fit:cover}
.crHeroB{min-width:0;flex:1}
.crHeroN{display:block;font-size:15.5px;font-weight:800;font-stretch:104%;color:var(--text)}
.crStars{display:inline-flex;gap:1px;margin:2px 0 4px;font-size:13px}
.crStars i{font-style:normal;color:rgba(165,148,122,.3)}.crStars i.on{color:var(--rvGold2)}
.crHeroKv{display:grid;grid-template-columns:1fr auto;gap:1px 10px;margin:0;font-size:12px}
.crHeroKv dt{color:var(--rvTx2)}.crHeroKv dd{margin:0;text-align:right;font-weight:700;color:var(--text)}
.crHeroSum{margin-top:8px;font-size:11.5px;color:var(--text3)}
.crGear{display:flex;flex-wrap:wrap;gap:14px 16px;padding:6px 0 0 6px}
.crGt{--gc:#8d8270;position:relative;width:46px;height:46px;border-radius:10px;display:grid;place-items:center;overflow:visible;color:var(--gc);background:radial-gradient(circle at 50% 35%,color-mix(in srgb,var(--gc) 32%,transparent),transparent 78%),rgba(13,10,8,.7);border:1.5px solid color-mix(in srgb,var(--gc) 70%,transparent)}
.crGt.red{--gc:#e0574c}.crGt.gold,.crGt.wid{--gc:#e3b34c}.crGt.purple{--gc:#a77bf3}.crGt.blue{--gc:#5b9be0}.crGt.green{--gc:#5dbb72}
.crGt.wid{background:radial-gradient(circle at 50% 35%,rgba(240,197,107,.5),transparent 80%),rgba(60,42,14,.85)}
.crGimg{position:absolute;inset:2px;width:calc(100% - 4px);height:calc(100% - 4px);object-fit:contain;border-radius:8px}
.crGt em{position:absolute;top:-7px;right:-8px;padding:0 4px;border-radius:999px;font:700 9.5px/15px 'JetBrains Mono',var(--mono);font-style:normal;color:#fff;background:var(--gc);box-shadow:0 0 0 2px var(--rvS2)}
.crGt i{position:absolute;bottom:-7px;left:50%;transform:translateX(-50%);padding:0 4px;border-radius:999px;font:700 9px/14px 'JetBrains Mono',var(--mono);font-style:normal;color:var(--text);background:var(--rvS3);box-shadow:0 0 0 2px var(--rvS2);white-space:nowrap}
.crGtr{position:absolute;top:-6px;left:-6px;width:16px;height:16px;border-radius:50%;display:grid;place-items:center;color:#cfe3ff;background:#2c4f7a;box-shadow:0 0 0 2px var(--rvS2)}
.crWidL{margin-top:10px;font-size:12px;color:var(--rvTx2)}
.crWidL b{color:var(--text2)}
.crRanks{display:flex;flex-direction:column;gap:4px}
.crRank{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:9px 12px;border-radius:10px;background:var(--rvWell);border:1px solid var(--rvLine);font-size:13px}
.crRank b{display:block;color:var(--text)}
.crRank em{display:inline-block;margin-top:2px;padding:0 6px;border-radius:6px;font:700 10.5px/16px 'JetBrains Mono',var(--mono);font-style:normal;color:var(--rvGold2);background:rgba(217,166,72,.14)}
.crRank .mono{color:var(--rvGold2);font-weight:700}
.lkAv.crHasAv,.crRAv{position:relative;overflow:hidden}
/* Lookup: give the opened player the room the MightPulse layout needs */
@media (min-width:1100px){
  #page-lookup .lkWrap{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.3fr);align-items:start}
  #page-lookup .lkWrap > .lkSide{position:sticky;top:84px;max-height:calc(100vh - 100px);overflow:auto}
}
.crRAv{width:24px;height:24px;flex-shrink:0;border-radius:50%;display:grid;place-items:center;font-size:11px;font-weight:800;color:var(--rvGold2);background:var(--rvS3)}
/* ── Strategy: Teams strip ── */
.crTeams{margin-bottom:16px;padding:16px 18px;border-radius:18px;border:1px solid var(--rvLine);background:var(--rvS1)}
.crTeamsH{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;margin-bottom:12px}
.crTeamsH h3{margin:0;font-size:17px;font-weight:800;font-stretch:110%;color:var(--text)}
.crTeamsH .rvSmall{margin:2px 0 0}
.crTplace{display:none}
body.rvPlacing .crTplace{display:inline;color:var(--rvGold2);font-weight:600}
body.rvPlacing .crTnorm{display:none}
.crTeamList{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,250px),1fr));gap:8px}
.crTeam{display:flex;align-items:center;gap:10px;min-height:52px;padding:8px 12px 8px 14px;border-radius:12px;border:1px solid var(--rvLine);border-left:3px solid var(--tc);background:var(--rvWell);color:var(--text);cursor:pointer;text-align:left;font:inherit;transition:border-color .2s,background .2s}
.crTeam:hover{border-color:color-mix(in srgb,var(--tc) 60%,transparent)}
.crTd{width:10px;height:10px;flex-shrink:0;border-radius:50%;background:var(--tc);box-shadow:0 0 0 3px color-mix(in srgb,var(--tc) 22%,transparent)}
body.rvPlacing .crTeam{border-style:dashed;border-color:var(--gold);animation:rvGlow 1.4s ease-in-out infinite}
.crNewTeam{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px;padding:10px;border-radius:12px;background:var(--rvWell)}
.crNewTeam input{flex:1 1 180px;min-width:0}
.crNewTeam select{flex:0 1 160px}
.crFlash{animation:crFlash 1.2s var(--rvEase)}
@keyframes crFlash{0%{box-shadow:0 0 0 0 rgba(240,197,107,.7)}40%{box-shadow:0 0 0 6px rgba(240,197,107,.35)}100%{box-shadow:0 0 0 0 rgba(240,197,107,0)}}
.crLaunchTeams{margin:-4px 0 12px}
/* ── Ministers: board cards with pictures, live day, next KvK ── */
.crBIco{display:grid;place-items:center;flex-shrink:0;width:46px;height:46px;border-radius:13px;color:var(--bc,var(--gold));background:radial-gradient(circle at 30% 25%,color-mix(in srgb,var(--bc,#d9a648) 30%,transparent),transparent 72%),rgba(255,255,255,.03);border:1px solid color-mix(in srgb,var(--bc,#d9a648) 40%,transparent)}
.crBpick .crBIco{width:42px;height:42px}
.msSpotName .crBIco,.rvLi .crBIco{width:28px;height:28px;border-radius:8px;display:inline-grid;vertical-align:middle}
.crBdTop{display:flex;align-items:center;gap:12px}
.crBdT{flex:1;min-width:0}
.crBd.next{opacity:.85}
.crBd.live{border-color:rgba(111,224,165,.55);box-shadow:0 0 0 1px rgba(111,224,165,.25),0 12px 30px -18px rgba(62,207,130,.6)}
.crLive{position:relative;padding-left:20px}
.crLive::before{content:'';position:absolute;left:8px;top:50%;width:7px;height:7px;margin-top:-3.5px;border-radius:50%;background:#6fe0a5;animation:crPulse 1.6s ease-in-out infinite}
@keyframes crPulse{0%,100%{box-shadow:0 0 0 0 rgba(111,224,165,.6)}50%{box-shadow:0 0 0 5px rgba(111,224,165,0)}}
.crBpick > .rvPill{margin-left:auto;flex-shrink:0}
#msStep5.crAdmOn > .rvStats,#msStep5.crAdmOn #msManagePanel,#msStep5.crAdmOn #msR4NoticeBanner{display:none!important}
.crMsAdmin{display:flex;flex-direction:column;gap:16px}
.crMsAdmin[hidden]{display:none}
.crMsAdmin > .rvPh2{margin:0}
.crMsCard{margin:0!important}
.crTimers{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:14px}
.crTimers > div{flex:1 1 240px}
.crOpenTbl td{vertical-align:middle}
.crOpenTbl input[type=datetime-local]{min-width:200px}
.crMsBtns{display:flex;gap:6px;flex-wrap:wrap}
.crEnt{width:100%;border-collapse:collapse;font-size:13.5px}
.crEnt th{text-align:left;font-size:12px;font-weight:600;color:var(--text3);padding:8px 10px;border-bottom:1px solid var(--rvLine);white-space:nowrap}
.crEnt td{padding:9px 10px;border-bottom:1px solid var(--rvLine);vertical-align:top}
.crEnt td small{display:block;color:var(--rvTx2);font-size:12px}
.crEnt .num{text-align:right;font-family:'JetBrains Mono',var(--mono);white-space:nowrap}
.crBchip{display:inline-block;margin:0 4px 4px 0;padding:1px 8px;border-radius:999px;font-size:11.5px;font-weight:700;color:var(--bc);background:color-mix(in srgb,var(--bc) 16%,transparent);white-space:nowrap}
/* ── Enemy Scout: whales, players table, rosters ── */
.crLine{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:-2px 0 14px;font-size:13.5px;color:var(--rvTx2)}
.crLine b{color:var(--rvGold2);font-family:'JetBrains Mono',var(--mono)}
.crLine input{width:140px}
.crLine label{font-weight:600;color:var(--text2)}
.crNote{margin:0 0 12px;padding:10px 12px;border-radius:10px;background:rgba(217,166,72,.08);border:1px solid rgba(217,166,72,.22);font-size:13px;color:var(--text2)}
.crWls{display:grid;grid-template-columns:1fr 1fr;gap:18px}
.crWl h4{margin:0 0 8px;font-size:13px;letter-spacing:.06em;color:var(--rvTx2)}
.crWr{display:grid;grid-template-columns:24px minmax(0,1fr) 46px 72px 64px;gap:8px;align-items:center;padding:6px 8px;border-radius:9px;font-size:13.5px}
.crWr:nth-child(even){background:rgba(13,10,8,.35)}
.crWr .t{color:var(--rvTx2);font-weight:700;font-size:12px}
.crWr .num{text-align:right;font-family:'JetBrains Mono',var(--mono)}
.crWr.e .num{color:#ff9a8e}.crWr.o .num{color:#6fe0a5}
.crPl{display:flex;align-items:center;gap:6px;min-width:0;flex-wrap:wrap}
.crPl b{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:100%}
.crTc{flex-shrink:0;padding:0 6px;border-radius:6px;font:600 11px/18px 'JetBrains Mono',var(--mono);color:var(--rvGold2);background:rgba(217,166,72,.12)}
.crFlag{flex-shrink:0;padding:0 7px;border-radius:999px;font-size:11px;font-weight:700;line-height:18px}
.crFlag.w{color:#ffd28a;background:rgba(227,179,76,.18)}
.crFlag.b{color:#ffb3a8;background:rgba(224,106,94,.16)}
.crBloat{margin-top:14px;padding-top:12px;border-top:1px solid var(--rvLine);display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.crBl{padding:4px 10px;border-radius:999px;background:rgba(224,106,94,.1);font-size:12.5px;color:var(--text2)}
.crRoster{margin-left:0}
.crRR{grid-template-columns:minmax(0,1.6fr) 90px 90px 96px 40px;align-items:center}
.crRR .num{text-align:right;font-family:'JetBrains Mono',var(--mono)}
.crRH{color:var(--rvTx2);font-size:11.5px;font-weight:600;border-bottom-color:var(--rvLine2);font-family:Archivo,sans-serif}
.crRR .crPl b{font-family:Archivo,sans-serif;text-align:left;font-weight:700;color:var(--text)}
.crW{color:var(--rvGold2);font-size:12px;line-height:1}
.crPlHead{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-bottom:12px}
.crSide .btn{min-width:72px}
.crPlWrap{overflow-x:auto;max-width:100%}
.crPlTbl{min-width:1180px}
.crPlTbl th{white-space:nowrap}
.crTh{background:none;border:0;padding:0;font:inherit;font-size:11.5px;letter-spacing:.04em;color:var(--rvTx2);cursor:pointer;white-space:nowrap}
.crTh.on{color:var(--rvGold2)}
.crTh.on::after{content:' ▾'}
.crPlTbl td:nth-child(1),.crPlTbl th:nth-child(1){position:sticky;left:0;background:var(--rvS2);z-index:1}
.crPlTbl td:nth-child(2),.crPlTbl th:nth-child(2){position:sticky;left:36px;background:var(--rvS2);z-index:1;min-width:210px;max-width:260px}
.crPlTbl .crPl{flex-wrap:nowrap}
.crPlTbl td{white-space:nowrap}
.sc2Two .sc2Part{grid-template-columns:96px 1fr 150px}
.crPlTbl tr.on td{background:rgba(217,166,72,.1)}
.crPlTbl tr.on td:nth-child(1),.crPlTbl tr.on td:nth-child(2){background:#3a2b1c}
.crPlTbl tr.o td.t{color:#6fe0a5}
.crSideTag{padding:0 6px;border-radius:6px;font-size:10.5px;font-weight:700}
.crSideTag.e{color:#ff9a8e;background:rgba(224,106,94,.14)}.crSideTag.o{color:#6fe0a5;background:rgba(111,224,165,.12)}
.crDet > td{padding:0 0 10px!important;border-top:0!important}
.crDet .sc2Card{position:sticky;left:0;max-width:min(1100px,calc(100vw - 120px))}
.crDetIn{display:grid;grid-template-columns:minmax(260px,360px) 1fr;gap:18px;padding:14px;border-radius:14px;background:rgba(13,10,8,.6);border:1px solid var(--rvLine2)}
.crWs{display:flex;align-items:baseline;gap:10px;margin:10px 0 8px}
.crWs b{font-size:28px;font-weight:800;font-stretch:74%;color:var(--rvGold2)}
.crWs span{font-size:12.5px;color:var(--rvTx2)}
.crPart{display:grid;grid-template-columns:104px 1fr 62px;gap:8px;align-items:center;font-size:12.5px;padding:2px 0}
.crPart span:first-child{color:var(--rvTx2)}
.crPart b{text-align:right;font-family:'JetBrains Mono',var(--mono);font-weight:500}
.crPb{height:6px;border-radius:999px;background:rgba(255,255,255,.05);overflow:hidden}
.crPb i{display:block;height:100%;border-radius:999px;background:var(--gold)}
.crTally{text-align:center;margin:-2px 0 10px;font-size:13.5px;color:var(--rvTx2)}
.crTally b.e{color:#ff9a8e}.crTally b.o{color:#6fe0a5}
.sc2H2H .m small{display:block;font-size:10.5px;letter-spacing:0;font-weight:500;color:var(--text3)}
/* ── Kingdom: months, event cards, simpler boards ── */
.crMonths{display:flex;gap:6px;overflow-x:auto;padding-bottom:4px;margin-bottom:12px;scrollbar-width:thin}
.crMon{flex-shrink:0;display:flex;flex-direction:column;align-items:flex-start;padding:8px 14px;border-radius:12px;border:1px solid var(--rvLine);background:var(--rvWell);color:var(--text2);font:600 14px Archivo,sans-serif;cursor:pointer}
.crMon small{font-size:11.5px;font-weight:500;color:var(--rvTx2)}
.crMon.on{border-color:var(--gold);color:var(--text);background:rgba(227,179,76,.1)}
.crEvs{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,240px),1fr));gap:8px;margin-bottom:14px}
.crEv{display:flex;flex-direction:column;align-items:flex-start;gap:2px;padding:12px 14px;border-radius:12px;border:1px solid var(--rvLine);background:var(--rvS1);color:var(--text);text-align:left;font:inherit;cursor:pointer}
.crEv b{font-size:15px;font-weight:800;font-stretch:104%}
.crEv small{font-size:12px;color:var(--rvTx2)}
.crEv span{margin-top:4px;font-size:12px;color:var(--rvGold2);font-weight:600}
.crEv.on{border-color:var(--gold);background:rgba(227,179,76,.08)}
.crEvWrap{display:grid;grid-template-columns:minmax(0,400px) minmax(0,1fr);gap:16px;align-items:start}
.crEvWrap .bstatCard{margin:0}
.crEvWrap .kdAllyRow{grid-template-columns:56px minmax(0,1fr) 78px 76px;white-space:nowrap}
.crKdBar{display:flex;align-items:flex-end;gap:14px;flex-wrap:wrap;margin-bottom:14px}
.crKdBar .btn small{opacity:.7;font-size:11.5px;margin-left:4px}
.crKdPick{display:flex;flex-direction:column;gap:4px;flex:1 1 220px;max-width:360px}
.crStands{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:12px;padding-bottom:12px;border-bottom:1px solid var(--rvLine)}
.crStands .sc2K{margin-right:4px}
.crStand{padding:3px 10px;border-radius:999px;background:rgba(217,166,72,.1);font-size:12.5px;color:var(--text2)}
.crStand b{color:var(--rvGold2)}
.crStand.me{background:rgba(217,166,72,.22)}
.crKr.top{font-size:15px;padding:9px 10px}
.crKr.top b{font-weight:800}
/* ── Lookup: kingdom total, active, hidden alliances ── */
#lkMeta{display:flex;flex-wrap:wrap;gap:6px 16px;align-items:baseline}
.crMeta{font-size:13.5px;color:var(--rvTx2)}
.crMeta b{font-size:17px;font-weight:800;color:var(--text);font-stretch:90%}
.crMetaS{flex-basis:100%;font-size:12px;color:var(--text3)}
.crHid{align-self:center;font-size:12px;color:var(--text3);margin-left:4px}
@media (max-width:760px){
  .crMeBtn small{display:none}
  .crMeBtn{padding:6px 12px 6px 6px}
  .crMeAv{width:32px;height:32px;font-size:14px}
  .prKv{grid-template-columns:repeat(2,minmax(0,1fr))}
  .crAvBig{width:64px;height:64px;font-size:26px}
  .prName{font-size:24px}
  .crWls{grid-template-columns:1fr}
  .crEvWrap{grid-template-columns:minmax(0,1fr)}
  .crDetIn{grid-template-columns:1fr}
  .crDet .sc2Card{max-width:calc(100vw - 56px)}
  .crRR{grid-template-columns:minmax(0,1fr) 70px 70px;font-size:12.5px}
  .crRR > span:nth-child(3),.crRR > i{display:none}
  .crTeamsH{flex-wrap:wrap}
  .crOpenTbl input[type=datetime-local]{min-width:0;width:100%}
  .crOpenTbl,.crOpenTbl tbody,.crOpenTbl tr,.crOpenTbl td{display:block;width:100%}
  .crOpenTbl tr:first-child{display:none}
  .crOpenTbl tr{padding:10px 0;border-bottom:1px solid var(--rvLine)}
  .crOpenTbl td{padding:4px 0;border:0}
  .crOpenTbl .rvPill{white-space:normal}
  .crRR .crPl{flex-wrap:nowrap}
}
@media (prefers-reduced-motion:reduce){.crLive::before,.crFlash,body.rvPlacing .crTeam{animation:none}}
/* Scout Players: rank against rank + player duel */
.crModeRow{display:flex;justify-content:flex-end;margin-bottom:10px}
.crMode .btn,.crRng .btn{white-space:nowrap}
.crMetBar{display:flex;flex-wrap:wrap;gap:10px 16px;align-items:center;justify-content:space-between;margin:4px 0 14px}
.crMet{display:flex;flex-wrap:wrap;gap:6px;align-items:center}
.crChip{padding:6px 12px;border-radius:999px;border:1px solid rgba(217,166,72,.22);background:rgba(0,0,0,.2);color:#cdbb9c;font:600 13px var(--body);cursor:pointer}
.crChip:hover{border-color:rgba(240,197,107,.5)}
.crChip.on{background:rgba(240,197,107,.16);border-color:#f0c56b;color:#f0c56b}
.crChip:focus-visible,.crLd:focus-visible,.crDSel:focus-visible,.crMetSel select:focus-visible{outline:2px solid #f0c56b;outline-offset:2px}
.crMetSel{display:flex;align-items:center;gap:6px;font-size:12px;color:#8f7f68}
.crMetSel select,.crDSel{background:rgba(0,0,0,.35);color:#e8dcc4;border:1px solid rgba(217,166,72,.25);border-radius:8px;padding:6px 8px;font:500 13px var(--body);max-width:100%}
.crLdSum{display:grid;grid-template-columns:minmax(0,1.3fr) minmax(0,1fr);gap:14px 24px;align-items:end;padding:14px;border-radius:14px;background:rgba(0,0,0,.25);margin-bottom:12px}
.crLdTally{font-size:15px;color:#a5947a;margin-bottom:8px}
.crLdTally b{font-family:var(--head);font-size:20px;font-weight:700}
.crLdTally b.e,.crLdAvg b.e{color:#ff9a8e}.crLdTally b.o,.crLdAvg b.o{color:#6fe0a5}
.crStrip{display:flex;gap:2px}
.crStrip i{flex:1 1 0;min-width:2px;height:12px;border-radius:2px;background:rgba(200,184,156,.25)}
.crStrip i.e{background:#ff7a6b}.crStrip i.o{background:#6fe0a5}
.crLdAvgs{display:flex;flex-direction:column;gap:6px}
.crLdAvg{display:flex;align-items:baseline;gap:8px;flex-wrap:wrap;font-size:12.5px;color:#8f7f68}
.crLdAvg span{min-width:118px}
.crLdAvg b{font:700 15px 'JetBrains Mono',var(--mono)}
.crLdAvg i{font-style:normal;color:#6f6250}
.crLdAvg em,.crLdM em,.crDRow .m em{font:700 10.5px 'JetBrains Mono',var(--mono);font-style:normal;padding:1px 7px;border-radius:999px;color:#a5947a}
.crLdAvg em.e,.crLdM em.e,.crDRow .m em.e{color:#ff9a8e;background:rgba(224,106,94,.14)}
.crLdAvg em.o,.crLdM em.o,.crDRow .m em.o{color:#6fe0a5;background:rgba(111,224,165,.12)}
.crLdHead,.crLd{display:grid;grid-template-columns:minmax(0,1fr) 70px minmax(0,1fr);align-items:center}
.crLdHead{padding:0 0 6px;font:700 11px var(--body);letter-spacing:.1em;color:#8f7f68;text-align:center}
.crLdHead .e{text-align:left;padding-left:10px;color:#ff9a8e}.crLdHead .o{text-align:right;padding-right:10px;color:#6fe0a5}
.crLd{width:100%;padding:8px 0;border:0;border-top:1px solid rgba(217,166,72,.08);background:none;color:inherit;font:inherit;text-align:left;cursor:pointer;border-radius:0}
.crLd:hover{background:rgba(255,255,255,.025)}
.crLd.on{background:rgba(240,197,107,.07)}
.crLdS{display:grid;align-items:center;gap:12px;min-width:0}
.crLdS.e{grid-template-columns:minmax(0,1fr) minmax(84px,44%);padding-left:10px}
.crLdS.o{grid-template-columns:minmax(84px,44%) minmax(0,1fr);padding-right:10px}
.crLdS.none{opacity:.4}
.crLdN{min-width:0}
.crLdN b{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-weight:600;color:#e8dcc4}
.crLdN small{display:block;font-size:11px;color:#8f7f68;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.crLdS.o .crLdN{text-align:right}
.crLdV{display:flex;flex-direction:column;gap:5px;min-width:0}
.crLdS.e .crLdV{align-items:flex-end}.crLdS.o .crLdV{align-items:flex-start}
.crLdV b{font:700 14px 'JetBrains Mono',var(--mono);color:#a5947a}
.crLdS.win.e .crLdV b{color:#ff9a8e}.crLdS.win.o .crLdV b{color:#6fe0a5}
.crLdB{display:flex;width:100%;height:6px;border-radius:999px;background:rgba(255,255,255,.04);overflow:hidden}
.crLdS.e .crLdB{justify-content:flex-end}
.crLdB i{display:block;height:100%;border-radius:999px;background:rgba(200,184,156,.3)}
.crLdS.win.e .crLdB i{background:#ff7a6b}.crLdS.win.o .crLdB i{background:#6fe0a5}
.crLdM{display:flex;flex-direction:column;align-items:center;gap:3px}
.crLdR{font:700 13px 'JetBrains Mono',var(--mono);color:#d8c7a8}
.crDuel{margin:6px 0 14px;padding:16px;border-radius:14px;background:rgba(0,0,0,.3);border:1px solid rgba(240,197,107,.2)}
.crDuelTop{display:grid;grid-template-columns:minmax(0,1fr) 56px minmax(0,1fr);gap:12px;align-items:start;margin-bottom:10px}
.crDName{display:flex;flex-direction:column;gap:4px;min-width:0}
.crDName.o{align-items:flex-end;text-align:right}
.crDName b{font-family:var(--head);font-size:19px;color:#e8dcc4;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:100%}
.crDName.e b{color:#ff9a8e}.crDName.o b{color:#6fe0a5}
.crDName small{font-size:11.5px;color:#8f7f68}
.crDName .crDSel{margin-top:4px;width:100%;max-width:280px}
.crVs{align-self:center;text-align:center;font:700 13px var(--body);letter-spacing:.14em;color:#8f7f68}
.crDRow{display:grid;grid-template-columns:minmax(0,1fr) 130px minmax(0,1fr);gap:12px;align-items:center;padding:7px 0;border-bottom:1px solid rgba(217,166,72,.06)}
.crDRow .l{display:flex;align-items:center;gap:10px;min-width:0}
.crDRow .l b{min-width:68px;font:700 14px 'JetBrains Mono',var(--mono);color:#a5947a}
.crDRow .l.r b{text-align:right}
.crDRow .l b.e{color:#ff9a8e}.crDRow .l b.o{color:#6fe0a5}
.crDRow .m{display:flex;flex-direction:column;align-items:center;gap:3px;text-align:center;font-size:11.5px;letter-spacing:.06em;color:#a5947a;font-weight:700}
.crDB{flex:1;display:flex;height:6px;border-radius:999px;background:rgba(255,255,255,.04);overflow:hidden}
.crDB.rtl{justify-content:flex-end}
.crDB i{display:block;height:100%;border-radius:999px;background:rgba(200,184,156,.3)}
.crDB i.e{background:#ff7a6b}.crDB i.o{background:#6fe0a5}
.crDHeroes{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:16px;margin-top:14px}
.crDHeroes .crHeroes{grid-template-columns:1fr}
.crDuelFoot{display:flex;justify-content:flex-end;margin-top:12px}
@media (max-width:760px){
  .crLdSum{grid-template-columns:1fr}
  .crLdHead,.crLd{grid-template-columns:minmax(0,1fr) 50px minmax(0,1fr)}
  .crLdS.e,.crLdS.o{grid-template-columns:1fr;gap:4px}
  .crLdS.e{text-align:right}.crLdS.e .crLdN{text-align:right}
  .crLdS.o .crLdN{order:-1;text-align:left}
  .crLdS.o{padding-right:8px}.crLdS.e{padding-left:8px}
  .crDuel{padding:12px}
  .crDuelTop{grid-template-columns:minmax(0,1fr) 34px minmax(0,1fr)}
  .crDName b{font-size:16px}
  .crDRow{grid-template-columns:minmax(0,1fr) 84px minmax(0,1fr);gap:6px}
  .crDRow .l b{min-width:0;font-size:12.5px}
  .crDRow .l .crDB{display:none}
  .crDHeroes{grid-template-columns:1fr}
}
@media (prefers-reduced-motion:reduce){.crLd,.crChip{transition:none}}
</style>
<script id="mxJS">
(function(){
  'use strict';
  var RM = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  function $(id){ return document.getElementById(id); }
  // Wrap a global function: run the original, then our hook. Never breaks the original.
  function after(name, hook){
    var orig = window[name]; if(typeof orig !== 'function' || orig._mx) return;
    var w = function(){ var r = orig.apply(this, arguments); try{ hook.apply(this, arguments); }catch(e){} return r; };
    w._mx = true; window[name] = w;
  }
  function around(name, fn){
    var orig = window[name]; if(typeof orig !== 'function' || orig._mx) return;
    var w = function(){ var self = this, args = arguments; return fn(function(){ return orig.apply(self, args); }, args); };
    w._mx = true; window[name] = w;
  }
  window.mxAfter = after;

  // ── number tween: animates an element's numeric text from a to its current value ──
  var NUM = /[0-9][0-9,]*(?:[.][0-9]+)?/;
  function parseNum(t){ var m = String(t||'').match(NUM); if(!m) return null;
    var s = m[0], dot = s.indexOf('.');
    return { v: parseFloat(s.split(',').join('')), dec: dot < 0 ? 0 : s.length - dot - 1, comma: s.indexOf(',') >= 0, raw: s }; }
  function fmtNum(v, p){ return p.comma ? v.toLocaleString('en', { minimumFractionDigits: p.dec, maximumFractionDigits: p.dec }) : v.toFixed(p.dec); }
  function tween(el, from, ms){
    if(!el || RM) return;
    var full = el.textContent, p = parseNum(full); if(!p || from === p.v) return;
    var t0 = performance.now(), id = (el._mxT = (el._mxT || 0) + 1);
    function step(t){
      if(el._mxT !== id) return;
      var k = Math.min(1, (t - t0) / ms), e = 1 - Math.pow(1 - k, 3);
      el.textContent = full.replace(p.raw, fmtNum(from + (p.v - from) * e, p));
      if(k < 1) requestAnimationFrame(step); else el.textContent = full;
    }
    requestAnimationFrame(step);
  }
  window.mxTween = tween;

  // ── sliding indicator for any tab strip ──
  function indicator(host, activeSel){
    if(!host) return;
    var ind = host.querySelector(':scope > .mxInd');
    if(!ind){ ind = document.createElement('div'); ind.className = 'mxInd'; ind.setAttribute('aria-hidden','true'); host.appendChild(ind); }
    var a = host.querySelector(activeSel);
    if(!a || !a.offsetWidth){ ind.style.opacity = '0'; return; }
    var w = Math.max(24, a.offsetWidth * 0.55);
    ind.style.width = w + 'px';
    ind.style.transform = 'translateX(' + (a.offsetLeft + (a.offsetWidth - w) / 2) + 'px)';
    ind.style.opacity = '1';
  }
  function refreshIndicators(){
    indicator($('mainNav'), ':scope > .tab.active');
    ['#page-kingdom .bstatSubtabs', '.bs4tabs'].forEach(function(s){
      var h = document.querySelector(s); if(!h) return;
      h.classList.add('mxTabsHost');
      indicator(h, s.indexOf('bs4') >= 0 ? '.bs4tab.active' : '.bstatSubtab.active');
    });
  }
  window.mxRefreshIndicators = refreshIndicators;

  // ── page entrance ──
  function enter(p){
    var pg = $('page-' + p); if(!pg || RM) return;
    pg.classList.remove('mxEnter'); void pg.offsetWidth; pg.classList.add('mxEnter');
    clearTimeout(pg._mxE); pg._mxE = setTimeout(function(){ pg.classList.remove('mxEnter'); }, 1100);
  }

  // ── shell: live dot + KvK ring ──
  function shell(){
    var clk = $('utcClock');
    if(clk && !$('mxLiveDot')){ var d = document.createElement('span'); d.id = 'mxLiveDot'; d.className = 'mxLive'; d.setAttribute('aria-hidden','true'); clk.parentNode.insertBefore(d, clk); }
    var kt = $('kvkTimer');
    if(kt && !$('mxKvkRing')){
      kt.insertAdjacentHTML('afterbegin', '<svg id="mxKvkRing" class="mxKvkRing" width="22" height="22" viewBox="0 0 36 36" aria-hidden="true"><circle cx="18" cy="18" r="15" fill="none" stroke="rgba(217,166,72,.18)" stroke-width="4"></circle><circle class="mxArc" cx="18" cy="18" r="15" fill="none" stroke="#d9a648" stroke-width="4" stroke-linecap="round" stroke-dasharray="94.2" stroke-dashoffset="94.2" transform="rotate(-90 18 18)"></circle></svg>');
    }
  }
  function kvkRing(){
    var arc = document.querySelector('#mxKvkRing .mxArc'); if(!arc || typeof KVK === 'undefined') return;
    var now = Date.now(), frac;
    var ph = (typeof kvkPhase === 'function') ? kvkPhase(now) : null;
    if(ph) frac = Math.max(0, (ph.dayEnd - now) / 86400000);
    else frac = Math.max(0, Math.min(1, (nextKvKStart(now) - now) / KVK.CYCLE_MS));
    arc.setAttribute('stroke-dashoffset', (94.2 * (1 - frac)).toFixed(1));
  }

  // ── launch console: landing ring + per-leader march bars ──
  var LAND = { sig: null, total: 1 };
  function landData(){
    if(typeof BS_CALC === 'undefined' || BS_CALC.selectedTeamId == null || typeof S === 'undefined') return null;
    var fz = BS_CALC.frozen && BS_CALC.frozen.teamId === BS_CALC.selectedTeamId;
    var rows = null;
    if(fz) rows = BS_CALC.frozen.results;
    else { var t = (S.teams||[]).find(function(x){ return x.id === BS_CALC.selectedTeamId; }); if(t && t._bsLastCalc) rows = t._bsLastCalc.results; }
    if(!rows || !rows.length) return null;
    var land = 0; rows.forEach(function(r){ land = Math.max(land, r.launchSec + r.march); });
    return { rows: rows, land: land, live: fz };
  }
  function nowSec(){ return (typeof nowSync === 'function' ? nowSync() : Date.now()) / 1000; }
  function landShell(host){
    host.innerHTML = '<div class="mxRingBox"><svg width="150" height="150" viewBox="0 0 150 150" aria-hidden="true">'
      + '<defs><linearGradient id="mxGG" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f0c56b"></stop><stop offset="1" stop-color="#b8423a"></stop></linearGradient></defs>'
      + '<circle cx="75" cy="75" r="66" fill="none" stroke="rgba(217,166,72,.12)" stroke-width="9"></circle>'
      + '<circle class="mxLandArc" cx="75" cy="75" r="66" fill="none" stroke="url(#mxGG)" stroke-width="9" stroke-linecap="round" stroke-dasharray="414.7" stroke-dashoffset="0" transform="rotate(-90 75 75)" style="transition:stroke-dashoffset .25s linear"></circle></svg>'
      + '<div class="mxRingTxt"><div class="mxRingL">LANDING IN</div><div class="mxRingV" data-mx="in">--:--</div><div style="font-size:11.5px;color:var(--text2)" data-mx="at"></div></div></div>'
      + '<div class="mxRows" data-mx="rows"></div>';
  }
  function mmss(s){ s = Math.max(0, Math.ceil(s)); return String(Math.floor(s / 60)).padStart(2, '0') + ':' + String(s % 60).padStart(2, '0'); }
  function landRow(r, now){
    var rem = r.launchSec - now, pct = 0, cls = '', txt;
    if(rem > 10){ txt = 'T-' + Math.ceil(rem) + 's'; }
    else if(rem > 0){ txt = 'T-' + Math.ceil(rem) + 's'; cls = 'soon'; }
    else if(now < r.launchSec + r.march){ pct = (now - r.launchSec) / r.march * 100; txt = 'Marching'; cls = 'go'; }
    else { pct = 100; txt = 'Landed'; cls = 'done'; }
    return { pct: pct, cls: cls, txt: txt };
  }
  function landTick(){
    var res = $('bsFinalResult'), pane = $('bs4PaneLaunch');
    if(!res || !pane || pane.style.display === 'none') return;
    var host = $('mxLand'), d = landData();
    if(!d){ if(host) host.remove(); return; }
    if(!host){ host = document.createElement('div'); host.id = 'mxLand'; host.className = 'mxLand'; res.parentNode.insertBefore(host, res); landShell(host); }
    var now = nowSec(), left = d.land - now;
    var sig = BS_CALC.selectedTeamId + '|' + d.live + '|' + d.rows.length;
    if(sig !== LAND.sig){ LAND.sig = sig; LAND.total = Math.max(1, left); }
    LAND.total = Math.max(LAND.total, left);
    host.querySelector('[data-mx="in"]').textContent = mmss(left);
    host.querySelector('[data-mx="at"]').textContent = (d.live ? 'at ' : 'preview · ') + (typeof s2hms === 'function' ? s2hms(Math.round(d.land)) : '') + ' UTC';
    host.querySelector('.mxLandArc').setAttribute('stroke-dashoffset', (414.7 * (1 - Math.max(0, left) / LAND.total)).toFixed(1));
    landRows(host.querySelector('[data-mx="rows"]'), d.rows, now);
  }
  function landRows(box, rows, now){
    if(box.children.length !== rows.length){
      box.innerHTML = rows.map(function(r){ return '<div class="mxRow"><div class="mxRowN"></div><div class="mxTrack"><div class="mxFill"></div></div><div class="mxChip"></div></div>'; }).join('');
    }
    rows.forEach(function(r, i){
      var el = box.children[i], s = landRow(r, now);
      el.children[0].textContent = r.name + '  ·  ' + r.march + 's';
      el.children[1].firstChild.style.width = s.pct.toFixed(1) + '%';
      var c = el.children[2]; c.textContent = s.txt;
      if(c.className !== 'mxChip ' + s.cls) c.className = 'mxChip ' + s.cls;
    });
  }

  // ── ministers: ripple on step open, pop on pick ──
  var MSX = { ripple: false, pop: -1 };
  function msAfterGrid(){
    var g = $('msSlotGrid'); if(!g) return;
    if(MSX.ripple && !RM){
      MSX.ripple = false;
      Array.prototype.forEach.call(g.querySelectorAll('.ms-slot-btn'), function(b, i){ b.style.animationDelay = (i * 12) + 'ms'; });
      g.classList.remove('mxRipple'); void g.offsetWidth; g.classList.add('mxRipple');
      clearTimeout(g._mxR); g._mxR = setTimeout(function(){ g.classList.remove('mxRipple'); }, 1100);
    }
    if(MSX.pop >= 0){
      var b = g.querySelector('[onclick="msTogglePick(' + MSX.pop + ')"]'); MSX.pop = -1;
      if(b && !RM){ b.classList.remove('mxPop'); void b.offsetWidth; b.classList.add('mxPop'); }
    }
  }

  // ── landing embers ──
  function embers(){
    var pg = $('page-landing'); if(!pg || RM || pg._mxE) return; pg._mxE = true;
    var html = '';
    for(var i = 0; i < 14; i++){
      var s = 2 + (i % 3), dur = 8 + (i % 5) * 1.7, del = (i * 0.9) % 9;
      html += '<span class="mxEmber" aria-hidden="true" style="left:' + ((i * 7.3) % 100).toFixed(1) + '%;width:' + s + 'px;height:' + s + 'px;animation:mxEmber ' + dur + 's linear ' + del + 's infinite"></span>';
    }
    pg.insertAdjacentHTML('afterbegin', html);
  }

  // ── wire everything ──
  function init(){
    shell(); kvkRing(); embers();
    after('showPageDirect', function(p){ enter(p); setTimeout(refreshIndicators, 0); });
    after('updateKvK', kvkRing);
    after('bsShowTab', function(){ setTimeout(refreshIndicators, 0); });
    after('admTab', function(){ setTimeout(refreshIndicators, 0); });
    after('attType', function(){ setTimeout(refreshIndicators, 0); });
    after('msGoStep', function(n){ if(n === 4) MSX.ripple = true; msAfterGrid(); });
    around('msTogglePick', function(run, args){ MSX.pop = args[0]; var r = run(); msAfterGrid(); return r; });
    after('msRenderSlotGrid', msAfterGrid);
    window.addEventListener('resize', refreshIndicators);
    setTimeout(refreshIndicators, 300);
  }
  if(document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
</script>
<script id="rvSkinJS">
(function(){
  'use strict';
  // Visual skin for Battle plan, Launch and Ministers. Renders the mockup look from the same data and
  // calls the same handlers as before; no state or rules change here.
  var RVS = window.RVS = {};
  function $(id){ return document.getElementById(id); }
  function esc(s){ return typeof lg2Esc === 'function' ? lg2Esc(s) : String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function q(s){ return '&quot;' + String(s).replace(/"/g, '') + '&quot;'; }
  function ico(p, n){ return '<svg width="' + (n || 15) + '" height="' + (n || 15) + '" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + p + '</svg>'; }
  var I = {
    x: '<path d="M6 6l12 12M18 6L6 18"></path>',
    move: '<path d="M7 7h11l-3-3M17 17H6l3 3"></path>',
    edit: '<path d="M4 20h4L19 9l-4-4L4 16z"></path><path d="M13 7l4 4"></path>',
    paw: '<circle cx="12" cy="15" r="4"></circle><circle cx="6" cy="9" r="2"></circle><circle cx="18" cy="9" r="2"></circle><circle cx="9" cy="5" r="1.6"></circle><circle cx="15" cy="5" r="1.6"></circle>',
    lock: '<rect x="5" y="11" width="14" height="10" rx="2"></rect><path d="M8 11V8a4 4 0 0 1 8 0v3"></path>',
    open: '<rect x="5" y="11" width="14" height="10" rx="2"></rect><path d="M8 11V8a4 4 0 0 1 7.5-2"></path>',
    up: '<path d="M12 16V4M7 9l5-5 5 5"></path><path d="M4 20h16"></path>',
    plus: '<path d="M12 5v14M5 12h14"></path>'
  };
  RVS.ico = ico; RVS.I = I;
  function teamOf(l){ return (l && l.bsSlot && l.bsSlot.slotType === 'team') ? (S.teams || []).find(function(t){ return t.id === l.bsSlot.slotId; }) : null; }
  function colorOf(l){ var t = teamOf(l); if(t && typeof bsEnsureTeamColors === 'function') bsEnsureTeamColors(); return (t && t.color) || '#d9a648'; }
  function avatar(l){ return l.avatar ? '<img src="' + esc(l.avatar) + '" alt="">' : esc(String(l.name || '?').charAt(0).toUpperCase()); }
  function petState(l){
    var p = l.pet || {}, cls = 'off', txt = '', pct = 0;
    if(p.active && p.startMs && typeof PET_DUR !== 'undefined'){
      var rem = PET_DUR - (nowSync() - p.startMs);
      if(rem > 0){ cls = (typeof WARN_MS !== 'undefined' && rem <= WARN_MS) ? 'warn' : 'on'; txt = fmtSec(Math.ceil(rem / 1000)); pct = Math.max(0, Math.min(100, rem / PET_DUR * 100)); }
    }
    return { cls: cls, txt: txt, pct: pct };
  }
  function where(l){
    var s = l.bsSlot || {};
    if(s.slotType === 'team'){ var t = teamOf(l), a = t && (S.alliances || []).find(function(x){ return x.id === t.alliance; }); return (t ? t.name : 'Team') + (a ? ', ' + a.name : ''); }
    if(s.slotType === 'turret' && typeof BS_TURRETS !== 'undefined' && BS_TURRETS[s.slotId]) return BS_TURRETS[s.slotId].name + ' turret';
    return 'Not placed';
  }

  // ── Battle plan: leader token (turrets, teams) ──
  RVS.token = function(l){
    var p = petState(l), inPool = !l.bsSlot || l.bsSlot.slotType === 'pool';
    return '<div class="rvTok" id="bsleader-' + esc(l.id) + '" style="--tc:' + colorOf(l) + '">'
      + '<button class="rvAvS rvPickB" aria-label="Move ' + esc(l.name) + ': then tap a turret or a team">' + avatar(l) + '</button><span class="rvTokN">' + esc(l.name) + ' <i>' + esc(l.march) + 's</i></span>'
      + '<button class="rvPetB ' + p.cls + '" onclick="bsTogglePet(event,' + q(l.id) + ')" title="2.5 h pet buff: tap to start or stop" aria-label="Pet buff for ' + esc(l.name) + '">'
      + '<span class="bs-pet-bar" hidden><span class="bs-pet-bar-fill ' + p.cls + '" id="bspetfill-' + esc(l.id) + '" style="width:' + p.pct + '%"></span></span>'
      + ico(I.paw, 14) + '<span class="bs-pet-label ' + p.cls + '" id="bspetlabel-' + esc(l.id) + '">' + esc(p.txt) + '</span></button>'
      + '<button class="rvIcoB" onclick="event.stopPropagation();bsOpenMoveModal(' + q(l.id) + ')" title="Move" aria-label="Move ' + esc(l.name) + '">' + ico(I.move, 14) + '</button>'
      + (inPool ? '' : '<button class="rvIcoB" onclick="event.stopPropagation();bsRemoveFromSlot(' + q(l.id) + ')" title="Back to unplaced" aria-label="Send ' + esc(l.name) + ' back">' + ico(I.x, 14) + '</button>')
      + '</div>';
  };

  // ── Battle plan: team box inside an alliance ──
  RVS.team = function(t){
    var occ = (S.leaders || []).filter(function(l){ return l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === t.id; });
    if(typeof bsEnsureAlliances === 'function') bsEnsureAlliances();
    var pills = (S.alliances || []).length > 1 ? '<div class="rvPills">' + S.alliances.map(function(a){
      var on = t.alliance === a.id;
      return '<button class="ally-pill rvAp' + (on ? ' on' : '') + '" style="--ac:' + esc(a.color || '#d9a648') + '" aria-pressed="' + on + '" onclick="bsSetTeamAlliance(' + q(t.id) + ',' + q(a.id) + ')">' + esc(a.name) + '</button>';
    }).join('') + '</div>' : '';
    return '<div class="bs-team-box rvTeam" id="bsteam-' + esc(t.id) + '" style="--tc:' + esc(t.color || '#d9a648') + '">'
      + '<header><i class="rvDot"></i><b>' + esc(t.name) + '</b><span class="rvSubT">' + occ.length + (occ.length === 1 ? ' leader' : ' leaders') + '</span>'
      + '<button class="rvIcoB" onclick="bsRenameTeam(' + q(t.id) + ')" title="Rename" aria-label="Rename ' + esc(t.name) + '">' + ico(I.edit, 14) + '</button>'
      + '<button class="rvIcoB" onclick="bsDeleteTeam(' + q(t.id) + ')" title="Delete team" aria-label="Delete ' + esc(t.name) + '">' + ico(I.x, 14) + '</button></header>'
      + pills
      + '<div class="bs-team-zone">' + (occ.length ? occ.map(RVS.token).join('') : '<span class="rvEmptyS">No leader yet</span>') + '</div>'
      + '<button class="rvAddB" onclick="bsOpenAddModal(' + q('team') + ',' + q(t.id) + ')">' + ico(I.plus, 14) + 'Add leader</button></div>';
  };

  // ── Battle plan: leader list with Unplaced / All ──
  RVS.lf = 'un';
  window.rvLeaderFilter = function(f){ RVS.lf = f; RVS.leaders(); };
  RVS.leaders = function(){
    var el = $('bsLeaderOverview'); if(!el || typeof S === 'undefined') return;
    var all = S.leaders || [], un = all.filter(function(l){ return !l.bsSlot || l.bsSlot.slotType === 'pool'; });
    if(!all.length){ el.innerHTML = '<p class="rvEmptyS">No rally leaders yet. Add one with a Player ID above.</p>'; return; }
    var f = (RVS.lf === 'un' && un.length) ? 'un' : 'all', list = f === 'un' ? un : all;
    el.innerHTML = '<div class="rvLHead"><div class="rvSeg" role="group" aria-label="Show">'
      + '<button class="btn' + (f === 'un' ? ' on' : '') + '" aria-pressed="' + (f === 'un') + '" onclick="rvLeaderFilter(' + q('un') + ')">Unplaced ' + un.length + '</button>'
      + '<button class="btn' + (f === 'all' ? ' on' : '') + '" aria-pressed="' + (f === 'all') + '" onclick="rvLeaderFilter(' + q('all') + ')">All ' + all.length + '</button></div>'
      + '<span class="rvSubT">Sorted by name</span></div>'
      + list.map(function(l){
        var p = petState(l);
        return '<div class="rvLrow" data-rvlid="' + esc(l.id) + '" style="--tc:' + colorOf(l) + '"><button class="rvAvS rvPickB" aria-label="Place ' + esc(l.name) + ': then tap a turret or a team">' + avatar(l) + '</button>'
          + '<div class="rvLwho"><b>' + esc(l.name) + '</b><small>' + esc(where(l)) + '</small></div>'
          + '<input type="number" min="0" class="rvMi" value="' + esc(l.march) + '" aria-label="March seconds for ' + esc(l.name) + '" onchange="bsEditMarch(' + q(l.id) + ',this.value)">'
          + '<button class="rvPetB ' + p.cls + '" onclick="bsTogglePet(event,' + q(l.id) + ')" title="2.5 h pet buff: tap to start or stop" aria-label="Pet buff for ' + esc(l.name) + '">' + ico(I.paw, 14) + (p.txt ? '<span>' + esc(p.txt) + '</span>' : '') + '</button>'
          + '<button class="rvIcoB" onclick="bsOpenMoveModal(' + q(l.id) + ')" title="Place" aria-label="Place ' + esc(l.name) + '">' + ico(I.move, 14) + '</button>'
          + '<button class="rvIcoB" onclick="bsRemoveLeaderOverview(' + q(l.id) + ')" title="Remove leader" aria-label="Remove ' + esc(l.name) + '">' + ico(I.x, 14) + '</button></div>';
      }).join('');
  };

  // ── Battle plan: turret labels go inside their slot; alliance zones lose the emoji ──
  RVS.strategy = function(){
    document.querySelectorAll('#bsTurretGrid > div').forEach(function(w){
      var lab = w.querySelector(':scope > .bs-slot-label'), slot = w.querySelector(':scope > .bs-slot');
      if(lab && slot){ lab.textContent = lab.textContent.replace(/^[^A-Za-z]+/, ''); slot.insertBefore(lab, slot.firstChild); }
      if(slot){
        var add = slot.querySelector(':scope > button'); if(add){ add.className = 'rvAddB'; add.removeAttribute('style'); add.innerHTML = ico(I.plus, 14) + 'Add leader'; }
        Array.prototype.forEach.call(slot.children, function(c){ if(c.tagName === 'DIV' && !c.id && /No leaders/.test(c.textContent)){ c.className = 'rvEmptyS'; c.removeAttribute('style'); c.textContent = 'No leader yet'; } });
      }
    });
    document.querySelectorAll('#bsAllianceZones .bs4ally > .card-title').forEach(function(t){ t.textContent = t.textContent.replace(/^[^A-Za-z0-9]+/, ''); });
    document.querySelectorAll('#bsAllianceZones .bs4ally > div:last-child > .btn').forEach(function(b){ b.textContent = 'Add team'; });
    if(RVS.allyHeads) RVS.allyHeads();
    if(RVS.placeMarks) RVS.placeMarks();
  };

  // ── Launch: team buttons, pet plan ──
  RVS.teams = function(){
    var box = $('bsTeamButtons'); if(!box || typeof S === 'undefined') return;
    var btns = box.querySelectorAll(':scope > button'); if(btns.length !== (S.teams || []).length) return;
    S.teams.forEach(function(t, i){
      var b = btns[i], n = (S.leaders || []).filter(function(l){ return l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === t.id; }).length;
      var a = (S.alliances || []).find(function(x){ return x.id === t.alliance; }), st;
      if(typeof bsTeamRallying === 'function' && bsTeamRallying(t.id)) st = '<span class="rvPill bad">Lands ' + bsFmtLand((bsTeamRally[t.id].landEnd - nowSync()) / 1000) + '</span>';
      else st = n ? '<span class="rvPill ok">Free</span>' : '<span class="rvPill mute">Empty</span>';
      var h = '<span class="rvTb"><b>' + esc(t.name) + '</b><small>' + (a ? '[' + esc(a.name) + '] ' : '') + n + (n === 1 ? ' leader' : ' leaders') + '</small></span>' + st;
      if(b._rvH !== h){ var beam = b.querySelector('.rvBeam'); b.innerHTML = h; if(beam) b.appendChild(beam); b._rvH = h; }
      b.style.setProperty('--tc', t.color || '#d9a648');
      b.setAttribute('aria-pressed', String(BS_CALC.selectedTeamId === t.id));
    });
  };
  RVS.petChips = function(){
    var el = $('bsPetSelChips'); if(!el) return;
    var planned = {}; bsPetPlans.forEach(function(p){ if(!p.fired) p.leaderIds.forEach(function(id){ planned[id] = 1; }); });
    el.innerHTML = (S.leaders || []).length ? S.leaders.map(function(l){
      var on = bsPetSel.indexOf(l.id) >= 0, has = !!planned[l.id];
      return '<button class="rvChip' + (on ? ' on' : '') + (has ? ' has' : '') + '" aria-pressed="' + on + '" onclick="bsPetSelToggle(' + q(l.id) + ')"' + (has ? ' title="Already in a pet plan"' : '') + '>' + (has ? ico(I.paw, 13) : '') + esc(l.name) + '</button>';
    }).join('') : '<span class="rvEmptyS">No leaders yet.</span>';
  };
  RVS.petList = function(){
    var el = $('bsPetPlanList'); if(!el) return;
    if(!bsPetPlans.length){ el.innerHTML = '<p class="rvEmptyS">No plans yet. Pick leaders and a time, then add a plan.</p>'; return; }
    var now = Date.now();
    el.innerHTML = bsPetPlans.map(function(p){
      var names = p.leaderIds.map(function(id){ var l = S.leaders.find(function(x){ return x.id === id; }); return l ? l.name : '?'; }).join(', ');
      var st = p.fired ? '<span class="rvPill ok">Activated</span>' : '<span class="rvSubT">in ' + esc(fmtSec(Math.ceil(Math.max(0, p.targetMs - now) / 1000))) + '</span>';
      return '<div class="rvPlan"><span class="rvPlanI">' + ico(I.paw, 18) + '</span><b class="mono">' + String(p.hh).padStart(2, '0') + ':' + String(p.mm).padStart(2, '0') + '</b>'
        + '<span class="rvPlanW">' + esc(names) + '</span>' + st
        + '<button class="rvIcoB" onclick="bsRemovePetPlan(' + q(p.id) + ')" title="Remove plan" aria-label="Remove plan">' + ico(I.x, 15) + '</button></div>';
    }).join('');
  };
  // copy-line rows: drop emoji from the buttons and the locked label
  RVS.result = function(){
    var r = $('bsFinalResult'); if(!r) return;
    r.querySelectorAll('.btn').forEach(function(b){ var t = b.textContent; if(/^[^A-Za-z]/.test(t)) b.textContent = t.replace(/^[^A-Za-z]+/, ''); });
    r.querySelectorAll('span').forEach(function(s){ if(s.children.length === 0 && /LOCKED/.test(s.textContent)){ s.className = 'rvLive'; s.removeAttribute('style'); s.textContent = 'Locked: the copied schedule'; } });
  };

  RVS.multi = function(){
    var v = $('bsMultiView'); if(!v) return;
    v.querySelectorAll('.btn').forEach(function(b){ var t = b.textContent; if(/^[^A-Za-z0-9]+[A-Za-z]/.test(t)) b.textContent = t.replace(/^[^A-Za-z0-9]+/, ''); });
  };

  // ── Ministers: board cards ──
  function mineEntry(){ return (typeof MS !== 'undefined' && MS.submissionsByPlayer && AUTH.pid) ? MS.submissionsByPlayer[AUTH.pid] || null : null; }
  function gotSlot(b, mine){
    var al = MS._allocByBoard && MS._allocByBoard[b]; if(!al || !mine) return null;
    return (al.assignments || []).find(function(a){ return a.entry && a.entry.ign === mine.ign && a.entry.alliance === mine.alliance; }) || null;
  }
  function inTxt(ms){ var s = Math.max(0, Math.floor(ms / 1000)), d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
    return d ? d + 'd ' + h + 'h' : h ? h + 'h ' + String(m).padStart(2, '0') + 'm' : m + 'm ' + String(s % 60).padStart(2, '0') + 's'; }
  RVS.inTxt = inTxt;
  RVS.boards = function(){
    var el = $('msScheduleStrip'); if(!el || typeof MS_BOARD_META === 'undefined') return;
    var now = Date.now(), mine = mineEntry();
    el.style.display = '';
    el.innerHTML = '<div class="rvBoards">' + ['buildings', 'research', 'troops'].map(function(b){
      var m = MS_BOARD_META[b], dl = msBoardDeadline(b), at = msBoardAllocAt(b), alloc = MS._allocByBoard && MS._allocByBoard[b];
      var open = dl != null && dl > now, applied = !!(mine && (mine.boards || []).indexOf(b) >= 0), got = gotSlot(b, mine);
      var pill = alloc ? '<span class="rvPill mute">Assigned</span>' : open ? '<span class="rvPill ok">Open</span>' : '<span class="rvPill mute">Closed</span>';
      var rows = '';
      if(got) rows += '<dt>Your spot</dt><dd class="rvGoldT">' + esc(msSlotDateTimeLabel(b, got.slot)) + '</dd>';
      else if(alloc && applied) rows += '<dt>Your spot</dt><dd class="rvMutedT">Not selected this time</dd>';
      else if(applied) rows += '<dt>Your entry</dt><dd>Sent</dd>';
      if(open) rows += '<dt>Closes</dt><dd>' + esc(fmtUTCDateTime(dl)) + ' <span class="rvGoldT mono" data-rv-cd="' + dl + '">in ' + inTxt(dl - now) + '</span></dd>';
      else if(dl != null) rows += '<dt>Closed</dt><dd>' + esc(fmtUTCDateTime(dl)) + '</dd>';
      if(at != null) rows += '<dt>' + (alloc ? 'Assigned' : 'Assigned at') + '</dt><dd>' + esc(fmtUTCDateTime(at)) + '</dd>';
      var day = (KVK.BOARD_DAY && KVK.BOARD_DAY[b] != null) ? 'Prep day ' + (KVK.BOARD_DAY[b] + 1) : '';
      return '<div class="rvBd' + (open ? ' open' : '') + '" style="--bc:' + m.color + '"><div class="rvBdH"><h3>' + esc(m.label) + '</h3>' + pill + '</div><div class="rvSubT">' + day + '</div><dl>' + rows + '</dl></div>';
    }).join('') + '</div>';
  };

  // ── Ministers: board pick rows, slot grid, manage view ──
  RVS.boardPick = function(){
    var el = $('msBoardPickGrid'); if(!el) return;
    Array.prototype.forEach.call(el.children, function(c){
      if(c._rv) return; c._rv = true;
      var off = /not-allowed/.test(c.getAttribute('style') || ''), parts = c.children, txt = parts[1] ? parts[1].children : [];
      var label = txt[0] ? txt[0].textContent : '', note = txt[1] ? txt[1].textContent.replace(/^[^A-Za-z0-9]+/, '') : '';
      var on = !off && parts[2] && /✓/.test(parts[2].textContent);
      c.removeAttribute('style'); c.className = 'rvBpick' + (off ? ' off' : '') + (on ? ' on' : '');
      if(!off){ c.setAttribute('role', 'checkbox'); c.setAttribute('aria-checked', String(!!on)); c.tabIndex = 0; }
      c.innerHTML = '<span class="rvCk" aria-hidden="true">' + (on ? '✓' : '') + '</span><span class="rvBpT"><b>' + esc(label) + '</b><small>' + esc(off ? (note || 'Closed') : note) + '</small></span>' + (off ? '<span class="rvPill mute">Closed</span>' : '');
    });
  };
  var HEAT = [['var(--accent)', 'pick'], ['#97C459', 'h1'], ['#EF9F27', 'h2'], ['#E24B4A', 'h3'], ['rgba(120,120,120', 'taken']];
  RVS.slots = function(){
    var g = $('msSlotGrid'); if(!g) return;
    Array.prototype.forEach.call(g.children, function(c){
      var st = c.getAttribute('style') || '';
      if(st.indexOf('repeat(6,1fr)') >= 0){ c.className = 'rvSlots'; c.removeAttribute('style'); }
      else if(/border-bottom/.test(st) && /UTC/.test(c.textContent)){ var hm = c.textContent.match(/[0-9]{2}:[0-9]{2}/); c.className = 'rvSlotH'; c.removeAttribute('style'); c.title = c.textContent.replace(/^[^0-9]+/, ''); c.textContent = hm ? hm[0] : c.title; }
    });
    g.querySelectorAll('.ms-slot-btn').forEach(function(b){
      var st = b.getAttribute('style') || '', cls = 'free';
      for(var i = 0; i < HEAT.length; i++) if(st.indexOf('background:' + HEAT[i][0]) >= 0){ cls = HEAT[i][1]; break; }
      b.removeAttribute('style'); b.className = 'ms-slot-btn rvSc ' + cls;
      var sub = b.querySelector('span:not([onclick])');
      if(sub){ b.title = sub.textContent; sub.className = 'rvScSub'; sub.removeAttribute('style'); }
      Array.prototype.forEach.call(b.querySelectorAll('br'), function(x){ x.parentNode.removeChild(x); });
      var star = b.querySelector('span[onclick]'); if(star){ star.removeAttribute('style'); star.className = 'rvStar' + (/⭐/.test(star.textContent) ? ' on' : ''); star.textContent = '★'; }
      if(cls === 'taken') b.setAttribute('aria-disabled', 'true');
    });
  };
  RVS.manageTabs = function(){
    var el = $('msManageBoardTabs'); if(!el) return;
    el.querySelectorAll('button').forEach(function(b){
      var m = (b.getAttribute('onclick') || '').match(/msSetManageBoard[(]'([a-z]+)'/), on = m && MS._manageBoard === m[1];
      var cnt = b.querySelector('span'), label = m && MS_BOARD_META[m[1]] ? MS_BOARD_META[m[1]].label : b.textContent;
      b.removeAttribute('style'); b.className = 'rvUTab' + (on ? ' on' : ''); b.setAttribute('role', 'tab'); b.setAttribute('aria-selected', String(!!on));
      b.innerHTML = esc(label) + (cnt ? ' <span class="rvSubT">' + esc(cnt.textContent.replace(/[()]/g, '')) + '</span>' : '');
    });
  };
  RVS.bench = function(){
    var el = $('msBenchList'); if(!el) return;
    Array.prototype.forEach.call(el.children, function(r){
      if(!r.getAttribute('onclick')) { r.className = 'rvEmptyS'; r.removeAttribute('style'); return; }
      var sel = (r.getAttribute('style') || '').indexOf('var(--accent)') >= 0, info = r.children[0], name = info && info.children[0] ? info.children[0].textContent : '?';
      r.removeAttribute('style'); r.className = 'rvBench' + (sel ? ' on' : ''); r.setAttribute('role', 'button'); r.tabIndex = 0;
      if(info){ info.removeAttribute('style'); info.className = 'rvBenchW'; Array.prototype.forEach.call(info.children, function(x, i){ x.removeAttribute('style'); x.className = i ? 'rvSubT' : 'rvBenchN'; }); }
      if(!r.querySelector('.rvAvS')){ var av = document.createElement('span'); av.className = 'rvAvS'; av.textContent = name.charAt(0).toUpperCase(); r.insertBefore(av, r.firstChild); }
      if(sel) r.style.setProperty('--sel', '1');
    });
  };
  RVS.board = function(){
    var el = $('msBoard'); if(!el) return;
    Array.prototype.forEach.call(el.children, function(s){
      var st = s.getAttribute('style') || '', k = s.children;
      var locked = st.indexOf('border:1px solid var(--gold)') >= 0, wish = st.indexOf('border:1px solid var(--accent)') >= 0, empty = st.indexOf('background:var(--bg2)') >= 0, tgt = st.indexOf('cursor:copy') >= 0;
      s.removeAttribute('style'); s.className = 'rvSl2' + (empty ? ' empty' : '') + (wish ? ' wish' : '') + (locked ? ' locked' : '') + (tgt ? ' tgt' : '');
      if(k[0]) k[0].className = 'rvSlDot';
      if(k[1]){ k[1].removeAttribute('style'); k[1].className = 'rvSlT'; }
      if(k[2]){ k[2].removeAttribute('style'); k[2].className = 'rvSlW'; }
      var lk = s.querySelector('span[onclick*="msPanelToggleLock"]');
      if(lk){ lk.removeAttribute('style'); lk.className = 'rvLk' + (locked ? ' on' : ''); lk.setAttribute('role', 'button'); lk.setAttribute('aria-label', locked ? 'Unlock slot' : 'Lock slot'); lk.innerHTML = ico(locked ? I.lock : I.open, 15); }
    });
  };

  // ── install ──
  function wrapAfter(name, fn){
    var orig = window[name]; if(typeof orig !== 'function' || orig._rvs) return;
    var w = function(){ var r = orig.apply(this, arguments); try{ fn.apply(this, arguments); }catch(e){} return r; };
    w._rvs = true; w._mx = orig._mx; w._rv = orig._rv; window[name] = w;
  }
  function install(){
    if(typeof bsLeaderCardHTML === 'function') window.bsLeaderCardHTML = RVS.token;
    if(typeof teamBoxHTML === 'function') window.teamBoxHTML = RVS.team;
    if(typeof renderBsLeaderOverview === 'function') window.renderBsLeaderOverview = RVS.leaders;
    if(typeof renderPetPlanChips === 'function') window.renderPetPlanChips = RVS.petChips;
    if(typeof renderPetPlanList === 'function') window.renderPetPlanList = RVS.petList;
    wrapAfter('bsCalcTeam', RVS.result); wrapAfter('bsRenderFrozen', RVS.result);
    wrapAfter('bsMultiRender', RVS.multi);
    wrapAfter('msRenderScheduleStrip', function(){ RVS.boards(); });
    wrapAfter('msRenderBoardPick', function(){ RVS.boardPick(); });
    wrapAfter('msRenderSlotGrid', RVS.slots);
    wrapAfter('msRenderManageBoardTabs', RVS.manageTabs);
    wrapAfter('msRenderBench', RVS.bench);
    wrapAfter('msRenderBoard', RVS.board);
    document.addEventListener('keydown', function(e){
      if(e.key !== 'Enter' && e.key !== ' ') return;
      var t = e.target; if(!t || !t.classList) return;
      if(t.classList.contains('rvBpick') || t.classList.contains('rvBench') || t.classList.contains('rvLk')){ e.preventDefault(); t.click(); }
    });
  }
  install();
})();
(function(){
  'use strict';
  // Second skin layer: tap-to-place, several-teams list, timeslot tap mode, Attendance, Gift codes, Kingdom.
  // Every action calls an existing function (bsMoveTo, bsMultiToggle, bsMultiSetDelay, msToggleFav, ...).
  var RVS = window.RVS = window.RVS || {};
  function $(id){ return document.getElementById(id); }
  function esc(s){ return typeof lg2Esc === 'function' ? lg2Esc(s) : String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function q(s){ return '&quot;' + String(s).replace(/"/g, '') + '&quot;'; }
  function ico(p, n){ return RVS.ico ? RVS.ico(p, n) : ''; }
  function I(k){ return RVS.I ? RVS.I[k] : ''; }
  function leaderById(id){ return (typeof S !== 'undefined' && S.leaders || []).find(function(l){ return l.id === id; }) || null; }

  // ── Battle plan: tap a leader, then tap a turret or a team (uses bsMoveTo, same as the ⇄ dialog) ──
  RVS.place = null;
  function placeMarks(){
    var l = RVS.place && leaderById(RVS.place);
    if(RVS.place && !l) RVS.place = null;
    document.body.classList.toggle('rvPlacing', !!RVS.place);
    var h = $('rvPlaceHint'); if(h) h.hidden = !RVS.place;
    if($('rvPlaceTxt')) $('rvPlaceTxt').innerHTML = l ? 'Placing <b>' + esc(l.name) + '</b>. Tap a turret or a team.' : '';
    document.querySelectorAll('#page-strategy .rvSel').forEach(function(e){ e.classList.remove('rvSel'); });
    if(!l) return;
    var row = document.querySelector('#bsLeaderOverview [data-rvlid="' + l.id + '"]'); if(row) row.classList.add('rvSel');
    var tok = $('bsleader-' + l.id); if(tok) tok.classList.add('rvSel');
  }
  RVS.placeMarks = placeMarks;
  window.rvPlaceCancel = function(){ RVS.place = null; placeMarks(); };
  function placeTo(type, id){
    var l = leaderById(RVS.place); RVS.place = null;
    if(!l || typeof bsMoveTo !== 'function'){ placeMarks(); return; }
    var cur = l.bsSlot || {};
    if(cur.slotType === type && String(cur.slotId) === String(id)){ placeMarks(); return; }
    bsMoveLeaderId = l.id;
    bsMoveTo(type, id);
    placeMarks();
  }
  function onPlaceClick(e){
    var pane = $('bs4PaneSetup'); if(!pane || !pane.contains(e.target)) return;
    var t = e.target;
    if(RVS.place){
      var tgt = t.closest('#bsTurretGrid > div, .rvTeam');
      if(tgt){
        e.preventDefault(); e.stopPropagation();
        if(tgt.classList.contains('rvTeam')) placeTo('team', tgt.id.slice('bsteam-'.length));
        else placeTo('turret', Array.prototype.indexOf.call(tgt.parentNode.children, tgt));
        return;
      }
    }
    var pick = t.closest('.rvPickB');
    if(!pick && t.closest('button, input, select, label, a')) return;
    var row = (pick || t).closest('#bsLeaderOverview .rvLrow, #page-strategy .rvTok');
    if(!row) return;
    var id = row.getAttribute('data-rvlid') || (row.id || '').slice('bsleader-'.length);
    RVS.place = RVS.place === id ? null : id;
    placeMarks();
  }

  // ── Battle plan: alliance names are edited on their own panel (bsRenameAlliance) ──
  RVS.allyHeads = function(){
    var zones = document.querySelectorAll('#bsAllianceZones .bs4ally');
    (S.alliances || []).forEach(function(a, i){
      var z = zones[i], t = z && z.querySelector(':scope > .card-title'); if(!t) return;
      var h = document.createElement('header'); h.className = 'rvAllyH'; h.style.setProperty('--ac', a.color || '#d9a648');
      h.innerHTML = '<i class="rvDot" style="background:' + esc(a.color || '#d9a648') + '"></i><input class="rvAllyIn" value="' + esc(a.name) + '" aria-label="Alliance name" onchange="bsRenameAlliance(' + q(a.id) + ',this.value)">';
      t.parentNode.replaceChild(h, t);
    });
  };

  // ── Launch: Several mode uses the same team list (bsMultiToggle / bsMultiSetDelay) ──
  function multiOpen(){ return typeof BS_MULTI !== 'undefined' && BS_MULTI.open; }
  RVS.multiTeams = function(){
    var box = $('bsTeamButtons'); if(!box || typeof S === 'undefined') return;
    var on = multiOpen(), c = on && typeof bsMultiCurrent === 'function' ? bsMultiCurrent() : null, can = typeof bsMultiCanEdit !== 'function' || bsMultiCanEdit();
    box.classList.toggle('rvMulti', on);
    if($('rvModeHint')) $('rvModeHint').textContent = on ? (can ? 'Tap teams to add them. Use the minus and plus buttons to let a team land a few seconds later.' : 'View only: the copied schedule for several teams.')
      : 'Several teams at once: switch to Several above to land 2 or more teams together.';
    var btns = box.querySelectorAll(':scope > button');
    (S.teams || []).forEach(function(t, i){
      var b = btns[i]; if(!b) return;
      var sel = on && BS_MULTI.teamIds.indexOf(t.id) >= 0;
      b.classList.toggle('rvPick', sel);
      if(on) b.setAttribute('aria-pressed', String(sel));
      var ct = sel && c && c.teams ? c.teams.find(function(x){ return x.id === t.id; }) : null;
      var old = b.nextElementSibling && b.nextElementSibling.classList.contains('rvStep') ? b.nextElementSibling : null;
      var sig = ct && can ? t.id + ':' + (ct.delay || 0) : '';
      if(old && old._sig === sig) return;
      if(old) old.parentNode.removeChild(old);
      if(!sig) return;
      var d = ct.delay || 0, st = document.createElement('div'); st.className = 'rvStep'; st._sig = sig;
      st.innerHTML = '<span class="rvSubT">Delay</span><button onclick="bsMultiSetDelay(' + q(t.id) + ',-1)" aria-label="Land 1 second earlier">' + ico('<path d="M5 12h14"></path>', 14) + '</button><b class="mono">' + (d ? '+' + d + 's' : 'on time') + '</b><button onclick="bsMultiSetDelay(' + q(t.id) + ',1)" aria-label="Land 1 second later">' + ico(I('plus'), 14) + '</button>';
      b.parentNode.insertBefore(st, b.nextSibling);
    });
  };
  function onTeamClick(e){
    if(!multiOpen()) return;
    var b = e.target.closest('#bsTeamButtons > button'); if(!b) return;
    e.preventDefault(); e.stopPropagation();
    var i = Array.prototype.indexOf.call($('bsTeamButtons').querySelectorAll(':scope > button'), b), t = S.teams[i];
    if(t && !b.disabled && typeof bsMultiToggle === 'function') bsMultiToggle(t.id);
  }

  // ── Ministers: Pick slots / Mark favourites (msTogglePick / msToggleFav) ──
  RVS.slotMode = 'pick';
  window.rvSlotMode = function(m){
    RVS.slotMode = m === 'fav' ? 'fav' : 'pick';
    document.querySelectorAll('.rvSlotBar [data-m]').forEach(function(b){ var on = b.getAttribute('data-m') === RVS.slotMode; b.classList.toggle('on', on); b.setAttribute('aria-pressed', String(on)); });
    var g = $('msSlotGrid'); if(g) g.classList.toggle('rvFavMode', RVS.slotMode === 'fav');
  };
  function onSlotClick(e){
    if(RVS.slotMode !== 'fav') return;
    var b = e.target.closest('#msSlotGrid .ms-slot-btn'); if(!b) return;
    e.preventDefault(); e.stopPropagation();
    var m = (b.getAttribute('onclick') || '').match(/msTogglePick[(]([0-9]+)[)]/); if(!m) return;
    if(!b.classList.contains('pick')){ if(typeof toast === 'function') toast('Pick the slot first, then mark it.'); return; }
    if(typeof msToggleFav === 'function') msToggleFav(Number(m[1]), null);
  }
  RVS.slotCount = function(){
    var el = $('rvFavCount'); if(!el || typeof msPicks !== 'function') return;
    var p = msPicks().length, f = typeof msFavs === 'function' ? msFavs().length : 0;
    el.textContent = p + (p === 1 ? ' slot' : ' slots') + ' picked, ' + f + (f === 1 ? ' favourite' : ' favourites') + ' (up to 2)';
    var g = $('msSlotGrid'); if(g) g.classList.toggle('rvFavMode', RVS.slotMode === 'fav');
  };
  // Manage: the fourth number says where the board stands
  RVS.boardState = function(){
    var b = typeof MS !== 'undefined' && MS._manageBoard, el = $('rvMsState'), sub = $('rvMsStateSub'); if(!b || !el) return;
    var alloc = MS._allocByBoard && MS._allocByBoard[b], dl = typeof msBoardDeadline === 'function' ? msBoardDeadline(b) : null, now = Date.now();
    if(alloc){ el.textContent = 'Assigned'; sub.textContent = 'automatic run done'; }
    else if(dl && dl > now){ el.textContent = 'Open'; sub.textContent = 'closes ' + (typeof fmtUTCDateTime === 'function' ? fmtUTCDateTime(dl) : ''); }
    else { el.textContent = 'Closed'; sub.textContent = 'waiting for the automatic run'; }
  };

  // ── Attendance: events listed on the left, the open one on the right ──
  RVS.attSel = {};
  function evId(card, prefix){
    var t = card.querySelector('[id^="etab-su-' + prefix + '_"]');
    return t ? t.id.slice(('etab-su-' + prefix + '_').length) : null;
  }
  RVS.attList = function(prefix){
    var el = $(prefix + 'EventList'), list = $('rvEvList-' + prefix); if(!el || !list) return;
    var cards = Array.prototype.filter.call(el.children, function(c){ return c.classList.contains('card'); });
    var ids = cards.map(function(c){ return evId(c, prefix); });
    var sel = ids.indexOf(RVS.attSel[prefix]) >= 0 ? RVS.attSel[prefix] : ids[0];
    RVS.attSel[prefix] = sel;
    list.innerHTML = cards.length ? cards.map(function(c, i){
      var name = (c.querySelector('.card-title') || {}).textContent || 'Event';
      var meta = c.querySelector('.card-title') ? c.querySelector('.card-title').nextElementSibling : null;
      var parts = meta ? meta.textContent.split(' · ') : [];
      var su = (c.querySelector('[id^="etab-su-"]') || {}).textContent || '', sh = (c.querySelector('[id^="etab-sh-"]') || {}).textContent || '';
      var n = function(s){ var m = s.match(/[0-9]+/); return m ? m[0] : '0'; };
      return '<button class="rvEvB' + (ids[i] === sel ? ' on' : '') + '" aria-pressed="' + (ids[i] === sel) + '" onclick="rvAttPick(' + q(prefix) + ',' + q(ids[i]) + ')"><b>' + esc(name) + '</b><small>' + esc(parts[0] || '') + ', ' + n(su) + ' signed, ' + n(sh) + ' showed</small></button>';
    }).join('') : '<p class="rvEmptyS">No events yet. Create the first one above.</p>';
    cards.forEach(function(c, i){ c.style.display = ids[i] === sel ? '' : 'none'; skinEvent(c, prefix); });
  };
  window.rvAttPick = function(prefix, id){ RVS.attSel[prefix] = id; RVS.attList(prefix); };
  function skinEvent(card, prefix){
    if(card._rvSkin) return; card._rvSkin = true;
    card.classList.add('rvEvent');
    card.querySelectorAll('[id^="etab-su-"]').forEach(function(t){ if(t.parentNode) t.parentNode.classList.add('rvSeg', 'rvAttTabs'); });
    card.querySelectorAll('div[style*="max-height:180px"]').forEach(function(box){
      box.removeAttribute('style'); box.className = 'rvNames';
      Array.prototype.forEach.call(box.children, function(r){
        var nm = r.querySelector('span'), x = r.querySelector('button');
        r.removeAttribute('style'); r.className = 'rvNm';
        if(nm) nm.removeAttribute('style');
        if(x){ x.className = 'rvNmX'; x.removeAttribute('style'); x.setAttribute('aria-label', 'Remove ' + (nm ? nm.textContent : 'name')); x.innerHTML = ico(I('x'), 13); }
      });
    });
    card.querySelectorAll('button[onclick*="attOpenScanner"]').forEach(function(b){
      var shown = (b.getAttribute('onclick') || '').indexOf('showedUp') >= 0;
      b.className = 'rvDrop'; b.removeAttribute('style');
      b.innerHTML = ico(I('up'), 26) + '<b>Scan a screenshot</b><small>' + (shown ? 'Battlefield Details, Ally tab' : 'Legion Combatants: names with Join or Voted') + '. You can pick several at once.</small>';
    });
    card.querySelectorAll('div').forEach(function(d){
      if(d.children.length === 0 && /^[^A-Za-z]+How to scan/.test(d.textContent)) d.textContent = d.textContent.replace(/^[^A-Za-z]+/, '');
    });
    card.querySelectorAll('button[onclick*="attAddManualName"]').forEach(function(b){ b.textContent = 'Add'; });
  }
  // Season summary: fewest showed-up first, with a bar
  RVS.attSummary = function(prefix){
    var el = $(prefix + 'SummaryContent'); if(!el) return;
    var tb = el.querySelector('tbody'); if(tb && !tb._rv){
      tb._rv = true;
      var rows = Array.prototype.slice.call(tb.children);
      rows.sort(function(a, b){ return Number(a.children[2].textContent) - Number(b.children[2].textContent) || a.textContent.localeCompare(b.textContent); });
      rows.forEach(function(r){
        tb.appendChild(r);
        var pc = r.children[3], m = pc && pc.textContent.match(/[0-9]+/), v = m ? Number(m[0]) : 0;
        if(pc) pc.innerHTML = '<span class="rvAttPct"><span class="rvBar"><i style="width:' + v + '%"></i></span>' + pc.innerHTML + '</span>';
      });
      var tbl = tb.parentNode; tbl.classList.add('rvTbl');
      var cap = document.createElement('p'); cap.className = 'rvSmall'; cap.style.margin = '0 0 10px'; cap.textContent = 'Fewest showed-up first, so the people to talk to are on top.';
      tbl.parentNode.parentNode.insertBefore(cap, tbl.parentNode);
    }
    el.querySelectorAll('span').forEach(function(sp){
      var f = sp.firstChild;
      if(f && f.nodeType === 3 && /^[^A-Za-z0-9 ]+ /.test(f.nodeValue)) f.nodeValue = f.nodeValue.replace(/^[^A-Za-z0-9]+ /, '');
    });
  };

  // ── Admin: gift-code numbers and log rows from the log the page already loaded ──
  RVS.giftLog = function(){
    var log = $('giftRedeemLog'); if(!log) return;
    var rows = Array.prototype.filter.call(log.children, function(r){ return r.children.length && r.children[0].tagName === 'DIV'; });
    if(!rows.length){ return; }
    var first = rows[0].children[0], txt = first.textContent;
    var when = first.querySelector('span[style*="text3"]'), codes = first.querySelector('strong');
    var nCodes = codes ? codes.textContent.split(',').filter(function(x){ return x.trim() && x.trim() !== '—'; }).length : 0;
    var fail = txt.match(/([0-9]+) ✗/);
    if($('rvGiftLast')) $('rvGiftLast').textContent = when ? when.textContent.replace(/^.*, /, '') : '-';
    if($('rvGiftCodes')) $('rvGiftCodes').textContent = String(nCodes);
    if($('rvGiftFail')) $('rvGiftFail').textContent = fail ? fail[1] : '0';
    rows.forEach(function(r){ r.classList.add('rvLogRow'); r.removeAttribute('style'); });
  };

  // ── Kingdom: name as the title, sync time, alliances by power, events as cards you open ──
  function hhmm(ms){ var d = new Date(ms); return String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0'); }
  RVS.kingdom = function(){
    var k = typeof KD !== 'undefined' && KD.kingdom && KD.kingdom.overview;
    if(k && k.name && $('rvKdH1')) $('rvKdH1').textContent = k.name;
    if(KD.kingdom && KD.kingdom.at && $('rvKdSync')){ $('rvKdSync').style.display = ''; $('rvKdSyncT').textContent = 'Synced ' + hhmm(KD.kingdom.at) + ' UTC'; }
    var side = document.querySelector('#kdPane-overview .lkSide'); if(!side || !k) return;
    var b = KD.boardData && KD.boardData.alliance_power;
    if(!b){
      if(!KD._rvAp && typeof kdGet === 'function'){ KD._rvAp = true;
        kdGet('/mp/board?key=alliance_power').then(function(d){ if(d && d.ok){ KD.boardData.alliance_power = d.board; RVS.kingdom(); } }); }
      return;
    }
    var rows = (b.rows || []).slice(0, 8), max = rows.length ? rows[0].s || 1 : 1, ours = typeof KD_OURS !== 'undefined' ? KD_OURS : [];
    side.innerHTML = '<div class="bstatCardT">Alliances by power <span class="bstatHint">top ' + rows.length + ' of ' + (b.rows || []).length + '</span></div>'
      + rows.map(function(r){ var me = ours.indexOf(r.t) >= 0;
        return '<div class="rvApRow' + (me ? ' me' : '') + '"><span class="mono">' + esc(r.r) + '</span><b>' + esc(r.t || '') + '</b><span class="rvBar"><i style="width:' + Math.max(2, (r.s || 0) / max * 100).toFixed(1) + '%"></i></span><span class="mono">' + esc(typeof kdNum === 'function' ? kdNum(r.s) : r.s) + '</span><small>' + (r.m ? esc(r.m) + ' members' : '') + '</small></div>'; }).join('');
  };
  RVS.kdEvents = function(){
    var pane = $('kdPane-events'); if(!pane) return;
    var wrap = pane.querySelector('.lkWrap'), left = wrap && wrap.querySelector('.lkSide'), right = wrap && wrap.querySelector('.lkList');
    if(!left || !right) return;
    wrap.classList.add('rvKdAcc');
    var open = left.querySelector('.kdAllyRow.on'), rows = right.querySelectorAll('.kdRow');
    if(open){
      var box = document.createElement('div'); box.className = 'rvKdMembers';
      Array.prototype.forEach.call(rows, function(r){ box.appendChild(r); });
      open.parentNode.insertBefore(box, open.nextSibling);
      open.setAttribute('aria-expanded', 'true');
    }
    right.style.display = 'none';
    var ev = KD.events && KD.events.events && KD.events.events[KD.evSel || 0];
    var t = left.querySelector('.bstatCardT');
    if(t && ev) t.innerHTML = esc(ev.title || 'Event') + ' <span class="bstatHint">' + (ev.rows || []).length + ' players placed. Open an alliance to see who.</span>';
  };

  // ── install ──
  function wrapAfter(name, fn){
    var orig = window[name]; if(typeof orig !== 'function' || orig._rvs2) return;
    var w = function(){ var r = orig.apply(this, arguments), a = arguments, self = this;
      if(r && typeof r.then === 'function') r.then(function(){ try{ fn.apply(self, a); }catch(e){} });
      else { try{ fn.apply(this, arguments); }catch(e){} }
      return r; };
    w._rvs2 = true; w._rvs = orig._rvs; w._mx = orig._mx; w._rv = orig._rv; window[name] = w;
  }
  RVS.install2 = function(){
    document.addEventListener('click', onPlaceClick, true);
    document.addEventListener('click', onTeamClick, true);
    document.addEventListener('click', onSlotClick, true);
    document.addEventListener('keydown', function(e){
      if(e.key === 'Escape' && RVS.place) window.rvPlaceCancel();
    });
    wrapAfter('renderAttEventList', function(p){ RVS.attList(p); });
    wrapAfter('renderAttSummary', function(p){ RVS.attSummary(p); });
    wrapAfter('adminLoadGiftLog', RVS.giftLog);
    wrapAfter('adminRedeemNow', function(){ var b = $('adminRedeemBtn'); if(b && /Redeem/.test(b.textContent)) b.textContent = 'Redeem now for everyone'; });
    wrapAfter('kdOverview', RVS.kingdom);
    wrapAfter('kdEvents', RVS.kdEvents);
    wrapAfter('msRenderSlotGrid', RVS.slotCount);
    wrapAfter('msRenderManageBoardTabs', RVS.boardState);
    wrapAfter('msRenderBoard', RVS.boardState);
    wrapAfter('bsMultiRender', RVS.multiTeams);
    wrapAfter('bsMultiShow', RVS.multiTeams);
  };
  RVS.install2();
})();
(function(){
  'use strict';
  // Corrections round (4 Dec 2026): Profile, Teams strip, Ministers schedule and Overview tab,
  // Enemy Scout whale model, Kingdom event history and simpler boards, Lookup pictures and activity.
  // Buttons call the existing functions wherever one exists (bsAddTeamTo, bsMoveTo, msSetSpotTime, ...).
  var CR = window.CR = window.CR || {};
  var RVS = window.RVS = window.RVS || {};
  var DAY = 86400000, MON = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'], WD = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'];
  var MONL = ['January','February','March','April','May','June','July','August','September','October','November','December'];
  function $(id){ return document.getElementById(id); }
  function esc(s){ return typeof lg2Esc === 'function' ? lg2Esc(s) : String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function q(s){ return '&quot;' + String(s).replace(/["']/g, '') + '&quot;'; }
  function num(v){ v = Number(v); return isFinite(v) ? v : 0; }
  function big(v){ v = num(v); var a = Math.abs(v); if(a >= 1e9) return (v / 1e9).toFixed(2) + 'B'; if(a >= 1e6) return (v / 1e6).toFixed(1) + 'M'; if(a >= 1e4) return (v / 1e3).toFixed(1) + 'K'; return Math.round(v).toLocaleString('en-US'); }
  function pad(n){ return String(n).padStart(2, '0'); }
  function hhmm(ms){ var d = new Date(ms); return pad(d.getUTCHours()) + ':' + pad(d.getUTCMinutes()); }
  function dShort(ms){ var d = new Date(ms); return WD[d.getUTCDay()] + ' ' + d.getUTCDate() + ' ' + MON[d.getUTCMonth()]; }
  function dLong(ms){ return dShort(ms) + ', ' + hhmm(ms) + ' UTC'; }
  function inTxt(ms){ return RVS.inTxt ? RVS.inTxt(ms) : Math.round(ms / 60000) + 'm'; }
  function ago(ts){ return typeof lkAgo === 'function' ? lkAgo(ts) : ''; }
  function pageOn(p){ var e = $('page-' + p); return !!(e && e.classList.contains('active')); }
  function isAdm(){ return typeof isAdmin === 'function' && isAdmin(); }
  function isR4(){ return typeof isR4R5 === 'function' && isR4R5(); }
  function isRL(){ return typeof isRallyLeader === 'function' && isRallyLeader(); }
  function after(name, fn){
    var o = window[name]; if(typeof o !== 'function' || o._cr) return;
    var w = function(){ var r = o.apply(this, arguments); try { fn.apply(this, arguments); } catch(e){ if(window.console) console.error('cr ' + name, e); } return r; };
    w._cr = true; w._rv = o._rv; w._rvs = o._rvs; w._rvs2 = o._rvs2; w._mx = o._mx; window[name] = w;
  }
  function getJSON(path, opt){ return fetch(path, Object.assign({ headers: stateHeaders({ 'Content-Type': 'application/json' }) }, opt || {})).then(function(r){ return r.json(); }); }

  // ── Pictures: our own line drawings (no game art) ──
  function svg(vb, body, w){ return '<svg width="' + w + '" height="' + w + '" viewBox="' + vb + '" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + body + '</svg>'; }
  var BOARD_ART = {
    buildings: '<rect x="6" y="30" width="36" height="12" rx="1.5"></rect><path d="M6 36h36M18 30v6M30 30v6M12 36v6M24 36v6M36 36v6"></path><path d="M13 27L27 13" stroke-width="3.2"></path><path d="M35.1 14.8l-4.3 4.3-9.9-9.9 4.3-4.4z" fill="currentColor" fill-opacity=".28"></path>',
    research: '<path d="M19 6h10M21 6v12L10 38a3 3 0 0 0 2.6 4.5h22.8a3 3 0 0 0 2.6-4.5L27 18V6"></path><path d="M13.6 31.5h20.8L38 38a3 3 0 0 1-2.6 4.5H12.6A3 3 0 0 1 10 38z" fill="currentColor" fill-opacity=".3" stroke="none"></path><circle cx="22" cy="26" r="1.6"></circle><circle cx="26.5" cy="21.5" r="1.2"></circle><circle cx="24" cy="36" r="1.8"></circle>',
    troops: '<path d="M9 7l20 20M39 7L19 27" stroke-width="2.6"></path><path d="M26 30l6-6M16 24l6 6"></path><path d="M30 28l6 6M18 28l-6 6" stroke-width="3"></path><circle cx="37.4" cy="35.4" r="1.9"></circle><circle cx="10.6" cy="35.4" r="1.9"></circle>'
  };
  CR.boardIco = function(b, size){ return '<span class="crBIco" aria-hidden="true">' + svg('0 0 48 48', BOARD_ART[b] || '', size || 30) + '</span>'; };
  var GEAR_ART = {
    helmet: '<path d="M5 15a7 7 0 0 1 14 0v4h-4v-3H9v3H5z"></path><path d="M12 8v6"></path>',
    chest: '<path d="M8 4L4 7v6l3 1v7h10v-7l3-1V7l-4-3-2 2h-4z"></path>',
    glove: '<path d="M8 21v-8L6 10V7a1.5 1.5 0 0 1 3 0v2V5a1.5 1.5 0 0 1 3 0v4V5.5a1.5 1.5 0 0 1 3 0V10V7.5a1.5 1.5 0 0 1 3 0V15l-2 6z"></path>',
    boot: '<path d="M7 3h6v10l5 2a2 2 0 0 1 1.5 2V20H5v-3l2-2z"></path>',
    weapon: '<path d="M19 3l2 2-11 11-2-2z"></path><path d="M6 13l5 5M7 17l-3 3"></path>',
    ring: '<circle cx="12" cy="14" r="5.5"></circle><path d="M9.5 6.5L12 4l2.5 2.5L12 8.5z"></path>',
    other: '<path d="M12 3l8 9-8 9-8-9z"></path>'
  };
  function has(s, words){ for(var i = 0; i < words.length; i++) if(s.indexOf(words[i]) >= 0) return true; return false; }
  function gearKind(slot){
    var s = String(slot || '').toLowerCase();
    if(has(s, ['helm', 'head', 'hat', 'crown', 'hood'])) return 'helmet';
    if(has(s, ['glove', 'hand', 'gauntlet', 'bracer'])) return 'glove';
    if(has(s, ['boot', 'foot', 'feet', 'shoe', 'leg', 'greave'])) return 'boot';
    if(has(s, ['chest', 'armor', 'armour', 'body', 'plate', 'robe', 'mail'])) return 'chest';
    if(has(s, ['weapon', 'sword', 'blade', 'bow', 'staff', 'spear', 'axe'])) return 'weapon';
    if(has(s, ['ring', 'neck', 'amulet', 'accessor', 'charm', 'trinket'])) return 'ring';
    return 'other';
  }
  function gearTier(g){
    if(g.red) return 'red';
    var s = String(g.q || '').toLowerCase();
    if(has(s, ['red', 'myth'])) return 'red';
    if(has(s, ['legend', 'gold', 'orange'])) return 'gold';
    if(has(s, ['epic', 'purple'])) return 'purple';
    if(has(s, ['rare', 'blue'])) return 'blue';
    if(has(s, ['uncommon', 'green'])) return 'green';
    return 'grey';
  }
  function safeImg(u){ return typeof u === 'string' && u.indexOf('https://') === 0 ? u : null; }
  function imgTag(u, cls){ return '<img class="' + cls + '" src="' + esc(u) + '" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.remove()">'; }
  // Player card laid out like the MightPulse player page: Intel, Stats, Troops, Governor gear, Arena heroes,
  // Kingdom rankings. Pictures are MightPulse links from the API (hero icon, equipment ids, gov gear icon);
  // a picture that does not load falls back to our own drawing underneath it.
  var TROOP_ART = {
    infantry: '<path d="M12 3l7 3v5c0 5-3 8-7 10-4-2-7-5-7-10V6z"></path>',
    cavalry: '<path d="M6 21c0-6 2-10 7-13l-1-5 4 3c2 1 4 3 4 6l-2 1-3-2-3 3v7"></path>',
    archer: '<path d="M7 3c7 3 10 9 10 18"></path><path d="M7 3l10 18M4 13l8-2"></path>'
  };
  CR.gearTile = function(g){
    var k = gearKind(g.slot), t = gearTier(g), u = safeImg(g.img), enh = g.enh != null && g.enh !== '' ? '+' + g.enh : '', rf = g.refine != null && g.refine !== '' ? g.refine : null;
    var tk = String(g.troop || '').toLowerCase(), title = [g.slot, g.name, enh ? 'enhancement ' + enh : '', rf != null ? 'refine ' + rf : '', g.q, g.troop].filter(Boolean).join(', ');
    return '<span class="crGt ' + t + '" title="' + esc(title) + '">' + svg('0 0 24 24', GEAR_ART[k], 24) + (u ? imgTag(u, 'crGimg') : '')
      + (TROOP_ART[tk] ? '<span class="crGtr" aria-hidden="true">' + svg('0 0 24 24', TROOP_ART[tk], 10) + '</span>' : '')
      + (enh ? '<em>' + esc(enh) + '</em>' : '') + (rf != null ? '<i>Lv. ' + esc(rf) + '</i>' : '') + '</span>';
  };
  function widgetTile(w){
    return '<span class="crGt wid" title="' + esc(w.name + ', widget level ' + w.level) + '">' + svg('0 0 24 24', GEAR_ART.weapon, 24) + (safeImg(w.img) ? imgTag(w.img, 'crGimg') : '') + '<i>Lv. ' + esc(w.level) + '</i></span>';
  }
  function widgetPct(w, a){ return typeof rvWidgetPct === 'function' ? rvWidgetPct(w.level, a.value) : a.value; }
  CR.heroCard = function(x){
    var u = safeImg(x.img), g = x.gear || [], red = g.filter(function(i){ return i.red; }).length, n = num(x.stars), stars = '', w = x.widget;
    for(var i = 0; i < 5; i++) stars += '<i class="' + (i < n ? 'on' : '') + '">★</i>';
    var rows = [['Stars', x.starLabel || (n ? n + '-Star' : '-')], ['Hero Lv', x.level != null ? x.level : '-'], ['Widget Level', w ? w.level : '-'], ['Slot', x.pos || '-']];
    var sum = [g.length ? 'gear ' + red + '/' + g.length + ' red' : '', x.skills && x.skills.length ? 'skills ' + x.skills.join('/') : ''].filter(Boolean).join(' · ');
    return '<div class="crHero"><div class="crHeroTop"><span class="crPort"><b>' + esc(String(x.name || '?').charAt(0).toUpperCase()) + '</b>' + (u ? imgTag(u, 'crPimg') : '') + '</span>'
      + '<div class="crHeroB"><b class="crHeroN">' + esc(x.name) + '</b><span class="crStars" aria-label="' + n + ' stars">' + stars + '</span>'
      + '<dl class="crHeroKv">' + rows.map(function(r){ return '<dt>' + r[0] + '</dt><dd>' + esc(r[1]) + '</dd>'; }).join('') + '</dl></div></div>'
      + (sum ? '<div class="crHeroSum">' + esc(sum) + '</div>' : '')
      + (g.length || w ? '<div class="crSecS">Gear</div><div class="crGear">' + (w ? widgetTile(w) : '') + g.map(CR.gearTile).join('') + '</div>' : '')
      + (w ? '<div class="crWidL"><b>' + esc(w.name) + '</b>' + ((w.attrs || []).length ? ' · ' + w.attrs.map(function(a){ return esc(a.label) + ' ' + esc(widgetPct(w, a)); }).join(', ') : '') + '</div>' : '') + '</div>';
  };
  CR.heroesHTML = function(hs){ return hs && hs.length ? '<div class="crHeroes">' + hs.map(CR.heroCard).join('') + '</div>' : '<div class="rvEmpty">No heroes on record.</div>'; };
  function tgLabel(tc){ tc = num(tc); return tc > 30 ? tc + ' (TG' + Math.ceil((tc - 30) / 5) + ')' : (tc ? String(tc) : '-'); }
  function untilTxt(ts, none){ ts = num(ts); if(ts && ts < 1e12) ts *= 1000; return ts > Date.now() ? 'Until ' + (ts - Date.now() < DAY ? hhmm(ts) + ' UTC' : dShort(ts)) : none; }
  function cell(label, val, sub){ return '<div class="crCell"><span>' + label + '</span><b>' + val + '</b>' + (sub ? '<small>' + sub + '</small>' : '') + '</div>'; }
  function sec(t){ return '<div class="crSec">' + esc(t) + '</div>'; }
  var TRIALS = ['town center level', 'coliseum', 'forest of life', 'crystal cave', 'knowledge nexus', 'molten fort', 'radiant spire'];
  function govHTML(g){
    if(!g) return '<div class="rvEmpty">-</div>';
    if(g.hidden) return '<div class="lkDSub">Hidden by the player.</div>';
    return '<div class="crGov">' + (g.items || []).map(function(i){
      var u = safeImg(i.img), gems = (i.gemIds || []).map(function(id){ id = num(id); return '<span class="crGem g' + Math.floor(id / 100) + '" title="Charm level ' + (id % 100) + '">' + (id % 100) + '</span>'; }).join('');
      if(!gems && i.gems) gems = '<span class="crGemN">' + esc(i.gems) + ' charms</span>';
      return '<div class="crGv" title="' + esc([i.slot, i.name, i.tier ? 'T' + i.tier : '', i.star ? i.star + ' stars' : '', i.str != null ? 'strength ' + i.str : ''].filter(Boolean).join(', ')) + '">'
        + '<span class="crGvIco">' + svg('0 0 24 24', GEAR_ART[gearKind(i.slot)], 26) + (u ? imgTag(u, 'crGimg') : '') + (i.tier ? '<em>T' + esc(i.tier) + '</em>' : '') + (i.star ? '<i>★' + esc(i.star) + '</i>' : '') + '</span>'
        + '<div class="crGems">' + gems + '</div><small>' + esc(i.slot || '') + '</small><b>' + esc(i.name || '') + '</b></div>';
    }).join('') + '</div>';
  }
  CR.cardHTML = function(c){
    var b = c.base || {}, st = c.stand || {}, kd = b.kid ? 'Kingdom ' + b.kid : 'Kingdom', lists = [];
    var rk = function(r){ return r ? '#' + esc(r) + ' in ' + esc(kd) : ''; };
    var h = sec('Intel') + '<div class="crGrid4">' + cell('Town Center', esc(tgLabel(b.tc)), rk(st.tc)) + cell('Shield', esc(untilTxt(b.shield, 'No shield')))
      + cell('Burn', esc(untilTxt(b.burn, 'Not burning'))) + cell('Location', b.x != null ? 'X ' + esc(b.x) + ' · Y ' + esc(b.y) : '-')
      + cell('Governor ID', '<span class="mono">' + esc(b.id) + '</span>') + cell('Kingdom', b.kid ? '#' + esc(b.kid) : '-')
      + cell('Alliance', b.tag ? '[' + esc(b.tag) + '] ' + esc(b.allyName || '') : '-') + cell('Alliance rank', esc(b.rank || '-')) + '</div>';
    var stats = [cell('Power', big(b.power), rk(st.power)), cell('Kills', big(b.kills), rk(st.kills))];
    if(st.migrant != null) stats.push(cell('Migrant score', big(st.migrant), rk(st.migrantRank)));
    if(st.mt != null) stats.push(cell('Mystic Trial', big(st.mt), rk(st.mtRank)));
    (c.ranks || []).forEach(function(r){
      var nm = String(r.name || ''), lo = nm.toLowerCase();
      if(TRIALS.indexOf(lo) >= 0 || (r.label && String(r.label).indexOf('-') > 0)){ lists.push(r); return; }
      if((lo.indexOf('kill') >= 0) || lo === 'power' || lo === 'governor power' || lo === 'personal power') return;
      if((lo.indexOf('migrant') >= 0 && st.migrant != null) || (lo.indexOf('mystic') >= 0 && st.mt != null)) return;
      stats.push(cell(esc(nm), esc(r.label || big(r.value)), rk(r.rank)));
    });
    h += sec('Stats') + '<div class="crGrid4">' + stats.join('') + '</div>';
    if(c.troops){
      var tt = [['inf', 'Infantry'], ['cav', 'Cavalry'], ['arc', 'Archer']].map(function(x){ var t = c.troops[x[0]]; return t && t.tier ? cell(x[1], 'T' + esc(t.tier) + (t.tg != null ? ' · TG' + esc(t.tg) : '')) : ''; }).join('');
      if(tt) h += sec('Troops') + '<div class="crGrid4">' + tt + '</div>';
    }
    h += sec('Governor gear') + govHTML(c.gov) + sec('Arena heroes') + CR.heroesHTML(c.heroes || []);
    if(lists.length) h += sec('Kingdom rankings') + '<div class="crRanks">' + lists.sort(function(a, x){ return a.rank - x.rank; }).map(function(r){
      return '<div class="crRank"><span><b>' + esc(r.name) + '</b><em>#' + esc(r.rank) + '</em></span><span class="mono">' + esc(r.label || big(r.value)) + '</span></div>'; }).join('') + '</div>';
    return '<div class="crCard">' + h + '<div class="lkDSub" style="margin-top:12px">MightPulse data ' + Math.round(num(c.ageS) / 60) + ' min old when fetched · kept 2 h · pictures load from MightPulse</div></div>';
  };

  // ════════ PROFILE ════════
  CR.pr = { me: null, card: null, cardAt: 0, cardFor: null, loading: false, cardBusy: false };
  function prMe(){
    var vp = (typeof verifiedPlayer !== 'undefined' && verifiedPlayer) || {}, me = CR.pr.me || {};
    return { id: String(AUTH.pid || vp.id || ''), name: me.name || vp.name || AUTH.pid || '', tag: me.tag || vp.alliance || AUTH.alliance || '', power: me.power, tc: me.tc || vp.level,
      kills: me.kills, avatar: me.avatar || vp.avatar, role: AUTH.role, igRank: me.igRank, lastLogin: me.lastLogin };
  }
  function avInner(p){ return esc(String(p.name || '?').charAt(0).toUpperCase()) + (safeImg(p.avatar) ? imgTag(p.avatar, 'crAvImg') : ''); }
  function crNavMe(){
    var av = $('navAv'), nm = $('navMeN');
    [av, nm && nm.parentNode].forEach(function(el){
      if(!el || el._cr) return; el._cr = true;
      el.setAttribute('role', 'button'); el.tabIndex = 0; el.title = 'Your profile'; el.setAttribute('aria-label', 'Open your profile'); el.classList.add('crNavMe');
      el.addEventListener('click', function(){ showPage('profile'); });
      el.addEventListener('keydown', function(e){ if(e.key === 'Enter' || e.key === ' '){ e.preventDefault(); showPage('profile'); } });
    });
    var p = prMe(), h = $('crHomeAv'); if(h) h.innerHTML = avInner(p);
    var sub = $('crHomeMeSub'); if(sub) sub.textContent = p.name ? p.name + (p.tag ? ' [' + p.tag + ']' : '') : 'Account, spots, battle';
    if(av && safeImg(p.avatar) && !av.querySelector('img')) av.innerHTML = avInner(p);
  }
  CR.navMe = crNavMe;
  CR.prOpen = function(){
    prRender();
    if(!CR.pr.loading && AUTH.token){
      CR.pr.loading = true;
      getJSON('/whoami').then(function(d){ CR.pr.loading = false; if(d && d.ok && d.player) CR.pr.me = d.player; if(pageOn('profile')) prRender(); crNavMe(); }).catch(function(){ CR.pr.loading = false; });
    }
    prCard(false);
  };
  function prCard(force){
    var pid = String(AUTH.pid || ''); if(!pid) return;
    if(!force && CR.pr.cardFor === pid && Date.now() - CR.pr.cardAt < 600000) return prHeroes();
    if(CR.pr.cardBusy) return; CR.pr.cardBusy = true; prHeroes();
    getJSON('/mp/player?id=' + encodeURIComponent(pid)).then(function(d){ CR.pr.cardBusy = false; CR.pr.card = d; CR.pr.cardFor = pid; CR.pr.cardAt = Date.now(); if(pageOn('profile')) prHeroes(); })
      .catch(function(e){ CR.pr.cardBusy = false; CR.pr.card = { ok: false, error: e.message }; CR.pr.cardFor = pid; CR.pr.cardAt = Date.now(); if(pageOn('profile')) prHeroes(); });
  }
  function prRender(){
    if(!$('prId')) return;
    prIdCard(); prHeroes(); prBattle(); prMin(); prAtt(); prSec();
  }
  function prIdCard(){
    var p = prMe(), roleL = (typeof LG2_ROLE_LABEL !== 'undefined' && LG2_ROLE_LABEL[p.role]) || 'Member';
    $('prId').innerHTML = '<div class="prTop"><span class="crAvBig">' + avInner(p) + '</span><div style="min-width:0"><div class="prName">' + esc(p.name || 'Player') + '</div>'
      + '<div class="rvSubT">' + (p.tag ? '[' + esc(p.tag) + '] · ' : '') + 'Player ID <span class="mono">' + esc(p.id) + '</span></div>'
      + '<div class="prChips"><span class="rvPill ok">' + esc(roleL) + '</span>' + (p.igRank ? '<span class="rvPill mute">In-game ' + esc(p.igRank) + '</span>' : '') + '</div></div></div>'
      + '<div class="rvKv prKv"><div><b>' + (p.power ? big(p.power) : '-') + '</b><span>power</span></div><div><b>' + (p.tc ? 'TC ' + esc(p.tc) : '-') + '</b><span>town center</span></div>'
      + '<div><b>' + (p.kills ? big(p.kills) : '-') + '</b><span>kills</span></div><div><b>' + (p.lastLogin ? esc(ago(p.lastLogin)) : 'now') + '</b><span>last sign-in here</span></div></div>';
  }
  function prHeroes(){
    var el = $('prHeroes'); if(!el) return;
    var head = '<div class="rvPh2"><h2 class="rvH2">Full profile</h2><button class="rvLink" onclick="CR.prReload()">Refresh</button></div>';
    var d = CR.pr.card;
    if(CR.pr.cardBusy && !d) return void (el.innerHTML = head + '<div class="rvEmpty">Loading your heroes from MightPulse.</div>');
    if(!d) return void (el.innerHTML = head + '<div class="rvEmpty">Not loaded yet.</div>');
    if(!d.ok) return void (el.innerHTML = head + '<div class="rvEmpty">Your full profile is not available (' + esc(d.error || 'error') + ').</div>');
    el.innerHTML = head + CR.cardHTML(d.card);
  }
  CR.prReload = function(){ prCard(true); };
  function myLeader(){ return (typeof S !== 'undefined' && AUTH.pid) ? (S.leaders || []).find(function(l){ return String(l.playerId || '') === String(AUTH.pid); }) || null : null; }
  function prBattle(){
    var el = $('prBattle'), l = myLeader(); if(!el) return;
    if(!isRL() && !l){ el.style.display = 'none'; return; }
    el.style.display = '';
    var h = '<div class="rvPh2"><h2 class="rvH2">You in battle</h2>' + (isRL() ? '<button class="rvLink" onclick="rvGo(&quot;setup&quot;)">Battle plan</button>' : '') + '</div>';
    if(!l){ el.innerHTML = h + '<div class="rvEmpty">You are not on the battle plan yet.</div>'; return; }
    var where = 'Not placed yet', sl = l.bsSlot || {};
    if(sl.slotType === 'team'){ var t = (S.teams || []).find(function(x){ return x.id === sl.slotId; }), a = t && (S.alliances || []).find(function(x){ return x.id === t.alliance; }); where = (t ? t.name : 'Team') + (a ? ', ' + a.name : ''); }
    if(sl.slotType === 'turret' && typeof BS_TURRETS !== 'undefined' && BS_TURRETS[sl.slotId]) where = BS_TURRETS[sl.slotId].name + ' turret';
    el.innerHTML = h + '<div class="rvLi"><span style="flex:1">Placed</span><b>' + esc(where) + '</b></div><div class="rvLi"><span style="flex:1">March time</span><b class="mono">' + esc(l.march) + ' s</b></div>';
  }
  function prMin(){
    var el = $('prMin'); if(!el || typeof MS === 'undefined') return;
    var mine = MS.submissionsByPlayer && AUTH.pid ? MS.submissionsByPlayer[AUTH.pid] : null, now = Date.now();
    var rows = ['buildings', 'research', 'troops'].map(function(b){
      var st = CR.boardState(b, now) || { k: 'closed' }, alloc = MS._allocByBoard && MS._allocByBoard[b], cur = alloc && typeof msAllocIsCurrent === 'function' ? msAllocIsCurrent(b) : !!alloc;
      var applied = !!(mine && (mine.boards || []).indexOf(b) >= 0), got = cur && gotSlot(b, mine), s;
      if(got) s = '<span class="mono rvGoldT">' + esc(typeof msSlotDateTimeLabel === 'function' ? msSlotDateTimeLabel(b, got.slot) : '#' + got.slot) + '</span>';
      else if(cur && applied) s = '<span class="rvPill mute">No slot</span>';
      else if(applied) s = '<span class="rvPill ok">Applied</span>';
      else if(st.k === 'open') s = '<span class="rvPill warn">Not applied</span>';
      else if(st.k === 'soon' || st.k === 'next') s = '<span class="rvPill mute">Opens ' + esc(dShort(st.openAt)) + '</span>';
      else s = '<span class="rvPill mute">' + (st.k === 'live' ? 'Live today' : 'Closed') + '</span>';
      return '<div class="rvLi">' + CR.boardIco(b, 20) + '<span style="flex:1">' + esc(MS_BOARD_META[b].label) + '</span>' + s + '</div>';
    }).join('');
    el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">Your minister spots</h2><button class="rvLink" onclick="showPage(&quot;minister&quot;)">Open</button></div>' + rows;
  }
  function attOf(prefix, pid, name){
    var ev = (typeof ATT !== 'undefined' && ATT[prefix] && ATT[prefix].events) || [], r = { s: 0, sh: 0, n: ev.length };
    var me = function(x){ return x && (String(x.id) === pid || (name && String(x.name || '').toLowerCase() === name)); };
    ev.forEach(function(e){ if((e.signedUp || []).some(me)) r.s++; if((e.showedUp || []).some(me)) r.sh++; });
    return r;
  }
  function prAtt(){
    var el = $('prAtt'); if(!el) return;
    var p = prMe(), nm = String(p.name || '').toLowerCase(), rows = [['sw', 'Swordland'], ['ta', 'Tri Alliance']].map(function(x){
      var r = attOf(x[0], p.id, nm); if(!r.n) return '';
      var pct = r.s ? Math.round(r.sh / r.s * 100) : 0;
      return '<div class="rvLi"><span style="flex:1">' + x[1] + '<small class="rvSubT" style="display:block">signed up ' + r.s + ' of ' + r.n + ' events</small></span><div class="rvBar" style="width:80px"><i style="width:' + pct + '%"></i></div><b class="mono">' + r.sh + ' showed</b></div>';
    }).join('');
    el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">Attendance</h2></div>' + (rows || '<div class="rvEmpty">No attendance recorded for you yet.</div>');
  }
  function prSec(){
    var el = $('prSec'); if(!el) return;
    var pinRole = AUTH.role && AUTH.role !== 'member';
    el.innerHTML = '<h2 class="rvH2">Sign-in</h2>' + (pinRole
      ? '<p class="rvSmall" style="margin:0 0 12px">Change your 6-digit PIN. Your other devices are signed out afterwards.</p>'
        + '<div class="prPin"><label>Current PIN<input id="prPinOld" type="password" inputmode="numeric" maxlength="6" autocomplete="current-password"></label>'
        + '<label>New PIN<input id="prPinNew" type="password" inputmode="numeric" maxlength="6" autocomplete="new-password"></label>'
        + '<label>New PIN again<input id="prPinNew2" type="password" inputmode="numeric" maxlength="6" autocomplete="new-password"></label></div>'
        + '<div class="prRow"><button class="btn btn-primary" id="prPinBtn" onclick="crChangePin()">Change PIN</button><span class="rvSubT" id="prPinMsg" role="status"></span></div>'
      : '<p class="rvSmall" style="margin:0 0 12px">Members sign in with their Player ID only. No PIN is needed.</p>')
      + '<button class="btn btn-ghost prOut" onclick="logOut()">Sign out on this device</button>';
  }
  window.crChangePin = function(){
    var o = ($('prPinOld') || {}).value || '', n = ($('prPinNew') || {}).value || '', n2 = ($('prPinNew2') || {}).value || '', msg = $('prPinMsg'), btn = $('prPinBtn');
    var say = function(t, good){ if(msg){ msg.textContent = t; msg.className = 'rvSubT ' + (good ? 'prOk' : 'prErr'); } };
    var six = function(x){ return x.length === 6 && !/[^0-9]/.test(x); };
    if(!six(o)) return say('Enter your current 6-digit PIN.');
    if(!six(n)) return say('The new PIN must be 6 digits.');
    if(n !== n2) return say('The two new PINs are not the same.');
    if(n === o) return say('The new PIN is the same as the current one.');
    if(btn) btn.disabled = true; say('Saving...', true);
    fetch('/auth', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ playerId: String(AUTH.pid), pin: o, newPin: n }) })
      .then(function(r){ return r.json(); }).then(function(d){
        if(btn) btn.disabled = false;
        if(d && d.ok && d.token){ authSaveToken(d.token); ['prPinOld', 'prPinNew', 'prPinNew2'].forEach(function(id){ if($(id)) $(id).value = ''; }); say('PIN changed. Your other devices are signed out.', true); if(typeof toast === 'function') toast('PIN changed'); return; }
        var s = d && d.status;
        say(s === 'bad-pin' ? 'That is not your current PIN.' + (d.left != null ? ' ' + d.left + ' tries left before a 15-minute lock.' : '')
          : s === 'locked' ? 'Too many wrong PINs. Try again after ' + hhmm(d.until) + ' UTC.'
          : s === 'bad-new-pin' ? 'The new PIN must be 6 digits.' : 'Could not change the PIN (' + (s || (d && d.error) || 'error') + ').');
      }).catch(function(){ if(btn) btn.disabled = false; say('Network error. Try again.'); });
  };

  // ════════ STRATEGY: one team list for Battle plan and Launch ════════
  function teamLeaders(id){ return (S.leaders || []).filter(function(l){ return l.bsSlot && l.bsSlot.slotType === 'team' && l.bsSlot.slotId === id; }); }
  function allyOf(t){ return (S.alliances || []).find(function(a){ return a.id === t.alliance; }) || null; }
  CR.teams = function(){
    var box = $('crTeams'); if(!box || typeof S === 'undefined') return;
    var teams = S.teams || [], can = isRL(), allies = S.alliances || [];
    var chips = teams.map(function(t){
      var n = teamLeaders(t.id).length, a = allyOf(t), st;
      if(typeof bsTeamRallying === 'function' && bsTeamRallying(t.id)) st = '<span class="rvPill bad">Rallying</span>';
      else st = n ? '<span class="rvPill ok">Free</span>' : '<span class="rvPill mute">Empty</span>';
      return '<button class="crTeam" data-crt="team" data-id="' + esc(t.id) + '" style="--tc:' + esc(t.color || '#d9a648') + '"><span class="rvTb"><b>' + esc(t.name) + '</b><small>'
        + (a ? '[' + esc(a.name) + '] ' : '') + n + (n === 1 ? ' leader' : ' leaders') + '</small></span>' + st + '</button>';
    }).join('');
    var form = CR.newTeam && can ? '<div class="crNewTeam"><input id="crNewTeamName" placeholder="Team name (optional)" maxlength="40" aria-label="Team name">'
      + '<select id="crNewTeamAlly" aria-label="Alliance">' + allies.map(function(a){ return '<option value="' + esc(a.id) + '">' + esc(a.name) + '</option>'; }).join('') + '</select>'
      + '<button class="btn btn-primary btn-sm" data-crt="add">Add team</button><button class="btn btn-ghost btn-sm" data-crt="cancel">Cancel</button></div>' : '';
    var h = '<div class="crTeamsH"><div><h3>Teams</h3><p class="rvSmall"><span class="crTnorm">The same teams you pick in Launch. Tap one to jump to it.</span><span class="crTplace">Tap a team to place the leader there.</span></p></div>'
      + (can ? '<button class="btn btn-primary btn-sm" data-crt="new" aria-expanded="' + !!CR.newTeam + '">New team</button>' : '') + '</div>' + form
      + (teams.length ? '<div class="crTeamList">' + chips + '</div>' : '<p class="rvEmptyS">No teams yet. Make one with New team, then place leaders in it.</p>');
    if(box._h === h) return;
    box._h = h; box.innerHTML = h;
    if(CR.newTeam && CR.newTeamFocus && $('crNewTeamName')){ CR.newTeamFocus = false; $('crNewTeamName').focus(); }
  };
  function crAddTeam(ally, name){
    var inp = ally && $('bsQuickTeam-' + ally);
    if(inp && typeof bsAddTeamTo === 'function'){ inp.value = name; bsAddTeamTo(ally); return; }
    var el = $('bsNewTeamName');
    if(el && typeof bsAddTeam === 'function'){ el.value = name; bsAddTeam(); var t = S.teams[S.teams.length - 1]; if(t && ally){ t.alliance = ally; renderBattleStrategy(); syncQueuePush(); } }
  }
  function onTeamsClick(e){
    var b = e.target.closest && e.target.closest('#crTeams [data-crt]'); if(!b) return;
    var a = b.getAttribute('data-crt');
    if(a === 'new'){ CR.newTeam = !CR.newTeam; CR.newTeamFocus = CR.newTeam; return CR.teams(); }
    if(a === 'cancel'){ CR.newTeam = false; return CR.teams(); }
    if(a === 'add'){ var ally = ($('crNewTeamAlly') || {}).value, name = (($('crNewTeamName') || {}).value || '').trim(); CR.newTeam = false; crAddTeam(ally, name); return CR.teams(); }
    if(a !== 'team') return;
    var id = b.getAttribute('data-id');
    if(RVS.place){
      var l = (S.leaders || []).find(function(x){ return x.id === RVS.place; }); RVS.place = null;
      var cur = (l && l.bsSlot) || {};
      if(l && !(cur.slotType === 'team' && String(cur.slotId) === String(id)) && typeof bsMoveTo === 'function'){ bsMoveLeaderId = l.id; bsMoveTo('team', id); }
      if(RVS.placeMarks) RVS.placeMarks();
      return;
    }
    var box = $('bsteam-' + id);
    if(box){ box.scrollIntoView({ behavior: 'smooth', block: 'center' }); box.classList.remove('crFlash'); void box.offsetWidth; box.classList.add('crFlash'); }
  }
  CR.launchHint = function(){
    var box = $('bsTeamButtons'); if(!box || !box.parentNode || typeof S === 'undefined') return;
    var h = $('crLaunchTeams');
    if(!h){ h = document.createElement('p'); h.id = 'crLaunchTeams'; h.className = 'rvSmall crLaunchTeams'; box.parentNode.insertBefore(h, box.nextSibling); }
    var teams = S.teams || [], empty = teams.filter(function(t){ return !teamLeaders(t.id).length; }).length;
    var txt = !teams.length ? 'No teams yet. Teams are made in the Battle plan.' : empty ? empty + (empty === 1 ? ' team has no leaders, so it cannot launch.' : ' teams have no leaders, so they cannot launch.') + ' Place leaders in the Battle plan.' : 'Teams and their leaders come from the Battle plan.';
    var html = esc(txt) + ' <button class="rvLink" onclick="crEditTeams()">Edit teams</button>';
    if(h._h !== html){ h._h = html; h.innerHTML = html; }
  };
  window.crEditTeams = function(){ if(typeof bsShowTab === 'function') bsShowTab('setup'); setTimeout(function(){ var t = $('crTeams'); if(t) t.scrollIntoView({ behavior: 'smooth', block: 'start' }); }, 80); };

  // ════════ MINISTERS: rolling dates, live day, admin open and close ════════
  function mineEntry(){ return (typeof MS !== 'undefined' && MS.submissionsByPlayer && AUTH.pid) ? MS.submissionsByPlayer[AUTH.pid] || null : null; }
  function gotSlot(b, mine){
    var al = MS._allocByBoard && MS._allocByBoard[b]; if(!al || !mine) return null;
    return (al.assignments || []).find(function(a){ return a.entry && a.entry.ign === mine.ign && a.entry.alliance === mine.alliance; }) || null;
  }
  function openCfg(b){ return (typeof MS !== 'undefined' && MS.boardOpen && MS.boardOpen[b]) || {}; }
  function openAtOf(b){ var o = openCfg(b), t = o.openAt ? Date.parse(o.openAt) : NaN; return isNaN(t) ? null : t; }
  // Closed by an admin, or not open yet: closed. Otherwise the deadline decides, as before.
  var origClosed = window.msBoardClosed;
  if(typeof origClosed === 'function'){
    window.msBoardClosed = function(b){ var o = openCfg(b); if(o.mode === 'closed') return true; var oa = openAtOf(b); if(oa && Date.now() < oa) return true; return origClosed(b); };
  }
  // A close or assignment time set for an earlier KvK (before this cycle's signups opened) no longer applies:
  // fall back to the schedule. The server ignores stale assignment times the same way.
  ['msBoardDeadline', 'msBoardAllocAt'].forEach(function(fn){
    var o = window[fn]; if(typeof o !== 'function') return;
    window[fn] = function(b){
      var v = o(b);
      try { var s = msSchedule(Date.now()); if(v != null && v < s.openAt && s.boards[b]) return fn === 'msBoardDeadline' ? s.boards[b].deadline : s.boards[b].allocAt; } catch(e){}
      return v;
    };
  });
  // One board's state now: live (its buff day), next (day passed, shows the next KvK), soon, open or closed.
  CR.boardState = function(b, now){
    if(typeof msSchedule !== 'function' || typeof KVK === 'undefined') return null;
    now = now || Date.now();
    var sched = msSchedule(now), bs = sched.boards[b]; if(!bs) return null;
    var off = KVK.BOARD_DAY[b], dayStart = bs.dayStart, dayEnd = dayStart + DAY, cfg = openCfg(b);
    var dl = msBoardDeadline(b), at = msBoardAllocAt(b), oa = openAtOf(b), closed = msBoardClosed(b);
    var st = { b: b, dayNo: off + 1, dayStart: dayStart, dl: dl, at: at, openAt: oa, forced: cfg.mode === 'closed', k: 'closed' };
    if(now >= dayStart && now < dayEnd){ st.k = 'live'; st.nextOpen = sched.endAt; return st; }
    if(now >= dayEnd){
      var nd = sched.day1 + KVK.CYCLE_MS + off * DAY;
      st.dayStart = nd;
      if(!closed && dl && dl > now){ st.k = 'open'; st.next = true; return st; }
      st.k = 'next'; st.dl = dl && dl > now ? dl : nd - KVK.CLOSE_LEAD_MS - 60000; st.at = at && at > now ? at : nd - KVK.CLOSE_LEAD_MS; st.openAt = oa && oa > now ? oa : sched.endAt;
      return st;
    }
    if(cfg.mode === 'closed') return st;
    if(oa && now < oa){ st.k = 'soon'; return st; }
    if(!closed && dl != null && now < dl) st.k = 'open';
    return st;
  };
  function cd(at, now){ return '<span class="rvGoldT mono" data-rv-cd="' + at + '">in ' + inTxt(at - now) + '</span>'; }
  function allocNow(b){ var a = MS._allocByBoard && MS._allocByBoard[b]; return a && (typeof msAllocIsCurrent !== 'function' || msAllocIsCurrent(b)) ? a : null; }
  function boardCard(b, now, mine){
    var m = MS_BOARD_META[b], st = CR.boardState(b, now); if(!st) return '';
    var alloc = allocNow(b), applied = !!(mine && (mine.boards || []).indexOf(b) >= 0), got = alloc && gotSlot(b, mine), rows = '', pill, cls = '';
    var you = got ? '<dt>Your spot</dt><dd class="rvGoldT">' + esc(msSlotDateTimeLabel(b, got.slot)) + '</dd>' : (alloc && applied) ? '<dt>Your spot</dt><dd class="rvMutedT">Not selected this time</dd>' : applied && st.k !== 'next' ? '<dt>Your entry</dt><dd>Sent</dd>' : '';
    if(st.k === 'live'){ pill = '<span class="rvPill ok crLive">Live today</span>'; cls = ' open live';
      rows = you + '<dt>Buff day</dt><dd>Today, until 24:00 UTC</dd><dt>Next signups</dt><dd>' + esc(dLong(st.nextOpen)) + '</dd>'; }
    else if(st.k === 'next'){ pill = '<span class="rvPill mute">Next KvK</span>'; cls = ' next';
      rows = '<dt>Signups open</dt><dd>' + esc(dLong(st.openAt)) + ' ' + cd(st.openAt, now) + '</dd><dt>Closes</dt><dd>' + esc(dLong(st.dl)) + '</dd><dt>Assigned at</dt><dd>' + esc(dLong(st.at)) + '</dd>'; }
    else if(st.k === 'soon'){ pill = '<span class="rvPill warn">Opens ' + esc(dShort(st.openAt)) + '</span>';
      rows = '<dt>Opens</dt><dd>' + esc(dLong(st.openAt)) + ' ' + cd(st.openAt, now) + '</dd>' + (st.dl ? '<dt>Closes</dt><dd>' + esc(dLong(st.dl)) + '</dd>' : '') + (st.at ? '<dt>Assigned at</dt><dd>' + esc(dLong(st.at)) + '</dd>' : ''); }
    else if(st.k === 'open'){ pill = '<span class="rvPill ok">Open</span>'; cls = ' open';
      rows = you + '<dt>Closes</dt><dd>' + esc(dLong(st.dl)) + ' ' + cd(st.dl, now) + '</dd>' + (st.at ? '<dt>Assigned at</dt><dd>' + esc(dLong(st.at)) + '</dd>' : ''); }
    else { pill = '<span class="rvPill mute">' + (alloc ? 'Assigned' : st.forced ? 'Closed by admin' : 'Closed') + '</span>';
      rows = you + (st.dl && !st.forced ? '<dt>Closed</dt><dd>' + esc(dLong(st.dl)) + '</dd>' : '') + (st.at ? '<dt>' + (alloc ? 'Assigned' : 'Assigned at') + '</dt><dd>' + esc(dLong(st.at)) + '</dd>' : '') + '<dt>Buff day</dt><dd>' + esc(dShort(st.dayStart)) + '</dd>'; }
    var sub = 'Prep day ' + st.dayNo + ' · ' + (st.k === 'live' ? 'today' : dShort(st.dayStart)) + (st.k === 'next' ? ', next KvK' : '');
    return '<div class="rvBd crBd' + cls + '" style="--bc:' + m.color + '"><div class="crBdTop">' + CR.boardIco(b, 30) + '<div class="crBdT"><div class="rvBdH"><h3>' + esc(m.label) + '</h3>' + pill + '</div>'
      + '<div class="rvSubT">' + esc(sub) + '</div></div></div><dl>' + rows + '</dl></div>';
  }
  RVS.boards = function(){
    var el = $('msScheduleStrip'); if(!el || typeof MS_BOARD_META === 'undefined' || typeof msSchedule !== 'function') return;
    var now = Date.now(), mine = mineEntry();
    el.style.display = '';
    el.innerHTML = '<div class="rvBoards">' + ['buildings', 'research', 'troops'].map(function(b){ return boardCard(b, now, mine); }).join('') + '</div>';
  };
  RVS.boardPick = function(){
    var el = $('msBoardPickGrid'); if(!el || typeof MS_BOARDS === 'undefined') return;
    var now = Date.now(), picked = (MS.draft && MS.draft.boards) || [];
    el.innerHTML = MS_BOARDS.map(function(b){
      var m = MS_BOARD_META[b], st = CR.boardState(b, now) || { k: 'closed' }, off = msBoardClosed(b), on = !off && picked.indexOf(b) >= 0, note, pill = '';
      if(!off) note = m.blurb + (st.dl ? '. Closes ' + dLong(st.dl) : '');
      else if(st.k === 'soon'){ note = 'Opens ' + dLong(st.openAt); pill = '<span class="rvPill warn">Opens ' + esc(dShort(st.openAt)) + '</span>'; }
      else if(st.k === 'next'){ note = 'Next KvK. Signups open ' + dLong(st.openAt); pill = '<span class="rvPill mute">Next KvK</span>'; }
      else if(st.k === 'live'){ note = 'Live today, prep day ' + st.dayNo + '. Next signups open ' + dLong(st.nextOpen); pill = '<span class="rvPill ok">Live today</span>'; }
      else { note = st.forced ? 'Closed by an admin' : 'Closed' + (st.dl ? ', deadline was ' + dLong(st.dl) : ''); pill = '<span class="rvPill mute">Closed</span>'; }
      var attrs = off ? ' aria-disabled="true"' : ' role="checkbox" aria-checked="' + on + '" tabindex="0" onclick="msToggleBoardPick(' + q(b) + ')"';
      return '<div class="rvBpick crBpick' + (off ? ' off' : '') + (on ? ' on' : '') + '" style="--bc:' + m.color + '"' + attrs + '><span class="rvCk" aria-hidden="true">' + (on ? '✓' : '') + '</span>'
        + CR.boardIco(b, 26) + '<span class="rvBpT"><b>' + esc(m.label) + '</b><small>' + esc(note) + '</small></span>' + pill + '</div>';
    }).join('');
  };
  function msRefreshAll(){
    ['msRenderScheduleStrip', 'msRenderBoardPick', 'msRenderSpotSchedule', 'msUpdateDeadlineBanners', 'msRenderBoardTimers'].forEach(function(f){ if(typeof window[f] === 'function'){ try { window[f](); } catch(e){} } });
    CR.msAdmRender();
  }
  function setOpenCfg(b, o){
    MS.boardOpen = Object.assign({}, MS.boardOpen || {});
    if(o && Object.keys(o).length) MS.boardOpen[b] = o; else delete MS.boardOpen[b];
  }
  window.crMsSetOpen = function(b, mode){
    if(!isAdm()) return;
    var o = Object.assign({}, openCfg(b)), label = MS_BOARD_META[b].label, now = Date.now(), note = '';
    if(mode === 'closed'){ o.mode = 'closed'; note = label + ' closed now'; }
    else {
      delete o.mode; delete o.openAt;
      note = label + (mode === 'auto' ? ' back on the KvK schedule' : ' open now');
      if(mode === 'open'){
        var dl = msBoardDeadline(b), at = msBoardAllocAt(b);
        if(!(dl > now)){
          var ndl = at && at - 60000 > now + 600000 ? at - 60000 : now + DAY;
          MS.boardDeadlines = Object.assign({}, MS.boardDeadlines || {}); MS.boardDeadlines[b] = new Date(ndl).toISOString(); MS.deadline = null;
          if(!(at && at > ndl)){ MS.boardAllocAt = Object.assign({}, MS.boardAllocAt || {}); MS.boardAllocAt[b] = new Date(ndl + 60000).toISOString(); }
          note += ', closes ' + dLong(ndl);
        }
      }
    }
    setOpenCfg(b, o); syncQueuePush(); msRefreshAll();
    if(typeof toast === 'function') toast(note);
  };
  window.crMsSetOpenAt = function(b, v){
    if(!isAdm()) return;
    var ms = v ? _msDTout(v) : null;
    if(v && ms == null){ if(typeof toast === 'function') toast('Could not read that date and time.'); return; }
    var o = Object.assign({}, openCfg(b));
    if(ms == null) delete o.openAt; else { o.openAt = new Date(ms).toISOString(); delete o.mode; }
    setOpenCfg(b, o); syncQueuePush(); msRefreshAll();
    if(typeof toast === 'function') toast(MS_BOARD_META[b].label + (ms == null ? ' opens on the KvK schedule' : ' opens ' + dLong(ms)));
  };

  // Manage spots: Overview tab with the counts, schedule, admin tools and every entry.
  CR.msAdm = false;
  CR.manageTabs = function(){
    var el = $('msManageBoardTabs'); if(!el || !(isR4() || isAdm())) return;
    var t = el.querySelector('.crAdmTab');
    if(!t){ t = document.createElement('button'); t.className = 'rvUTab crAdmTab'; t.setAttribute('role', 'tab'); t.textContent = 'Overview'; t.addEventListener('click', function(){ CR.msAdmOpen(true); }); el.appendChild(t); }
    t.classList.toggle('on', CR.msAdm); t.setAttribute('aria-selected', String(CR.msAdm));
    if(CR.msAdm) el.querySelectorAll('.rvUTab:not(.crAdmTab)').forEach(function(x){ x.classList.remove('on'); x.setAttribute('aria-selected', 'false'); });
  };
  CR.msAdmOpen = function(on){
    CR.msAdm = !!on;
    var s5 = $('msStep5'); if(s5) s5.classList.toggle('crAdmOn', CR.msAdm);
    var sec = $('crMsAdmin'); if(sec) sec.hidden = !CR.msAdm;
    if(CR.msAdm && typeof msInitResultsTab === 'function'){ try { msInitResultsTab(); } catch(e){} }
    CR.manageTabs();
    if(CR.msAdm) CR.msAdmRender();
  };
  CR.msAdmRender = function(){
    if(!CR.msAdm || typeof MS === 'undefined' || !$('crMsAdmStats')) return;
    var subs = MS.submissions || [], filled = 0;
    var cnt = MS_BOARDS.map(function(b){ var a = allocNow(b); if(a) filled += (a.winners || []).length; return subs.filter(function(e){ return !e.boards || !e.boards.length || e.boards.indexOf(b) >= 0; }).length; });
    $('crMsAdmStats').innerHTML = '<div><b>' + subs.length + '</b><span>entries</span></div>' + MS_BOARDS.map(function(b, i){ return '<div><b>' + cnt[i] + '</b><span>applied for ' + esc(MS_BOARD_META[b].label) + '</span></div>'; }).join('')
      + '<div><b>' + filled + '</b><span>spots filled, of ' + (MS_BOARDS.length * MS_TOTAL_SLOTS) + '</span></div>';
    openTable();
    if(typeof msRenderBoardTimers === 'function') msRenderBoardTimers();
    if(isAdm() && typeof msRenderSpotSchedule === 'function') msRenderSpotSchedule();
    entries();
  };
  function openTable(){
    var el = $('crMsOpen'); if(!el) return;
    var now = Date.now(), adm = isAdm();
    var rows = MS_BOARDS.map(function(b){
      var m = MS_BOARD_META[b], st = CR.boardState(b, now) || { k: 'closed' }, cfg = openCfg(b), oa = openAtOf(b);
      var state = st.k === 'live' ? 'Live today' : st.k === 'open' ? 'Open, closes ' + dLong(st.dl) : st.k === 'soon' ? 'Opens ' + dLong(st.openAt) : st.k === 'next' ? 'Next KvK, opens ' + dLong(st.openAt) : st.forced ? 'Closed by admin' : 'Closed';
      var tone = st.k === 'open' || st.k === 'live' ? 'ok' : st.k === 'soon' ? 'warn' : 'mute';
      var ctl = !adm ? '' : '<td><input type="datetime-local" aria-label="' + esc(m.label) + ' opens at, UTC" value="' + (oa ? _msDTin(oa) : '') + '" onchange="crMsSetOpenAt(' + q(b) + ',this.value)">'
        + '<div class="msSpotDef">' + (oa ? 'set by admin' : st.k === 'next' ? 'next KvK: opens when this KvK ends' : 'opens when the last KvK ends') + '</div></td><td class="crMsBtns">'
        + '<button class="btn btn-primary btn-sm" onclick="crMsSetOpen(' + q(b) + ',&quot;open&quot;)"' + (st.k === 'open' || st.k === 'next' || st.k === 'live' ? ' disabled' : '') + (st.k === 'next' ? ' title="Signups for the next KvK open when this KvK ends. Entries sent before then are cleared automatically."' : '') + '>Open now</button>'
        + '<button class="btn btn-ghost btn-sm" onclick="crMsSetOpen(' + q(b) + ',&quot;closed&quot;)"' + (cfg.mode === 'closed' ? ' disabled' : '') + '>Close now</button>'
        + '<button class="btn btn-ghost btn-sm" onclick="crMsSetOpen(' + q(b) + ',&quot;auto&quot;)"' + (cfg.mode || cfg.openAt ? '' : ' disabled') + '>Back to schedule</button></td>';
      return '<tr><td class="msSpotName">' + CR.boardIco(b, 22) + ' ' + esc(m.label) + '</td><td><span class="rvPill ' + tone + '">' + esc(state) + '</span></td>' + ctl + '</tr>';
    }).join('');
    el.innerHTML = '<div class="rvPh2"><h3 class="rvH3">Open and close</h3>' + (adm ? '<span class="rvPill warn">Admin</span>' : '') + '</div>'
      + '<div class="sc2TblWrap"><table class="msSpotTbl crOpenTbl"><tr><th>Board</th><th>Now</th>' + (adm ? '<th>Opens at (UTC)</th><th></th>' : '') + '</tr>' + rows + '</table></div>'
      + (adm ? '<p class="rvSmall">Open now also moves a passed deadline 24 hours ahead. Exact close and assignment times are in Spot timings below. '
        + 'Signups for the next KvK cannot open early: every entry is cleared automatically when this KvK ends.</p>' : '');
  }
  function slotTime(s){ s = num(s); return pad(Math.floor(s / 2)) + ':' + (s % 2 ? '30' : '00'); }
  function entries(){
    var el = $('crMsEntries'); if(!el) return;
    var subs = (MS.submissions || []).slice().sort(function(a, b){ return (Date.parse(b.submittedAt) || 0) - (Date.parse(a.submittedAt) || 0); });
    if($('crMsEntN')) $('crMsEntN').textContent = subs.length + (subs.length === 1 ? ' entry' : ' entries') + ', newest first';
    if(!subs.length){ el.innerHTML = '<div class="rvEmpty">No entries yet.</div>'; return; }
    var slotOf = {};
    MS_BOARDS.forEach(function(b){ var a = allocNow(b); if(a) (a.assignments || []).forEach(function(x){ if(x.entry) slotOf[x.entry.ign + '|' + b] = x.slot; }); });
    var chip = function(b, txt){ return '<span class="crBchip" style="--bc:' + MS_BOARD_META[b].color + '">' + esc(txt) + '</span>'; };
    el.innerHTML = '<div class="sc2TblWrap"><table class="crEnt"><thead><tr><th>Player</th><th>Boards</th><th class="num">Construction</th><th class="num">Research</th><th class="num">Troops</th><th>Spots</th><th>Sent (UTC)</th></tr></thead><tbody>'
      + subs.map(function(e){
        var bs = e.boards && e.boards.length ? e.boards : MS_BOARDS, sc = e.scores || {}, ch = e.committedHours || {}, t = Date.parse(e.submittedAt);
        var spots = MS_BOARDS.map(function(b){ var s = slotOf[e.ign + '|' + b]; return s != null ? chip(b, MS_BOARD_META[b].label.charAt(0) + ' ' + slotTime(s)) : ''; }).join('');
        return '<tr><td><b>' + esc(e.ign || '?') + '</b><small>' + esc(e.alliance || '') + (e.playerId ? ' · ' + esc(e.playerId) : '') + '</small></td><td>' + bs.map(function(b){ return chip(b, MS_BOARD_META[b].label); }).join('') + '</td>'
          + '<td class="num">' + (bs.indexOf('buildings') >= 0 ? big(sc.buildings) : '-') + '</td><td class="num">' + (bs.indexOf('research') >= 0 ? big(sc.research) : '-') + '</td>'
          + '<td class="num">' + (bs.indexOf('troops') >= 0 ? num(ch.training).toFixed(1) + ' h' : '-') + '</td><td>' + (spots || '<span class="rvMutedT">-</span>') + '</td>'
          + '<td class="mono">' + (t ? esc(dShort(t) + ' ' + hhmm(t)) : '-') + '</td></tr>';
      }).join('') + '</tbody></table></div>';
  }

  // ════════ ENEMY SCOUT: whale model ════════
  // Whale score = (building + research + hero equip + hero without equip + governor gear + governor charm
  // + pets + island prosperity + masters + migrant score) / 10, per player, from the top-100 boards.
  var PARTS = [
    ['building', 'Building', ['building_power'], ['building']],
    ['research', 'Research', ['research_power'], ['research']],
    ['heroEquip', 'Hero equip', ['hero_equip', 'hero_equip_power'], ['hero equip']],
    ['heroBase', 'Hero w/o equip', ['hero_no_equip', 'hero_without_equip', 'hero_power_no_equip', 'hero_base'], ['without equip', 'no equip', 'w/o equip']],
    ['gear', 'Gov gear', ['gov_gear', 'governor_gear_power', 'governor_gear'], ['governor gear', 'gov gear']],
    ['charm', 'Gov charm', ['gov_charm', 'governor_charm_power', 'governor_charm'], ['charm']],
    ['pet', 'Pets', ['pet_power'], ['pet']],
    ['island', 'Island', ['island_prosperity', 'island_power', 'prosperity'], ['island', 'prosperity']],
    ['master', 'Masters', ['master_power', 'master_total_power'], ['master']],
    ['migrant', 'Migrant', ['migrant_score', 'migrant'], ['migrant']]
  ];
  var EXTRA = [
    ['power', 'Power', ['personal_power', 'gov_power', 'governor_power'], ['personal power', 'governor power']],
    ['troop', 'Troops', ['troop_power'], ['troop']],
    ['tc', 'TC', ['town_center', 'town_center_level'], ['town center']],
    ['mt', 'Mystic Trial', ['mystic_trial'], ['mystic']]
  ];
  // Overview (kingdom totals) field for each part, for Head-to-head.
  var OV = { building: ['building_power'], research: ['research_power'], heroEquip: ['hero_equip'], heroBase: ['hero_no_equip', 'hero_without_equip'], gear: ['governor_gear_power'],
    charm: ['governor_charm_power'], pet: ['pet_power'], island: ['island_prosperity'], master: ['master_power'], migrant: ['migrant_score'] };
  var SCX = CR.scx = { line: 0, side: 'e', rosterAll: {}, editLine: false };
  try { var ln0 = Number(localStorage.getItem('ks1057_sc2WhaleLine')); if(ln0 > 0) SCX.line = ln0; } catch(e){}
  function findBoard(side, keys, names){
    var bs = (side && side.boards) || [], i, j;
    for(i = 0; i < keys.length; i++) for(j = 0; j < bs.length; j++) if(bs[j].key === keys[i]) return bs[j];
    for(j = 0; j < bs.length; j++){
      if(bs[j].kind === 'alliance') continue;
      var nm = String(bs[j].name || bs[j].key || '').toLowerCase().split('_').join(' ');
      for(i = 0; i < names.length; i++) if(nm.indexOf(names[i]) >= 0) return bs[j];
    }
    return null;
  }
  function model(side){
    if(!side) return null;
    if(side._crM) return side._crM;
    var P = {}, found = {};
    PARTS.concat(EXTRA).forEach(function(d){
      var b = findBoard(side, d[2], d[3]); if(!b) return; found[d[0]] = b;
      (b.rows || []).forEach(function(r){ var k = String(r.g || r.n); var p = P[k] || (P[k] = { id: k, g: r.g || null, n: r.n, t: r.t || '' }); p[d[0]] = r.s; if(!p.t && r.t) p.t = r.t; });
    });
    var byName = {}, list = Object.keys(P).map(function(k){
      var p = P[k], s = 0, c = 0;
      PARTS.forEach(function(d){ if(p[d[0]] != null){ s += num(p[d[0]]); c++; } });
      p.whale = s / 10; p.cover = c; byName[String(p.n || '').toLowerCase()] = p; return p;
    }).sort(function(a, b){ return b.whale - a.whale || num(b.power) - num(a.power); });
    var m = { list: list, map: P, byName: byName, found: found, parts: PARTS.filter(function(d){ return found[d[0]]; }).length };
    try { Object.defineProperty(side, '_crM', { value: m, enumerable: false, configurable: true }); } catch(e){}
    return m;
  }
  function lineVal(){
    if(SCX.line > 0) return SCX.line;
    var o = model(SC2.ours), e = model(SC2.data), top = o && o.parts && o.list[0] ? o.list[0].whale : (e && e.list[0] ? e.list[0].whale : 0);
    return top * 0.5;
  }
  function stats(m, line){
    if(!m) return null;
    var whales = m.parts && line > 0 ? m.list.filter(function(p){ return p.whale >= line; }) : [];
    var top = m.parts ? m.list.slice(0, 20) : [], avg = top.length ? top.reduce(function(s, p){ return s + p.whale; }, 0) / top.length : 0;
    var tro = whales.map(function(p){ return num(p.troop); }).filter(Boolean).sort(function(a, b){ return a - b; });
    var tLine = tro.length ? tro[Math.floor(tro.length / 2)] : 0;
    if(!tLine && m.parts){ var tb = m.list.map(function(p){ return num(p.troop); }).filter(Boolean).sort(function(a, b){ return b - a; }); tLine = tb.length ? tb[Math.min(19, tb.length - 1)] : 0; }
    var bloated = m.parts && tLine > 0 ? m.list.filter(function(p){ return num(p.troop) >= tLine && p.whale < line; }).sort(function(a, b){ return num(b.troop) - num(a.troop); }) : [];
    return { whales: whales.length, whaleList: whales, avg20: avg, bloated: bloated.length, bloatedList: bloated, tLine: tLine, top: m.list[0] || null };
  }
  CR.whale = { model: model, stats: stats, line: lineVal, parts: PARTS };
  if(typeof SC2 !== 'undefined'){
    if(SC2.board === 'personal_power') SC2.board = 'whale';
    window.SC2_VIEWS = [['overview', 'Threat overview', 'verdict · whales · pulse'], ['alliances', 'Alliances', 'blocs · rosters'], ['players', 'Players', 'every board · compare'], ['h2h', 'Head-to-head', 'them vs 1057']];
    var anOrig = window.sc2Analyze;
    window.sc2Analyze = function(side){
      var a = anOrig(side); if(!a) return a;
      var m = model(side), st = stats(m, lineVal());
      a.m = m; a.st = st; a.whales = st.whales; a.rally = st.whales; a.avg20 = st.avg20; a.bloated = st.bloated;
      return a;
    };
    window.sc2Verdict = function(E, O){
      if(!O || !O.power) return { label: 'NO BASELINE', col: 'var(--text3)', gap: 0, tot: 0 };
      var gap = O.avg20 > 0 && E.avg20 > 0 ? E.avg20 / O.avg20 : 0, tot = E.power / O.power, s = Math.max(gap, tot);
      var v = s >= 1.5 ? ['DANGEROUS', '#ff7a6b'] : s >= 1.1 ? ['STRONGER', '#e08d5e'] : s >= 0.9 ? ['EVEN', 'var(--gold)'] : ['WEAKER', '#6fe0a5'];
      return { label: v[0], col: v[1], gap: gap, tot: tot };
    };
    window.sc2Allies = function(side){
      var st = stats(model(side), lineVal()), wh = {};
      (st ? st.whaleList : []).forEach(function(p){ if(p.t) wh[p.t] = (wh[p.t] || 0) + 1; });
      return sc2Rows(side, 'alliance_power').slice(0, 10).map(function(a){ return { tag: a.t, name: a.n, power: a.s, members: a.m, rally: wh[a.t] || 0 }; });
    };
    window.sc2Call = function(V, allies){
      var a1 = allies[0] ? allies[0].tag : 'their top alliance';
      var soft = allies.slice(1, 5).filter(function(a){ return !a.rally; }).map(function(a){ return a.tag; }).slice(0, 2).join(' and ');
      if(V.label === 'DANGEROUS') return 'Their whales outweigh ours. Hold the castle, avoid open-field trades with ' + a1 + ', and counter-rally when their top whales are committed.';
      if(V.label === 'STRONGER') return 'They are heavier overall. Avoid ' + a1 + (soft ? ' and pressure ' + soft + ', who have no whales' : '') + '.';
      if(V.label === 'EVEN') return 'Close match. Rally discipline decides it; watch ' + a1 + (soft ? ' and farm ' + soft : '') + '.';
      if(V.label === 'WEAKER') return 'We outweigh them. Press early and keep rallies on ' + a1 + '.';
      return 'Our own kingdom has no synced data yet. Run Admin, Sync now, to compare.';
    };
    window.sc2Head = function(E, V){
      var ov = E.ov, chips = [];
      if(ov.player_count) chips.push(Number(ov.player_count).toLocaleString('en-US') + ' players');
      if(ov.alliance_count) chips.push(ov.alliance_count + ' alliances');
      if(ov.age_days) chips.push(ov.age_days + ' days old');
      return '<div class="sc2Hero"><div class="sc2HeroL"><div class="sc2Shield">' + esc(SC2.kid) + '</div><div><div class="sc2Name">' + esc(ov.name || ('Kingdom ' + SC2.kid)) + '</div><div class="sc2Chips">'
        + chips.map(function(c){ return '<span>' + esc(c) + '</span>'; }).join('') + (ov.health ? '<span class="h">Health ' + esc(ov.health) + '</span>' : '') + '</div></div></div>'
        + '<div class="sc2HeroR"><div><div class="sc2K">THREAT</div><div class="sc2Verdict" style="color:' + V.col + '">' + V.label + '</div></div>'
        + (V.tot ? '<div><div class="sc2Big" style="color:' + V.col + '">' + (V.gap ? V.gap.toFixed(1) + 'x' : '-') + '</div><div class="sc2Sub">their top-20 whales vs ours</div></div>'
          + '<div><div class="sc2Big" style="color:' + V.col + '">' + V.tot.toFixed(2) + 'x</div><div class="sc2Sub">total power vs 1057</div></div>' : '') + '</div></div>';
    };
    window.sc2ViewOverview = scOverview;
    window.sc2ViewAllies = scAllies;
    window.sc2ViewPlayers = scPlayers;
    window.sc2ViewH2H = scH2H;
  }
  function tcChip(tc){ return tc ? '<span class="crTc">TC ' + esc(tc) + '</span>' : ''; }
  function lineEditor(line, auto){
    if(SCX.editLine) return '<div class="crLine"><label for="crLineIn">Whale line</label><input id="crLineIn" inputmode="decimal" placeholder="for example 45M" value="' + (SCX.line ? esc(big(SCX.line)) : '') + '">'
      + '<button class="bstatBtnGold" data-sc2x="lineSave">Save</button><button class="bstatBtnGhost" data-sc2x="lineReset">Use half of our #1</button><button class="bstatBtnGhost" data-sc2x="lineCancel">Cancel</button></div>';
    return '<div class="crLine"><span>Whale line <b>' + (line ? big(line) : '-') + '</b> whale score' + (auto ? ', half of our #1' : ', set by an admin') + '</span><button class="rvLink" data-sc2x="lineEdit">Change</button></div>';
  }
  function scOverview(E, O){
    var V = sc2Verdict(E, O), allies = sc2Allies(SC2.data), line = lineVal(), es = E.st, os = O ? O.st : null, none = !E.m.parts;
    var grades = [['WHALES', es.whales, os ? os.whales : '-', 'whale score ' + (line ? big(line) : '-') + ' or more'],
      ['WHALES TOP 20', none ? '-' : big(es.avg20), os && O.m.parts ? big(os.avg20) : '-', 'average whale score, best 20'],
      ['BLOATED WHALES', es.bloated, os ? os.bloated : '-', 'troops at whale level, whale score under the line'],
      ['ACTIVE 7 DAYS', E.active, O ? O.active : '-', 'players seen this week']];
    var g = '<div class="bstatCard"><div class="bstatCardT">Threat read <span class="bstatHint">from their boards · enemy vs 1057</span></div>' + lineEditor(line, !(SCX.line > 0))
      + (none ? '<div class="crNote">This scout has none of the 10 whale boards, so whales cannot be counted.</div>' : '') + '<div class="sc2Grades">'
      + grades.map(function(x){ return '<div class="sc2Grade"><div class="sc2K">' + x[0] + '</div><div><b class="e">' + esc(x[1]) + '</b> <span>vs</span> <b class="o">' + esc(x[2] == null ? '-' : x[2]) + '</b></div><div class="sc2Sub">' + x[3] + '</div></div>'; }).join('')
      + '</div><div class="sc2Call"><span>CALL</span>' + esc(sc2Call(V, allies)) + '</div></div>';
    var wl = function(m, st, cls, title){
      if(!m || !m.parts) return '<div class="crWl"><h4>' + title + '</h4><div class="rvEmpty">No whale boards.</div></div>';
      var bl = {}; st.bloatedList.forEach(function(p){ bl[p.id] = 1; });
      return '<div class="crWl"><h4>' + title + '</h4>' + m.list.slice(0, 8).map(function(p, i){ var isW = p.whale >= line && line > 0;
        return '<div class="crWr ' + cls + '"><span class="mono">' + (i + 1) + '</span><span class="crPl"><b>' + esc(p.n) + '</b>' + tcChip(p.tc) + '</span><span class="t">' + esc(p.t) + '</span><b class="num">' + big(p.whale) + '</b>'
          + (bl[p.id] ? '<span class="crFlag b">Bloated</span>' : isW ? '<span class="crW" title="Whale" aria-label="Whale">◆</span>' : '<span></span>') + '</div>'; }).join('') + '</div>';
    };
    var bloat = es.bloatedList.slice(0, 6);
    var whales = '<div class="bstatCard"><div class="bstatCardT">Top whales <span class="bstatHint">whale score = the 10 skill boards added up, divided by 10</span></div><div class="crWls">'
      + wl(E.m, es, 'e', 'K' + esc(SC2.kid)) + wl(O ? O.m : null, os, 'o', 'K1057') + '</div>'
      + (bloat.length ? '<div class="crBloat"><div class="sc2K">THEIR BLOATED WHALES</div>' + bloat.map(function(p){ return '<span class="crBl"><b>' + esc(p.n) + '</b> ' + esc(p.t) + ' · troops ' + big(p.troop) + ' · score ' + big(p.whale) + '</span>'; }).join('') + '</div>' : '') + '</div>';
    var P = [['Troops', 'troop_power'], ['Hero total', 'hero_total'], ['Hero equip', 'hero_equip'], ['Research', 'research_power'], ['Buildings', 'building_power'], ['Masters', 'master_power'], ['Pets', 'pet_power'],
      ['Gov. gear', 'governor_gear_power'], ['Gov. charm', 'governor_charm_power'], ['Island', 'island_prosperity'], ['Migrant', 'migrant_score']];
    var eo = E.ov, oo = (O && O.ov) || {}, max = 1;
    P.forEach(function(p){ max = Math.max(max, num(eo[p[1]]), num(oo[p[1]])); });
    var parts = '<div class="bstatCard"><div class="bstatCardT">Where their power sits <span class="bstatHint">kingdom totals · enemy / ours</span></div>'
      + P.filter(function(p){ return num(eo[p[1]]) || num(oo[p[1]]); }).map(function(p){ var e = num(eo[p[1]]), w = num(oo[p[1]]);
        return '<div class="sc2Part"><span>' + p[0] + '</span><div><i class="e" style="width:' + (e / max * 100).toFixed(1) + '%"></i><i class="o" style="width:' + (w / max * 100).toFixed(1) + '%"></i></div><b><em class="e">' + big(e) + '</em> / <em class="o">' + big(w) + '</em></b></div>'; }).join('') + '</div>';
    var K = [['TOTAL POWER', sc2F(eo.power), sc2F(oo.power)], ['POWER GAIN 7D', sc2F(eo.power_gain_7d, '+'), sc2F(oo.power_gain_7d, '+')], ['KILLS', sc2F(eo.kills), sc2F(oo.kills)],
      ['TC PUSHERS 7D', eo.tc_pushers_7d || '-', oo.tc_pushers_7d || '-'], ['ACTIVE 30D', eo.active_30d || '-', oo.active_30d || '-'], ['HEALTH', eo.health || '-', oo.health || '-']];
    var pulse = '<div class="bstatCard"><div class="bstatCardT">Kingdom pulse <span class="bstatHint">enemy / ours</span></div><div class="sc2Pulse">'
      + K.map(function(k){ return '<div><div class="sc2K">' + k[0] + '</div><b class="e">' + esc(k[1]) + '</b> <b class="o sm">/ ' + esc(k[2]) + '</b></div>'; }).join('') + '</div></div>';
    return g + whales + '<div class="sc2Two">' + parts + pulse + '</div>';
  }
  function scAllies(){
    var allies = sc2Allies(SC2.data), max = allies.length ? allies[0].power : 1, m = model(SC2.data), line = lineVal(), st = stats(m, line), bl = {};
    if(!allies.length) return '<div class="bstatCard"><div class="lkEmpty">No alliance board in this scout.</div></div>';
    st.bloatedList.forEach(function(p){ bl[p.id] = 1; });
    var roster = function(tag, r){
      var mem = r.members || [], lim = SCX.rosterAll[tag] ? mem.length : Math.min(10, mem.length);
      return '<div class="sc2Roster crRoster"><div class="sc2K">ROSTER · ' + (SCX.rosterAll[tag] ? 'ALL ' : 'TOP ' + lim + ' OF ') + (r.count || mem.length) + ' · LOADED ' + sc2Time(r.at) + '</div>'
        + '<div class="sc2RosterRow crRR crRH"><span>Player</span><span class="num">Power</span><span class="num">Mystic Trial</span><span class="num">Whale score</span><i>Rank</i></div>'
        + mem.slice(0, lim).map(function(x){
          var p = m.map[String(x.id)] || m.byName[String(x.name || '').toLowerCase()] || {}, w = num(p.whale), isW = line > 0 && w >= line;
          return '<div class="sc2RosterRow crRR"><span class="crPl"><span class="crRAv">' + esc(String(x.name || '?').charAt(0).toUpperCase()) + (safeImg(x.avatar) ? imgTag(x.avatar, 'crAvImg') : '') + '</span><b>' + esc(x.name) + '</b>' + tcChip(x.tc || p.tc) + (isW ? '<span class="crFlag w">Whale</span>' : bl[p.id] ? '<span class="crFlag b">Bloated</span>' : '') + '</span>'
            + '<span class="num">' + big(x.power) + '</span><span class="num">' + (p.mt != null ? big(p.mt) : '-') + '</span><span class="num">' + (w ? big(w) : '-') + '</span><i>' + esc(x.igRank || '') + '</i></div>';
        }).join('')
        + (mem.length > 10 ? '<button class="bstatBtnGhost" data-sc2x="rall" data-tag="' + esc(tag) + '" style="margin-top:8px">' + (SCX.rosterAll[tag] ? 'Top 10 only' : 'Show all ' + mem.length) + '</button>' : '')
        + '<div class="sc2Sub" style="margin-top:6px">Mystic Trial and whale score come from the top-100 boards. A dash means the player is not on that board.</div></div>';
    };
    return '<div class="bstatCard"><div class="bstatCardT">Alliance blocs <span class="bstatHint">alliance power board · open one to load its roster (+1 call, kept 6 h)</span></div>'
      + allies.map(function(a, i){ var open = SC2.open === a.tag, r = SC2.allies[a.tag];
        var inner = !open ? '' : !r ? '<div class="sc2Roster"><div class="sc2Sub">Loading roster...</div></div>' : r.error ? '<div class="sc2Roster"><div class="sc2Sub">Roster unavailable: ' + esc(sc2Err(r.error)) + '</div></div>' : roster(a.tag, r);
        return '<button class="sc2Ally' + (open ? ' on' : '') + '" data-sc="ally" data-tag="' + esc(a.tag) + '" aria-expanded="' + open + '"><span class="r">' + (i + 1) + '</span><span class="t">' + esc(a.tag) + '</span>'
          + '<span class="mxScoreBar' + (i ? ' dim' : '') + '"><i style="width:' + (a.power / max * 100).toFixed(1) + '%"></i></span><b>' + big(a.power) + '</b><span>' + (a.members || '-') + ' mem</span><span class="rl">' + a.rally + (a.rally === 1 ? ' whale' : ' whales') + '</span><span>' + (open ? '-' : '+') + '</span></button>' + inner; }).join('')
      + '<div class="sc2Sub" style="margin-top:8px">Whales = whale score at or above the line (' + (line ? big(line) : '-') + ').</div></div>';
  }
  var COLS = [['whale', 'Whale score', 'whale'], ['power', 'Power', 'personal_power'], ['building', 'Building', 'building_power'], ['research', 'Research', 'research_power'],
    ['heroEquip', 'Hero equip', 'hero_equip'], ['heroBase', 'Hero w/o equip', 'hero_no_equip'], ['gear', 'Gov gear', 'gov_gear'], ['charm', 'Gov charm', 'gov_charm'],
    ['pet', 'Pets', 'pet_power'], ['island', 'Island', 'island_prosperity'], ['master', 'Masters', 'master_power'], ['migrant', 'Migrant', 'migrant_score'], ['troop', 'Troops', 'troop_power'], ['mt', 'Mystic Trial', 'mystic_trial']];
  function sortCol(){ for(var i = 0; i < COLS.length; i++) if(COLS[i][2] === SC2.board || COLS[i][0] === SC2.board) return COLS[i]; return COLS[0]; }
  function scTable(E, O){
    var me = E.m, mo = O ? O.m : null, side = SCX.side, both = side === 'both', rows = [];
    if(side !== 'o') me.list.forEach(function(p){ rows.push({ p: p, s: 'e' }); });
    if(side !== 'e' && mo) mo.list.forEach(function(p){ rows.push({ p: p, s: 'o' }); });
    var col = sortCol(), k = col[0];
    rows.sort(function(a, b){ return num(b.p[k]) - num(a.p[k]) || num(b.p.power) - num(a.p.power); });
    var cols = COLS.filter(function(c){ return c[0] === 'whale' || c[0] === 'power' || rows.some(function(r){ return r.p[c[0]] != null; }); });
    var useW = me.parts && mo && mo.parts, ourTop = mo ? (useW ? (mo.list[0] ? mo.list[0].whale : 0) : num(O.top)) : 0;
    var line = lineVal(), es = E.st, os = O ? O.st : null, bl = {};
    es.bloatedList.forEach(function(p){ bl['e:' + p.id] = 1; }); if(os) os.bloatedList.forEach(function(p){ bl['o:' + p.id] = 1; });
    var lim = SC2.all ? rows.length : Math.min(25, rows.length), sel = SC2.sel;
    var seg = '<div class="rvSeg crSide" role="group" aria-label="Which kingdom"><button class="btn' + (side === 'e' ? ' on' : '') + '" data-sc2x="side" data-s="e" aria-pressed="' + (side === 'e') + '">K' + esc(SC2.kid) + '</button>'
      + '<button class="btn' + (side === 'o' ? ' on' : '') + '" data-sc2x="side" data-s="o" aria-pressed="' + (side === 'o') + '"' + (mo ? '' : ' disabled') + '>K1057</button>'
      + '<button class="btn' + (both ? ' on' : '') + '" data-sc2x="side" data-s="both" aria-pressed="' + both + '"' + (mo ? '' : ' disabled') + '>Both</button></div>';
    var th = cols.map(function(c){ var on = c === col; return '<th class="num"><button class="crTh' + (on ? ' on' : '') + '" data-sc="board" data-b="' + c[2] + '" aria-sort="' + (on ? 'descending' : 'none') + '">' + esc(c[1]) + '</button></th>'; }).join('');
    var tr = rows.slice(0, lim).map(function(r, i){
      var p = r.p, id = r.s === 'e' ? String(p.g || p.n) : 'o:' + String(p.g || p.n), on = String(sel) === id, isW = line > 0 && p.whale >= line && (r.s === 'e' ? me.parts : mo && mo.parts);
      var base = useW ? p.whale : num(p.power), ratio = ourTop && base ? base / ourTop : 0;
      var flag = isW ? '<span class="crW" title="Whale: score at or above the line" aria-label="Whale">◆</span>' : bl[r.s + ':' + p.id] ? '<span class="crFlag b">Bloated</span>' : '';
      var row = '<tr class="sc2Tr ' + r.s + (on ? ' on' : '') + '" data-sc="player" data-id="' + esc(id) + '" tabindex="0" aria-expanded="' + on + '"><td class="mono">' + (i + 1) + '</td><td class="crPl"><b>' + esc(p.n) + '</b>' + tcChip(p.tc) + flag + '</td>'
        + '<td class="t">' + esc(p.t) + (both ? ' <span class="crSideTag ' + r.s + '">' + (r.s === 'e' ? 'K' + esc(SC2.kid) : '1057') + '</span>' : '') + '</td>'
        + cols.map(function(c){ var v = p[c[0]]; return '<td class="num' + (c === col ? ' g' : '') + '">' + (v == null || (c[0] === 'whale' && !v) ? '-' : (c[0] === 'whale' && p.cover < (r.s === 'e' ? me.parts : mo.parts) ? '≥' : '') + big(v)) + '</td>'; }).join('')
        + '<td class="num">' + (ratio ? '<span class="sc2Ratio ' + (ratio >= 1 ? 'hi' : 'lo') + '">' + ratio.toFixed(ratio >= 1 ? 1 : 2) + 'x</span>' : '-') + '</td></tr>';
      return row + (on ? '<tr class="crDet"><td colspan="' + (cols.length + 4) + '">' + playerDetail(p, r.s, line) + '</td></tr>' : '');
    }).join('');
    var note = !me.parts ? '<div class="crNote">This scout has none of the 10 whale boards. Showing what it has.</div>' : '';
    return '<div class="bstatCard"><div class="crPlHead"><div><div class="bstatCardT" style="margin:0">Players <span class="bstatHint">every top-100 board, one row per player · tap a column to sort</span></div></div>' + seg + '</div>' + note
      + '<div class="sc2TblWrap crPlWrap"><table class="sc2Tbl crPlTbl"><thead><tr><th>#</th><th>PLAYER</th><th>ALLY</th>' + th + '<th class="num">VS OUR #1</th></tr></thead><tbody>' + tr + '</tbody></table></div>'
      + (rows.length > 25 ? '<button class="bstatBtnGhost" data-sc="all" style="margin-top:10px">' + (SC2.all ? 'Top 25 only' : 'Show all ' + rows.length) + '</button>' : '')
      + '<div class="sc2Sub" style="margin-top:8px">Whale score = (Building + Research + Hero equip + Hero w/o equip + Gov gear + Gov charm + Pets + Island + Masters + Migrant) / 10. A dash means the player is not in the top 100 of that board, and ≥ means the whale score is a minimum for that reason.</div></div>';
  }
  // ════════ ENEMY SCOUT: Players, rank against rank ════════
  // Their #1 against our #1 on one board at a time. Tap a rank to put the two players side by side;
  // either side can be swapped for any other player. The old wide table stays under All boards.
  var MET = [['whale', 'Whale score'], ['power', 'Power'], ['troop', 'Troops'], ['mt', 'Mystic Trial'], ['heroEquip', 'Hero equip'], ['heroBase', 'Hero w/o equip'],
    ['research', 'Research'], ['gear', 'Gov gear'], ['charm', 'Gov charm'], ['pet', 'Pets'], ['master', 'Masters'], ['building', 'Building'], ['migrant', 'Migrant'],
    ['island', 'Island'], ['tc', 'Town Center']];
  var QUICK = ['whale', 'power', 'troop', 'mt'], RANGES = [10, 25, 50, 'all'];
  if(!SCX.met) SCX.met = 'whale';
  if(!SCX.n) SCX.n = 25;
  if(!SCX.mode) SCX.mode = 'ladder';
  function metLabel(k){ for(var i = 0; i < MET.length; i++) if(MET[i][0] === k) return MET[i][1]; return k; }
  function metVal(p, k){ return p ? (k === 'whale' ? num(p.whale) : num(p[k])) : 0; }
  function hasMet(m, k){ return !!(m && (k === 'whale' ? m.parts : m.found[k])); }
  function ranked(m, k){
    if(!hasMet(m, k)) return [];
    return m.list.filter(function(p){ return k === 'whale' ? p.whale > 0 : p[k] != null; })
      .sort(function(a, b){ return metVal(b, k) - metVal(a, k) || num(b.power) - num(a.power); });
  }
  function partial(m, p){ return !!(m && p && m.parts && p.cover < m.parts); }
  function fmtV(m, p, k){
    if(!p || (k !== 'whale' && p[k] == null)) return '-';
    if(k === 'tc') return esc(p.tc);
    return (k === 'whale' && partial(m, p) ? '≥' : '') + big(metVal(p, k));
  }
  function lead(e, o, k){
    if(!e && !o) return { c: 'n', t: '' };
    if(!o) return { c: 'e', t: 'only them' };
    if(!e) return { c: 'o', t: 'only us' };
    var hi = Math.max(e, o), lo = Math.min(e, o), c = e > o ? 'e' : 'o';
    if(k === 'tc') return hi === lo ? { c: 'n', t: 'even' } : { c: c, t: '+' + (hi - lo) };
    var r = hi / lo;
    if(r < 1.005) return { c: 'n', t: 'even' };
    return { c: c, t: r >= 2 ? r.toFixed(1) + 'x' : '+' + Math.round((r - 1) * 100) + '%' };
  }
  function avgOf(list, k, n){ var s = list.slice(0, n), t = 0; s.forEach(function(p){ t += metVal(p, k); }); return s.length ? t / s.length : 0; }
  function flagsOf(p, st, line){
    if(!p || !st) return '';
    if(line > 0 && p.whale >= line) return ' <span class="crW" title="Whale: score at or above the line" aria-label="Whale">◆</span>';
    for(var i = 0; i < st.bloatedList.length; i++) if(st.bloatedList[i].id === p.id) return ' <span class="crFlag b">Bloated</span>';
    return '';
  }
  function ladSide(p, s, w, win, m, k, st, line){
    if(!p) return '<span class="crLdS ' + s + ' none"><span class="crLdN"><b>-</b><small>nobody at this rank</small></span></span>';
    var name = '<span class="crLdN"><b>' + esc(p.n) + flagsOf(p, st, line) + '</b><small>' + esc(p.t || '-') + (p.tc ? ' · TC ' + esc(p.tc) : '') + '</small></span>';
    var val = '<span class="crLdV"><b>' + fmtV(m, p, k) + '</b><span class="crLdB"><i style="width:' + w.toFixed(1) + '%"></i></span></span>';
    return '<span class="crLdS ' + s + (win ? ' win' : '') + '">' + (s === 'e' ? name + val : val + name) + '</span>';
  }
  function modeBar(){
    var b = function(v, l){ var on = SCX.mode === v; return '<button class="btn' + (on ? ' on' : '') + '" data-sc2x="pmode" data-m="' + v + '" aria-pressed="' + on + '">' + l + '</button>'; };
    return '<div class="rvSeg crMode" role="group" aria-label="Players view">' + b('ladder', 'Rank vs rank') + b('table', 'All boards') + '</div>';
  }
  function metBar(E, O){
    var k = SCX.met;
    var chips = QUICK.map(function(x){ var on = k === x; return '<button class="crChip' + (on ? ' on' : '') + '" data-sc2x="met" data-k="' + x + '" aria-pressed="' + on + '">' + esc(metLabel(x)) + '</button>'; }).join('');
    var opts = MET.filter(function(x){ return hasMet(E.m, x[0]) || hasMet(O.m, x[0]); })
      .map(function(x){ return '<option value="' + x[0] + '"' + (x[0] === k ? ' selected' : '') + '>' + esc(x[1]) + '</option>'; }).join('');
    var rng = RANGES.map(function(n){ var on = SCX.n === n; return '<button class="btn' + (on ? ' on' : '') + '" data-sc2x="rng" data-n="' + n + '" aria-pressed="' + on + '">' + (n === 'all' ? 'All' : 'Top ' + n) + '</button>'; }).join('');
    return '<div class="crMetBar"><div class="crMet" role="group" aria-label="Compare on">' + chips
      + '<label class="crMetSel"><span>Board</span><select data-crsel="met" aria-label="Board to compare on">' + opts + '</select></label></div>'
      + '<div class="rvSeg crRng" role="group" aria-label="How many ranks">' + rng + '</div></div>';
  }
  function scLadder(E, O){
    var k = SCX.met, me = E.m, mo = O.m, L = ranked(me, k), R = ranked(mo, k), all = Math.max(L.length, R.length);
    var n = SCX.n === 'all' ? all : Math.min(SCX.n, all), max = 1, i, line = lineVal();
    for(i = 0; i < n; i++) max = Math.max(max, metVal(L[i], k), metVal(R[i], k));
    var they = 0, we = 0, cells = '', rows = '', d = SCX.duel;
    for(i = 0; i < n; i++){
      var a = L[i], b = R[i], av = metVal(a, k), bv = metVal(b, k), ld = lead(av, bv, k), open = d && d.r === i;
      if(ld.c === 'e') they++; else if(ld.c === 'o') we++;
      cells += '<i class="' + ld.c + '" title="#' + (i + 1) + ' ' + esc(ld.t) + '"></i>';
      rows += '<button class="crLd' + (open ? ' on' : '') + '" data-sc2x="duel" data-r="' + i + '" aria-expanded="' + !!open + '" aria-label="Rank ' + (i + 1) + ', compare these two players">'
        + ladSide(a, 'e', av / max * 100, ld.c === 'e', me, k, E.st, line)
        + '<span class="crLdM"><span class="crLdR">' + (i + 1) + '</span><em class="' + ld.c + '">' + esc(ld.t) + '</em></span>'
        + ladSide(b, 'o', bv / max * 100, ld.c === 'o', mo, k, O.st, line) + '</button>'
        + (open ? duelHTML(E, O) : '');
    }
    var miss = [];
    if(!hasMet(me, k)) miss.push('K' + esc(SC2.kid)); if(!hasMet(mo, k)) miss.push('K1057');
    var note = miss.length ? '<div class="crNote">' + miss.join(' and ') + ' sent no ' + esc(metLabel(k)) + ' board, so that side is empty.</div>' : '';
    var a10 = [avgOf(L, k, 10), avgOf(R, k, 10)], aN = [avgOf(L, k, n), avgOf(R, k, n)];
    var avgLine = function(lbl, v){ var l = lead(v[0], v[1], k); return '<div class="crLdAvg"><span>' + lbl + '</span><b class="e">' + (k === 'tc' ? v[0].toFixed(1) : big(v[0])) + '</b><i>vs</i><b class="o">' + (k === 'tc' ? v[1].toFixed(1) : big(v[1])) + '</b>'
      + (l.t ? '<em class="' + l.c + '">' + (l.c === 'e' ? 'they ' : l.c === 'o' ? 'we ' : '') + esc(l.t) + '</em>' : '') + '</div>'; };
    var sum = !n ? '' : '<div class="crLdSum"><div><div class="crLdTally"><b class="e">They lead ' + they + '</b> of ' + n + ' ranks · <b class="o">we lead ' + we + '</b>' + (n - they - we ? ' · ' + (n - they - we) + ' even' : '') + '</div>'
      + '<div class="crStrip" aria-hidden="true">' + cells + '</div></div><div class="crLdAvgs">' + avgLine('Top 10 average', a10) + (n > 10 ? avgLine('Top ' + n + ' average', aN) : '') + '</div></div>';
    var head = '<div class="crLdHead"><span class="e">K' + esc(SC2.kid) + '</span><span>#</span><span class="o">K1057</span></div>';
    return sum + note + (n ? head + '<div class="crLdList">' + rows + '</div>' : '<div class="rvEmpty">Nobody on this board yet.</div>')
      + (k === 'whale' ? '<div class="sc2Sub" style="margin-top:8px">≥ means the player is missing from at least one top-100 board, so the real whale score is higher.</div>' : '');
  }
  function pickP(m, id){ return id && m ? m.map[id] || null : null; }
  function pickSel(m, id, s, label){
    var list = m ? m.list.slice(0, 150) : [], seen = false;
    var o = list.map(function(p, i){ if(p.id === id) seen = true; return '<option value="' + esc(p.id) + '"' + (p.id === id ? ' selected' : '') + '>' + (i + 1) + '. ' + esc(p.n) + (p.t ? ' [' + esc(p.t) + ']' : '') + '</option>'; }).join('');
    if(id && !seen && m && m.map[id]) o = '<option value="' + esc(id) + '" selected>' + esc(m.map[id].n) + '</option>' + o;
    if(!id) o = '<option value="" selected>Pick a player</option>' + o;
    return '<select class="crDSel" data-crsel="' + s + '" aria-label="' + label + '">' + o + '</select>';
  }
  function heroCol(p){
    if(!p || !p.g) return '<div class="sc2Sub">No player ID, so heroes cannot be loaded.</div>';
    var c = SC2.cards[p.g];
    if(!c) return '<button class="sc2Load" data-sc="card" data-id="' + esc(p.g) + '">Load heroes and gear · 1 call</button>';
    if(c.busy) return '<div class="sc2Sub">Loading card...</div>';
    if(c.error) return '<div class="sc2Sub">Card unavailable: ' + esc(sc2Err(c.error)) + '</div>';
    return CR.heroesHTML((c.heroes || []).slice(0, 5));
  }
  function duelHTML(E, O){
    var d = SCX.duel, a = pickP(E.m, d.e), b = pickP(O.m, d.o), line = lineVal(), won = 0, lost = 0;
    var rows = MET.filter(function(x){ return (a && (x[0] === 'whale' ? a.whale : a[x[0]] != null)) || (b && (x[0] === 'whale' ? b.whale : b[x[0]] != null)); }).map(function(x){
      var k = x[0], e = metVal(a, k), o = metVal(b, k), ld = lead(e, o, k), m = Math.max(e, o, 1);
      if(ld.c === 'e') won++; else if(ld.c === 'o') lost++;
      return '<div class="crDRow"><div class="l"><b class="' + (ld.c === 'e' ? 'e' : 'n') + '">' + fmtV(E.m, a, k) + '</b><span class="crDB rtl"><i class="' + (ld.c === 'e' ? 'e' : 'n') + '" style="width:' + (e / m * 100).toFixed(1) + '%"></i></span></div>'
        + '<div class="m">' + esc(x[1]) + '<em class="' + ld.c + '">' + esc(ld.t) + '</em></div>'
        + '<div class="l r"><span class="crDB"><i class="' + (ld.c === 'o' ? 'o' : 'n') + '" style="width:' + (o / m * 100).toFixed(1) + '%"></i></span><b class="' + (ld.c === 'o' ? 'o' : 'n') + '">' + fmtV(O.m, b, k) + '</b></div></div>';
    }).join('');
    var cov = function(m, p, who){ return partial(m, p) ? '<div class="sc2Sub">' + who + ' on ' + p.cover + ' of ' + m.parts + ' whale boards, so the whale score is a minimum.</div>' : ''; };
    var top = function(p, s, m, st){ return '<div class="crDName ' + s + '"><b>' + (p ? esc(p.n) + flagsOf(p, st, line) : '-') + '</b><small>' + (p ? '[' + esc(p.t || '-') + ']' + (p.tc ? ' · TC ' + esc(p.tc) : '') + (p.g ? ' · ID ' + esc(p.g) : '') : '') + '</small>'
      + pickSel(m, p ? p.id : '', s === 'e' ? 'de' : 'do', s === 'e' ? 'Swap their player' : 'Swap our player') + '</div>'; };
    return '<div class="crDuel" role="region" aria-label="Player against player">'
      + '<div class="crDuelTop">' + top(a, 'e', E.m, E.st) + '<div class="crVs">VS</div>' + top(b, 'o', O.m, O.st) + '</div>'
      + '<div class="crTally">They lead on <b class="e">' + won + '</b> · we lead on <b class="o">' + lost + '</b></div>' + rows
      + cov(E.m, a, 'Their player is') + cov(O.m, b, 'Our player is')
      + '<div class="crDHeroes"><div><div class="sc2K">THEIR HEROES</div>' + heroCol(a) + '</div><div><div class="sc2K">OUR HEROES</div>' + heroCol(b) + '</div></div>'
      + '<div class="crDuelFoot"><button class="bstatBtnGhost" data-sc2x="duelClose">Close</button></div></div>';
  }
  function scPlayers(E, O){
    if(!O || !O.m) { SCX.mode = 'table'; return scTable(E, O); }
    if(!hasMet(E.m, SCX.met) && !hasMet(O.m, SCX.met)){ var f = MET.filter(function(x){ return hasMet(E.m, x[0]) || hasMet(O.m, x[0]); })[0]; if(f) SCX.met = f[0]; }
    if(SCX.mode === 'table') return '<div class="crModeRow">' + modeBar() + '</div>' + scTable(E, O);
    return '<div class="bstatCard"><div class="crPlHead"><div><div class="bstatCardT" style="margin:0">Players <span class="bstatHint">their #1 against our #1, rank by rank · tap a rank to compare the two</span></div></div>' + modeBar() + '</div>'
      + metBar(E, O) + scLadder(E, O) + '</div>';
  }
  function duelOpen(r){
    var k = SCX.met, L = ranked(model(SC2.data), k), R = ranked(model(SC2.ours), k);
    if(SCX.duel && SCX.duel.r === r) SCX.duel = null;
    else SCX.duel = { r: r, e: L[r] ? L[r].id : '', o: R[r] ? R[r].id : '' };
  }
  function refocus(sel){ var el = document.querySelector('#page-scout ' + sel); if(el) el.focus(); }
  function duelClick(a, b){
    if(a === 'pmode'){ SCX.mode = b.getAttribute('data-m'); sc2Render(); refocus('[data-sc2x=pmode][data-m=' + SCX.mode + ']'); return true; }
    if(a === 'met'){ SCX.met = b.getAttribute('data-k'); SCX.duel = null; sc2Render(); refocus('[data-sc2x=met][data-k=' + SCX.met + ']'); return true; }
    if(a === 'rng'){ var n = b.getAttribute('data-n'); SCX.n = n === 'all' ? 'all' : Number(n); SCX.duel = null; sc2Render(); return true; }
    if(a === 'duel'){ var r = Number(b.getAttribute('data-r')); duelOpen(r); sc2Render(); refocus('[data-sc2x=duel][data-r="' + r + '"]'); return true; }
    if(a === 'duelClose'){ var r0 = SCX.duel ? SCX.duel.r : 0; SCX.duel = null; sc2Render(); refocus('[data-sc2x=duel][data-r="' + r0 + '"]'); return true; }
    return false;
  }
  function duelChange(e){
    var s = e.target && e.target.getAttribute && e.target.getAttribute('data-crsel'); if(!s) return;
    if(s === 'met'){ SCX.met = e.target.value; SCX.duel = null; sc2Render(); refocus('[data-crsel=met]'); return; }
    if(!SCX.duel) return;
    if(s === 'de') SCX.duel.e = e.target.value;
    if(s === 'do') SCX.duel.o = e.target.value;
    sc2Render(); refocus('[data-crsel=' + s + ']');
  }
  CR.duel = { ranked: ranked, lead: lead, click: duelClick, change: duelChange };
  function playerDetail(p, s, line){
    var tot = 0; PARTS.forEach(function(d){ tot += num(p[d[0]]); });
    var bars = PARTS.map(function(d){ var v = p[d[0]]; return '<div class="crPart"><span>' + d[1] + '</span><span class="crPb"><i style="width:' + (tot && v ? (num(v) / tot * 100).toFixed(1) : 0) + '%"></i></span><b>' + (v == null ? '-' : big(v)) + '</b></div>'; }).join('');
    var c = p.g && SC2.cards[p.g], heroes = '';
    if(p.g){
      if(!c) heroes = '<button class="sc2Load" data-sc="card" data-id="' + esc(p.g) + '">Load heroes and gear · 1 call</button>';
      else if(c.busy) heroes = '<div class="sc2Sub">Loading card...</div>';
      else if(c.error) heroes = '<div class="sc2Sub">Card unavailable: ' + esc(sc2Err(c.error)) + '</div>';
      else heroes = CR.heroesHTML((c.heroes || []).slice(0, 5)) + '<div class="sc2Sub" style="margin-top:8px">' + (c.base && c.base.tc ? 'Town Center ' + esc(c.base.tc) + ' · ' : '') + 'Loaded ' + sc2Time(c.at) + ' · kept 2 h</div>';
    }
    return '<div class="sc2Card crDetIn"><div class="crDetL"><div class="sc2K">' + (s === 'e' ? 'K' + esc(SC2.kid) : 'K1057') + ' · PLAYER CARD</div><div class="lkDName">' + esc(p.n) + '</div>'
      + '<div class="lkDSub">[' + esc(p.t || '-') + ']' + (p.g ? ' · ID ' + esc(p.g) : '') + ' · on ' + p.cover + ' of 10 whale boards</div>'
      + '<div class="crWs"><b>' + (p.whale ? big(p.whale) : '-') + '</b><span>whale score' + (line ? (p.whale >= line ? ', above the line' : ', under the line (' + big(line) + ')') : '') + '</span></div>' + bars + '</div>'
      + '<div class="crDetR">' + heroes + '</div></div>';
  }
  function scH2H(E, O){
    if(!O) return '<div class="bstatCard"><div class="lkEmpty">Our own kingdom has no synced data yet. Run Admin, Sync now, then scout again.</div></div>';
    var eo = E.ov, oo = O.ov, es = E.st, os = O.st;
    var ovv = function(ov, key){ var f = OV[key] || [], v = 0; f.forEach(function(x){ if(!v) v = num(ov[x]); }); if(!v && key === 'heroBase' && num(ov.hero_total) && num(ov.hero_equip)) v = num(ov.hero_total) - num(ov.hero_equip); return v; };
    var H = [['TOTAL POWER', E.power, O.power, 1], ['WHALES', es.whales, os.whales, 0], ['WHALES TOP 20 AVG', es.avg20, os.avg20, 1], ['BLOATED WHALES', es.bloated, os.bloated, 0, 1],
      ['#1 WHALE SCORE', es.top && E.m.parts ? es.top.whale : 0, os.top && O.m.parts ? os.top.whale : 0, 1]];
    PARTS.forEach(function(d){ H.push([d[1].toUpperCase(), ovv(eo, d[0]), ovv(oo, d[0]), 1]); });
    H.push(['TROOPS', eo.troop_power, oo.troop_power, 1], ['ACTIVE 7D', E.active, O.active, 0]);
    H = H.filter(function(r, i){ return i < 4 || num(r[1]) || num(r[2]); });
    var won = 0, lost = 0;
    var rows = H.map(function(r){
      var e = num(r[1]), o = num(r[2]), m = Math.max(e, o, 1), ew = r[4] ? e < o : e > o, ow = r[4] ? o < e : o > e, f = function(v){ return r[3] ? big(v) : String(v); };
      if(ew) won++; if(ow) lost++;
      return '<div class="sc2H2H"><div class="l"><b class="' + (ew ? 'e' : 'n') + '">' + f(e) + '</b><span class="bar rtl"><i class="' + (ew ? 'e' : 'n') + '" style="width:' + (e / m * 100).toFixed(1) + '%"></i></span></div><div class="m">' + r[0] + (r[4] ? '<small>fewer is better</small>' : '') + '</div>'
        + '<div class="l"><span class="bar"><i class="' + (ow ? 'o' : 'n') + '" style="width:' + (o / m * 100).toFixed(1) + '%"></i></span><b class="' + (ow ? 'o' : 'n') + '">' + f(o) + '</b></div></div>';
    }).join('');
    return '<div class="bstatCard"><div class="sc2H2HTop"><div><b class="e">K' + esc(SC2.kid) + ' ' + esc(eo.name || '') + '</b><div class="sc2Sub">scouted ' + sc2Time(SC2.data.at) + '</div></div><div class="sc2Vs">VS</div>'
      + '<div class="r"><b class="o">K1057 ' + esc(oo.name || '') + '</b><div class="sc2Sub">nightly copy · ' + sc2Time(SC2.ours.at) + '</div></div></div>'
      + '<div class="crTally">They lead on <b class="e">' + won + '</b> of ' + H.length + ' · we lead on <b class="o">' + lost + '</b></div>' + rows
      + '<div class="sc2Sub" style="margin-top:8px">Whale numbers come from the top-100 boards of each side; the 10 skill rows are whole-kingdom totals.</div></div>';
  }
  function parseBig(s){
    s = String(s || '').trim().toUpperCase().split(',').join('').split(' ').join('');
    var mul = 1, last = s.charAt(s.length - 1);
    if(last === 'B'){ mul = 1e9; s = s.slice(0, -1); } else if(last === 'M'){ mul = 1e6; s = s.slice(0, -1); } else if(last === 'K'){ mul = 1e3; s = s.slice(0, -1); }
    var n = Number(s); return isFinite(n) && n > 0 ? n * mul : 0;
  }
  function onScoutCapture(e){
    var r = e.target.closest && e.target.closest('.sc2Tr');
    if(r && !e.target.closest('button') && String(SC2.sel) === r.getAttribute('data-id')){ e.stopPropagation(); SC2.sel = null; sc2Render(); }
  }
  function onScoutClick(e){
    var b = e.target.closest && e.target.closest('[data-sc2x]'); if(!b) return;
    var a = b.getAttribute('data-sc2x');
    if(duelClick(a, b)) return;
    if(a === 'side'){ SCX.side = b.getAttribute('data-s'); SC2.sel = null; return sc2Render(); }
    if(a === 'rall'){ var t = b.getAttribute('data-tag'); SCX.rosterAll[t] = !SCX.rosterAll[t]; return sc2Render(); }
    if(a === 'lineEdit'){ SCX.editLine = true; sc2Render(); var i = $('crLineIn'); if(i) i.focus(); return; }
    if(a === 'lineCancel'){ SCX.editLine = false; return sc2Render(); }
    if(a === 'lineReset' || a === 'lineSave'){
      var v = a === 'lineSave' ? parseBig(($('crLineIn') || {}).value) : 0;
      if(a === 'lineSave' && !v){ if(typeof toast === 'function') toast('Enter a number, for example 45M.'); return; }
      SCX.line = v; SCX.editLine = false;
      try { if(v) localStorage.setItem('ks1057_sc2WhaleLine', String(v)); else localStorage.removeItem('ks1057_sc2WhaleLine'); } catch(err){}
      return sc2Render();
    }
  }

  // ════════ KINGDOM: event history by month, simpler leaderboards ════════
  function evTime(e){
    var id = String(e.id || ''), i = id.indexOf(':');
    if(i >= 0){ var parts = id.slice(i + 1).split('_'), t = Date.parse((parts[1] || parts[0]) + 'T00:00:00Z'); if(!isNaN(t)) return t; }
    var x = num(e.end) || num(e.snapTs) || num(e.begin); return x && x < 1e12 ? x * 1000 : x;
  }
  function monthKey(t){ var d = new Date(t); return d.getUTCFullYear() + '-' + pad(d.getUTCMonth() + 1); }
  function monthName(k){ return k === 'none' ? 'Undated' : MONL[Number(k.slice(5, 7)) - 1] + ' ' + k.slice(0, 4); }
  function ours(t){ return typeof KD_OURS !== 'undefined' && KD_OURS.indexOf(t) >= 0; }
  window.kdEvents = async function(){
    var el = $('kdPane-events'); if(!el) return;
    if(!KD.events){ var d = await kdGet('/mp/events'); if(d.ok) KD.events = d.data; }
    var E = (KD.events && KD.events.events) || [];
    if(!E.length){ el.innerHTML = kdEmpty('No event results yet. They arrive with the nightly sync.'); return; }
    var groups = {}, keys = [];
    E.forEach(function(e, i){ var t = evTime(e), k = t > 864e5 ? monthKey(t) : 'none'; if(!groups[k]){ groups[k] = []; keys.push(k); } groups[k].push({ i: i, t: t }); });
    keys.sort(function(a, b){ return a === 'none' ? 1 : b === 'none' ? -1 : a < b ? 1 : -1; });
    if(KD.evSel == null || !E[KD.evSel]) KD.evSel = 0;
    var selT = evTime(E[KD.evSel]), selK = selT > 864e5 ? monthKey(selT) : 'none';
    if(!CR.kdMonth || !groups[CR.kdMonth]) CR.kdMonth = selK;
    if(selK !== CR.kdMonth){ KD.evSel = groups[CR.kdMonth][0].i; KD.evAlly = null; }
    var ev = E[KD.evSel], tally = {};
    (ev.rows || []).forEach(function(r){ var t = tally[r.t] || (tally[r.t] = { n: 0, best: 999, pts: 0 }); t.n++; t.best = Math.min(t.best, r.r); t.pts += r.s; });
    var tags = Object.keys(tally).sort(function(a, b){ return tally[b].pts - tally[a].pts; });
    if(!KD.evAlly || !tally[KD.evAlly]) KD.evAlly = (typeof verifiedPlayer !== 'undefined' && verifiedPlayer && verifiedPlayer.alliance && tally[verifiedPlayer.alliance]) ? verifiedPlayer.alliance : tags[0];
    var mine = (ev.rows || []).filter(function(r){ return r.t === KD.evAlly; });
    var months = '<div class="crMonths" role="tablist" aria-label="Months">' + keys.map(function(k){ var on = k === CR.kdMonth;
      return '<button class="crMon' + (on ? ' on' : '') + '" role="tab" aria-selected="' + on + '" data-crmon="' + k + '">' + esc(monthName(k)) + '<small>' + groups[k].length + (groups[k].length === 1 ? ' event' : ' events') + '</small></button>'; }).join('') + '</div>';
    var cards = '<div class="crEvs">' + groups[CR.kdMonth].slice().sort(function(a, b){ return b.t - a.t; }).map(function(g){
      var e = E[g.i], on = g.i === KD.evSel, mineN = (e.rows || []).filter(function(r){ return ours(r.t); }).length;
      return '<button class="crEv' + (on ? ' on' : '') + '" data-kdev="' + g.i + '" aria-pressed="' + on + '"><b>' + esc(e.name || e.title) + '</b><small>' + esc(e.title || '') + '</small><span>' + mineN + ' of ours placed · top ' + (e.rows || []).length + '</span></button>';
    }).join('') + '</div>';
    el.innerHTML = months + cards + (ev.note ? '<div class="bstatNote" style="margin:0 0 12px">' + esc(ev.note) + '</div>' : '')
      + '<div class="crEvWrap"><div class="bstatCard"><div class="bstatCardT">Alliances in this event <span class="bstatHint">top ' + (ev.rows || []).length + '</span></div>'
      + tags.map(function(t){ var x = tally[t]; return '<button class="kdAllyRow' + (t === KD.evAlly ? ' on' : '') + '" data-kdally="' + esc(t) + '"><b class="' + (ours(t) ? 'kdOurs' : '') + '">' + esc(t || '-') + '</b><span>' + x.n + ' placed</span><span>best #' + x.best + '</span><span class="kdVal">' + kdNum(x.pts) + '</span></button>'; }).join('')
      + '</div><div class="bstatCard"><div class="bstatCardT">[' + esc(KD.evAlly) + '] members who placed <span class="bstatHint">snapshot ' + (ev.minBefore || '?') + ' min before end</span></div>'
      + mine.map(function(r){ var me = String(r.g) === String(AUTH.pid); return '<div class="kdRow' + (me ? ' me' : '') + '"><span class="mono">' + r.r + '</span><b>' + esc(r.n) + '</b><span></span><span class="mxScoreBar" style="visibility:hidden"></span><span class="kdVal">' + kdNum(r.s) + '</span></div>'; }).join('')
      + '</div></div><p class="rvSmall">Results are kept for about six months, newest first.</p>';
  };
  function onKdEventsClick(e){
    var m = e.target.closest && e.target.closest('[data-crmon]'); if(!m) return;
    CR.kdMonth = m.getAttribute('data-crmon'); KD.evSel = -1; kdEvents();
  }
  window.kdBoards = async function(){
    var el = $('kdPane-boards'); if(!el) return;
    var list = (KD.kingdom && KD.kingdom.boards) || [];
    if(!list.length){ el.innerHTML = kdEmpty('No leaderboards yet. They arrive with the nightly sync.'); return; }
    var cur = list.find(function(b){ return b.key === KD.board; }) || list[0];
    if(!CR.kdKind) CR.kdKind = cur.kind === 'alliance' ? 'alliance' : 'player';
    var inKind = list.filter(function(b){ return (b.kind === 'alliance') === (CR.kdKind === 'alliance'); });
    if(!inKind.length){ CR.kdKind = cur.kind === 'alliance' ? 'alliance' : 'player'; inKind = list.filter(function(b){ return (b.kind === 'alliance') === (CR.kdKind === 'alliance'); }); }
    if(inKind.indexOf(cur) < 0) cur = inKind[0];
    KD.board = cur.key;
    var nP = list.filter(function(b){ return b.kind !== 'alliance'; }).length, nA = list.length - nP;
    el.innerHTML = '<div class="crKdBar"><div class="rvSeg" role="group" aria-label="Board type"><button class="btn' + (CR.kdKind !== 'alliance' ? ' on' : '') + '" data-crkd="kind" data-k="player" aria-pressed="' + (CR.kdKind !== 'alliance') + '">Players <small>' + nP + '</small></button>'
      + '<button class="btn' + (CR.kdKind === 'alliance' ? ' on' : '') + '" data-crkd="kind" data-k="alliance" aria-pressed="' + (CR.kdKind === 'alliance') + '">Alliances <small>' + nA + '</small></button></div>'
      + '<label class="crKdPick"><span class="bs4lbl">Board</span><select id="crKdSel" onchange="crKdPick(this.value)">' + inKind.map(function(b){ return '<option value="' + esc(b.key) + '"' + (b.key === KD.board ? ' selected' : '') + '>' + esc(b.name || b.key) + '</option>'; }).join('') + '</select></label></div>'
      + '<div id="kd' + 'BoardBody">' + kdEmpty('Loading...') + '</div>';   // split so the static id check sees one kdBoardBody (the original renderer is replaced)
    if(!KD.boardData[KD.board]){ var d = await kdGet('/mp/board?key=' + encodeURIComponent(KD.board)); if(d.ok) KD.boardData[KD.board] = d.board; }
    var b = KD.boardData[KD.board], body = $('kdBoardBody'); if(!body) return;
    if(!b){ body.innerHTML = kdEmpty('Board not available.'); return; }
    var rows = b.rows || [], max = rows.length ? rows[0].s : 1, ally = b.kind === 'alliance', lim = CR.kdAll ? rows.length : Math.min(10, rows.length);
    var stand = '';
    if(ally){ var ourA = rows.filter(function(r){ return ours(r.t); }); stand = ourA.length ? ourA.map(function(r){ return '<span class="crStand"><b>#' + r.r + '</b> ' + esc(r.t) + '</span>'; }).join('') : '<span class="rvSubT">None of our alliances is on this board.</span>'; }
    else {
      var by = {}; rows.forEach(function(r){ if(!ours(r.t)) return; var x = by[r.t] || (by[r.t] = { n: 0, best: 999 }); x.n++; x.best = Math.min(x.best, r.r); });
      var meR = rows.find(function(r){ return r.g && String(r.g) === String(AUTH.pid); });
      stand = (meR ? '<span class="crStand me"><b>#' + meR.r + '</b> you</span>' : '') + Object.keys(by).sort(function(a, x){ return by[a].best - by[x].best; }).map(function(t){ return '<span class="crStand"><b>' + by[t].n + '</b> in ' + esc(t) + ', best #' + by[t].best + '</span>'; }).join('')
        || '<span class="rvSubT">None of our players is in this top ' + rows.length + '.</span>';
    }
    body.innerHTML = '<div class="bstatCard crKdCard"><div class="bstatCardT">' + esc(b.name) + ' <span class="bstatHint">top ' + rows.length + (b.at ? ' · captured ' + lkAgo(b.at * 1000) : '') + '</span></div>'
      + '<div class="crStands"><span class="sc2K">WHERE 1057 STANDS</span>' + stand + '</div>'
      + rows.slice(0, lim).map(function(r){ var our = ours(r.t), me = r.g && String(r.g) === String(AUTH.pid);
        return '<div class="kdRow crKr' + (r.r <= 3 ? ' top' : '') + (me ? ' me' : '') + '"><span class="mono">' + r.r + '</span><b class="' + (our ? 'kdOurs' : '') + '">' + esc(ally ? '[' + r.t + '] ' + r.n : r.n) + '</b><span class="lkTag">' + (ally ? (r.m ? r.m + ' mem' : '') : esc(r.t)) + '</span>'
          + '<span class="mxScoreBar ' + (our ? '' : 'dim') + '"><i style="width:' + Math.max(2, r.s / max * 100).toFixed(1) + '%"></i></span><span class="kdVal">' + kdNum(r.s) + '</span></div>'; }).join('')
      + (rows.length > 10 ? '<button class="bstatBtnGhost" data-crkd="all" style="margin-top:10px">' + (CR.kdAll ? 'Top 10 only' : 'Show all ' + rows.length) + '</button>' : '') + '</div>';
  };
  window.crKdPick = function(key){
    var list = (KD.kingdom && KD.kingdom.boards) || [], b = list.find(function(x){ return x.key === key; });
    if(b) CR.kdKind = b.kind === 'alliance' ? 'alliance' : 'player';
    KD.board = key; CR.kdAll = false; kdBoards();
  };
  function onKdBoardsClick(e){
    var b = e.target.closest && e.target.closest('[data-crkd]'); if(!b) return;
    var a = b.getAttribute('data-crkd');
    if(a === 'kind'){ CR.kdKind = b.getAttribute('data-k'); CR.kdAll = false; KD.board = null; return kdBoards(); }
    if(a === 'all'){ CR.kdAll = !CR.kdAll; return kdBoards(); }
  }

  // ════════ LOOKUP: pictures, kingdom total and active players, alliances by power ════════
  if(typeof lkCard === 'function'){
    window.lkCard = async function(pid){
      var el = $('lkCard'); if(!el) return;
      if(!LKC[pid]){ el.innerHTML = kdEmpty('Loading full profile...'); LKC[pid] = await kdGet('/mp/player?id=' + encodeURIComponent(pid)); }
      if(String(LK.sel) !== String(pid)) return;
      var d = LKC[pid];
      el.innerHTML = d.ok ? CR.cardHTML(d.card) : kdEmpty('Full profile unavailable (' + esc(d.error || 'error') + ').');
      if(d.ok && d.card && d.card.base) CR.lkAvatars(d.card.base.avatar);
    };
  }
  // Active = power, kills or TC changed in a sync within 3 days. MightPulse says online / last_login are stale, so they are not used.
  // Profile pictures (MightPulse avatar links) in the Lookup list and detail; letters stay underneath.
  function avImg(el, url){ if(!el || !safeImg(url) || el.querySelector('img')) return; el.classList.add('crHasAv'); el.insertAdjacentHTML('beforeend', imgTag(url, 'crAvImg')); }
  CR.lkAvatars = function(extra){
    if(typeof LK === 'undefined') return;
    var by = {}; LK.players.forEach(function(p){ by[String(p.id)] = p; });
    document.querySelectorAll('#page-lookup [data-pid]').forEach(function(r){ var p = by[r.getAttribute('data-pid')]; if(p) avImg(r.querySelector('.lkAv'), p.avatar); });
    var sel = by[String(LK.sel)], url = (sel && sel.avatar) || extra;
    document.querySelectorAll('#page-lookup .lkAv.big').forEach(function(a){ avImg(a, url); });
  };
  function act3(p){ var t = num(p.movedAt); return t > 0 && Date.now() - t < 3 * DAY; }
  function trackInfo(){
    var tr = num(LK.meta && LK.meta.trackSince);
    return { young: !tr || Date.now() - tr < 3 * DAY, since: tr };
  }
  CR.lkMeta = function(){
    var el = $('lkMeta'); if(!el || typeof LK === 'undefined') return;
    var k = typeof KD !== 'undefined' && KD.kingdom && KD.kingdom.overview;
    if(!k && !CR.lkKdTried && typeof kdGet === 'function'){ CR.lkKdTried = true; kdGet('/mp/kingdom').then(function(d){ if(d && d.ok){ KD.kingdom = d.kingdom; KD.alliances = d.alliances; } CR.lkMeta(); CR.lkChips(); }); }
    var tracked = LK.players.filter(function(p){ return !p.left; }), act = tracked.filter(act3).length, T = trackInfo();
    el.innerHTML = '<span class="crMeta"><b>' + (k && k.player_count ? num(k.player_count).toLocaleString('en-US') : '-') + '</b> players in the kingdom</span>'
      + '<span class="crMeta"><b>' + act + '</b> active in the last 3 days</span>'
      + '<span class="crMetaS">' + tracked.length + ' players tracked in our synced alliances' + (T.young ? ', activity counted since ' + (T.since ? dShort(T.since) : 'the next sync') : '') + ' · synced ' + esc(ago(LK.meta.syncedAt)) + '</span>';
  };
  CR.lkChips = function(){
    var chips = $('lkChips'); if(!chips || typeof LK === 'undefined') return;
    var T = trackInfo(), by = {}, synced = (LK.meta && LK.meta.alliances) || [];
    LK.players.forEach(function(p){ if(!p.tag || p.left) return; var a = by[p.tag] || (by[p.tag] = { tag: p.tag, power: 0, n: 0, act: 0 }); a.power += num(p.power); a.n++; if(act3(p)) a.act++; });
    var syncedA = (typeof KD !== 'undefined' && KD.alliances && KD.alliances.alliances) || [];
    syncedA.forEach(function(x){ if(by[x.tag] && num(x.power)) by[x.tag].power = num(x.power); });   // alliance power from MightPulse when we have it
    var all = Object.keys(by).map(function(k){ return by[k]; });
    var show = all.filter(function(a){ return T.young ? (!synced.length || synced.indexOf(a.tag) >= 0) : a.act > 0; }).sort(function(a, b){ return b.power - a.power; });
    var hidden = all.length - show.length;
    chips.innerHTML = ['All'].concat(show.map(function(a){ return a.tag; })).map(function(t){
      var a = by[t];
      return '<button class="lkChip' + (t === LK.ally ? ' on' : '') + '" data-ally="' + esc(t) + '"' + (a ? ' title="' + esc(big(a.power)) + ' power, ' + a.act + ' of ' + a.n + ' active in 3 days"' : '') + '>' + esc(t) + '</button>';
    }).join('') + (hidden ? '<span class="crHid">' + hidden + (hidden === 1 ? ' inactive alliance hidden' : ' inactive alliances hidden') + '</span>' : '');
  };

  // ════════ install ════════
  after('showPageDirect', function(p){ if(p === 'profile') CR.prOpen(); if(p === 'home') crNavMe(); });
  after('lg2Apply', function(){ setTimeout(crNavMe, 0); });
  after('renderBattleStrategy', function(){ CR.teams(); CR.launchHint(); });
  after('bsRenderTeamButtons', function(){ CR.launchHint(); });
  after('msRenderManageBoardTabs', CR.manageTabs);
  after('msOpenManage', function(){ CR.msAdmOpen(CR.msAdm); });
  after('lkRender', function(){ CR.lkMeta(); CR.lkChips(); CR.lkAvatars(); });
  after('lkDetail', function(){ CR.lkAvatars(); });
  // Admin open/close settings travel with the shared state (admin-only key, like msBoardDeadlines).
  if(typeof syncSerialize === 'function'){
    var ser0 = syncSerialize;
    syncSerialize = function(){ var s = ser0.apply(this, arguments); try { var o = JSON.parse(s); o.msBoardOpen = (typeof MS !== 'undefined' && MS.boardOpen) || {}; return JSON.stringify(o); } catch(e){ return s; } };
  }
  if(typeof syncApplyRemote === 'function'){
    var app0 = syncApplyRemote;
    syncApplyRemote = function(data){
      if(data && typeof MS !== 'undefined') MS.boardOpen = data.msBoardOpen || {};
      var r = app0.apply(this, arguments);
      try { if(pageOn('minister')){ if(typeof msRenderScheduleStrip === 'function') msRenderScheduleStrip(); CR.msAdmRender(); } if(pageOn('profile')) prRender(); } catch(e){}
      return r;
    };
  }
  function init(){
    crNavMe();
    document.addEventListener('click', onTeamsClick);
    var sp = $('page-scout'); if(sp && !sp._cr){ sp._cr = true; sp.addEventListener('click', onScoutCapture, true); sp.addEventListener('click', onScoutClick); sp.addEventListener('change', duelChange); }
    var kb = $('kdPane-boards'); if(kb && !kb._cr){ kb._cr = true; kb.addEventListener('click', onKdBoardsClick); }
    var ke = $('kdPane-events'); if(ke && !ke._cr){ ke._cr = true; ke.addEventListener('click', onKdEventsClick); }
    var mt = $('msManageBoardTabs');
    if(mt && !mt._cr){ mt._cr = true; mt.addEventListener('click', function(e){ var t = e.target.closest('.rvUTab'); if(t && !t.classList.contains('crAdmTab') && CR.msAdm) CR.msAdmOpen(false); }, true); }
    document.addEventListener('keydown', function(e){
      var t = e.target; if(!(e.key === 'Enter' || e.key === ' ') || !t || !t.classList) return;
      if(t.classList.contains('crBpick') || t.classList.contains('sc2Tr')){ e.preventDefault(); t.click(); }
    });
    CR.teams();
  }
  if(document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
</script>
<script id="rvJS">
(function(){
  'use strict';
  var RM = !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
  var RV = { px: null, py: null, scoutSeen: null, msLast: 0, homeAt: 0, kdLoading: false, evLoading: false, adm: null, admAt: 0 };
  function $(id){ return document.getElementById(id); }
  function esc(s){ return typeof lg2Esc === 'function' ? lg2Esc(s) : String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function pad(n){ return String(n).padStart(2, '0'); }
  function nowMs(){ return typeof nowSync === 'function' ? nowSync() : Date.now(); }
  function after(name, hook){
    var orig = window[name]; if(typeof orig !== 'function' || orig._rv) return;
    var w = function(){ var r = orig.apply(this, arguments); try{ hook.apply(this, arguments); }catch(e){} return r; };
    w._rv = true; w._mx = orig._mx; window[name] = w;
  }
  function around(name, fn){
    var orig = window[name]; if(typeof orig !== 'function' || orig._rv) return;
    var w = function(){ var self = this, args = arguments; return fn(function(){ return orig.apply(self, args); }, args); };
    w._rv = true; w._mx = orig._mx; window[name] = w;
  }
  function pageOn(p){ var el = $('page-' + p); return !!(el && el.classList.contains('active')); }
  function rnd(i, n){ var x = Math.sin(i * 12.9898 + n * 78.233) * 43758.5453; return x - Math.floor(x); }

  // ── widget percent by level (18500 raw = 15% at level 10) ──
  var WIDGET_PCT = { 1: 0, 2: 5, 3: 5, 4: 7.5, 5: 7.5, 6: 10, 7: 10, 8: 12.5, 9: 12.5, 10: 15 };
  window.rvWidgetPct = function(level, raw){
    var p = WIDGET_PCT[Number(level)];
    if(p == null){ var v = Number(raw); if(!isFinite(v)) return String(raw); p = Math.round(v / 18500 * 15 * 2) / 2; }
    return p + '%';
  };

  // ── ambient layer: auroras, embers, red edge for the last seconds ──
  function ambient(){
    if($('rvAmb')) return;
    var h = '<i class="rvAur rvA1"></i><i class="rvAur rvA2"></i><i class="rvHotV"></i>';
    if(!RM) for(var i = 0; i < 22; i++){
      h += '<i class="rvEmber" style="--x:' + (rnd(i, 1) * 100).toFixed(1) + '%;--d:' + (10 + rnd(i, 2) * 12).toFixed(1) + 's;--dl:-' + (rnd(i, 3) * 20).toFixed(1)
        + 's;--sx:' + ((rnd(i, 4) - 0.5) * 140).toFixed(0) + 'px;--sz:' + (2 + rnd(i, 5) * 2.6).toFixed(1) + 'px"></i>';
    }
    var d = document.createElement('div'); d.id = 'rvAmb'; d.className = 'rvAmb'; d.setAttribute('aria-hidden', 'true'); d.innerHTML = h;
    document.body.insertBefore(d, document.body.firstChild);
  }

  // ── pointer kit: spotlight on panels, ripple from the tap point ──
  var SPOT = '.card,.bs4card,.bs4console,.bstatCard,.rvPanel';
  var RIP = '.btn,.bstatBtnPrimary,.bstatBtnGold,.bstatBtnGhost,.bstatSubtab,.rvSub button,.attPill,.sc2Chip,.lkChip,.ms-slot-btn,.ms-step-tab,.lgPri,.lg2Pad button,.copy-line,.rsRoleBtn,.kdAllyRow,.nav-logo';
  function spotlight(e){
    if(e.pointerType && e.pointerType !== 'mouse') return;
    var p = e.target.closest && e.target.closest(SPOT); if(!p) return;
    var r = p.getBoundingClientRect();
    p.style.setProperty('--px', (e.clientX - r.left).toFixed(0) + 'px'); p.style.setProperty('--py', (e.clientY - r.top).toFixed(0) + 'px');
  }
  function ripple(e){
    RV.px = e.clientX; RV.py = e.clientY;
    if(RM) return;
    var b = e.target.closest && e.target.closest(RIP); if(!b || b.disabled) return;
    if(getComputedStyle(b).position === 'static') b.style.position = 'relative';
    var r = b.getBoundingClientRect(), w = document.createElement('span');
    w.className = 'rvRip'; w.innerHTML = '<i style="left:' + (e.clientX - r.left).toFixed(0) + 'px;top:' + (e.clientY - r.top).toFixed(0) + 'px"></i>';
    b.appendChild(w); setTimeout(function(){ if(w.parentNode) w.parentNode.removeChild(w); }, 700);
  }
  function beam(host){
    if(!host || host.querySelector(':scope > .rvBeam')) return;
    var s = document.createElement('span'); s.className = 'rvBeam'; s.setAttribute('aria-hidden', 'true');
    s.style.animationDelay = '-' + ((performance.now() % 3400) / 1000).toFixed(2) + 's';  // keep the light's phase across re-renders
    if(getComputedStyle(host).position === 'static') host.style.position = 'relative';
    host.appendChild(s);
  }
  function countUp(sel, ms){
    if(RM || typeof mxTween !== 'function') return;
    document.querySelectorAll(sel).forEach(function(el){ mxTween(el, 0, ms || 900); });
  }
  // Decodes the text in place. The real text stays in the DOM; the scramble is drawn by a pseudo-element.
  function scramble(el){
    if(!el || RM) return;
    var full = el.textContent, CH = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', t0 = performance.now(), id = (el._rvS = (el._rvS || 0) + 1);
    el.classList.add('rvScr');
    (function step(t){
      if(el._rvS !== id) return;
      var k = Math.min(1, (t - t0) / 700), keep = Math.floor(full.length * k), out = full.slice(0, keep);
      for(var i = keep; i < full.length; i++) out += full[i] === ' ' ? ' ' : CH[Math.floor(Math.random() * CH.length)];
      el.setAttribute('data-scr', out);
      if(k < 1) requestAnimationFrame(step); else { el.classList.remove('rvScr'); el.removeAttribute('data-scr'); }
    })(t0);
  }
  window.rvBeam = beam; window.rvCountUp = countUp;

  // ── Strategy: page head follows the sub-tab; leader cards fly to their new slot ──
  var STRAT = {
    setup: ['Battle plan', 'Set this up once before the battle: add your rally leaders, then place each one on a turret or in a team. Launch uses this plan.'],
    launch: ['Launch', 'Pick a team, choose when the first rally goes, then call out the times. The longest march launches first so every rally lands on the same second.']
  };
  function stratHead(){
    var lp = $('bs4PaneLaunch'), onL = !!(lp && lp.style.display !== 'none'), t = STRAT[onL ? 'launch' : 'setup'];
    if($('rvStratH1')) $('rvStratH1').textContent = t[0];
    if($('rvStratLede')) $('rvStratLede').textContent = t[1];
    if($('rvSubSetup')){ $('rvSubSetup').classList.toggle('on', !onL); $('rvSubSetup').setAttribute('aria-pressed', String(!onL)); }
    if($('rvSubLaunch')){ $('rvSubLaunch').classList.toggle('on', onL); $('rvSubLaunch').setAttribute('aria-pressed', String(onL)); }
    if($('rvWinWrap')) $('rvWinWrap').classList.toggle('on', onL);
    if($('rvHowBtn')) $('rvHowBtn').style.display = onL ? 'none' : '';
    if(onL && $('rvHowPop')) $('rvHowPop').hidden = true;
    syncWin(); syncMode();
  }
  // Rally window buttons drive the same select (and its onchange) as before
  function syncWin(){
    var sel = $('bsDur'); if(!sel) return;
    document.querySelectorAll('#rvWinWrap [data-dur]').forEach(function(b){ var on = b.getAttribute('data-dur') === String(sel.value); b.classList.toggle('on', on); b.setAttribute('aria-pressed', String(on)); });
  }
  window.rvSetDur = function(v){
    var sel = $('bsDur'); if(!sel || String(sel.value) === String(v)) return syncWin();
    sel.value = String(v); if(typeof bsDurChanged === 'function') bsDurChanged(); syncWin();
  };
  function syncMode(){
    var multi = typeof BS_MULTI !== 'undefined' && BS_MULTI.open;
    if($('rvModeOne')){ $('rvModeOne').classList.toggle('on', !multi); $('rvModeOne').setAttribute('aria-pressed', String(!multi)); }
    if($('rvModeMulti')){ $('rvModeMulti').classList.toggle('on', multi); $('rvModeMulti').setAttribute('aria-pressed', String(multi)); }
  }
  function leaderRects(){
    var m = {}, n = 0;
    document.querySelectorAll('#page-strategy [id^="bsleader-"]').forEach(function(el){ if(el.offsetParent){ m[el.id] = el.getBoundingClientRect(); n++; } });
    // a leader not shown as a token yet flies out of its row in the leader list
    document.querySelectorAll('#page-strategy [data-rvlid]').forEach(function(el){ var k = 'bsleader-' + el.getAttribute('data-rvlid'); if(!m[k] && el.offsetParent){ m[k] = el.getBoundingClientRect(); n++; } });
    return n ? m : null;
  }
  function flyLeaders(before){
    document.querySelectorAll('#page-strategy [id^="bsleader-"]').forEach(function(el){
      if(!el.offsetParent || !el.animate) return;
      var a = before[el.id], b = el.getBoundingClientRect();
      if(!a){ el.animate([{ transform: 'scale(.6)', opacity: 0 }, { transform: 'scale(1.05)', opacity: 1, offset: 0.7 }, { transform: 'none', opacity: 1 }], { duration: 420, easing: 'cubic-bezier(.34,1.56,.64,1)' }); return; }
      var dx = a.left - b.left, dy = a.top - b.top; if(Math.abs(dx) < 3 && Math.abs(dy) < 3) return;
      el.classList.add('rvFlying');
      var host = el.closest('#bsTurretGrid > div'); if(host) host.classList.add('rvFlyHost');
      var an = el.animate([{ transform: 'translate(' + dx.toFixed(0) + 'px,' + dy.toFixed(0) + 'px) scale(1.05) rotate(-2deg)', boxShadow: '0 18px 40px rgba(0,0,0,.5),0 0 24px rgba(240,197,107,.45)' },
        { transform: 'none', boxShadow: '0 6px 16px rgba(0,0,0,.25)' }], { duration: 560, easing: 'cubic-bezier(.55,0,.25,1)' });
      an.onfinish = function(){ el.classList.remove('rvFlying'); if(host) host.classList.remove('rvFlyHost'); };
    });
  }
  function wrapStrategy(){
    around('renderBattleStrategy', function(run){
      var before = (!RM && pageOn('strategy')) ? leaderRects() : null;
      var r = run();
      if(window.RVS) try{ RVS.strategy(); }catch(e){}
      if(before) flyLeaders(before);
      return r;
    });
    after('bsShowTab', stratHead);
    after('bsMultiShow', syncMode);
    after('bsDurChanged', syncWin);
    after('bsRenderTeamButtons', decorateTeams);
  }
  function decorateTeams(){
    var box = $('bsTeamButtons'); if(!box || typeof S === 'undefined') return;
    if(window.RVS) try{ RVS.teams(); }catch(e){}
    box.querySelectorAll('button').forEach(function(b){
      var m = (b.getAttribute('onclick') || '').match(/bsSelectTeam[(]'([^']+)'/), t = m && (S.teams || []).find(function(x){ return x.id === m[1]; });
      if(t && t.color) b.style.setProperty('--tc', t.color);
      if((b.getAttribute('style') || '').indexOf('outline') >= 0) beam(b);
    });
    if(window.RVS && RVS.multiTeams) try{ RVS.multiTeams(); }catch(e){}
  }
  window.rvHowToggle = function(){
    var p = $('rvHowPop'), b = $('rvHowBtn'); if(!p) return;
    p.hidden = !p.hidden; if(b) b.setAttribute('aria-expanded', String(!p.hidden));
    var body = $('bsHowToBody'); if(!p.hidden && body && body.style.display === 'none' && typeof bsToggleHowTo === 'function') bsToggleHowTo();
  };

  // ── Launch: convergence lanes (replaces the mx landing panel) ──
  var LAND = { sig: null, total: 1, st: [], shockAt: 0, landed: false, txt: '', flip: 0 };
  function multiData(){
    var c = typeof bsMultiCurrent === 'function' ? bsMultiCurrent() : null; if(!c || !c.teams || !c.teams.length) return null;
    var rows = [], land = 0;
    c.teams.forEach(function(t){ t.rows.forEach(function(r){ var x = { name: r.name, march: r.march, launchSec: r.launchSec, dur: t.dur || 300, team: t.name }; rows.push(x); land = Math.max(land, x.launchSec + x.dur + x.march); }); });
    if(!rows.length) return null;
    rows.sort(function(a, b){ return a.launchSec - b.launchSec; });
    return { rows: rows, dur: 300, land: land, live: !!BS_MULTI.calc, name: c.teams.length + ' teams', multi: true };
  }
  function landData(){
    if(typeof BS_MULTI !== 'undefined' && BS_MULTI.open) return multiData();
    if(typeof BS_CALC === 'undefined' || BS_CALC.selectedTeamId == null || typeof S === 'undefined') return null;
    var t = (S.teams || []).find(function(x){ return x.id === BS_CALC.selectedTeamId; });
    var fz = !!(BS_CALC.frozen && BS_CALC.frozen.teamId === BS_CALC.selectedTeamId);
    var rows = fz ? BS_CALC.frozen.results : (t && t._bsLastCalc ? t._bsLastCalc.results : null);
    if(!rows || !rows.length) return null;
    var dur = (t && t._bsLastCalc && t._bsLastCalc.dur) || parseInt(($('bsDur') || {}).value, 10) || 300, land = 0;
    rows.forEach(function(r){ land = Math.max(land, r.launchSec + dur + r.march); });
    return { rows: rows, dur: dur, land: land, live: fz, name: t ? t.name : '' };
  }
  function landShell(host){
    host.innerHTML = '<span class="rvBeam" aria-hidden="true"></span>'
      + '<div class="rvLand"><div><div class="rvSubT" data-rv="lbl"></div><div class="rvBig" data-rv="at"></div><div style="margin-top:8px" data-rv="live"></div></div>'
      + '<div class="rvRing" role="timer" aria-label="Time until landing"><svg viewBox="0 0 140 140" aria-hidden="true"><defs><linearGradient id="rvRgr" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f0c56b"></stop><stop offset="1" stop-color="#b8423a"></stop></linearGradient></defs>'
      + '<circle class="rb" cx="70" cy="70" r="58"></circle><circle class="rf" cx="70" cy="70" r="58" style="stroke-dashoffset:0"></circle></svg><div class="rn"><span data-rv="in">--:--</span><small>to landing</small></div></div></div>'
      + '<div data-rv="lanes"></div><div class="rvAxis"><span></span><div><span data-rv="nowAt"></span><span>Landing</span></div><span></span></div>';
  }
  function mmss(s){ s = Math.max(0, Math.ceil(s)); return Math.floor(s / 60) + ':' + pad(s % 60); }
  function laneState(r, dur, now){
    var L = r.launchSec, M = L + (r.dur || dur), A = M + r.march;
    if(now < L){ var rem = Math.ceil(L - now); return { k: 0, cls: rem <= 10 ? 'soon' : '', txt: rem > 99 ? 'in ' + mmss(rem) : 'in ' + rem + 's' }; }
    if(now < M) return { k: 1, cls: 'rally', txt: 'Rally ' + mmss(M - now) };
    if(now < A) return { k: 2, cls: 'go', txt: 'March ' + mmss(A - now) };
    return { k: 3, cls: 'done', txt: 'Landed' };
  }
  function burst(track, left){
    if(RM) return;
    var b = document.createElement('span'); b.className = 'rvBurst'; b.style.left = left;
    var h = '<i></i>'; for(var a = 0; a < 360; a += 45) h += '<b style="--r:' + a + 'deg"></b>';
    b.innerHTML = h; track.appendChild(b); setTimeout(function(){ if(b.parentNode) b.parentNode.removeChild(b); }, 950);
  }
  function lanesHTML(n){
    var h = ''; for(var i = 0; i < n; i++) h += '<div class="rvLane" data-i="' + i + '"><div><b></b><small></small></div><span class="rvLaneAt mono"></span><div class="rvTrack"><div class="rz"></div><div class="run rally"></div><div class="run"></div><div class="lt"></div><div class="now"></div><div class="ld"></div></div><div class="rvSt"></div></div>';
    return h;
  }
  function paintLane(el, r, d, now, pos, i){
    var st = laneState(r, d.dur, now), L = r.launchSec, M = L + (r.dur || d.dur), tr = el.children[2];
    var at = typeof s2hms === 'function' ? s2hms(L) : ''; if(el.children[1].textContent !== at) el.children[1].textContent = at;
    el.children[0].children[0].textContent = r.name;
    el.children[0].children[1].textContent = 'march ' + r.march + 's' + (r.team ? ', ' + r.team : '') + ', at ' + (typeof s2hms === 'function' ? s2hms(L) : '');
    tr.children[0].style.left = pos(L) + '%'; tr.children[0].style.width = Math.max(0, pos(M) - pos(L)).toFixed(2) + '%';
    tr.children[1].style.left = pos(L) + '%'; tr.children[1].style.width = Math.max(0, pos(Math.min(now, M)) - pos(L)).toFixed(2) + '%';
    tr.children[2].style.left = pos(M) + '%'; tr.children[2].style.width = Math.max(0, pos(Math.min(now, d.land)) - pos(M)).toFixed(2) + '%';
    tr.children[3].style.left = pos(L) + '%'; tr.children[3].className = 'lt' + (st.k > 0 ? ' go' : '');
    tr.children[4].style.left = pos(now) + '%';
    var c = el.children[3]; c.textContent = st.txt; if(c.className !== 'rvSt ' + st.cls) c.className = 'rvSt ' + st.cls;
    var prev = LAND.st[i]; LAND.st[i] = st.k;
    if(d.live && prev === 0 && st.k > 0) burst(tr, pos(L) + '%');
    return st;
  }
  // Piecewise axis: the launch call-outs get 70% of the track, the rally window and march the last 30%.
  function axis(S0, d){
    var K = 0; d.rows.forEach(function(r){ K = Math.max(K, r.launchSec); }); K += 8;
    var split = K > S0 + 1 && K < d.land - 1;
    return function(t){
      var v = split ? (t <= K ? 70 * (t - S0) / (K - S0) : 70 + 30 * (t - K) / (d.land - K)) : (t - S0) / (d.land - S0 || 1) * 100;
      return Math.max(0, Math.min(100, v));
    };
  }
  function landTick(){
    var res = $('bsFinalResult'), pane = $('bs4PaneLaunch');
    var multi = typeof BS_MULTI !== 'undefined' && BS_MULTI.open, anchor = multi ? $('bsMultiView') : res;
    var visible = !!(anchor && pane && pane.style.display !== 'none' && pageOn('strategy'));
    var host = $('rvConv'), d = visible ? landData() : null;
    if(!d){ document.body.classList.remove('rvHot'); if(host && visible) host.parentNode.removeChild(host); return; }
    if(!host){ host = document.createElement('div'); host.id = 'rvConv'; host.className = 'rvConv'; landShell(host); }
    if(host.nextSibling !== anchor) anchor.parentNode.insertBefore(host, anchor);
    var now = nowMs() / 1000, left = d.land - now;
    var sig = (d.multi ? 'multi' : BS_CALC.selectedTeamId) + '|' + d.live + '|' + d.rows.length + '|' + (d.live ? d.land : '');
    if(sig !== LAND.sig){ LAND.sig = sig; LAND.total = Math.max(1, left); LAND.st = []; LAND.landed = left <= 0; }
    LAND.total = Math.max(LAND.total, left);
    var S0 = d.land - LAND.total, pos = axis(S0, d);
    var q = function(k){ return host.querySelector('[data-rv="' + k + '"]'); };
    q('lbl').textContent = (d.name || 'Team') + (d.multi ? ' land at' : ' lands at');
    q('at').textContent = typeof s2hms === 'function' ? s2hms(Math.round(d.land)) : '';
    var lv = d.live ? '<span class="rvLive on">Live, copied to chat</span>' : '<span class="rvLive">Preview: times move until you copy</span>';
    if(q('live')._h !== lv){ q('live').innerHTML = lv; q('live')._h = lv; }
    var txt = mmss(left), sp = q('in');
    if(txt !== LAND.txt){ LAND.txt = txt; sp.textContent = txt; if(!RM && d.live){ LAND.flip ^= 1; sp.className = LAND.flip ? 'rvFlipA' : 'rvFlipB'; } }
    host.querySelector('.rf').style.strokeDashoffset = (364.4 * (1 - Math.max(0, left) / LAND.total)).toFixed(1);
    q('nowAt').textContent = 'Now ' + (typeof s2hms === 'function' ? s2hms(Math.floor(now)) : '');
    var box = q('lanes'); if(box.children.length !== d.rows.length) box.innerHTML = lanesHTML(d.rows.length);
    LAND.rows = d.rows;
    if(!box._rvTap){ box._rvTap = true; box.addEventListener('click', function(e){
      var ln = e.target.closest('.rvLane'), r = ln && LAND.rows && LAND.rows[Number(ln.getAttribute('data-i'))];
      if(r && typeof copyText === 'function' && typeof s2hms === 'function') copyText(r.name + ' | Time: ' + s2hms(r.launchSec));
    }); }
    var hot = false;
    d.rows.forEach(function(r, i){ var st = paintLane(box.children[i], r, d, now, pos, i); if(d.live && st.cls === 'soon') hot = true; });
    document.body.classList.toggle('rvHot', hot && !RM);
    if(d.live && left <= 0 && !LAND.landed){ LAND.landed = true; shock(host); }
    if(left > 0) LAND.landed = false;
  }
  function shock(host){
    if(RM) return;
    var s = document.createElement('div'); s.className = 'rvShock'; s.setAttribute('aria-live', 'polite'); s.innerHTML = '<b>Landed</b>';
    host.appendChild(s); setTimeout(function(){ if(s.parentNode) s.parentNode.removeChild(s); }, 1600);
  }

  // ── Ministers: head + sub-nav, confetti on submit, wave on range pick ──
  function msHead(){
    var m5 = $('msStepTab5'), canManage = !!(m5 && m5.style.display !== 'none') || (typeof msCanAccessResults === 'function' && msCanAccessResults());
    var nav = $('rvMsSub'); if(nav) nav.style.display = canManage ? '' : 'none';
    var s5 = $('msStep5'), onM = !!(s5 && s5.style.display === 'block');
    if($('page-minister')) $('page-minister').classList.toggle('rvManage', onM);
    if(typeof MS !== 'undefined' && MS._currentStep >= 0 && MS._currentStep <= 4) RV.msLast = MS._currentStep;
    if($('rvMsSignup')){ $('rvMsSignup').classList.toggle('on', !onM); $('rvMsSignup').setAttribute('aria-pressed', String(!onM)); }
    if($('rvMsManage')){ $('rvMsManage').classList.toggle('on', onM); $('rvMsManage').setAttribute('aria-pressed', String(onM)); }
    if($('rvMsH1')) $('rvMsH1').textContent = onM ? 'Manage spots' : 'Minister spots';
    var pill = $('rvMsPill');
    if(pill){ var sent = !!(typeof MS !== 'undefined' && MS._submittedEntry); pill.className = 'rvPill ' + (sent ? 'ok' : 'warn'); pill.textContent = sent ? 'Entry submitted' : 'Entry not sent yet'; pill.style.display = onM ? 'none' : ''; }
    var adm = $('rvMsAdm'), shown = function(id){ var e = $(id); return !!(e && e.style.display && e.style.display !== 'none'); };
    if(adm) adm.style.display = (shown('msAdminActions') || shown('msAdminGuard')) ? '' : 'none';
    if($('rvMsLede')) $('rvMsLede').textContent = onM
      ? 'Check the automatic assignment and fix it by hand. Every change is saved for everyone.'
      : 'Apply for a half-hour minister buff on each board. Spots are handed out automatically when the board closes, ranked by the speedups you commit.';
  }
  window.rvMsSignup = function(){
    if(typeof MS === 'undefined') return;
    if(MS._submittedEntry && !MS._editing) return msGoStep(0);
    var hasBoards = !!(MS.draft && MS.draft.boards && MS.draft.boards.length);
    if(hasBoards && RV.msLast >= 1 && RV.msLast <= 4) return msGoStep(RV.msLast);
    msGoApply();
  };
  function confetti(){
    if(RM) return;
    var C = ['#f0c56b', '#d9a648', '#b8423a', '#6fe0a5', '#eadfc9', '#e08d5e'], h = '';
    for(var i = 0; i < 90; i++){
      h += '<i style="left:' + (Math.random() * 100).toFixed(1) + '%;background:' + C[i % C.length] + ';--dx:' + ((Math.random() - 0.5) * 260).toFixed(0) + 'px;--rot:' + (Math.random() * 900 - 450).toFixed(0)
        + 'deg;--d:' + (1.6 + Math.random() * 1.3).toFixed(2) + 's;--dl:' + (Math.random() * 0.35).toFixed(2) + 's"></i>';
    }
    var c = document.createElement('div'); c.className = 'rvConfetti'; c.setAttribute('aria-hidden', 'true'); c.innerHTML = h;
    document.body.appendChild(c); setTimeout(function(){ if(c.parentNode) c.parentNode.removeChild(c); }, 3600);
  }
  window.rvConfetti = confetti;
  function wave(){
    if(RM) return;
    document.querySelectorAll('#msSlotGrid .ms-slot-btn.selected').forEach(function(b, i){
      b.classList.remove('rvWave'); void b.offsetWidth; b.style.animationDelay = (i * 25) + 'ms'; b.classList.add('rvWave');
    });
  }
  function wrapMinisters(){
    ['msGoStep', 'msOpenManage', 'msGoApply', 'msShowBoardPick', 'msRenderStepTabs', 'msShowOverview', 'msShowAdminActions', 'msInitResultsTab'].forEach(function(n){ after(n, msHead); });
    around('msSubmitEntry', function(run){ var before = typeof MS !== 'undefined' ? MS._submittedEntry : null; var r = run(); if(typeof MS !== 'undefined' && MS._submittedEntry && MS._submittedEntry !== before) confetti(); return r; });
    after('msSelectRange', wave);
  }

  // ── Kingdom + Scout ──
  function scoutFx(){
    if(typeof SC2 === 'undefined' || !SC2.data || SC2.data === RV.scoutSeen) return;
    RV.scoutSeen = SC2.data;
    scramble(document.querySelector('#sc2Head .sc2Name'));
    countUp('#sc2Head .sc2Big', 1100);
    gauge();
  }
  function gauge(){
    var hr = document.querySelector('#sc2Head .sc2HeroR'); if(!hr || hr.querySelector('.rvGauge')) return;
    var bigs = hr.querySelectorAll('.sc2Big'); if(bigs.length < 2) return;
    var tot = parseFloat(bigs[1].textContent); if(!(tot > 0)) return;
    var ang = Math.max(-90, Math.min(90, Math.log(tot) / Math.LN2 * 90));
    var g = document.createElement('div'); g.className = 'rvGauge'; g.setAttribute('aria-hidden', 'true');
    g.innerHTML = '<svg width="120" height="70" viewBox="0 0 120 70"><defs><linearGradient id="rvGg" x1="0" x2="1"><stop offset="0" stop-color="#3ecf82"></stop><stop offset=".5" stop-color="#f0c56b"></stop><stop offset="1" stop-color="#b8423a"></stop></linearGradient></defs>'
      + '<path d="M10 60 A50 50 0 0 1 110 60" fill="none" stroke="url(#rvGg)" stroke-width="10" stroke-linecap="round"></path>'
      + '<g class="ndl" style="transform:rotate(-90deg)"><path d="M60 60 L60 18" stroke="#eadfc9" stroke-width="3" stroke-linecap="round"></path><circle cx="60" cy="60" r="6" fill="#eadfc9"></circle></g></svg><div class="sc2Sub">power vs 1057</div>';
    hr.insertBefore(g, hr.firstChild);
    var n = g.querySelector('.ndl'); requestAnimationFrame(function(){ requestAnimationFrame(function(){ n.style.transform = 'rotate(' + ang.toFixed(1) + 'deg)'; }); });
  }

  // ── Home ──
  var DAYMS = 86400000, MON = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'], WD = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'];
  function hhmm(ms){ var d = new Date(ms); return pad(d.getUTCHours()) + ':' + pad(d.getUTCMinutes()); }
  function dayLbl(ms, now){
    var a = Math.floor(ms / DAYMS), b = Math.floor(now / DAYMS), d = new Date(ms);
    if(a === b) return 'today'; if(a === b + 1) return 'tomorrow';
    return WD[d.getUTCDay()] + ' ' + d.getUTCDate() + ' ' + MON[d.getUTCMonth()];
  }
  function dur(ms){
    var s = Math.max(0, Math.floor(ms / 1000)), d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
    if(d) return d + 'd ' + h + 'h'; if(h) return h + 'h ' + pad(m) + 'm'; return m + 'm ' + pad(s % 60) + 's';
  }
  function kvkWindow(now){
    var ph = typeof kvkPhase === 'function' ? kvkPhase(now) : null;
    if(ph) return ph;
    var day1 = typeof nextKvKStart === 'function' ? nextKvKStart(now) : (typeof currentKvKDay1 === 'function' ? currentKvKDay1(now) : now);
    return { day1: day1, dayIndex: 0, isBattleDay: false, label: 'Between KvKs', battleStart: day1 + KVK.PREP_DAYS * DAYMS, end: day1 + KVK.TOTAL_DAYS * DAYMS, between: true };
  }
  var BOARD_ORDER = ['buildings', 'research', 'troops'];
  function boardLabel(b){ return (typeof MS_BOARD_META !== 'undefined' && MS_BOARD_META[b]) ? MS_BOARD_META[b].label : b; }
  function myEntry(){ return (typeof MS !== 'undefined' && MS.submissionsByPlayer && AUTH.pid) ? MS.submissionsByPlayer[AUTH.pid] || null : null; }
  function myLeader(){ return (typeof S !== 'undefined' && AUTH.pid) ? (S.leaders || []).find(function(l){ return String(l.playerId || '') === String(AUTH.pid); }) || null : null; }
  function homeHead(w, now){
    var h1 = w.between ? 'Between KvKs' : w.isBattleDay ? 'Battle day' : 'Prep day ' + w.dayIndex, lede;
    if(w.between) lede = 'The next KvK starts ' + dayLbl(w.day1, now) + ' at 00:00 UTC. Minister signups open now.';
    else if(w.isBattleDay) lede = 'Battle day ends at 00:00 UTC, in ' + dur(w.end - now) + '. Launch times are on the Strategy page.';
    else lede = 'Battle day starts ' + dayLbl(w.battleStart, now) + ' at 00:00 UTC, in ' + dur(w.battleStart - now) + '.';
    $('rvHomeH1').textContent = h1; $('rvHomeLede').textContent = lede;
    $('rvHomeKvkT').textContent = w.between ? 'Next KvK' : 'This KvK';
  }
  function homeRib(w, now){
    var BD = KVK.BOARD_DAY || {}, byDay = {}, h = '';
    BOARD_ORDER.forEach(function(b){ if(BD[b] != null) byDay[BD[b]] = boardLabel(b); });
    for(var i = 0; i < 6; i++){
      var cls = 'd' + (i === 5 ? ' bat' : '') + (!w.between && i < w.dayIndex - 1 ? ' done' : ''), lab = i === 5 ? 'Battle day' : (byDay[i] || 'Day ' + (i + 1));
      if(!w.between && i === w.dayIndex - 1) lab += ', today';
      var ec = (byDay[i] || i === 5 ? 'b' : '') + (!w.between && i === w.dayIndex - 1 ? ' t' : '');
      h += '<div class="' + cls + '"><em' + (ec ? ' class="' + ec.trim() + '"' : '') + '>' + esc(lab) + '</em></div>';
    }
    if(!w.between){ var f = Math.max(0, Math.min(6, (now - w.day1) / DAYMS)); h += '<div class="rvNeedle" style="left:calc(' + (f / 6 * 100).toFixed(2) + '% - 1px)"></div>'; }
    var rib = $('rvHomeRib'); rib.innerHTML = h;
    rib.setAttribute('aria-label', w.between ? 'Next KvK cycle, starts ' + dayLbl(w.day1, now) : 'KvK cycle, today is ' + (w.isBattleDay ? 'battle day' : 'prep day ' + w.dayIndex));
  }
  function agendaItems(w, now){
    var items = [], leader = typeof isRallyLeader === 'function' && isRallyLeader(), mine = myEntry();
    if(typeof bsPetPlans !== 'undefined') bsPetPlans.forEach(function(p){
      if(p.fired || !(p.targetMs > now)) return;
      var names = (p.leaderIds || []).map(function(id){ var l = (S.leaders || []).find(function(x){ return x.id === id; }); return l ? l.name : '?'; }).join(', ');
      items.push({ at: p.targetMs, t: 'Pet plan starts', s: names + ', 2.5 h buff', act: leader ? ['Open plan', 'rvGo(&quot;launch&quot;)', 1] : null });
    });
    BOARD_ORDER.forEach(function(b){
      var dl = typeof msBoardDeadline === 'function' ? msBoardDeadline(b) : null, al = typeof msBoardAllocAt === 'function' ? msBoardAllocAt(b) : null;
      var applied = !!(mine && (mine.boards || []).indexOf(b) >= 0);
      var shut = typeof msBoardClosed === 'function' && msBoardClosed(b), soon = window.CR && CR.boardState ? CR.boardState(b, now) : null;
      if(soon && soon.k === 'soon' && soon.openAt > now) items.push({ at: soon.openAt, t: boardLabel(b) + ' signups open', s: 'Set by an admin', act: null });
      if(dl && dl > now && !shut) items.push({ at: dl, t: boardLabel(b) + ' signups close', s: applied ? 'Your entry is in' : 'You have not applied for this board', act: applied ? null : ['Apply', 'rvGo(&quot;minister&quot;)', 0] });
      if(al && al > now) items.push({ at: al, t: boardLabel(b) + ' spots are assigned', s: 'Automatically, from the speedups each player commits', act: null });
    });
    var bs = w.between ? w.battleStart : (w.isBattleDay ? null : w.battleStart);
    if(bs && bs > now){
      var nT = (S.teams || []).length, nTur = {}; (S.leaders || []).forEach(function(l){ if(l.bsSlot && l.bsSlot.slotType === 'turret') nTur[l.bsSlot.slotId] = 1; });
      items.push({ at: bs, t: 'Battle day', s: nT + (nT === 1 ? ' team' : ' teams') + ' and ' + Object.keys(nTur).length + ' turrets planned', act: leader ? ['Review plan', 'rvGo(&quot;setup&quot;)', 1] : null });
    }
    if(w.between) items.push({ at: w.day1, t: 'KvK starts', s: 'Prep day 1', act: null });
    return items.sort(function(a, b){ return a.at - b.at; }).slice(0, 5);
  }
  function homeAgenda(w, now){
    var items = agendaItems(w, now);
    $('rvHomeAgenda').innerHTML = items.length ? items.map(function(it, i){
      var when = i === 0 ? 'in <span data-rv-cd="' + it.at + '">' + dur(it.at - now) + '</span>' : dayLbl(it.at, now);
      var act = it.act ? '<button class="btn btn-sm ' + (it.act[2] ? 'btn-ghost' : 'btn-primary') + '" onclick="' + it.act[1] + '">' + it.act[0] + '</button>' : '<span></span>';
      return '<div class="rvAg"><time>' + hhmm(it.at) + '<small>' + when + '</small></time><div><b>' + esc(it.t) + '</b><span class="rvSubT">' + esc(it.s) + '</span></div>' + act + '</div>';
    }).join('') : '<div class="rvEmpty">Nothing scheduled yet.</div>';
  }
  function homeKingdom(){
    var el = $('rvHomeKd'), k = typeof KD !== 'undefined' && KD.kingdom && KD.kingdom.overview;
    var head = '<div class="rvPh2"><h2 class="rvH2">Kingdom</h2><button class="rvLink" onclick="showPage(&quot;kingdom&quot;)">Open</button></div>';
    if(!k){
      el.innerHTML = head + '<div class="rvEmpty">' + (RV.kdLoading ? 'Loading kingdom data.' : 'No kingdom data yet. An admin can press Sync now on the Admin page.') + '</div>';
      if(!RV.kdLoading && typeof kdGet === 'function' && typeof KD !== 'undefined' && !KD._rvTried){ KD._rvTried = true; RV.kdLoading = true;
        kdGet('/mp/kingdom').then(function(d){ RV.kdLoading = false; if(d && d.ok){ KD.kingdom = d.kingdom; KD.alliances = d.alliances; } if(pageOn('home')) homeKingdom(); }); }
      return;
    }
    el.innerHTML = head + '<div class="rvKv">'
      + '<div><b class="rvCount">' + esc(kdNum(k.power)) + '</b><span>total power, world #' + esc(k.power_rank || '?') + '</span></div>'
      + '<div><b class="rvCount">+' + esc(kdNum(k.power_gain_7d)) + '</b><span>gained in 7 days</span></div>'
      + '<div><b class="rvCount">' + esc(kdNum(k.active_7d || 0)) + '</b><span>active this week</span></div>'
      + '<div><b>' + esc(k.health || '?') + '</b><span>kingdom health</span></div></div>';
    countUp('#rvHomeKd .rvCount', 1000);
  }
  function homeEvents(){
    var el = $('rvHomeEv'), E = typeof KD !== 'undefined' && KD.events && KD.events.events;
    if(!E || !E.length){
      el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">Latest event</h2></div><div class="rvEmpty">' + (RV.evLoading ? 'Loading event results.' : 'No event results yet. They arrive with the nightly sync.') + '</div>';
      if(!RV.evLoading && typeof kdGet === 'function' && typeof KD !== 'undefined' && !KD._rvEvTried){ KD._rvEvTried = true; RV.evLoading = true;
        kdGet('/mp/events').then(function(d){ RV.evLoading = false; if(d && d.ok) KD.events = d.data; if(pageOn('home')) homeEvents(); }); }
      return;
    }
    var ev = E[0], tally = {};
    (ev.rows || []).forEach(function(r){ tally[r.t] = (tally[r.t] || 0) + 1; });
    var tags = Object.keys(tally).sort(function(a, b){ return tally[b] - tally[a]; }).slice(0, 4), max = tags.length ? tally[tags[0]] : 1;
    el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">' + esc(ev.title || 'Latest event') + '</h2><button class="rvLink" onclick="rvGo(&quot;events&quot;)">Results</button></div>'
      + tags.map(function(t){ return '<div class="rvLi"><span class="rvTag" style="width:48px">' + esc(t || '?') + '</span><div class="rvBar"><i style="width:' + (tally[t] / max * 100).toFixed(0) + '%"></i></div><span class="mono">' + tally[t] + ' placed</span></div>'; }).join('');
  }
  function homeCta(now){
    var el = $('rvHomeCta'); if(!el) return;
    var mine = myEntry(), pick = null;
    BOARD_ORDER.forEach(function(b){
      if(pick) return;
      var dl = typeof msBoardDeadline === 'function' ? msBoardDeadline(b) : null;
      if(dl && dl > now && !(typeof msBoardClosed === 'function' && msBoardClosed(b)) && !(mine && (mine.boards || []).indexOf(b) >= 0)) pick = { b: b, dl: dl };
    });
    if(!pick){ el.style.display = 'none'; return; }
    el.style.display = '';
    el.innerHTML = '<div><b>' + (mine ? 'Add ' + esc(boardLabel(pick.b)) + ' to your entry' : 'Apply for ' + esc(boardLabel(pick.b))) + '</b><span class="rvSubT">Closes in <span data-rv-cd="' + pick.dl + '">' + dur(pick.dl - now) + '</span></span></div>'
      + '<button class="btn btn-primary btn-sm" onclick="rvGo(&quot;minister&quot;)">Open</button>';
  }
  function homeBattle(now){
    var el = $('rvHomeBattle'), leader = typeof isRallyLeader === 'function' && isRallyLeader(), l = myLeader();
    if(!leader && !l){ el.style.display = 'none'; return; }
    el.style.display = '';
    var h = '<h2 class="rvH2">You in battle</h2>';
    if(!l){ el.innerHTML = h + '<p class="rvEmpty" style="margin:0 0 14px">You are not on the battle plan yet.</p><button class="btn btn-ghost" style="width:100%" onclick="rvGo(&quot;setup&quot;)">Open battle plan</button>'; return; }
    var where = 'Not placed yet', sl = l.bsSlot || {};
    if(sl.slotType === 'team'){ var t = (S.teams || []).find(function(x){ return x.id === sl.slotId; }); var a = t && (S.alliances || []).find(function(x){ return x.id === t.alliance; }); where = (t ? t.name : 'Team') + (a ? ', ' + a.name : ''); }
    if(sl.slotType === 'turret' && typeof BS_TURRETS !== 'undefined' && BS_TURRETS[sl.slotId]) where = BS_TURRETS[sl.slotId].name + ' turret';
    var av = l.avatar ? '<img src="' + esc(l.avatar) + '" alt="">' : esc(String(l.name || '?').charAt(0));
    var pet = '', p = l.pet || {};
    var rem = (p.active && p.startMs && typeof PET_DUR !== 'undefined') ? PET_DUR - (now - p.startMs) : 0;
    if(rem > 0) pet = '<div class="rvPet"><span>Pet buff running</span><b class="mono" style="margin-left:auto;font-size:18px">' + dur(rem) + '</b></div>';
    else { var plan = typeof bsPetPlans !== 'undefined' && bsPetPlans.find(function(x){ return !x.fired && (x.leaderIds || []).indexOf(l.id) >= 0; });
      pet = plan ? '<div class="rvPet"><span>Pet plan at</span><b class="mono" style="margin-left:auto;font-size:18px">' + hhmm(plan.targetMs) + '</b></div>' : '<div style="height:14px"></div>'; }
    el.innerHTML = h + '<div style="display:flex;align-items:center;gap:12px;margin-top:12px"><div class="rvAv">' + av + '</div><div style="min-width:0"><b>' + esc(where) + '</b><div class="rvSubT">' + esc(l.name) + ', march ' + l.march + ' s</div></div></div>'
      + pet + '<button class="btn btn-primary" style="width:100%" onclick="rvGo(&quot;launch&quot;)">Open launch</button>';
  }
  function homeMin(){
    var el = $('rvHomeMin'), mine = myEntry(), byB = (typeof MS !== 'undefined' && MS._allocByBoard) || {}, now = Date.now();
    var rows = BOARD_ORDER.map(function(b){
      var alloc = byB[b], applied = !!(mine && (mine.boards || []).indexOf(b) >= 0), st;
      var got = alloc && mine && (alloc.assignments || []).find(function(a){ return a.entry && a.entry.ign === mine.ign && a.entry.alliance === mine.alliance; });
      if(got) st = '<span class="mono" style="color:var(--rvGold2)">' + esc(typeof msSlotDateTimeLabel === 'function' ? msSlotDateTimeLabel(b, got.slot) : '#' + got.slot) + '</span>';
      else if(alloc && applied) st = '<span class="rvPill mute">No slot</span>';
      else if(applied) st = '<span class="rvPill ok">Applied</span>';
      else { var dl = typeof msBoardDeadline === 'function' ? msBoardDeadline(b) : null; st = dl && dl > now && !(typeof msBoardClosed === 'function' && msBoardClosed(b)) ? '<span class="rvPill warn">Not applied</span>' : '<span class="rvPill mute">Closed</span>'; }
      return '<div class="rvLi"><span style="flex:1">' + esc(boardLabel(b)) + '</span>' + st + '</div>';
    }).join('');
    el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">Your minister spots</h2><button class="rvLink" onclick="rvGo(&quot;minister&quot;)">Open</button></div>' + rows;
  }
  function homeNeeds(){
    var el = $('rvHomeNeeds'); if(!(typeof isAdmin === 'function' && isAdmin())){ el.style.display = 'none'; return; }
    if(!RV.adm || Date.now() - RV.admAt > 60000){
      RV.admAt = Date.now();
      fetch('/admin/roster', { headers: stateHeaders({}) }).then(function(r){ return r.json(); }).then(function(d){ if(d && d.ok){ RV.adm = d; if(pageOn('home')) homeNeeds(); } }).catch(function(){});
      if(!RV.adm) return;
    }
    var reqs = (RV.adm.players || []).filter(function(p){ return p.resetReq; }).length, m = RV.adm.meta || {}, ls = m.lastSync || {};
    var rows = '';
    if(reqs) rows += '<div class="rvLi"><span style="flex:1">' + reqs + (reqs === 1 ? ' player asked' : ' players asked') + ' for a PIN reset</span><button class="rvLink" onclick="showPage(&quot;admin&quot;)">Review</button></div>';
    rows += '<div class="rvLi"><span style="flex:1">' + (m.syncedAt ? 'Roster synced ' + esc(typeof lkAgo === 'function' ? lkAgo(m.syncedAt) : '') + ', ' + (ls.joined || 0) + ' joined, ' + (ls.left || 0) + ' left' : 'Roster never synced') + '</span></div>';
    el.style.display = '';
    el.innerHTML = '<div class="rvPh2"><h2 class="rvH2">Needs you</h2><span class="rvPill warn">Admin</span></div>' + rows;
  }
  function homeRender(){
    if(!$('page-home')) return;
    var now = nowMs(), w = kvkWindow(now);
    RV.homeAt = now;
    try { homeHead(w, now); homeRib(w, now); homeAgenda(w, now); homeCta(now); } catch(e){}
    try { homeKingdom(); } catch(e){}
    try { homeEvents(); } catch(e){}
    try { homeBattle(now); } catch(e){}
    try { homeMin(); } catch(e){}
    try { homeNeeds(); } catch(e){}
  }
  function cdTick(){
    var now = Date.now();
    document.querySelectorAll('.page.active:not(#page-home) [data-rv-cd]').forEach(function(s){
      var at = Number(s.getAttribute('data-rv-cd')); s.textContent = at > now ? 'in ' + (window.RVS ? RVS.inTxt(at - now) : '') : 'now';
    });
  }
  function homeTick(){
    cdTick();
    if(!pageOn('home')) return;
    var now = nowMs();
    if(now - RV.homeAt > 30000) return homeRender();
    document.querySelectorAll('#page-home [data-rv-cd]').forEach(function(s){
      var at = Number(s.getAttribute('data-rv-cd')); if(at <= now) return homeRender();
      s.textContent = dur(at - now);
    });
  }
  window.rvHomeRender = homeRender;
  window.rvGo = function(where){
    if(where === 'launch' || where === 'setup'){ showPage('strategy'); if(typeof bsShowTab === 'function') bsShowTab(where); return; }
    if(where === 'events'){ showPage('kingdom'); if(typeof kdShow === 'function') kdShow('events'); return; }
    showPage(where);
  };

  // ── Login: the app wipes in from where you tapped ──
  function wipe(){
    if(RM) return;
    var w = document.createElement('div'); w.className = 'rvWipe'; w.setAttribute('aria-hidden', 'true');
    var nm = (typeof verifiedPlayer !== 'undefined' && verifiedPlayer && verifiedPlayer.name) ? verifiedPlayer.name : '';
    w.innerHTML = '<div class="rvWel"><b>Welcome back' + (nm ? ', ' + esc(nm) : '') + '</b><span>Signed in for 30 days on this device</span></div>';
    if(RV.px != null){ w.style.setProperty('--wx', RV.px + 'px'); w.style.setProperty('--wy', RV.py + 'px'); }
    document.body.appendChild(w); setTimeout(function(){ if(w.parentNode) w.parentNode.removeChild(w); }, 1000);
  }

  // ── wire everything ──
  function init(){
    ambient();
    document.addEventListener('pointermove', spotlight, { passive: true });
    document.addEventListener('pointerdown', ripple, { passive: true });
    var logo = document.querySelector('.nav-logo');
    if(logo) logo.addEventListener('keydown', function(e){ if(e.key === 'Enter' || e.key === ' '){ e.preventDefault(); showPage('home'); } });
    after('showPageDirect', function(p){
      if(p === 'home') homeRender();
      if(p === 'strategy') stratHead();
      if(p === 'minister') msHead();
      if(p !== 'strategy') document.body.classList.remove('rvHot');
    });
    wrapStrategy(); wrapMinisters();
    after('kdOverview', function(){ countUp('#kdPane-overview .kdTileV', 900); });
    after('sc2Render', scoutFx);
    after('lg2Finish', wipe);
    stratHead(); msHead();
    setInterval(landTick, 250);
    setInterval(homeTick, 1000);
    if(pageOn('home')) homeRender();
  }
  if(document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
</script>
</body>
</html>
`;

// ══════════════════════ SERVER-SIDE AUTH ══════════════════════
const AUTH_SECRET_KEY = 'auth_secret_v1';
function _b64url(bytes){ let s=''; for (const b of bytes) s += String.fromCharCode(b); return btoa(s).replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,''); }
function _b64urlDecode(str){ const b = atob(str.replace(/-/g,'+').replace(/_/g,'/')); const a = new Uint8Array(b.length); for (let i=0;i<b.length;i++) a[i]=b.charCodeAt(i); return a; }
async function getAuthSecret(env){
  let s = await env.SVS_KV.get(AUTH_SECRET_KEY);
  if (!s){ s = _b64url(crypto.getRandomValues(new Uint8Array(32))); await env.SVS_KV.put(AUTH_SECRET_KEY, s); }
  return s;
}
async function _hmac(secret, msg){
  const key = await crypto.subtle.importKey('raw', new TextEncoder().encode(secret), {name:'HMAC',hash:'SHA-256'}, false, ['sign']);
  const sig = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(msg));
  return _b64url(new Uint8Array(sig));
}
// v2 tokens carry the player's REAL id, plus whether the KingShot lookup actually
// confirmed it (false only when the API was down and a correct password was given).
// v1 tokens had no identity at all and are rejected outright — everyone re-logs in once.
async function makeToken(env, role, pid, verified, sv){
  const body = _b64url(new TextEncoder().encode(JSON.stringify({
    v: 2, role: role, pid: String(pid), ver: !!verified, sv: sv || 1, exp: Date.now() + TOKEN_TTL_MS
  })));
  const sig = await _hmac(await getAuthSecret(env), body);
  return body + '.' + sig;
}
async function verifyTokenFull(env, token){
  if (!token || token.indexOf('.') < 0) return null;
  const parts = token.split('.');
  const expect = await _hmac(await getAuthSecret(env), parts[0]);
  if (parts[1] !== expect) return null;
  let p; try { p = JSON.parse(new TextDecoder().decode(_b64urlDecode(parts[0]))); } catch(e){ return null; }
  if (!p || !p.exp || Date.now() > p.exp) return null;
  if (p.v !== 2 || !p.role || !p.pid) return null;   // no identity => not a usable token
  // The account decides the role now: a role change, PIN reset or block ends old tokens.
  const live = await acctCheck(env, String(p.pid), p.sv || 1);
  if (!live) return null;
  return { role: live, pid: String(p.pid), verified: !!p.ver };
}
async function verifyToken(env, token){
  const f = await verifyTokenFull(env, token);
  return f ? f.role : null;
}

// Is this entry a bare "put them on the bench" stub? R4/R5 may create one of these for
// another player so they become eligible for a spot — but must never be able to author
// anyone's hours, TrueGold or commitments.
function isBenchStub(e){
  if (!e || typeof e !== 'object') return false;
  const ch = e.committedHours || {};
  for (const k of Object.keys(ch)) { if (Number(ch[k]) > 0) return false; }
  const vf = e.verify || {};
  for (const k of Object.keys(vf)) { if (Number((vf[k] || {}).hours) > 0) return false; }
  if (Number(e.truegold || 0) > 0 || Number(e.dust || 0) > 0) return false;
  return true;
}
// ══════════════════════════════════════════════════════════════════════
// ROSTER + ACCOUNTS — our own player database (fed by MightPulse) and per-player
// roles with personal PINs for leaders. Lives in the Durable Object under its own
// storage keys — NEVER in this.st, which is broadcast to every browser.
// ══════════════════════════════════════════════════════════════════════
const MP_API          = 'https://api.mightpulse.com/v1';
const ROSTER_KID      = 1057;
const ROSTER_MAX_ALLY = 20;                    // sync the 20 strongest alliances
const ROSTER_SYNC_MS  = 22 * 3600000;          // nightly (cron runs every 30 min)
const ROLES_ASSIGNABLE = ['member', 'rallyleader', 'r4r5'];
const PIN_MAX_FAILS   = 5;
const PIN_LOCK_MS     = 15 * 60000;
const TOKEN_TTL_MS    = 30 * 86400000;         // a device stays signed in 30 days

function pinValid(pin){ return typeof pin === 'string' && /^[0-9]{6}$/.test(pin); }
async function pinHash(pin, salt){
  const key = await crypto.subtle.importKey('raw', new TextEncoder().encode(pin), 'PBKDF2', false, ['deriveBits']);
  const bits = await crypto.subtle.deriveBits({ name:'PBKDF2', hash:'SHA-256', salt: new TextEncoder().encode(salt), iterations: 100000 }, key, 256);
  return _b64url(new Uint8Array(bits));
}
function pinSalt(){ return _b64url(crypto.getRandomValues(new Uint8Array(16))); }
function safeEq(a, b){ a = String(a || ''); b = String(b || ''); if (a.length !== b.length) return false; let d = 0; for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i); return d === 0; }

// ── MightPulse response parsing. Field names follow their docs (governor_id,
//    nick_name, kid, alliance.abbr, power, town_center_level); alternates are
//    accepted so a small upstream rename does not break the sync.
function mpArr(d, keys){
  if (Array.isArray(d)) return d;
  if (!d || typeof d !== 'object') return null;
  for (const k of keys){ if (Array.isArray(d[k])) return d[k]; }
  for (const k of ['data','result','alliance','kingdom','boards']){ const r = d[k] && mpArr(d[k], keys); if (r) return r; }
  return null;
}
function mpPlayer(m, tag){
  if (!m || typeof m !== 'object') return null;
  const id = m.governor_id != null ? m.governor_id : (m.governorId != null ? m.governorId : (m.fid != null ? m.fid : m.player_id));
  if (id == null || !/^[0-9]{4,20}$/.test(String(id))) return null;
  const al = (m.alliance && typeof m.alliance === 'object') ? m.alliance : null;
  return {
    id: String(id),
    name: String(m.nick_name || m.nickname || m.name || id).slice(0, 40),
    kid: Number(m.kid != null ? m.kid : (m.kingdom != null ? m.kingdom : ROSTER_KID)),
    tag: String(tag || (al && (al.abbr || al.tag)) || m.alliance_abbr || m.abbr || '').slice(0, 8),
    power: Number(m.power) || 0,
    tc: Number(m.town_center_level || m.tc || m.stove_lv || 0) || null,
    kills: Number(m.kills) || 0,
    igRank: String(m.alliance_rank_label || (al && al.rank_label) || '').slice(0, 3),
    avatar: (typeof m.avatar_url === 'string' && /^https:/.test(m.avatar_url)) ? m.avatar_url : null
  };
}
async function mpGet(env, path){
  const res = await fetch(MP_API + path, { headers: { 'X-Api-Key': env.MIGHTPULSE_KEY, 'Accept': 'application/json' } });
  if (res.status === 429) throw new Error('rate-limited');
  if (!res.ok) throw new Error('http-' + res.status);
  return res.json();
}
// The kingdom's alliances, strongest first. Tries the kingdom boards, then the
// alliance leaderboard; whichever answers with alliance-shaped rows wins.
async function mpAlliances(env){
  const tries = ['/kingdoms/' + ROSTER_KID + '?include=boards', '/kingdoms/' + ROSTER_KID + '/ranks?board=alliance_power', '/kingdoms/' + ROSTER_KID + '/ranks?board=alliance'];
  for (const p of tries){
    try {
      const d = await mpGet(env, p);
      const rows = mpFindAllianceRows(d);
      if (rows.length) return rows.slice(0, ROSTER_MAX_ALLY);
    } catch(e){ if (String(e.message) === 'rate-limited') throw e; }
  }
  return [];
}
function mpFindAllianceRows(d){
  const seen = {}, out = [];
  (function walk(x, depth){
    if (!x || depth > 5) return;
    if (Array.isArray(x)){ x.forEach(function(v){ walk(v, depth + 1); }); return; }
    if (typeof x !== 'object') return;
    const tag = x.abbr || x.tag || x.alliance_abbr;
    const looksAlliance = tag && typeof tag === 'string' && !x.governor_id && (x.aid != null || x.count != null || x.member_count != null || x.leader_name != null || x.power != null);
    const inKingdom = x.kid == null || Number(x.kid) === ROSTER_KID;
    // Board rows carry the alliance power as "score" (MightPulse, Dec 2026).
    if (looksAlliance && inKingdom && !seen[tag]){ seen[tag] = 1; out.push({ tag: tag, power: Number(x.score != null ? x.score : x.power) || 0 }); }
    Object.keys(x).forEach(function(k){ if (x[k] && typeof x[k] === 'object') walk(x[k], depth + 1); });
  })(d, 0);
  return out.sort(function(a, b){ return b.power - a.power; }).map(function(a){ return a.tag; });
}
async function mpRoster(env, tag){
  const d = await mpGet(env, '/alliances/' + ROSTER_KID + '/' + encodeURIComponent(tag) + '?include=info,roster');
  const arr = mpArr(d, ['roster','members','players']) || [];
  const a = d.alliance || {};
  mpRoster.lastInfo = { tag: tag, name: a.name || '', power: Number(a.power) || 0, count: a.count || arr.length, leader: a.leader_name || '', rank: a.power_rank || null };
  return arr.map(function(m){ return mpPlayer(m, tag); }).filter(Boolean);
}
async function mpLookup(env, pid){
  // wait=10: a never-seen player is looked up in the game during the call (202 pending if slower).
  const d = await mpGet(env, '/players/' + encodeURIComponent(pid) + '?include=base&wait=10');
  if (d && d.pending) { const e = new Error('pending'); e.pending = true; throw e; }
  const p = (d && (d.player || d.data)) || d;
  const base = (p && p.base) ? Object.assign({}, p, p.base) : p;
  return mpPlayer(base, null);
}

// Full roster sync. Returns a summary; never throws.
async function syncRoster(env, by){
  if (!env.MIGHTPULSE_KEY) return { ok:false, error:'MIGHTPULSE_KEY secret not set' };
  let tags = [], members = [], done = [], errors = [], infos = [];
  try { tags = await mpRefreshKingdom(env); } catch(e){ errors.push('kingdom: ' + e.message); }
  if (!tags.length){ try { tags = await mpAlliances(env); } catch(e){ errors.push('alliances: ' + e.message); } }
  if (!tags.length){ tags = ['FIR','LOC','LYL','KNG','KOV','TLA']; errors.push('alliance list unavailable, used the known six'); }
  for (const tag of tags){
    try { const r = await mpRoster(env, tag); members = members.concat(r); done.push(tag); if (mpRoster.lastInfo) infos.push(mpRoster.lastInfo); }
    catch(e){ errors.push(tag + ': ' + e.message); if (e.message === 'rate-limited') break; }
  }
  if (infos.length) await kvPutJson(env, MPC.alliances, { at: Date.now(), alliances: infos });
  errors = errors.concat(await mpRefreshExtras(env));
  const res = await kingdomStub(env).fetch('https://kingdom/r/sync', { method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ members: members, tags: done, alliances: tags, calls: 1 + done.length, error: errors.join('; ') || null, by: by || 'nightly sync' }) });
  return res.json();
}
async function syncRosterIfDue(env){
  if (!env.MIGHTPULSE_KEY) return;
  const meta = await (await kingdomStub(env).fetch('https://kingdom/r/meta')).json();
  if (meta && meta.syncedAt && Date.now() - meta.syncedAt < ROSTER_SYNC_MS) return;
  await syncRoster(env, 'nightly sync');
}

// ══════════════════════════════════════════════════════════════════════
// MIGHTPULSE CACHE — kingdom overview + 26 leaderboards, alliance infos,
// event results, player cards. Refreshed by cron and stored in KV;
// pages only ever read our copy, so viewing costs no API calls.
// ══════════════════════════════════════════════════════════════════════
const MPC = { kingdom:'mp_kingdom', boards:'mp_boards', alliances:'mp_alliances', events:'mp_events', player:'mp_p_' };
const MP_EVENTS_KEEP = 12;
const MP_EVENTS_HISTORY = 60;          // stored events, newest first (about 6 months)
const MP_PLAYER_TTL = 7200;                // player cards: 2 h, matches MightPulse's own full-profile cooldown

async function kvJson(env, k){ try { const r = await env.SVS_KV.get(k); return r ? JSON.parse(r) : null; } catch(e){ return null; } }
async function kvPutJson(env, k, v, ttl){ await env.SVS_KV.put(k, JSON.stringify(v), ttl ? { expirationTtl: ttl } : undefined); }
function mpNum(v){ const n = Number(v); return isFinite(n) ? n : 0; }

function mpTrimBoard(b){
  const isAlly = b.kind === 'alliance';
  return { key: b.key, type: b.type, name: b.name, kind: b.kind, at: b.captured_at || null,
    rows: (b.rows || []).map(function(r){ return isAlly
      ? { r: r.rank, n: r.name, t: r.abbr, s: mpNum(r.score), m: r.member_count || null }
      : { r: r.rank, n: r.nick_name, t: r.alliance_abbr || '', s: mpNum(r.score), g: r.governor_id || null }; }) };
}
const MP_OVERVIEW_FIELDS = ['name','player_count','active_7d','active_30d','alliance_count','age_days','opened_on','power','avg_power','power_rank','activity_rank','health',
  'power_gain_7d','tc_pushers_7d','gov_power','alliance_power','alliance_kills','kills','hero_total','troop_power','building_power','research_power',
  'hero_equip','governor_gear_power','governor_charm_power','pet_power','master_power',
  'island_prosperity','migrant_score','hero_without_equip','hero_no_equip','single_hero','mystic_trial','active_players'];
function mpOverview(k){ const o = {}; MP_OVERVIEW_FIELDS.forEach(function(f){ if (k[f] != null) o[f] = k[f]; });
  Object.keys(k || {}).forEach(function(f){ if (o[f] == null && /island|migrant|prosperity|without|no_equip/.test(f) && isFinite(Number(k[f]))) o[f] = Number(k[f]); });
  return o; }
// One call: kingdom overview + all leaderboards. Also tells the roster sync which alliances exist.
async function mpRefreshKingdom(env){
  const d = await mpGet(env, '/kingdoms/' + ROSTER_KID + '?include=boards&limit=100');
  const k = d.kingdom || {};
  const overview = mpOverview(k);
  const boards = (Array.isArray(d.boards) ? d.boards : []).map(mpTrimBoard);
  const now = Date.now();
  await kvPutJson(env, MPC.boards, { at: now, boards: boards });
  await kvPutJson(env, MPC.kingdom, { at: now, overview: overview, boards: boards.map(function(b){ return { key: b.key, name: b.name, kind: b.kind, count: b.rows.length }; }) });
  return mpFindAllianceRows(d).slice(0, ROSTER_MAX_ALLY);
}
// Event list (1 call) + the board of each event we have not stored a final copy of.
async function mpRefreshEvents(env){
  const list = await mpGet(env, '/kingdoms/' + ROSTER_KID + '/event-scores');
  const store = (await kvJson(env, MPC.events)) || { events: [] };
  const have = {}; store.events.forEach(function(e){ have[e.id] = e; });
  const out = [];
  for (const e of (list.events || []).slice(0, MP_EVENTS_KEEP)){
    const old = have[e.event_id];
    const snapTs = e.snapshot && e.snapshot.captured_ts;
    if (old && old.snapTs === snapTs && old.rows){ out.push(old); continue; }
    const i = String(e.event_id).indexOf(':'); if (i < 0) continue;
    let rows = [];
    try {
      const b = await mpGet(env, '/kingdoms/' + ROSTER_KID + '/event-scores/' + e.event_id.slice(0, i) + '/' + e.event_id.slice(i + 1) + '?board=overall');
      const ov = (b.boards || [])[0] || {};
      rows = (ov.rows || []).map(function(r){ const c = r.current || {}; return { r: r.rank, s: mpNum(r.score), g: r.governor_id, n: c.nick_name || String(r.governor_id), t: c.alliance_abbr || '' }; });
    } catch(err){ if (old) { out.push(old); continue; } }
    out.push({ id: e.event_id, slug: e.slug, name: e.name, title: e.title, status: e.status, note: e.note || null, begin: e.begin_ts, end: e.end_ts,
      snapTs: snapTs, minBefore: e.snapshot && e.snapshot.minutes_before_end, rows: rows });
  }
  const kept = {}; out.forEach(function(e){ kept[e.id] = 1; });
  store.events.forEach(function(e){ if (e && e.id && !kept[e.id] && e.rows && e.rows.length) out.push(e); });
  out.sort(function(a, b){ return mpEvTime(b) - mpEvTime(a); });
  await kvPutJson(env, MPC.events, { at: Date.now(), events: out.slice(0, MP_EVENTS_HISTORY) });
}
// When an event ended: the dates in its id (slug:YYYY-MM-DD_YYYY-MM-DD), else its timestamps.
function mpEvTime(e){
  const m = /:(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})/.exec(String(e && e.id || ''));
  if (m) return Date.parse(m[2] + 'T00:00:00Z');
  const t = Number(e && (e.end || e.snapTs || e.begin)) || 0; return t < 1e12 ? t * 1000 : t;
}
// Nightly bundle (after the roster): kingdom + boards were fetched by the sync; add events.
async function mpRefreshExtras(env){
  const errs = [];
  try { await mpRefreshEvents(env); } catch(e){ errs.push('events: ' + e.message); }
  return errs;
}

// A MightPulse picture link: absolute https, a site path (/assets/...) or an icon stem. Pictures stay on MightPulse.
function mpIcon(v){
  if (typeof v !== 'string' || !v) return null;
  if (/^https:\/\//.test(v)) return v.slice(0, 400);
  if (/^\/[A-Za-z0-9_\/.-]+$/.test(v)) return 'https://mightpulse.com' + v;
  if (/^[A-Za-z0-9_]+$/.test(v)) return 'https://mightpulse.com/assets/icons/' + v + '.png';
  return null;
}
function mpImg(o){ return o && typeof o === 'object' ? (mpIcon(o.icon) || mpIcon(o.image_url) || mpIcon(o.icon_url) || null) : null; }
function mpEquipIcon(id){ return /^[0-9]{4,10}$/.test(String(id == null ? '' : id)) ? 'https://mightpulse.com/assets/icons/equipment_icon_' + id + '.png' : null; }
// Full player card, on demand (rally leader+, or your own), cached 2 h. v2 = MightPulse player-page layout.
async function mpPlayerCard(env, pid){
  const cached = await kvJson(env, MPC.player + pid);
  if (cached && cached.v === 2) return cached;
  const d = await mpGet(env, '/players/' + encodeURIComponent(pid) + '?include=base,heroes,ranks,gov_gear,troops');
  const p = d.player || {}, al = p.alliance || {}, rk = d.ranks || {}, tr = d.troops || (d.player && d.player.troops) || null;
  const T = function(t){ return t ? { tier: t.tier || null, tg: t.truegold ? (t.truegold_level || 0) : null } : null; };
  const card = {
    v: 2, at: Date.now(), ageS: d.age_seconds || 0,
    base: { id: String(p.governor_id || pid), name: p.nick_name, kid: p.kid, power: p.power, kills: p.kills, tc: p.town_center_level, x: p.x, y: p.y, office: p.office, vip: p.vip,
      avatar: p.avatar_url, tag: al.abbr || '', allyName: al.name || '', rank: al.rank_label || '', allyPower: al.power || null, allyCount: al.count || null,
      flag: mpIcon(al.flag_url), shield: Number(p.shield_endtime) || null, burn: Number(p.burn_endtime) || null },
    stand: { power: rk.power_rank || null, kills: rk.kills_rank || null, tc: rk.town_center_rank || null, migrant: rk.migrant_score == null ? null : rk.migrant_score,
      migrantRank: rk.migrant_rank || null, mt: rk.mystic_trial == null ? null : rk.mystic_trial, mtRank: rk.mystic_rank || null },
    troops: tr ? { inf: T(tr.infantry), cav: T(tr.cavalry), arc: T(tr.archer) } : null,
    heroes: (d.heroes || []).map(function(h){ const x = h.exclusive_gear || null; return {
      id: h.id || null, name: h.name, level: h.level, stars: h.stars, starLabel: h.star_label || null, power: h.power || null, pos: h.position, img: mpImg(h),
      skills: (h.skill_levels || []).map(function(s){ return s.level; }),
      widget: x ? { id: x.id || null, name: x.name, level: x.level, img: mpEquipIcon(x.id) || mpImg(x), attrs: (x.slg_attr || []).map(function(a){ return { label: a.label, value: a.value }; }) } : null,
      gear: (h.gear || []).map(function(g){ return { eid: g.eid || null, sid: g.sid || null, slot: g.slot, name: g.name, enh: g.enhancement_level, refine: g.refine_level, glv: g.gear_level,
        red: !!g.red, q: g.quality_label, qk: g.quality_key || null, troop: g.troop_label || null, img: mpEquipIcon(g.eid) || mpImg(g) }; }) }; }),
    ranks: ((d.ranks && d.ranks.leaderboards) || []).map(function(r){ return { name: r.name, value: r.value, label: r.value_label || null, rank: r.kingdom_rank }; }),
    gov: d.gov_gear ? { hidden: !!d.gov_gear.hidden, message: d.gov_gear.message || null,
      items: (d.gov_gear.items || []).map(function(i){ return { slot: i.slot, name: i.name, q: i.quality, tier: i.tier, star: i.star, str: i.strength_level, img: mpImg(i),
        gems: (i.gems || []).length, gemIds: (i.gems || []).map(function(g){ return g.id; }) }; }) } : null
  };
  await kvPutJson(env, MPC.player + pid, card, MP_PLAYER_TTL);
  return card;
}


// ── Enemy Scout: any kingdom from MightPulse, kept 6 h so repeat views are free ──
const SCOUT_TTL = 21600;
const SCOUT_RECENT = 'mp_scout_recent';
async function scoutKingdom(env, kid, fresh){
  const key = 'mp_scout_k_' + kid;
  let data = fresh ? null : await kvJson(env, key);
  const cached = !!data;
  if (!data){
    const d = await mpGet(env, '/kingdoms/' + kid + '?include=boards&limit=100');
    data = { at: Date.now(), kid: Number(kid), overview: mpOverview(d.kingdom || {}), boards: (Array.isArray(d.boards) ? d.boards : []).map(mpTrimBoard) };
    await kvPutJson(env, key, data, SCOUT_TTL);
  }
  const recent = ((await kvJson(env, SCOUT_RECENT)) || []).filter(function(r){ return String(r.kid) !== String(kid); });
  recent.unshift({ kid: String(kid), name: data.overview.name || '', at: data.at });
  await kvPutJson(env, SCOUT_RECENT, recent.slice(0, 6));
  return { data: data, cached: cached, recent: recent.slice(0, 6) };
}
// Our side for comparison: the nightly cache, never an upstream call.
async function scoutOurs(env){
  const k = await kvJson(env, MPC.kingdom), b = await kvJson(env, MPC.boards);
  if (!k || !b) return null;
  return { at: b.at, overview: k.overview || {}, boards: b.boards || [] };
}
async function scoutAlliance(env, kid, tag){
  const key = 'mp_scout_a_' + kid + '_' + tag;
  const c = await kvJson(env, key); if (c) return c;
  const d = await mpGet(env, '/alliances/' + kid + '/' + encodeURIComponent(tag) + '?include=info,roster');
  const a = d.alliance || {};
  const members = (mpArr(d, ['roster','members','players']) || []).map(function(m){ return mpPlayer(m, tag); }).filter(Boolean)
    .sort(function(x, y){ return y.power - x.power; })
    .map(function(m){ return { id: m.id, name: m.name, power: m.power, kills: m.kills, tc: m.tc, igRank: m.igRank }; });
  const out = { at: Date.now(), tag: tag, name: a.name || '', power: Number(a.power) || 0, count: a.count || members.length, members: members };
  await kvPutJson(env, key, out, SCOUT_TTL);
  return out;
}

// Not in our roster yet (joined since the last sync)? One MightPulse lookup; a
// Kingdom 1057 player is added on the spot. Misses are remembered for 10 minutes
// so a typo or a stranger cannot burn the API quota.
const MP_MISS = new Map();
async function rosterAutoAdd(env, pid){
  if (!env.MIGHTPULSE_KEY) return false;
  const miss = MP_MISS.get(pid); if (miss && Date.now() - miss < 600000) return false;
  try {
    const p = await mpLookup(env, pid);
    if (!p || p.kid !== ROSTER_KID){ MP_MISS.set(pid, Date.now()); return false; }   // 404 throws below, also a miss
    await kingdomStub(env).fetch('https://kingdom/r/add', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(Object.assign({ source:'lookup', by:'login lookup' }, p)) });
    return true;
  } catch(e){ if (!e.pending && /http-404/.test(e.message)) MP_MISS.set(pid, Date.now()); return false; }
}

// Token check against the live account: a role change, PIN reset or block bumps
// the account's session version and kills old tokens. Cached 10 s per isolate;
// admin actions clear the cache at once (other isolates follow within 10 s).
const ACCT_CACHE = new Map();
async function acctCheck(env, pid, sv){
  const k = pid + '|' + sv, c = ACCT_CACHE.get(k);
  if (c && Date.now() - c.at < 10000) return c.role;
  try {
    const d = await (await kingdomStub(env).fetch('https://kingdom/r/check?pid=' + encodeURIComponent(pid) + '&sv=' + encodeURIComponent(sv))).json();
    const role = (d && d.ok) ? d.role : null;
    ACCT_CACHE.set(k, { role: role, at: Date.now() });
    if (ACCT_CACHE.size > 500) ACCT_CACHE.clear();
    return role;
  } catch(e){ return null; }
}

// Keep the gift-code redeemer's list (registered_players) fed from real logins.
async function giftRegister(env, pid, p, role){
  try {
    const raw = await env.SVS_KV.get(PLAYERS_KEY);
    const players = raw ? JSON.parse(raw) : {};
    const cur = players[pid] || {};
    players[pid] = { id: pid, name: (p && p.name) || cur.name || pid, kingdom: 1057, alliance: (p && p.tag) || cur.alliance || null, role: role };
    await env.SVS_KV.put(PLAYERS_KEY, JSON.stringify(players));
  } catch(e){}
}

function stripPw(s){ if (s && typeof s==='object'){ delete s.pw_rallyleader; delete s.pw_r4r5; delete s.pw_admin; } return s; }

function bearer(request){ return (request.headers.get('Authorization')||'').replace(/^Bearer\s+/,''); }

// ═══════════════ DURABLE OBJECT: single source of truth ═══════════════
// All shared state (Battle Strategy + Minister Spots) lives here instead of KV.
// A Durable Object handles one request at a time and its storage is strongly
// consistent, so read-modify-write is atomic and there are no stale edge reads.
// State is cached in memory between requests, so reads cost zero storage rows.
// Top-level keys that are id-keyed maps. The DO merges these entry-by-entry, so two
// people touching different entries (different leaders, different players) can never
// overwrite each other. A null entry is a tombstone = delete. Wholesale replacement
// requires an explicit _replace directive (used by admin "clear all submissions").
const MERGE_KEYS = ['rally', 'teamRally', 'msSubmissionsByPlayer', 'msAllocByBoard'];

// Minimum role required to write each top-level key. Anything not listed is admin-only:
// deny by default, so a new key can't accidentally be world-writable.
const ROLE_RANK = { member: 1, rallyleader: 2, r4r5: 3, admin: 4 };
const KEY_MIN_ROLE = {
  // Battle Strategy — rally leaders and up
  leaders: 'rallyleader', teams: 'rallyleader', alliances: 'rallyleader',
  garrisonAllianceName: 'rallyleader', attackAllianceName: 'rallyleader',
  bsMultiSched: 'rallyleader',
  rally: 'rallyleader', teamRally: 'rallyleader', petPlans: 'rallyleader',
  bsSetup: 'rallyleader', bsFrozen: 'rallyleader', finalCalc: 'rallyleader',
  // Manage Spots — R4/R5 and up
  msAllocByBoard: 'r4r5', msLastAllocation: 'r4r5', msAuditLog: 'r4r5',
  // Submissions are owner-scoped; the per-entry rules in /put do the real work.
  msSubmissionsByPlayer: 'member',
  // msDeadline, msAuto, pw_* : absent => admin only
};
function canWriteKey(role, key){
  const need = KEY_MIN_ROLE[key] || 'admin';
  return (ROLE_RANK[role] || 0) >= ROLE_RANK[need];
}

function kingdomStub(env){
  return env.KINGDOM.get(env.KINGDOM.idFromName('1057'));
}

export class KingdomState {
  constructor(ctx, env){
    this.ctx = ctx;
    this.env = env;
    this.st = null;   // in-memory copy of the shared state
    this.rev = 0;     // bumped on every successful write
    this.ready = false;
    // Handled by the runtime without waking the object: free, and it keeps the DO
    // hibernating so we are not billed for duration while 50 sockets sit idle.
    try {
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
    } catch(e){}
  }

  // Applies a patch to in-memory state. MERGE_KEYS are merged entry-by-entry;
  // everything else is replaced wholesale. Returns true if anything changed.
  applyPatch(patch, replaceKeys, role){
    const replace = Array.isArray(replaceKeys) ? replaceKeys : [];
    let touched = false;
    for (const k of Object.keys(patch)){
      if (k === '_rev' || k === '_baseRev' || k === '_replace') continue;
      // msSubmissions is derived from msSubmissionsByPlayer — never trust the client's copy.
      if (k === 'msSubmissions') continue;
      // Not your key. Drop it rather than 403: a member's browser may still send an
      // incidental battle key, and we don't want to spam them with errors for it. The
      // deliberate actions (clear-all, deadline, someone else's submission) still 403.
      if (role && !canWriteKey(role, k)) continue;
      const v = patch[k];
      if (MERGE_KEYS.indexOf(k) >= 0 && replace.indexOf(k) < 0
          && v && typeof v === 'object' && !Array.isArray(v)){
        const cur = (this.st[k] && typeof this.st[k] === 'object') ? this.st[k] : {};
        for (const id of Object.keys(v)){
          if (v[id] === null) delete cur[id]; else cur[id] = v[id];
        }
        this.st[k] = cur;
      } else {
        this.st[k] = v;
      }
      touched = true;
    }
    // Keep the derived list in step with the authoritative map.
    if (touched && patch.msSubmissionsByPlayer) {
      this.st.msSubmissions = Object.values(this.st.msSubmissionsByPlayer || {});
    }
    return touched;
  }

  // ── Pet plans fire on the SERVER, on an alarm ────────────────────────────────
  // Previously whichever browser happened to be awake at the plan's UTC time did the
  // firing. If nobody had a visible tab, the plan didn't fire at all — and then fired
  // LATE when someone next opened the app, burning the buff at the wrong moment.
  // The object now wakes itself at the planned instant, whether or not anyone is looking.
  // A Durable Object has exactly ONE alarm. Two unrelated features need exact-time
  // wake-ups — pet plans and Minister allocation — so the alarm is set to whichever
  // comes first, and alarm() runs whatever is actually due.
  async scheduleAlarm(){
    const plans = Array.isArray(this.st.petPlans) ? this.st.petPlans : [];
    let next = null;
    plans.forEach(function(p){
      if (!p || p.fired || typeof p.targetMs !== 'number') return;
      if (next === null || p.targetMs < next) next = p.targetMs;
    });
    try {
      const msAt = msNextAutomationAtSrv(this.st);
      if (msAt !== null && (next === null || msAt < next)) next = msAt;
    } catch(e){}
    const cur = await this.ctx.storage.getAlarm();
    if (next === null){ if (cur !== null) await this.ctx.storage.deleteAlarm(); return; }
    if (cur !== next) await this.ctx.storage.setAlarm(next);
  }

  firePetPlans(){
    const plans = Array.isArray(this.st.petPlans) ? this.st.petPlans : [];
    if (!plans.length) return false;
    const leaders = Array.isArray(this.st.leaders) ? this.st.leaders : [];
    const now = Date.now();
    let changed = false;
    plans.forEach(function(p){
      if (!p || p.fired || typeof p.targetMs !== 'number' || now < p.targetMs) return;
      // Don't resurrect a plan we somehow slept through (deploy, long outage). Firing a
      // pet buff 40 minutes late is worse than not firing it — just retire the plan.
      const late = now - p.targetMs;
      if (late <= 300000){
        (p.leaderIds || []).forEach(function(id){
          const l = leaders.find(function(x){ return x && x.id === id; });
          if (!l) return;
          if (!l.pet) l.pet = { active:false, startMs:null };
          l.pet.active = true;
          // Anchor to the PLANNED instant, not to whenever the alarm actually woke,
          // so every client counts the same duration down.
          l.pet.startMs = p.targetMs;
        });
      }
      p.fired = true;
      changed = true;
    });
    if (changed){ this.st.petPlans = plans; this.st.leaders = leaders; }
    return changed;
  }

  async alarm(){
    await this.init();
    if (this.firePetPlans()){
      await this.persist();
      this.broadcast({
        type: 'patch', rev: this.rev, now: Date.now(), replace: [], from: null,
        patch: { leaders: this.st.leaders, petPlans: this.st.petPlans }
      });
    }
    // Minister clear-out / allocation, at the exact time the UI advertises.
    try {
      if (msAutomationTick(this.st)){
        await this.persist();
        await this.mirrorToKV();
        this.broadcast({ type:'hello', rev:this.rev, now:Date.now(), state:this.snapshot() });
      }
    } catch(e){ console.error('ms automation (alarm) failed:', e && e.message); }
    await this.scheduleAlarm();
  }

  // Rollback insurance. Throttled to at most hourly so it cannot approach the
  // free-tier KV write cap however busy the kingdom gets.
  async mirrorToKV(){
    const now = Date.now();
    if (this._lastKv && (now - this._lastKv) < 3600000) return;
    this._lastKv = now;
    try { await this.env.SVS_KV.put(STATE_KEY, JSON.stringify(this.st)); } catch(e){}
  }

  // Push a change to every connected client. Outgoing WebSocket messages are free,
  // so fanning a single edit out to 50 spectators costs nothing.
  broadcast(payload){
    const msg = JSON.stringify(payload);
    this.ctx.getWebSockets().forEach(function(ws){
      try { ws.send(msg); } catch(e){}
    });
  }

  snapshot(){
    const s = stripPw(JSON.parse(JSON.stringify(this.st)));
    delete s.bstatByPlayer; delete s.bstatWeights;   // retired feature, never broadcast
    s._rev = this.rev;
    s._now = Date.now();
    return s;
  }

  // Clients never write over the socket — writes go through PUT /state, which already
  // carries auth. The socket is a one-way push channel.
  async webSocketMessage(ws, message){
    if (message === 'ping') { try { ws.send('pong'); } catch(e){} }
  }
  async webSocketClose(ws, code, reason, wasClean){ try { ws.close(code, 'closing'); } catch(e){} }
  async webSocketError(ws, err){}

  // Loads state into memory once per wake. On the very first wake ever, seeds
  // itself from the legacy KV blob so no data is lost during the cutover.
  async init(){
    if (this.ready) return;
    await this.ctx.blockConcurrencyWhile(async () => {
      if (this.ready) return;
      let st = await this.ctx.storage.get('state');
      let rv = await this.ctx.storage.get('rev');
      if (st === undefined || st === null){
        let seed = {};
        try {
          const raw = await this.env.SVS_KV.get(STATE_KEY);
          if (raw) seed = JSON.parse(raw) || {};
        } catch(e){ seed = {}; }
        st = seed; rv = 1;
        await this.ctx.storage.put({ state: st, rev: rv, seededAt: Date.now() });
      }
      this.st = st || {};
      this.rev = rv || 1;
      // Battle Stats was retired (site v2): drop its data; it is gone after the next write.
      delete this.st.bstatByPlayer; delete this.st.bstatWeights;
      this.ready = true;
    });
    await this.scheduleAlarm();
  }

  async persist(){
    this.rev++;
    await this.ctx.storage.put({ state: this.st, rev: this.rev });
    return this.rev;
  }

  async fetch(request){
    await this.init();
    const url = new URL(request.url);

    if (url.pathname === '/rev'){
      return json({ ok:true, rev:this.rev });
    }

    // Password check happens INSIDE the object so the secret never leaves it.
    // (Phase 1 moved state into the DO but /auth was still reading passwords from the
    // old KV blob, which the cron only refreshes every 30 min — so a password change
    // took up to half an hour to take effect. Fixed here.)
    // Roster + accounts (login, PINs, roles) — own storage keys, never this.st.
    if (url.pathname.startsWith('/r/')) return this.rosterRoute(url, request);

    if (url.pathname === '/get'){
      return json(this.snapshot());
    }

    // WebSocket upgrade. Hibernatable: the DO can be evicted while sockets stay open.
    if (url.pathname === '/ws'){
      if ((request.headers.get('Upgrade') || '').toLowerCase() !== 'websocket'){
        return new Response('expected websocket', {status:426});
      }
      const pair = new WebSocketPair();
      const client = pair[0], server = pair[1];
      this.ctx.acceptWebSocket(server);
      try {
        server.send(JSON.stringify({ type:'hello', rev:this.rev, now:Date.now(), state:this.snapshot() }));
      } catch(e){}
      return new Response(null, { status:101, webSocket: client });
    }

    if (url.pathname === '/put'){
      let body = {}; try { body = await request.json(); } catch(e){}
      const role  = body.role || null;
      const pid   = body.pid ? String(body.pid) : null;
      const tokenVerified = !!body.verified;
      const from  = body.client || null;   // who sent this — so we can skip echoing it back
      const patch = body.patch && typeof body.patch === 'object' ? body.patch : {};
      const baseRev = (typeof body.baseRev === 'number') ? body.baseRev : null;
      const revBefore = this.rev;

      // ── Admin-only guards (moved here from the Worker: they need current state) ──
      // A bulk "Run Allocation" pass, clearing/reducing submissions, or changing the
      // manual deadline / KvK Day-1 override are Admin-only. A single manage-board edit
      // (assign/swap/pin/unpin/undo by R4/R5) is NOT flagged, so those still go through.
      const bulkAllocation = patch.msActionHint === 'runAllocation';
      const oldSubs = this.st.msSubmissionsByPlayer ? Object.keys(this.st.msSubmissionsByPlayer).length : 0;
      const subsReduced = ('msSubmissionsByPlayer' in patch)
        && (patch.msSubmissionsByPlayer ? Object.keys(patch.msSubmissionsByPlayer).length : 0) < oldSubs;
      const deadlineChanged = ('msDeadline' in patch)
        && (patch.msDeadline||null) !== (this.st.msDeadline||null);
      const overrideChanged = false;   // Force-KvK-Day-1 removed
      if ((bulkAllocation || subsReduced || deadlineChanged || overrideChanged) && role !== 'admin'){
        return json({ ok:false, error:'admin-required' }, 403);
      }

      const replaceKeys = Array.isArray(body.replace) ? body.replace : [];

      // ── Minister Spots submissions belong to the player who made them ──────────
      // A submission's CONTENT (hours, TrueGold, commitments) may only ever be written
      // by its owner. Not by R4/R5, not by admin. What R4/R5 and admin *can* do is put
      // someone on the bench (a zero-hours stub) so they become eligible for a spot,
      // or take them off it. That is the whole of their power here.
      const subs = patch.msSubmissionsByPlayer;
      if (subs && typeof subs === 'object' && !Array.isArray(subs)) {
        const isAdmin = (role === 'admin');
        const isManager = isAdmin || (role === 'r4r5');
        const current = this.st.msSubmissionsByPlayer || {};

        // Wiping every submission is an admin action.
        if (replaceKeys.indexOf('msSubmissionsByPlayer') >= 0 && !isAdmin) {
          return json({ ok:false, error:'admin-required' }, 403);
        }

        for (const key of Object.keys(subs)) {
          const v = subs[key];

          if (pid && key === pid) {
            // Your own submission.
            if (v !== null) {
              if (String(v.playerId || '') !== pid) {
                return json({ ok:false, error:'submission-identity-mismatch' }, 403);
              }
              // Logged in during a KingShot outage: your id was typed, not proven. You
              // may file a new submission, but you may NOT overwrite a verified one —
              // otherwise an outage would be an open door to stealing someone's spot.
              const existing = current[key];
              if (!tokenVerified && existing && !existing._unverified) {
                return json({ ok:false, error:'verify-required' }, 403);
              }
              // Stamp trust on the server. The client does not get to claim this.
              if (tokenVerified) delete v._unverified; else v._unverified = true;
            }
            continue;
          }

          // Somebody else's submission.
          if (!isManager) return json({ ok:false, error:'submission-not-yours' }, 403);
          if (v === null) continue;                       // removing from the bench is fine
          if (!v._addedManually || !isBenchStub(v)) {
            return json({ ok:false, error:'cannot-author-submission' }, 403);
          }
          const existing = current[key];
          if (existing && !existing._addedManually) {
            return json({ ok:false, error:'would-overwrite-real-submission' }, 403);
          }
        }
      }

      // Battle Stats was retired: ignore anything an old browser still sends.
      delete patch.bstatByPlayer; delete patch.bstatWeights;


      // The action hint is a one-shot signal for this write only — never persist it.
      delete patch.msActionHint;
      // Passwords are server-side only; a non-admin may never set them.
      if (role !== 'admin'){
        delete patch.pw_rallyleader; delete patch.pw_r4r5; delete patch.pw_admin;
      }

      // Merge only the keys the client actually changed. Keys it did not send are
      // left untouched — so a Battle Strategy edit can no longer erase a Minister
      // Spots submission that landed in the meantime.
      const touched = this.applyPatch(patch, replaceKeys, role);
      if (touched) await this.persist();
      // A plan may have been added or removed — make sure the alarm matches.
      // Re-arm on every patch: an admin editing msBoardAllocAt / msBoardDeadlines /
      // msBoardDeadlines moves the next wake-up just as much as a pet plan does.
      await this.scheduleAlarm();

      // Push the change to everyone else, right now. This is what replaces polling.
      if (touched){
        this.broadcast({ type:'patch', rev:this.rev, now:Date.now(), patch:patch, replace:replaceKeys, from:from });
      }

      const conflict = (baseRev !== null && baseRev !== revBefore);
      const out = { ok:true, rev:this.rev, now:Date.now(), conflict:conflict };
      // Someone else wrote while this client was editing — hand back the merged
      // truth so it re-syncs immediately rather than waiting for the next poll.
      if (conflict) out.state = this.snapshot();
      return json(out);
    }

    if (url.pathname === '/automation'){
      const changed = msAutomationTick(this.st);
      if (changed){
        await this.persist();
        this.broadcast({ type:'hello', rev:this.rev, now:Date.now(), state:this.snapshot() });
      }
      await this.mirrorToKV();
      await this.scheduleAlarm();
      return json({ ok:true, rev:this.rev, changed:changed });
    }

    return json({ ok:false, error:'not-found' }, 404);
  }
}
// ═══════════════════════════════════════════════════════════════

// ── KingdomState: roster + accounts. Stored under 'roster' / 'accounts' /
//    'rosterMeta' / 'rosterAudit' — separate from this.st on purpose.
const ROSTER_DO = {
  async rLoad(){
    if (this.R) return this.R;
    const g = await this.ctx.storage.get(['roster','accounts','rosterMeta','rosterAudit']);
    this.R = { roster: g.get('roster') || null, accounts: g.get('accounts') || null, meta: g.get('rosterMeta') || {}, audit: g.get('rosterAudit') || [] };
    if (!this.R.roster || !this.R.accounts) await this.rSeed();
    return this.R;
  },
  // First run: carry over everyone who registered under the old login, with the
  // role they last logged in as, so existing leaders keep their role.
  async rSeed(){
    const R = this.R, now = Date.now();
    R.roster = R.roster || {}; R.accounts = R.accounts || {};
    let legacy = {};
    try { const raw = await this.env.SVS_KV.get(PLAYERS_KEY); legacy = raw ? JSON.parse(raw) : {}; } catch(e){}
    for (const id of Object.keys(legacy)){
      const p = legacy[id]; if (!p || !/^[0-9]{4,20}$/.test(String(id))) continue;
      if (!R.roster[id]) R.roster[id] = { id: String(id), name: p.name || String(id), tag: p.alliance || '', kid: ROSTER_KID, power: 0, tc: null, source: 'legacy', addedAt: now, seenAt: now };
      const role = (p.role === 'r4r5' || p.role === 'rallyleader') ? p.role : 'member';
      if (!R.accounts[id]) R.accounts[id] = { role: role, sv: 1 };
    }
    if (!R.accounts[ADMIN_PID_SRV]) R.accounts[ADMIN_PID_SRV] = { role: 'admin', sv: 1 };
    if (!R.roster[ADMIN_PID_SRV]) R.roster[ADMIN_PID_SRV] = { id: ADMIN_PID_SRV, name: 'Admin', tag: '', kid: ROSTER_KID, source: 'legacy', addedAt: now, seenAt: now };
    this.rAudit('Roster created: ' + Object.keys(R.roster).length + ' players carried over from the old login', 'system');
    await this.rSave(['roster','accounts','audit']);
  },
  async rSave(which){
    const R = this.R, put = {};
    if (which.indexOf('roster') >= 0) put.roster = R.roster;
    if (which.indexOf('accounts') >= 0) put.accounts = R.accounts;
    if (which.indexOf('meta') >= 0) put.rosterMeta = R.meta;
    if (which.indexOf('audit') >= 0) put.rosterAudit = R.audit;
    await this.ctx.storage.put(put);
  },
  rAudit(t, by){ this.R.audit.unshift({ t: t, by: by || '', at: Date.now() }); if (this.R.audit.length > 200) this.R.audit.length = 200; },
  rAcct(pid){
    const a = this.R.accounts[pid] || { role: 'member', sv: 1 };
    if (pid === ADMIN_PID_SRV) a.role = 'admin';
    return a;
  },
  rPub(p, a){
    return { id: p.id, name: p.name, tag: p.tag || '', power: p.power || 0, tc: p.tc || null, avatar: p.avatar || null,
      role: a.role, lastLogin: a.lastLogin || null, source: p.source || 'sync', left: !!p.left, seenAt: p.seenAt || null,
      kills: p.kills || 0, igRank: p.igRank || '', movedAt: p.movedAt || null };
  },

  async rosterRoute(url, request){
    const R = await this.rLoad();
    let b = {}; if (request.method === 'POST'){ try { b = await request.json(); } catch(e){} }
    const path = url.pathname.slice(3);
    if (path === 'meta') return json(R.meta);
    if (path === 'check') return json(this.rCheck(url.searchParams.get('pid'), url.searchParams.get('sv')));
    if (path === 'login') return json(await this.rLogin(String(b.pid || ''), b.pin, b.newPin));
    if (path === 'player'){ const p = R.roster[url.searchParams.get('id')]; return json(p && !p.blocked ? { ok:true, player: this.rPub(p, this.rAcct(p.id)) } : { ok:false }); }
    if (path === 'forgot') return json(await this.rForgot(String(b.pid || '')));
    if (path === 'list') return json(this.rList(url.searchParams.get('full') === '1'));
    if (path === 'sync') return json(await this.rSync(b));
    if (path === 'add') return json(await this.rAdd(b));
    if (path === 'admin') return json(await this.rAdmin(b));
    return json({ ok:false, error:'not-found' }, 404);
  },

  rCheck(pid, sv){
    const p = this.R.roster[pid], a = this.rAcct(pid);
    if (!p || p.blocked) return { ok:false };
    if (String(a.sv || 1) !== String(sv)) return { ok:false };
    return { ok:true, role: a.role };
  },

  async rLogin(pid, pin, newPin){
    const R = this.R, p = R.roster[pid];
    if (!p) return { status:'not-found' };
    if (p.blocked) return { status:'not-found' };
    const a = this.rAcct(pid), player = this.rPub(p, a), now = Date.now();
    R.accounts[pid] = a;
    const ok = async function(self){ a.lastLogin = now; await self.rSave(['accounts']); return { status:'ok', role: a.role, sv: a.sv || 1, player: player }; };
    if (a.role === 'member') return ok(this);
    if (a.lockUntil && a.lockUntil > now) return { status:'locked', until: a.lockUntil, player: player, role: a.role };
    if (!a.pinHash){
      if (!newPin) return { status:'pin-setup', player: player, role: a.role };
      if (!pinValid(newPin)) return { status:'pin-setup', error:'bad-format', player: player, role: a.role };
      a.pinSalt = pinSalt(); a.pinHash = await pinHash(newPin, a.pinSalt); a.resetReq = null; a.fails = 0;
      this.rAudit(p.name + ' chose a PIN', p.name);
      await this.rSave(['audit']);
      return ok(this);
    }
    if (!pin) return { status:'pin-required', player: player, role: a.role };
    if (pinValid(pin) && safeEq(await pinHash(pin, a.pinSalt), a.pinHash)){ a.fails = 0; a.lockUntil = null;
      if (newPin != null){
        if (!pinValid(newPin)){ await this.rSave(['accounts']); return { status:'bad-new-pin', player: player, role: a.role }; }
        a.pinSalt = pinSalt(); a.pinHash = await pinHash(newPin, a.pinSalt); a.sv = (a.sv || 1) + 1;
        this.rAudit(p.name + ' changed their PIN', p.name); await this.rSave(['audit']);
      }
      return ok(this); }
    a.fails = (a.fails || 0) + 1;
    if (a.fails >= PIN_MAX_FAILS){
      a.fails = 0; a.lockUntil = now + PIN_LOCK_MS; a.lockCount = (a.lockCount || 0) + 1;
      this.rAudit(p.name + ' locked for 15 min after ' + PIN_MAX_FAILS + ' wrong PINs', 'system');
      await this.rSave(['accounts','audit']);
      return { status:'locked', until: a.lockUntil, player: player, role: a.role };
    }
    await this.rSave(['accounts']);
    return { status:'bad-pin', left: PIN_MAX_FAILS - a.fails, player: player, role: a.role };
  },

  async rForgot(pid){
    const p = this.R.roster[pid], a = this.R.accounts[pid];
    if (p && a && a.pinHash && a.role !== 'member' && !a.resetReq){
      a.resetReq = Date.now(); this.rAudit(p.name + ' asked for a PIN reset', p.name);
      await this.rSave(['accounts','audit']);
    }
    return { ok:true };   // same answer either way: does not reveal who has a PIN
  },

  rList(full){
    const R = this.R, out = [];
    for (const id of Object.keys(R.roster)){
      const p = R.roster[id], a = this.rAcct(id);
      if (!full && (p.blocked || p.left)) continue;
      const row = this.rPub(p, a);
      if (full){
        row.blocked = !!p.blocked; row.resetReq = a.resetReq || null;
        row.pin = a.role === 'member' ? 'none' : (a.pinHash ? 'set' : 'waiting');
      }
      out.push(row);
    }
    return { ok:true, players: out, meta: R.meta, audit: full ? R.audit.slice(0, 60) : undefined };
  },

  async rSync(b){
    const R = this.R, now = Date.now(), seen = {}, tags = Array.isArray(b.tags) ? b.tags : [];
    let joined = 0, left = 0;
    (Array.isArray(b.members) ? b.members : []).forEach(function(m){
      if (!m || !m.id || m.kid !== ROSTER_KID) return;
      seen[m.id] = 1;
      const cur = R.roster[m.id];
      if (!cur) joined++;
      const moved = !cur || (Number(cur.power) || 0) !== (Number(m.power) || 0) || (Number(cur.kills) || 0) !== (Number(m.kills) || 0) || (cur.tc || null) !== (m.tc || null);
      R.roster[m.id] = Object.assign({}, cur || {}, m, { source: (cur && cur.source === 'manual') ? 'manual' : 'sync', left: false, seenAt: now, addedAt: (cur && cur.addedAt) || now, blocked: !!(cur && cur.blocked),
        movedAt: moved ? now : ((cur && cur.movedAt) || null) });
    });
    for (const id of Object.keys(R.roster)){
      const p = R.roster[id];
      if (!seen[id] && !p.left && p.source !== 'manual' && p.source !== 'legacy' && tags.indexOf(p.tag) >= 0){ p.left = true; left++; }
    }
    R.meta = { syncedAt: now, trackSince: (R.meta && R.meta.trackSince) || now, alliances: b.alliances || tags, lastSync: { joined: joined, left: left, calls: b.calls || 0, members: Object.keys(seen).length, error: b.error || null } };
    if (Object.keys(seen).length) this.rAudit((b.by || 'Sync') + ': ' + Object.keys(seen).length + ' players, +' + joined + ', -' + left + (b.error ? ' (' + b.error + ')' : ''), 'system');
    else this.rAudit((b.by || 'Sync') + ' got no players' + (b.error ? ': ' + b.error : ''), 'system');
    await this.rSave(['roster','meta','audit']);
    return { ok: Object.keys(seen).length > 0, meta: R.meta };
  },

  async rAdd(b){
    const R = this.R, id = String(b.id || '');
    if (!/^[0-9]{4,20}$/.test(id) || !b.name) return { ok:false, error:'bad-input' };
    const cur = R.roster[id] || {}, now = Date.now();
    R.roster[id] = Object.assign({}, cur, { id: id, name: String(b.name).slice(0, 40), tag: String(b.tag || cur.tag || '').slice(0, 8), kid: ROSTER_KID,
      power: Number(b.power) || cur.power || 0, tc: b.tc || cur.tc || null, avatar: b.avatar || cur.avatar || null,
      source: b.source || 'manual', left: false, blocked: false, addedAt: cur.addedAt || now, seenAt: now });
    this.rAudit((b.by || 'Admin') + ' added ' + R.roster[id].name + ' (' + id + ')', b.by);
    await this.rSave(['roster','audit']);
    return { ok:true };
  },

  async rAdmin(b){
    const R = this.R, pid = String(b.pid || ''), p = R.roster[pid], by = b.by || 'Admin';
    if (!p) return { ok:false, error:'unknown-player' };
    if (pid === ADMIN_PID_SRV) return { ok:false, error:'admin-locked' };
    const a = this.rAcct(pid); R.accounts[pid] = a;
    if (b.action === 'role'){
      if (ROLES_ASSIGNABLE.indexOf(b.role) < 0) return { ok:false, error:'bad-role' };
      if (a.role === b.role) return { ok:true };
      a.role = b.role; a.sv = (a.sv || 1) + 1;
      if (b.role === 'member'){ a.pinHash = null; a.pinSalt = null; a.resetReq = null; }
      this.rAudit(by + ' set ' + p.name + ' to ' + b.role + (b.role === 'member' ? ' (PIN removed)' : ''), by);
    } else if (b.action === 'clear-pin'){
      a.pinHash = null; a.pinSalt = null; a.resetReq = null; a.fails = 0; a.lockUntil = null; a.sv = (a.sv || 1) + 1;
      this.rAudit(by + ' cleared the PIN for ' + p.name, by);
    } else if (b.action === 'dismiss-reset'){
      a.resetReq = null; this.rAudit(by + ' dismissed the PIN reset request from ' + p.name, by);
    } else if (b.action === 'block' || b.action === 'unblock'){
      p.blocked = b.action === 'block'; a.sv = (a.sv || 1) + 1;
      this.rAudit(by + ' ' + b.action + 'ed ' + p.name, by);
    } else return { ok:false, error:'bad-action' };
    await this.rSave(['roster','accounts','audit']);
    return { ok:true };
  }
};
Object.assign(KingdomState.prototype, ROSTER_DO);

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method==='OPTIONS') return new Response(null,{headers:cors()});

    // KingShot player lookup proxy
    // Register verified player
    if (url.pathname==='/register-player' && request.method==='POST') {
      const _who = await verifyTokenFull(env, bearer(request));
      if (!_who) return json({ok:false,error:'unauthorized'},401);
      try {
        const {id,name,kingdom,alliance} = await request.json();
        const role = _who.role;
        if (!id || kingdom!==1057 || String(id) !== _who.pid) return json({ok:false},400);
        const raw = await env.SVS_KV.get(PLAYERS_KEY);
        const players = raw ? JSON.parse(raw) : {};
        const existing = players[String(id)];
        players[String(id)] = {
          id:String(id), name, kingdom,
          alliance: (existing && existing.alliance) ? existing.alliance : (alliance||null),
          role: role||'member'
        };
        await env.SVS_KV.put(PLAYERS_KEY, JSON.stringify(players));
        return json({ok:true});
      } catch(e) { return json({ok:false,error:e.message},400); }
    }

    // Get stored alliance for a player
    if (url.pathname==='/player-alliance' && request.method==='GET') {
      if (!(await verifyTokenFull(env, bearer(request)))) return json({alliance:null},401);
      const id = url.searchParams.get('id');
      if (!id) return json({alliance:null});
      const raw = await env.SVS_KV.get(PLAYERS_KEY);
      const players = raw ? JSON.parse(raw) : {};
      const p = players[String(id)];
      return json({alliance: p ? (p.alliance||null) : null});
    }

    // List all players (admin)
    if (url.pathname==='/player-list' && request.method==='GET') {
      const _who = await verifyTokenFull(env, bearer(request));
      if (!_who || ROLE_RANK[_who.role] < ROLE_RANK.r4r5) return json({ok:false,error:'unauthorized',players:{}},401);
      const raw = await env.SVS_KV.get(PLAYERS_KEY);
      return json({players: raw ? JSON.parse(raw) : {}});
    }

    // Update player alliance (admin)
    // ── Images from R2 bucket: GET /img/<key>  (e.g. /img/pets/cave-bear.png) ──
    if (url.pathname.startsWith('/img/') && request.method==='GET') {
      if (!env.IMG) return new Response('Image storage not configured (R2 binding "IMG" missing)', {status:500});
      const key = decodeURIComponent(url.pathname.slice(5));
      if (!key || key.includes('..')) return new Response('Bad key', {status:400});
      const inm = request.headers.get('If-None-Match');
      const obj = await env.IMG.get(key);
      if (!obj) return new Response('Image not found: ' + key, {status:404});
      if (inm && obj.httpEtag && inm === obj.httpEtag) {
        return new Response(null, {status:304, headers:{'ETag':obj.httpEtag,'Cache-Control':'public, max-age=86400, s-maxage=604800'}});
      }
      const ext = key.split('.').pop().toLowerCase();
      const types = {png:'image/png',webp:'image/webp',jpg:'image/jpeg',jpeg:'image/jpeg',gif:'image/gif',svg:'image/svg+xml',avif:'image/avif'};
      const ct = (obj.httpMetadata && obj.httpMetadata.contentType) || types[ext] || 'application/octet-stream';
      return new Response(obj.body, { headers: {
        'Content-Type': ct,
        'Cache-Control': 'public, max-age=86400, s-maxage=604800',
        'ETag': obj.httpEtag || ''
      }});
    }

    if (url.pathname==='/update-player' && request.method==='POST') {
      const _role = await verifyToken(env, bearer(request));
      if (_role!=='admin' && _role!=='r4r5') return json({ok:false,error:'unauthorized'},401);
      try {
        const {id,alliance} = await request.json();
        const raw = await env.SVS_KV.get(PLAYERS_KEY);
        const players = raw ? JSON.parse(raw) : {};
        if (players[String(id)]) players[String(id)].alliance = alliance;
        await env.SVS_KV.put(PLAYERS_KEY, JSON.stringify(players));
        return json({ok:true});
      } catch(e) { return json({ok:false},400); }
    }

    // Remove player (admin)
    if (url.pathname==='/remove-player' && request.method==='POST') {
      const _role = await verifyToken(env, bearer(request));
      if (_role!=='admin' && _role!=='r4r5') return json({ok:false,error:'unauthorized'},401);
      try {
        const {id} = await request.json();
        const raw = await env.SVS_KV.get(PLAYERS_KEY);
        const players = raw ? JSON.parse(raw) : {};
        delete players[String(id)];
        await env.SVS_KV.put(PLAYERS_KEY, JSON.stringify(players));
        return json({ok:true});
      } catch(e) { return json({ok:false},400); }
    }

    // Manual admin redeem (runs full queue)
    if (url.pathname==='/admin-redeem' && request.method==='POST') {
      try {
        let adminKey = null; try { adminKey = (await request.json()).adminKey; } catch(e) {}
        const state = await env.SVS_KV.get(STATE_KEY);
        const stateData = state ? JSON.parse(state) : {};
        const _tokRole = await verifyToken(env, bearer(request));
        if (_tokRole !== 'admin') return json({ok:false,message:'Unauthorized'},401);
        const result = await runFull(env);
        return json(result);
      } catch(e) { return json({ok:false,message:e.message},500); }
    }
    
    // ══════════════════════════════════════════════════════════
    // ENEMY SCOUT (admin) — read from MightPulse, cached 6 h in KV.
    //   GET  /scout/recent                → last scouted kingdoms
    //   GET  /scout/kingdom?kid=[&fresh=1] → enemy overview + boards (1 call) and our cached side
    //   GET  /scout/alliance?kid=&tag=    → one alliance roster (1 call)
    //   GET  /scout/player?id=            → full player card (1 call, 2 h)
    //   POST /scout/brief                 → server-side Claude war brief
    // ══════════════════════════════════════════════════════════
    if (url.pathname.startsWith('/scout/')) {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false,error:'unauthorized'},401);
      if (who.role !== 'admin') return json({ok:false,error:'admin-required'},403);
      const kid = (url.searchParams.get('kid')||'').replace(/[^0-9]/g,'').slice(0,5);
      const needKey = !env.MIGHTPULSE_KEY && /^\/scout\/(kingdom|alliance|player)$/.test(url.pathname);
      if (needKey) return json({ok:false,error:'MIGHTPULSE_KEY secret not set'});

      if (url.pathname==='/scout/recent') return json({ ok:true, recent: (await kvJson(env, SCOUT_RECENT)) || [] });

      if (url.pathname==='/scout/kingdom') {
        if (!kid) return json({ok:false,error:'kid required'},400);
        try {
          const r = await scoutKingdom(env, kid, url.searchParams.get('fresh')==='1');
          return json({ ok:true, cached: r.cached, enemy: r.data, ours: await scoutOurs(env), recent: r.recent });
        } catch(e){ return json({ ok:false, error: e.message }); }
      }
      if (url.pathname==='/scout/alliance') {
        const tag = String(url.searchParams.get('tag')||'').slice(0,8);
        if (!kid || !tag) return json({ok:false,error:'kid and tag required'},400);
        try { return json({ ok:true, alliance: await scoutAlliance(env, kid, tag) }); }
        catch(e){ return json({ ok:false, error: e.message }); }
      }
      if (url.pathname==='/scout/player') {
        const id = String(url.searchParams.get('id')||'');
        if (!/^[0-9]{4,20}$/.test(id)) return json({ok:false,error:'bad-id'},400);
        try { return json({ ok:true, card: await mpPlayerCard(env, id) }); }
        catch(e){ return json({ ok:false, error: e.message }); }
      }

      // POST /scout/brief   { payload:{...computed analysis...} }  -> server-side Claude, key stays private
      if (url.pathname==='/scout/brief' && request.method==='POST') {
        if (!env.ANTHROPIC_API_KEY)
          return json({ok:false,error:'AI brief not configured: set the ANTHROPIC_API_KEY secret'},501);
        let payload; try { payload = (await request.json()).payload; } catch(e){ return json({ok:false,error:'bad body'},400); }
        if (!payload) return json({ok:false,error:'payload required'},400);
        const cacheKey = 'scout:brief:'+String(payload.kingdom||'x').slice(0,6)+':'+String(payload.snapshot||'').slice(0,16);
        try { const c = await env.SVS_KV.get(cacheKey); if (c) return json({ok:true,cached:true,brief:c}); } catch(e){}

        const prompt = "You are a KvK intelligence officer for Kingdom 1057 in Kingshot. Write a tight, blunt tactical war brief (about 150 words, plain text, no markdown) for our war council based ONLY on this data. Short labelled lines: Threat, Who carries them, Rally leaders, Soft targets, then the single most important tactical takeaway. 'enemy' is them, 'ours' is Kingdom 1057. Data:\n"+JSON.stringify(payload,null,2);
        let res;
        try {
          res = await fetch('https://api.anthropic.com/v1/messages', {
            method:'POST',
            headers:{ 'Content-Type':'application/json', 'x-api-key':env.ANTHROPIC_API_KEY, 'anthropic-version':'2023-06-01' },
            body: JSON.stringify({ model:'claude-sonnet-4-6', max_tokens:800, messages:[{ role:'user', content:prompt }] })
          });
        } catch(e){ return json({ok:false,error:'anthropic_fetch_failed',detail:e.message},502); }
        const abody = await res.text();
        if (!res.ok) return json({ok:false,error:'anthropic_'+res.status, body: abody.slice(0,300)}, 502);
        let ad; try { ad = JSON.parse(abody); } catch(e){ return json({ok:false,error:'anthropic_bad_json'},502); }
        const text = (ad.content||[]).map(function(b){return b.text||'';}).join('').trim();
        try { await env.SVS_KV.put(cacheKey, text, { expirationTtl: SCOUT_TTL }); } catch(e){}
        return json({ ok:true, cached:false, brief: text });
      }

      return json({ok:false,error:'unknown scout route'},404);
    }


    // ── EXTERNAL REDEEMER (GitHub Actions) ──────────────────────────────────
    // Cloudflare Worker IPs are blocked by Century's gift-code API (every fetch
    // throws → "network error"), so the actual redeeming runs off-platform on a
    // runner with a non-datacenter IP. The Worker stays the source of truth for
    // the player list and the redeemed/log ledgers.
    if (url.pathname==='/gift-players' && request.method==='GET') {
      const secret = request.headers.get('X-Gift-Secret');
      if (!env.GIFT_SECRET || secret !== env.GIFT_SECRET) return json({ok:false,error:'unauthorized'},401);
      const raw = await env.SVS_KV.get(PLAYERS_KEY);
      const all = raw ? Object.values(JSON.parse(raw)) : [];
      const players = all.filter(p => p && p.id && Number(p.kingdom) === 1057);
      const redRaw = await env.SVS_KV.get(REDEEMED_KEY);
      const redeemed = redRaw ? JSON.parse(redRaw) : [];
      return json({ ok:true, players: players.map(p => ({ id:String(p.id), name:p.name||String(p.id) })), redeemed });
    }

    if (url.pathname==='/gift-report' && request.method==='POST') {
      const secret = request.headers.get('X-Gift-Secret');
      if (!env.GIFT_SECRET || secret !== env.GIFT_SECRET) return json({ok:false,error:'unauthorized'},401);
      try {
        const body = await request.json();
        const results = Array.isArray(body.results) ? body.results : [];
        const codes = Array.isArray(body.codes) ? body.codes : [];

        // Merge newly-settled pairs into the redeemed ledger
        const redRaw = await env.SVS_KV.get(REDEEMED_KEY);
        const redeemed = new Set(redRaw ? JSON.parse(redRaw) : []);
        let ok=0, skip=0, fail=0;
        for (const r of results) {
          if (!r || !r.id || !r.code) continue;
          if (r.ok) { redeemed.add(r.id + ':' + r.code); ok++; }
          else if (r.err === 'already used') { redeemed.add(r.id + ':' + r.code); skip++; }
          else fail++;
        }
        await env.SVS_KV.put(REDEEMED_KEY, JSON.stringify([...redeemed]));

        // Append to the same gift log the admin page already reads
        const logRaw = await env.SVS_KV.get(GIFT_LOG_KEY);
        const log = logRaw ? JSON.parse(logRaw) : [];
        log.unshift({
          time: new Date().toISOString(),
          codes,
          ok, skip, fail,
          source: 'runner',
          results: results.slice(0, 40).map(r => ({ name:r.name||r.id, id:r.id, code:r.code, ok:!!r.ok, err:r.err||null }))
        });
        await env.SVS_KV.put(GIFT_LOG_KEY, JSON.stringify(log.slice(0, 30)));

        return json({ ok:true, message:'Recorded '+ok+' redeemed, '+skip+' already used, '+fail+' failed.' });
      } catch(e) { return json({ok:false,error:e.message},400); }
    }

    // Gift redemption log
    if (url.pathname==='/gift-log' && request.method==='GET') {
      const _role = await verifyToken(env, bearer(request));
      if (!_role) return json({ok:false, error:'unauthorized'}, 401);
      const raw = await env.SVS_KV.get(GIFT_LOG_KEY);
      const log = raw ? JSON.parse(raw) : [];
      const display = log.map(e=>({
        time: e.time,
        code: (e.codes||[]).join(', '),
        results: (e.results||[]).map(r=>({name:r.name,ok:r.ok,err:r.err}))
      }));
      return json({log:display});
    }

    // ── AI Vision OCR for speedup screenshots ──
    if (url.pathname==='/ocr-speedups' && request.method==='POST') {
      const _role = await verifyToken(env, bearer(request));
      if (!_role) return json({ok:false, error:'unauthorized'}, 401);
      try {
        if (!env.AI) return json({ok:false, error:'AI binding not configured'}, 500);

        const body = await request.json();
        const imageBase64 = body.image; // base64 encoded image
        if (!imageBase64) return json({ok:false, error:'No image provided'}, 400);

        // Convert base64 to uint8array for the API
        const imageBytes = Uint8Array.from(atob(imageBase64), c => c.charCodeAt(0));

        const MODEL = '@cf/meta/llama-3.2-11b-vision-instruct';

        // Auto-agree to Meta license on first use (stored in KV)
        const agreedKey = 'llama_vision_agreed';
        const agreed = await env.SVS_KV.get(agreedKey);
        if (!agreed) {
          try {
            await env.AI.run(MODEL, { prompt: 'agree' });
            await env.SVS_KV.put(agreedKey, '1');
          } catch(e) { /* ignore - may already be agreed */ }
        }

const prompt = `You are reading a Kingshot mobile game screenshot of the "Overview: Resources & Speedups" popup, Speedups tab.
Read these 4 rows in this exact order: General Speedup, Soldier Training Speedup, Construction Speedup, Research Speedup.
Each row shows a time using some of: day(s), hr(s), min(s). Examples: "26 day(s)20 hr(s)49 min(s)", "523 hr(s)10 min(s)", "35 hr(s)".
Do NOT do any math. Just report the raw numbers you see for each row.
Ignore Learning Speedups, Soldier Healing, and everything below them.
Reply with ONLY one line of raw JSON, no explanation, no markdown. Use 0 for any unit not shown. Format exactly:
{"general":{"d":0,"h":0,"m":0},"training":{"d":0,"h":0,"m":0},"construction":{"d":0,"h":0,"m":0},"research":{"d":0,"h":0,"m":0}}`;

        const response = await env.AI.run(MODEL, {
          prompt,
          image: [...imageBytes],
          max_tokens: 400,
          temperature: 0.1
        });

        // Normalize the model output to a string no matter what shape it comes in
        let text = '';
        if (typeof response === 'string') {
          text = response;
        } else if (response && typeof response.response === 'string') {
          text = response.response;
        } else if (response && typeof response.result === 'string') {
          text = response.result;
        } else if (response && response.result && typeof response.result.response === 'string') {
          text = response.result.response;
        } else {
          text = JSON.stringify(response);
        }

// Convert raw {d,h,m} to decimal hours — WE do the math, not the AI
        const dhmToHours = (o) => {
          if (!o || typeof o !== 'object') return null;
          const d = Number(o.d) || 0, h = Number(o.h) || 0, m = Number(o.m) || 0;
          return Math.round((d * 24 + h + m / 60) * 100) / 100;
        };

        // Fallback: read raw d/h/m straight from the text for one labelled row
        const segToHours = (label) => {
          const re = new RegExp(label + '[^\\n]*', 'i');
          const mt = text.match(re);
          if (!mt) return null;
          const s = mt[0].replace(/,/g, '');
          const d = s.match(/(\d+)\s*day/i);
          const h = s.match(/(\d+)\s*hr/i);
          const mi = s.match(/(\d+)\s*min/i);
          if (!d && !h && !mi) return null;
          return dhmToHours({ d: d ? d[1] : 0, h: h ? h[1] : 0, m: mi ? mi[1] : 0 });
        };

        let values = null;

        // 1) Preferred: parse the {d,h,m} JSON the model returns, then convert
        const jsonMatch = text.match(/\{[\s\S]*general[\s\S]*\}/i);
        if (jsonMatch) {
          try {
            let p = JSON.parse(jsonMatch[0]);
            if (p.response && typeof p.response === 'object') p = p.response;
            if (p.general && typeof p.general === 'object') {
              values = {
                general: dhmToHours(p.general),
                training: dhmToHours(p.training),
                construction: dhmToHours(p.construction),
                research: dhmToHours(p.research)
              };
            } else if (typeof p.general === 'number') {
              values = p;
            }
          } catch (e) { /* fall through */ }
        }

        // 2) Fallback: scan the readable text row by row
        if (!values) {
          const g = segToHours('General Speedup');
          const t = segToHours('Soldier Training Speedup');
          const c = segToHours('Construction Speedup');
          const r = segToHours('Research Speedup');
          if (g !== null || t !== null || c !== null || r !== null) {
            values = { general: g, training: t, construction: c, research: r };
          }
        }

        if (!values) return json({ok:false, error:'Could not parse AI response', raw: text}, 422);

        // Ensure all 4 are numbers
        for (const c of ['general','training','construction','research']) {
          if (typeof values[c] !== 'number' || isNaN(values[c])) values[c] = 0;
        }

        return json({ok:true, values});
      } catch(e) {
        return json({ok:false, error:e.message}, 500);
      }
    }

    // Shared state
    // ── LOGIN: Player ID against our roster; leaders also give their personal PIN ──
    if (url.pathname==='/auth' && request.method==='POST') {
      let b={}; try { b = await request.json(); } catch(e) {}
      const pid = String(b.playerId || '').trim();
      if (!/^[0-9]{4,20}$/.test(pid)) return json({ok:false, status:'bad-id'}, 400);
      const login = async function(){
        const r = await kingdomStub(env).fetch('https://kingdom/r/login', { method:'POST', headers:{'Content-Type':'application/json'},
          body: JSON.stringify({ pid: pid, pin: typeof b.pin === 'string' ? b.pin : null, newPin: typeof b.newPin === 'string' ? b.newPin : null }) });
        return r.json();
      };
      let d = await login();
      if (d.status === 'not-found' && await rosterAutoAdd(env, pid)) d = await login();
      if (d.status !== 'ok') return json(Object.assign({ ok:false }, d), d.status === 'not-found' ? 404 : 200);
      const _gift = giftRegister(env, pid, d.player, d.role);
      if (ctx && ctx.waitUntil) ctx.waitUntil(_gift); else await _gift;
      return json({ ok:true, role: d.role, pid: pid, player: d.player, token: await makeToken(env, d.role, pid, true, d.sv) });
    }

    if (url.pathname==='/auth/forgot' && request.method==='POST') {
      let b={}; try { b = await request.json(); } catch(e) {}
      const pid = String(b.playerId || '').trim();
      if (/^[0-9]{4,20}$/.test(pid)) {
        await kingdomStub(env).fetch('https://kingdom/r/forgot', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ pid: pid }) });
      }
      return json({ ok:true });
    }

    if (url.pathname==='/whoami' && request.method==='GET') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false, error:'unauthorized'}, 401);
      const d = await (await kingdomStub(env).fetch('https://kingdom/r/player?id=' + encodeURIComponent(who.pid))).json();
      return json({ ok:true, role: who.role, pid: who.pid, player: d.ok ? d.player : { id: who.pid, name: who.pid } });
    }

    // MightPulse cache reads (any logged-in player). Never call upstream.
    if (url.pathname.startsWith('/mp/') && request.method==='GET') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false, error:'unauthorized'}, 401);
      if (url.pathname==='/mp/kingdom') {
        const k = await kvJson(env, MPC.kingdom), a = await kvJson(env, MPC.alliances);
        return json({ ok: !!k, kingdom: k, alliances: a });
      }
      if (url.pathname==='/mp/board') {
        const all = await kvJson(env, MPC.boards), key = url.searchParams.get('key');
        const b = all && (all.boards || []).find(function(x){ return x.key === key; });
        return json(b ? { ok:true, at: all.at, board: b } : { ok:false, error:'no-board' });
      }
      if (url.pathname==='/mp/events') { const e = await kvJson(env, MPC.events); return json({ ok: !!e, data: e }); }
      if (url.pathname==='/mp/player') {
        const id = String(url.searchParams.get('id') || '');
        if (ROLE_RANK[who.role] < ROLE_RANK.rallyleader && id !== String(who.pid)) return json({ok:false, error:'unauthorized'}, 401);
        if (!/^[0-9]{4,20}$/.test(id)) return json({ok:false, error:'bad-id'}, 400);
        if (!env.MIGHTPULSE_KEY) return json({ok:false, error:'MIGHTPULSE_KEY secret not set'});
        try { return json({ ok:true, card: await mpPlayerCard(env, id) }); }
        catch(e){ return json({ ok:false, error: e.message }); }
      }
      return json({ok:false, error:'not-found'}, 404);
    }

    // Player Lookup (rally leader and up): our own roster, no upstream call.
    if (url.pathname==='/roster' && request.method==='GET') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who || ROLE_RANK[who.role] < ROLE_RANK.rallyleader) return json({ok:false, error:'unauthorized'}, 401);
      return new Response(await (await kingdomStub(env).fetch('https://kingdom/r/list')).text(), {headers:{'Content-Type':'application/json',...cors()}});
    }

    // Roster & Roles (admin only).
    if (url.pathname==='/admin/roster') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who || who.role !== 'admin') return json({ok:false, error:'unauthorized'}, 401);
      if (request.method === 'GET') return new Response(await (await kingdomStub(env).fetch('https://kingdom/r/list?full=1')).text(), {headers:{'Content-Type':'application/json',...cors()}});
      let b={}; try { b = await request.json(); } catch(e) {}
      const meRes = await (await kingdomStub(env).fetch('https://kingdom/r/player?id=' + encodeURIComponent(who.pid))).json();
      const by = (meRes.ok && meRes.player.name) || 'Admin';
      if (b.action === 'sync') return json(await syncRoster(env, by + ' (manual sync)'));
      if (b.action === 'mp-test') {
        // Pull every free MightPulse dataset once, full bodies, for the admin to download and review.
        if (!env.MIGHTPULSE_KEY) return json({ ok:false, error:'MIGHTPULSE_KEY secret not set' });
        const results = [];
        const hit = async function(pth){
          try {
            const r = await fetch(MP_API + pth, { headers: { 'X-Api-Key': env.MIGHTPULSE_KEY, 'Accept': 'application/json' } });
            const txt = await r.text();
            let body = txt; try { body = JSON.parse(txt); } catch(e){}
            results.push({ path: pth, status: r.status, bytes: txt.length, body: body });
            return (body && typeof body === 'object') ? body : null;
          } catch(e) { results.push({ path: pth, status: 0, bytes: 0, body: 'fetch failed: ' + e.message }); return null; }
        };
        const K = ROSTER_KID;
        await hit('/usage');
        const me = await hit('/players/' + who.pid + '?include=base,heroes,ranks,gov_gear&wait=20');
        const al = me && me.player && me.player.alliance;
        if (al && al.abbr) await hit('/alliances/' + K + '/' + encodeURIComponent(al.abbr) + '?include=info,roster');
        await hit('/kingdoms/' + K + '?include=boards&limit=100');
        await hit('/kingdoms/' + K + '/outposts?wait=20');
        await hit('/players/' + who.pid + '/event-scores?limit=50');
        const ev = await hit('/kingdoms/' + K + '/event-scores');
        const evs = (ev && Array.isArray(ev.events)) ? ev.events.slice(0, 12) : [];
        for (const x of evs) {
          const id = String(x.event_id || ''); const i = id.indexOf(':'); if (i < 0) continue;
          await hit('/kingdoms/' + K + '/event-scores/' + id.slice(0, i) + '/' + id.slice(i + 1) + '?board=all');
        }
        if (al && al.aid && evs[0]) { const id = String(evs[0].event_id); const i = id.indexOf(':');
          await hit('/alliances/' + al.aid + '/event-scores/' + id.slice(0, i) + '/' + id.slice(i + 1)); }
        await hit('/usage');
        return json({ ok:true, pulledAt: new Date().toISOString(), calls: results.length, results: results });
      }
      ACCT_CACHE.clear();
      const path = b.action === 'add' ? '/r/add' : '/r/admin';
      const r = await kingdomStub(env).fetch('https://kingdom' + path, { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(Object.assign({}, b, { by: by, source: 'manual' })) });
      return new Response(await r.text(), {headers:{'Content-Type':'application/json',...cors()}});
    }

    // Legacy lookup shape (kingshot.net fields) served from our roster, so the
    // Battle Strategy and Minister "add by ID" helpers keep working. Login required.
    if (url.pathname==='/kingshot-player' && request.method==='GET') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({status:'fail', message:'login required'}, 401);
      const id = String(url.searchParams.get('id') || '').trim();
      if (!/^[0-9]{4,20}$/.test(id)) return json({status:'fail', message:'bad id'}, 400);
      let d = await (await kingdomStub(env).fetch('https://kingdom/r/player?id=' + id)).json();
      if (!d.ok && await rosterAutoAdd(env, id)) d = await (await kingdomStub(env).fetch('https://kingdom/r/player?id=' + id)).json();
      if (!d.ok) return json({status:'fail', message:'not found'});
      const p = d.player;
      return json({status:'success', data:{ playerId: p.id, name: p.name, kingdom: 1057, level: p.tc, profilePhoto: p.avatar, alliance: p.tag || null }});
    }

    if (url.pathname==='/state' && request.method==='GET') {
      const role = await verifyToken(env, bearer(request));
      if (!role) return json({ok:false, error:'unauthorized'}, 401);
      const res = await kingdomStub(env).fetch('https://kingdom/get');
      return new Response(await res.text(), {status:res.status, headers:{'Content-Type':'application/json',...cors()}});
    }

    // WebSocket: browsers cannot set headers on a WS handshake, so the token rides
    // in the query string. Verified here before the socket ever reaches the DO.
    if (url.pathname==='/ws') {
      const who = await verifyTokenFull(env, url.searchParams.get('token') || bearer(request));
      if (!who) return new Response('unauthorized', {status:401});
      return kingdomStub(env).fetch(new Request('https://kingdom/ws', request));
    }

    // Cheap revision probe — lets the client poll without shipping the whole state.
    if (url.pathname==='/rev' && request.method==='GET') {
      const role = await verifyToken(env, bearer(request));
      if (!role) return json({ok:false, error:'unauthorized'}, 401);
      const res = await kingdomStub(env).fetch('https://kingdom/rev');
      return new Response(await res.text(), {status:res.status, headers:{'Content-Type':'application/json',...cors()}});
    }
    if (url.pathname==='/state' && request.method==='PUT') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false, error:'unauthorized'}, 401);
      const role = who.role;
      const body = await request.text();
      let incoming; try { incoming = JSON.parse(body); } catch(e) { return json({error:'Invalid JSON'},400); }

      // New clients send { _baseRev, patch:{...only changed keys} }.
      // Older clients (a tab still running pre-deploy JS) send the full blob —
      // treat that as a patch containing every key, which behaves exactly as before.
      let patch, baseRev, replaceKeys;
      if (incoming && typeof incoming.patch === 'object' && incoming.patch !== null){
        patch = incoming.patch;
        baseRev = (typeof incoming._baseRev === 'number') ? incoming._baseRev : null;
        replaceKeys = Array.isArray(incoming._replace) ? incoming._replace : [];
      } else {
        patch = incoming || {};
        baseRev = null;
        replaceKeys = Array.isArray(patch._replace) ? patch._replace : [];
        delete patch._baseRev; delete patch._replace;
      }

      const res = await kingdomStub(env).fetch('https://kingdom/put', {
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body: JSON.stringify({ role: role, pid: who.pid, verified: who.verified, baseRev: baseRev, patch: patch, replace: replaceKeys, client: (incoming && incoming._client) || null })
      });
      return new Response(await res.text(), {status:res.status, headers:{'Content-Type':'application/json',...cors()}});
    }

    if (request.method==='GET') return new Response(SITE_HTML,{headers:{'Content-Type':'text/html;charset=UTF-8',...cors()}});
    return new Response('Not found',{status:404,headers:cors()});
  },

// Cron: every 30 min — process next batch of 5 players, and check Minister Spots automation
  async scheduled(event, env, ctx) {
    // NOTE: gift-code redemption no longer runs here. Century's API refuses
    // connections from Cloudflare Worker IPs (fetch throws before any HTTP
    // response), so redeeming is done by the GitHub Actions runner, which calls
    // /gift-players and /gift-report. Minister automation still runs here.
    ctx.waitUntil(syncRosterIfDue(env).catch(function(e){ console.error('roster sync failed:', e && e.message); }));
    ctx.waitUntil(kingdomStub(env).fetch('https://kingdom/automation', {method:'POST'})
      .catch(function(e){ console.error('ms automation failed:', e && e.message); }));
  }
};
