/**
 * Kingdom 1057 Worker
 * Routes:
 *   GET  /                    → serve website 
 *   GET  /state               → read shared KV state
 *   PUT  /state               → write shared KV state
 *   GET  /kingshot-player?id= → proxy to kingshot.net/api/player-info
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
    if(o){ var t = new Date(o).getTime(); if(!isNaN(t)) return t; }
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
<link href="https://fonts.googleapis.com/css2?family=Cinzel:wght@500;600;700&family=Rajdhani:wght@400;500;600;700&family=Share+Tech+Mono&family=Barlow:wght@300;400;500;600;700&family=Barlow+Condensed:wght@500;600;700&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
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

/* ── Enemy Scout ── */
.scoutSubtabs{display:flex;flex-direction:column;gap:8px;max-width:320px;margin-bottom:16px}
.scoutTab{background:var(--bg3);border:1px solid var(--border);border-radius:10px;padding:12px 16px;cursor:pointer;transition:.15s}
.scoutTab:hover{border-color:var(--border2)}
.scoutTab.on{background:linear-gradient(180deg,rgba(217,166,72,.14),rgba(217,166,72,.03));border-color:var(--gold)}
.scoutTabT{font-family:var(--head);font-size:14px;font-weight:600;color:var(--text)}
.scoutTab.on .scoutTabT{color:var(--gold)}
.scoutTabS{font-size:10.5px;color:var(--text3);text-transform:uppercase;letter-spacing:.04em;margin-top:2px}
.scoutMuted{font-size:11.5px;color:var(--text3)}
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
  <div class="nav-logo"><svg width="26" height="30" viewBox="0 0 60 68" xmlns="http://www.w3.org/2000/svg" style="flex-shrink:0" aria-hidden="true"><path d="M14 12 L20 4 L30 10 L40 4 L46 12 Z" fill="#d9a648"/><path d="M8 16 H52 V38 C52 52 42 60 30 66 C18 60 8 52 8 38 Z" fill="#7e1f26" stroke="#d9a648" stroke-width="3"/><path d="M14 34 L30 24 L46 34 V42 L30 32 L14 42 Z" fill="#d9a648" opacity="0.92"/></svg>KINGDOM<span>1057</span></div>
  <div class="tab active" onclick="showPage('strategy')">Battle Strategy</div>
  <div class="tab" onclick="showPage('minister')">Minister Spots</div>
  <div class="tab" id="tabScout" onclick="showPage('scout')" style="display:none">Enemy Scout</div>
  <div class="tab" id="tabBattleStats" onclick="showPage('battlestats')" style="display:none">Battle Stats</div>
  <div class="tab" id="tabBattleSim" onclick="showPage('battlesim')" style="display:none">Battle Sim</div>
  <div class="tab" id="tabSwordland" onclick="showPage('swordland')" style="display:none">Swordland</div>
  <div class="tab" id="tabTrialliance" onclick="showPage('trialliance')" style="display:none">Tri Alliance</div>
  <div class="tab" id="tabKingdom" onclick="showPage('kingdom')" style="display:none">Kingdom</div>
  <div class="tab" id="tabLookup" onclick="showPage('lookup')" style="display:none">Lookup</div>
  <div class="tab" id="tabRoster" onclick="showPage('roster')" style="display:none">Roster</div>
  <div class="tab" id="tabAdmin" onclick="showPage('admin')" style="display:none">⚙️ Admin</div>
  <div id="syncStatusNav" style="font-family:var(--head);font-size:11px;font-weight:600;letter-spacing:.04em;margin-right:14px;color:var(--text3);white-space:nowrap;flex-shrink:0"></div>
  <div id="kvkTimer" style="flex-shrink:0;display:flex;align-items:center;gap:6px;margin-left:auto;font-family:var(--head);font-size:12px;font-weight:600;letter-spacing:.04em;background:var(--bg3);border:1px solid var(--border);border-radius:16px;padding:4px 12px;margin-right:12px;white-space:nowrap"><span id="kvkLabel" style="color:var(--text3)">⚔️ Next KvK</span><span id="kvkCountdown" style="color:#6ab0ff;font-family:var(--mono)">—</span></div>
  <div class="utc-clock" id="utcClock" style="flex-shrink:0;margin-left:0">00:00:00</div>
</nav>
</div>
<div id="toast">Copied!</div>

<!-- ══════════════════════ RALLY COORDINATOR ══════════════════════ -->
<!-- ══════════════════ BATTLE STRATEGY — design 4a ══════════════════ -->
<!-- Replaces the old page-coordinator (Rally Leaders table) and page-setup (Team Setup).
     Every element ID those pages owned that is still read by JS lives on below:
     garrisonAllianceName / attackAllianceName (read by the sync payload + bsEnsureAlliances). -->
<div id="page-strategy" class="page">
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
      <div class="bs4hint"><span>&#128736;</span>Set this up once at the start of a battle. You won't need to touch it again while rallies are live.</div>

      <!-- HOW TO USE -->
      <div class="bs4card" style="padding:14px 18px">
        <div onclick="bsToggleHowTo()" style="cursor:pointer;display:flex;justify-content:space-between;align-items:center;user-select:none">
          <strong style="color:var(--text);font-size:13px">&#8505;&#65039; How to use</strong>
          <span id="bsHowToChevron" style="color:var(--text3);font-size:12px">&#9660;</span>
        </div>
        <div class="sim-info" id="bsHowToBody" style="margin:10px 0 0 0">
          Add leaders by Player ID below, then tap <b>+ Add leader</b> on a turret or team — or the &#8646; button on any leader card — to place them. A leader can only occupy one slot at a time. The purple bar is the 2.5h pet buff — tap it to start or stop.
        </div>
      </div>

      <!-- ALLIANCES & TEAMS -->
      <div class="bs4card">
        <h3>&#127984; Alliances &amp; Teams</h3>
        <div class="bs4desc">Name each alliance, then create the teams that fight under them.</div>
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
      </div>

      <!-- RALLY LEADERS -->
      <div class="bs4card">
        <h3>&#128101; Rally Leaders</h3>
        <div class="bs4desc">Add each rally leader by Player ID. March time drives the launch calculation.</div>
        <div class="bs4row" style="margin-bottom:10px">
          <div style="flex:1;min-width:150px">
            <div class="bs4lbl">Player ID</div>
            <div style="display:flex;gap:6px">
              <input type="text" id="bsAddPlayerId" placeholder="158134757" style="flex:1">
              <button class="btn btn-ghost btn-sm" onclick="bsLookupPlayer()">Look up</button>
            </div>
          </div>
          <div style="width:120px">
            <div class="bs4lbl">March (s)</div>
            <input type="number" id="bsAddMarch" placeholder="42" min="0" max="300" style="width:100%">
          </div>
          <button class="btn btn-primary" onclick="bsAddLeaderById()">+ Add</button>
        </div>
        <div id="bsAddPreview" style="margin-bottom:16px"></div>

        <div class="bs4lbl">All rally leaders</div>
        <div id="bsLeaderOverview" style="margin-bottom:18px"></div>

        <div class="bs4lbl">Rally Leader Pool &#183; unassigned</div>
        <div id="bsLeaderPool" style="display:flex;flex-wrap:wrap;gap:10px;min-height:70px;border:2px dashed var(--border);border-radius:8px;padding:12px"></div>
      </div>

      <!-- TURRETS -->
      <div class="bs4card">
        <h3>&#128508; Turret Assignments</h3>
        <div class="bs4desc">Place each leader on a turret with <b>+ Add leader</b>, or the &#8646; button on a card. Tap &#10005; to send them back to the pool.</div>
        <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px" id="bsTurretGrid"></div>
      </div>

      <!-- ALLIANCE ZONES (teams + their placed leaders) -->
      <div id="bsAllianceZones" style="margin-bottom:0"></div>
    </div>

    <!-- ══════════ TAB 2 — LAUNCH ══════════ -->
    <div class="bs4pane" id="bs4PaneLaunch" style="display:none">
      <div class="bs4hint"><span>&#9889;</span>Use this live, seconds before you launch. Set the offset, click a team, call out the launch times.</div>

      <!-- LAUNCH CONSOLE -->
      <div class="bs4console">
        <h3 style="margin-bottom:14px">&#9881;&#65039; Launch Console</h3>
        <div class="bs4grid">
          <div>
            <div class="bs4lbl">Rally arrival window</div>
            <select id="bsDur" style="width:100%" onchange="bsDurChanged()">
              <option value="300">5 min</option>
              <option value="600">10 min</option>
            </select>
          </div>
          <div>
            <div class="bs4lbl">Launch offset from now</div>
            <div style="display:flex;gap:6px;flex-wrap:wrap;align-items:center">
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-15" onclick="bsSetOffset(15)">+15s</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-30" onclick="bsSetOffset(30)">+30s</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-45" onclick="bsSetOffset(45)">+45s</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-60" onclick="bsSetOffset(60)">+1m</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-120" onclick="bsSetOffset(120)">+2m</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-180" onclick="bsSetOffset(180)">+3m</button>
              <button class="btn btn-gold btn-sm" id="bsOffsetBtn-240" onclick="bsSetOffset(240)">+4m</button>
            </div>
            <div id="bsCustomOffsetWrap" style="display:flex;align-items:center;gap:6px;margin-top:8px;padding:4px 8px;border-radius:8px;border:2px solid var(--border2);background:var(--bg3);width:fit-content">
              <input type="number" id="bsOffsetManual" min="0" placeholder="Custom seconds" style="width:140px;font-size:14px;font-weight:600" onkeydown="if(event.key==='Enter')bsSetOffsetManual()">
              <button class="btn btn-primary btn-sm" onclick="bsSetOffsetManual()">Set</button>
            </div>
          </div>
        </div>
        <div class="bs4converge">
          <div id="bsOffsetPreview" class="mono" style="font-size:14px;color:var(--gold)"></div>
        </div>
      </div>

      <!-- FINAL CALCULATION -->
      <div class="bs4card">
        <h3>&#128203; Final Calculation</h3>
        <div class="bs4desc">Click a team to calculate launch times for its leaders, using the offset above. The longest march launches first so every rally lands together.</div>
        <div style="display:flex;gap:14px;align-items:center;margin-bottom:10px;font-size:11px;color:var(--text3)">
          <span><span class="team-dot free"></span>Free</span>
          <span><span class="team-dot rallying"></span>Rallying</span>
        </div>
        <div id="bsSingleView">
          <div id="bsTeamButtons" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px"></div>
          <div style="margin-bottom:12px">
            <button class="btn btn-ghost btn-sm" onclick="bsMultiOpen()">&#9889; Multi-team rally</button>
            <span style="font-size:11px;color:var(--text3);margin-left:8px">Launch 2+ teams onto one landing time.</span>
          </div>
          <div id="bsFinalResult">
            <div style="color:var(--text3);font-size:13px">Select an offset, then click a team to see the schedule.</div>
          </div>
        </div>
        <!-- Swapped in place of the view above — same card, no overlay. -->
        <div id="bsMultiView" style="display:none"></div>
      </div>

      <!-- PET ACTIVATION PLAN -->
      <div class="bs4card">
        <h3>&#128062; Pet Activation Plan</h3>
        <div class="bs4desc">Select leaders, pick a UTC time, and add a plan. At that time their 2.5h pet buff auto-activates for everyone in the plan.</div>
        <div id="bsPetSelChips" style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px"></div>
        <div style="display:flex;align-items:flex-end;gap:10px;flex-wrap:wrap;margin-bottom:14px">
          <div class="field" style="margin:0"><label>Activation time (UTC)</label><input type="time" id="bsPetPlanTime" step="60" style="width:130px"></div>
          <button class="btn btn-primary" onclick="bsAddPetPlan()">+ Add Plan</button>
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
    <div class="card-title">👑 Step 1 — Apply: which minister spots are you applying for?</div>
    <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Pick one or more. The rest of the signup only asks for what each one needs.</p>
    <div id="msBoardPickGrid" style="display:flex;flex-direction:column;gap:10px;margin-bottom:16px"></div>
    <button class="btn btn-primary" onclick="msBoardPickContinue()">Continue →</button>
  </div>

  <!-- STEP 0: MY SUBMISSION OVERVIEW -->
  <div id="msStep0" class="ms-step" style="display:none">
    <div class="card" style="margin-bottom:14px;border:1px solid rgba(46,204,113,.2)">
      <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;margin-bottom:14px">
        <div>
          <div class="card-title" style="margin:0">✅ Submission Received</div>
          <div style="font-size:12px;color:var(--text3);margin-top:3px">Your entry has been saved. You're all set!</div>
        </div>
        <button class="btn btn-ghost btn-sm" onclick="msEditSubmission()">✏️ Edit my submission</button>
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
    <div class="card-title" style="display:flex;align-items:center;gap:10px">📸 Step 2 — Identify &amp; Upload <span onclick="msChangeBoards()" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back to Apply</span></div>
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
        <img src="data:image/jpeg;base64,/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAcFBQYFBAcGBgYIBwcICxILCwoKCxYPEA0SGhYbGhkWGRgcICgiHB4mHhgZIzAkJiorLS4tGyIyNTEsNSgsLSz/2wBDAQcICAsJCxULCxUsHRkdLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCz/wAARCAIFAUADASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDyK1JEoNdVYXhRBWPpmnlyGYV0kOngIOK5FdHVox/9p5oOo0v2AelH2AelPmYuVDP7QzTDf1N/Z49KP7PHpRzMLIhW/wAHNObUAyU/+zx6UhsB6UczCyJdOkMkvtXSRWweMcViWFuIT0rehuFVRzWiZDQ37AvpTvsKgdKk+1rnrSfa19arQmwz7CvpQbFSOlP+1r60v2pfWi47EI09SelOe2CR4qT7UvXNMluFZetF0KxyWtKVkJx0qrZ3zR9a2dQhE7dKzxYAdqxd73RqrWsyQ6puFM/tIDij7APSlOnj0p8zDlQo1ICnf2kBUf2Cj7APSjmYcqGz3/mKaxrh2kk6Vt/YR6Uf2evXFRK8io2Rz2w+lOjDI4OK3v7PX0pf7OX0qOQvnIbS/Mairf8Aag61H/Z4HQUfYBWqk0ZNJjpNSDLWTd3JkJwK0/sA9KT+zlJ6UpNscbI5/Y3oaNh9K6P+zl9KP7OX0rNQNHM50Iw7VoWdwyDHpWj/AGevpQLBR0FNRcXdCck0A1MhaUapmg2A9KT7APStOZmfKgk1LKYrKurhpOAK1fsA9KQ6cpPSlK7KVkc8VbHSs67U12DacCMYrK1HTcIcCoULFOdy7pMIwOK3RgDpWXpK5QVs7OKszIs+1APtSuyoOartcqD1ppMLosZ9qKq/a1Hel+2L60WYrosZ9qTPtUH2pfWj7UvrRZjuiwGI6CneawquLhT3qwhVxRZhdB5zUGZqfsFNZQBzSDQb5zetL57VWknVT1qI3SjvRqRzxRe89qTz2qgb1fWj7YvrT1D2kS6XJ603PtVX7YvrSi6X1pB7RFv8KMn0qOO4Vu9WVAYUFKSZFz6UfhU2yo5GVByaEmxt2G/hSE+1QNdopxmm/a1rT2ciPaIs/hRn2qr9sX1o+2L60ezkHtEW8+1H4VV+2L605LxCetHs5B7RFj8KOnaljZXHFS7BUNNblp3Is+1GT6VKwCjmq0k6p3pxg5bA2PJPpRn2qD7Up7003SjvV+xkLmRZz7UZ9qrfbF9aBdr60eykHMizn2pPwqD7UvqKljmVu9DpSQ+ZEg5HSqOoRgxnitJQCKpX4xGaz2AraT9wVsNwlY+kfdFbEn3KAMjULkxg81km8Zm4NXtTXdmsqGP95XTCN0c0pWLQd2GeaeC2OtXLe1Dx9KV7XaeBV+zZHtEU8vjvSM7hetaKW25elVbq3Kg8UnBoFUTKIvHR8E1tWFwXArnmQmT8a2tMXbioktDWL1N1TlaqXcm1TVpfu1Q1D7hrnLqO0bmJPeEy7QaYJHbvVGZit3WlaKHA963jTbPHpVlNtMhBfd3p+H9a0DZ8ZxSJbfNgir9kzqVij8470ySRlHBrUktflyBWRd5jzmolCxMpxSH2l83mgE10tpJvUVxdqS10D2rrtPzsFZSVhYStztl9jhaxNUu/KU81tSfcrmNaGVNdOFgpS1OrEzcI3Mk6m7zYBNXoJpHHOaybWDfPmumtLMFOleliIKOiR5+Hm5K7ZTyxzSDzM98Vfe0KnpUsdpuXkVxWkdd0Ys8rp0NUxqbpMASa1dQtGUEgVzjRnzjkV3YenzLU4sRV5NjstNujIqnNbacrXMaKDsWuni+7XmYqCjI9PDT54pkF0+1DXM3+oFCQDXQ3/wBw1yN6m6U/Wu/A001dms2WLe5kcZyasM77aZp8AKgVpPZkrwKVa6loYe0RnFnI4NIHkA5Jq8lsQ2MVJLZfJwKxvIPaIxJruRD1qxYX7O4BNVL6FkcgiksEIlBr0qdNSp6lpnY2sm5BUeoD92aSx+4KW/5iNeBXXLOx0R2Kej/dFbMn3KxtI+6K2JPuVihsxr5c5rMA2SZrXulyaovFmuym7HLJXNLT3UgCtJrdWGcViWO6Nua20mHlYJrqV2ckrISOFQ3So7q0DoTinCXB61I848vrTcWyOZI5ue12SdKu2IwRTbp1ZzipLQciuSqrHZSlc1U+7VC/+6avL92qN7yprjNq3wHJ3i/vjV3TpgCFNQ3SZlNNto2E2R0rspSsfJwquNVnYW4WWMClNuqt0qpp8pVRmrkswNdiuz2VJWHeQrJ0rH1LTxtPFa8c4HGarX0yletRODZM1FrU5aC3MVziunseFFYZIa64rctOgrzqisycvSUmkXJfuVzerLlWro5PuVz+pjINduB+M7cdpBmDbt5U2T0rqtMnR1Arl2jzWtpO9CM17OIgrXPEwlXXlOoeBWUHApqRKOMURz/uuaYJcP1rzkmendDbyyEkROK5XUdP8uTIFdi04MZzXP6lKjMa2ouUZHPXUXEZpK7QBXRxfcrn9O65Fb8X3a4Md8R6OC+BFa95Q1y92n7wmuovPuGueuUy5r0Mv+E6Zhp84RwDXT2wWaOuRjiYSAiul0+UogBq8RBXujjqJItm2VTnFP8AIV1xiklmBHFEc4FctmY8yMfU9PGScVkwQ+XLj3rpb6ZSp5rDyDNxXXRk7WZvTnfQ2bIfIKS//wBUaWz+6KS//wBUa8PE/Gz0I7FPSPuith/uVjaT0FdBDYXd4pNtazThevloWxXMMx51yaqsADzW/JoOrN00u8/78mqc3hnW2+5pV5/36NdUJw6s5pxl0RQjkQd6c12AcBqcfCniLJ/4lV3/AN+zTT4T8RH/AJhV3/37NejCtRiviR5s6NaT2HLcBu9Qz3JPANXIfCuvKPm0q7/79GpR4W1nGTpV3/36NTLFU1sxxwtR7mMu52rRtVxVxPDOrr/zCrz/AL8mrCaBq6H/AJBV5/35NcFSrGXU9CnTcCNfu1TvB8prXXR9Vxg6Xe/9+TUE+hatIMDS7zn/AKYmuW6NKybhZHIXCZepYAigZrZl8J645+XSbv8A79Gq58H+Iy3y6TdYHrGa6qMoX95nzUcLVU2+V/cNWdI04NKLnd3pf+ER8S550m6x/uGpU8KeIFIzpV3/AN+zXpfWKKVk0daoVW9mRNcBV4NZtxcu2a3h4W1vjdpV5/36NNPhPWNwzpV3/wB+jWM8VC3usc8LVktDnbVWMu9q6K0HyinDwtq6kY0q7/79Gr1voWrIPm0u8H/bE15k58zubYLDzpP3kQSfcrC1EZzXVvo+qFTjS7z/AL8ms268M61KDt0q8Of+mRrrwdSEJXk7HXjYSnBqKucnGgL81qWxRAKsN4N8Q/w6Tdf9+zSDwh4mUcaTc/8AfBr16mJoy+2vvPDoYarBawf3Cm7CjANKlyG5zUZ8H+KCf+QTc/8AfBqaLwn4iTAbSbr8IzWLr0V9pHTGlVb+Fla4uyFIBrInd5HxzXTnwprbcHSbv/v0aQeEdZyf+JTd/wDfo0QxdJPdCq4OrJGbpilVGa34vu1FB4Z1mIjOlXn/AH6NaKaPqqrg6Xe/9+TXm4urCcrxZ6uDpyhG0kZN3yDWLKvzGupm0PVpB8ulXn/fk1Sl8La22caTef8Afo12YTEU4R1kjomn0MSEKp5q6syqODT38JeIt2V0m7/79mkPhPxJj/kE3X/fs10PEUW/iR5lanVk9EAuwT96ke6CrkGk/wCEQ8S5z/ZN1/37NOHhPxET82k3f/fs1Lr0f5kYLD1exn3Fy796ZbqWkBNbKeE9az82lXf/AH6NTp4Y1hOmlXn/AH5NEcXSWl0ehRouC1I7XoKbf/6s1ox6LqdvCZJtOu41UZJaJuKzr7/VH6V49eSlO6O6OxT0f7or2HQWMGgWaxMUUxhiAcZJ6mvHtH5Ar1/Rv+QHZf8AXFf5Vw19kbU9zS+0Tf8APV/++qPtE3/PV/zqKlrkNiT7RN/z1f8A76pBcTf89X/76plFAFkahOI9uQT/AHj1qvcal9nQNPdeWCcAs2Mn0FNzUdpPLaTa5qFsive2VlH9n3Jv2bmbcwH4D8qunDnlYmb5Vckt9SF0G8i78zbwwV+R9R2qRriYf8tn/wC+qFUa0fD09/evb6hem4thcxRKhuFXLKSpBGPlz+PHWorTRrt7+2s7/VWguRZvd3kaogCANtXaSPlzzknPStnhpfZM1Wj1JTcTAZMr/wDfVH2mYDJlf/vqq8qafFBqM7a3d3dtZmAD7IkUjfvOMcD5jn07U1dOGoaampxapdjRjZzyXDSxoksbocbcbeP4sg88Uvq0x+1iWINRW4QtBeCXHXa+cZ6VIbiYD/Wvz/tULo32pra9l1aS2soNJtgRtiRuSTksRgcY/wDrVCulS3823Sdba+8m9S3uGCRlUiZd24YH3gCPbrxTeGlfQSrR6k32iYDBlf8AOopr1reMyS3JRcgZZqp+IbW40bTL/U21WR7OMQ/YnWJGMpc/NuGBkAc8YqLT75L66t3hnaeKDVYo45miMRcB16qenJI/CodCUWkylUTV0Xk1eOeXyor4O+M7Q/J/Cp/tE2M+a/51N4gW+/sq8N/e2t282qxQ6a0cWTbZkA2uR3Azn8s81FfabZQanb2J8ULFMZfKmjk8ov8AdLZUAfL0754rSWGlf3SFWXUaLib/AJ6v+dL582cea/51Fqdh/Y6Xt3e3moLp1mkTApDG0sjO2OCOCo47Z5qtr9nfaPbXc0d/JO0V1bwxDyl5SXAJYY+8MnkccDip+rTRXtYl4XE2cea/50C4mJ/1r8f7VVruC10k6lLe6nqbR2d4lqBBDG7HdGrA4289T/hWfq15DpMFjA+o3r6lqEKT25FoptyHYKqtjkdck5/oKTw8w9rE2RcTdfNf86PtExP+tf8AOnX+l2lncw2beJ1inMyxSrIIixBBOVUcqeP4sjFUr9ZdG1CaIme4jFuk0RmCAuxcrgMvBH3eccZolQnFXBVYvQe2sQo7RtfAOrBCC/Q+n1qaS9aCFpJrkxovVmfAFWY9LmvLOPwvbanDG1sCNViSD7wk+cOjMOSDxnnOT0OKwP7QSC8sb2VH1CC01F0ZYo8vIF3qGCDqRw2PbNVOhyta7ijUvfQ0rfU1nDLFeb2AyVDHOPXFTefMB/rX596S7t7zxJqmj3UWti40qeaZY5UtRFPE2wkIdw5X5SOgOfXrSWOmnV47C6sdVuBp86ymVriFFlBjOPl4wATnrnAFN4aV/dEqy6j/ALRN/wA9X/76pkl60K75bhkTpktxT49NtZ5Lq4j8Ro+mwRI7OjRF1YkjDPjbgY9O9MtbK1iu7C7utWlvoG1NILP7Ii7WYcgyH6gg4x0pLDTvqN1o9BUvGkjDxXBdD0IbinfaZ8cTP/31WTPFcvqELQ3cype+IJ7GRVRSETcx3A465HfIq3Z2sPnQRXWq6j5l1qM+nxeXDEVBQtgt8vAwv50vq0r6B7aJa+0zE/65/wDvql+0Tf8APV/++qrz2Mtt4bu9RTUZby6tt++KCOPy12uVwyn5scckH1p+aznTlTtc0jNS2JvtE/8Az1f/AL6ppuJv+er/APfVMorMoJLyWILmWQljtVVJJY+gHemNqZIXbLMxYlQigl8jqMdeO9NaSSC7gmtl8y8XIjjxneD1B9B79q3J4FtI7rUbSxSXUWjGUDYLH0z/AJzirjG6IlKzsZIu3mjVknZkIyCG615R4mRY9XvUQBVWRsAdq9MtG3xNNv3tKxdjt2/Meox2+leaeKf+Qzff9dTWtDdk1NkYujn5RXr+jf8AIEs/+uK/yrx/SPuV7RocCN4fsCc5MCHr7VpVTklYmDs9SairP2ZPf86X7Onv+dc/s2a86KtFWvs6e/50n2ZPf86PZsOdFaq8kVxHdreWF7LY3aqY/MQBg65ztZTwRnmtH7Mn+1+dH2ZPf86ahJO6E5RejMa6s77UJo7q91a4nv4CGt5wiqICCDlUAxzjnPUcU+Ozv01Q6sNZuP7UZfLa48tMNHjiMpjbtzz9a1vsye/50v2dPf8AOq/edyfc7GM9pqM91LJc6xLNHO8byxiCNA/lnKjgZAHtSXGn3MsF1aJqU8en3cvmzWiou1icbhuxkAkDIHv61tfZk9/zpPsye/50fvN7j9zsZNtDq9rMJYdenDLAtuFaCNk8tc7QVxyRnr1pLa11G1nu7mDWriK5vv8Aj5kEMf70gYBxjC4HHFa/2ZPf86X7NH7/AJ0Xq9xe52OfGj3EthBp9xqtxLZWY/0aIog8pv4WzjLEds1YksrmVJGk1CVrySdbk3PlrkOpGPlxjHygYrZ+zJ7/AJ0htkPrQ/aPdjvDsYL6dqIhvIotdukS/k865xFH88nHzLx8h4HT0Bq2W1ySeKSXxBKWhO5GFpCCTgj5uPm4J9K0vsye9Btk9/zp3q9xe52Mxv7b+3tep4huPtLoI33QRmIqOQPLxgYJPPXmmRR6xb3Nxc2/iC6Se7Ia4doo33EcAqCMJgccVrfZk9/zo+zJjv8AnRer3D3OxjtaX816ZrzV5rpJJknkiaGNQ7ou1TkDI4/Ole01JtOOlrrt0mnbdgiEab1T+6JMbsfrWx9lT3/OlFtH6n86X7ze4e52MuVtdl8rd4hnJhYMjfZotxIBHzHb83BNMubS41AztqV/LePNEIc7ViEag5+UL0Oec+wrXFtH6n86PssfqfzoftHo2C5F0MuaXxDNGkT+J7wJHgqY4Y0ckdNzAfN9O9RraXOWnbUZhetcfaftKIisH27fu424xx0rX+yx+p/Ol+yx4xz+dD9o92C5F0MldQ1W113T9U1XUb3U4bWR/wBzBbqNu6NgG2r1OSBk9M1DbnW72W21O71u6ivo0PlBYkVIg33lKYw2eM59K3fs0arwT+dIbWPHU/nVc1W1ritC97GQsWtJeyXa6/MJ5IxE3+jReUUBJA8vGOpPPXmnWyazZC4Nv4iuVa5kMsmYIiC/qox8vQcCtUWyep/Oj7MnqfzpXqdx+52Mexi1qxFx5HiG5Q3MxuJSYIjlz1I4+UHA4FEGs6tFappttc3cF2buea4vDaJsdW5BUkbQSSOg7VsG2j9T+dKbWMjGT+dNSqLqJqD6GILbUzpR0067dNYtlWjMab2UnJUyYzg5PvzV8cVb+yx+p/Oj7LH6n86iUZy3ZSlFbFXNGatfZo/U/nR9lj9T+dT7ORXOik3mLNHNBJ5c0fRsZBHcEdwajH2qG4NzDc/6U+fMdxlXHoR6Dt6VofZY/U/nR9mj9/zp8kkLmiykibEwWLsSWZ26sT1Jry/xSP8Aic33/XU166baP3/OvJPFq7Nf1FR0Ex/kK1pRabuRNprQwtIHyV7doP8AyLun/wDXun8q8S0f7le2aD/yLun/APXun8q1kZovSOsSFnOAKzn1lFYhY8j61Jq5ItBj+9WHWTZoka41of8APL9aP7aH/PL9ayRRSuVZGt/bQ/55frR/bI/55frWTQAWZVVSzMQqqBySTgCi7CyNb+2h/wA8v1o/tof88v1qldade2IVru0lgVjhS44J9Miq4Gee1N3W4kk9jW/tkf8APL9aP7aH/PL9aye9KV4zSuOyNX+2h/zy/Wl/toZ/1X61kYwuaUCi4WRq/wBtD/nl+tH9sj/nl+tZNFFwsjW/tof88v1pP7aH/PL9ayaDRcVka660hYAxED61oRSpNGHQ5Brl62dGJMDjsDTTE0dDpdmt1Kzycxp2Hc+lbaxRKAFhiAHbYKzdE/1M3+8P5Vq4rqgtDF7jdif88ov++BRtT/nlF/3wKdijFWSN2p/zxi/74FJtT/nlF/3wKfijFAxu1P8AnlF/3wKNsf8Azyi/74Fcw3jq1bxLJo9vpt9c+RMLea4iQFI3Pr3x710i3MDybEnidupCuCcVKaew3Gw/Yn/PKL/vgUbU/wCeUX/fAqNbu1aJ5BcwmNDhm8wYH1Oaoa94hs/D+iTanORKkab1jR13ScgfLnr1p3S1FY09kf8Azxi/74FGxP8AnlF/3wKigu4LiBJRLGofHBcZBIzj6+1Ed5ayMypcQsVGSFkBwPXrQFiXZH/zyi/74FG2P/nlF/3wKbFLFOm+KRJF/vIwYfpUlADdsf8Azyi/74FGxP8AnlF/3wKdRTAbsj/54xf98CoZ7OC5jKtEqN2ZBgirGKMUAcrKhikaNuqkg1474v8A+Rj1L/rsf5CvZb7/AI/p/wDfNeM+Lv8AkY9S/wCux/kK547lmJpH3K9r0L/kXtP/AOvdP5V4ppB+QV7XoXHh7T/+vdP5USGg1f8A49F/3qxM1tax/wAei/71YlYs0jsOFGaSjmkUGadEyJcQvIdqLKjMfQBgSaZS0wZ0d3qmjXkgjE/+jNqXm3CSszeYuMBk9FzjI9jUy3fhxbuRXj01EMYG8HcOp6LtxnGOnNctk+9Ick55rX2r7GPsl3N60k0CKwhaY2rwrEu5fLb7QZd/JP8As7e1EbaJa30ebjT54zc3EnCZCoyHy1PHY1hbjjHNKCcd6XtPIfs/M0vtdpdaQzeXpVteFm85ZImBZdvymPHQ/TvWtJdeGxPaCOKwMQPV2IYDb/EMdc/3q5ftSZOKFUa6B7PzLWpG2OrXRsnR7YvmMxrtXGBkAfXNVs0g6UVm3d3NErKwuaSijpSGFbGi/wCpk+orGrY0TmKX2IpoUtjrdC/1U3+8P5VrgVkaD/qZj/tD+VbArshsc0twxRinUnFWSNxSEU6igZ5lrXhPXr3xyNQ0/TrewK3Kv/aEN0VMkQxkPH3Y1z3hvwpquuI95YW0FnEpvYzeCbDTFiVVCo5AFe29Kihghto/LgiSGPJO1FCjJ6nArJ003c09o0rHjK/DfxCmk+WliUYTRNLCbqMiYKpBIGMDr3zT7/4c69JbCGPTIroPZCCLzrtS1o4cscHAByPT1r2ek70vYxH7VnlsnhTxLFeGBdNt2tn1OHUGl+0rkBVAK49ua53w94Q1PXNOF1ZadFHbql1C86XAR7osxAQj+HHvxXunU0yCCG2i8uCJIo8khUUKMnrwKPZK4e0djlPh3oeo6DodxbahbRW5afdGqlS23AGWK8Z4rraWitErKxDd3cMUuKKUUyQAoxSg0vFMDk7/AIvp/wDfNeNeLf8AkYtS/wCux/kK9mvx/wATCf8A3zXjPi//AJGLUv8Arsf5CuZbs06GHpA+SvoXwhpMUnhfTZ7gbi1uhC9sYr570n7or6X8LceEdJ/69Y//AEEVoknuS3YsSaPp8y7ZLSNh6HNRf8I7pH/PhF+v+NadFXyrsK7Mz/hHdI/6B8P6/wCNH/CO6R/z4Q/r/jWnSUcq7Bdmb/wjukf9A+H9f8aP+Ed0j/nwi/X/ABrTpKOVdguzN/4RzSP+gfD+v+NH/CO6R/z4Q/r/AI1p0Ucq7BdmZ/wjmkf8+EX6/wCNH/CO6R/z4Rfr/jWlRRyrsF2Zv/CO6R/z4Rfr/jR/wjukf8+EX6/41pUUcq7Bdmb/AMI7pH/PhF+v+NH/AAjukf8APhF+v+NaVFHKuwXZm/8ACO6R/wA+EP6/40f8I7pH/PhD+v8AjWlRRyrsF2Zv/COaQf8AmHw/r/jUsWi6dApEVnGgPXGau0tHKuwXZDFaw24IijCA8nFS4FFFMQYoxRRQAYowKKKADApNopaKAE2j0o2j0paKAE2ilwPSiigBNoo2j0paKAE2j0owKWigAxRiiigCndaXbXCu2zZI3O8etfPnjONofFGqRuPmWcg/kK+jzXzx8QRnxrrH/Xwf/QRUSS3KT6HN6T9yvpbwt/yKWk/9esf/AKCK+aNJ+5X0x4W/5FLSf+vWP/0EURCRq0UUVZIUlFFABRRXOeJPEN1od/GYoRPCLKe4aPABLJtxz2HJzSbsB0dFc6vjG1Gpw6fLaXKXDhN4wpEbOpYA4PoOo4GRmoF8e2bQiX+zdQCG3F1uKp/qt20v97se3WjmQHU0Vlaf4ht9R1i706OGVJLX7zPgBunQZzjnrjFatNO4BRRRQAUUUUAFFFFABRRRQAtFJRQAUUUUAFFFFABRRRQAUVX1CZ7fTbqeMgPFC7rkZ5CkiuZsvGzLYyzahZSBYLe2kMseP3jyqCABnjJPH45pNpbgddRXMnxxaC288WF6wEUkzqqrlFRtrE88+vHUUsvjeyghmeWyvEeKVIjGyqD867lYnOACPU9eKXMgOlopsbiSNXHRgGH406qAKKKKAClpKWgBD0r56+II/wCK01j/AK7n/wBBFfQp6V89fEH/AJHTWP8Ar4P8hUy2GtzmNJ+7X0x4X/5FLSv+vWP/ANBFfNGkY2V9L+F/+RT0r/r1j/8AQRSiORqUtVru6+zqAoy7dM9qprJezZMZkYew4puXQVjUorN26h6S0u3UPSWjm8gsaVUr7SbLUX3XcAlPlPBySPkfG4fjgVWklvIiPMaRc+tM+1z/APPVqTkuocpJF4d06C5S4jSYSqoUt57/ADgDA3c/NgHHNMHhjSRbLALb5BbG0A3n/VE7tvX170n2uf8A56tR9rn/AOerUuZdh2Zah0axg1M6hHExuShQO0jNtU4yACcAcDpV6sf7XP8A89Wo+1z/APPVqfOhcpsUVj/a5/8Anq1H2uf/AJ6tRzoOU2KKx/tc/wDz1aj7XP8A89Wo50PlNiisf7Xcf89Wo+13H/PVqOdC5TYorH+1z/8APVqPtc//AD1ajnQ+U2KKx/tdx/z1aj7XP/z1ajnQcpsUVj/a7j/nq1H2uf8A56tRzoXKbFLWP9rn/wCerUfa5/8Anq1HOg5TXorH+1z/APPVqPtc/wDz1ajnQ+U1ZokngkikG5JFKMPUEYNZcnhbSJEZDbMFaKOEqJGAKp9w9eoxwetJ9rn/AOerUfa5/wDnq1HMmHKSP4d054zHJHJKDA9uTJKzMUY5YEk55IpLjw1pdys6yQuBcBBLslZd4VdoBwem3imfa5/+erUv2uf/AJ6tS5l2DlZqxRJBCkUShI41Cqo6AAYAp1ZH2uf/AJ6tSfa5/wDnq1PnQcpsUVj/AGu4/wCerUv2qf8A56tRzoXKbFFY/wBrn/56tVi1vXMgSU5B4BpqSCxfPSvnr4hf8jprH/Xc/wAhX0KelfPXxC/5HPWP+u5/kKJbAtzmNJ+5X0x4X/5FPSv+vWP/ANBFfM+kn5M19L+F/wDkUtK/69Y//QRSiOQ7Uf8Aj5X/AHan1bWLXQbS1My/8fEy28S7goLkEgZPA6GoNR/4+l/3R/OrWt6LZeINFm02/iEkEy8+qnswPYg8g1rRtze9sZVb8uhmX3jCLTIw99YzQK8iwxtvQqXY4AJzhfxq7b67vukiubSS1WQhVdnVhu7KcHjPauR0iOZ9F1HQ/E7xXP2WU2n2luVvI8ZBIHIcAgN70/w7cwtb3+lXtx9otLRhDBdyA/v1IzsPcsnALD275r03houLcX/X9f1oeb9YlGXLKx3V8oaykzzgZrBo0XWk1C01KwE/2p7Dapm/vBgSAf8AaGOfwNc/4l1C8h1DSNMsrr7E2ozSK1wEDsqohbaoPG5ugzXlV4uMuVnp0JKceaOx0NJXEW/jhLG0itnW/wBXu98+/fbrBKqxkbgVHVhuA46+1aH/AAm0K6qYJdOuI7YXT2huCykCRY/M+71wV/WsLG9jp6K5GLx8lxaQ3EWjXZFzJDHAC6gSeaDtO48D7vI7ZFTzeMkj1NNPlsnhllHlblmRzFKYy4VgPTHX9KLBY6ftS1xz6hr178PNIvbCR3vbhIXuGjVPNZCMv5Yb5S3Tj61FbeO47bSFfyrrVPJtjcz3BVIXVRKY2DJ/eU9QOtFgsdrRXIt8RLELfTCwuza2gk/fgAh2RgpX/ZyTxnrg1HqHjacaXKttpdzHfNBcyBWZQIliUZkyfvDLDGBzzRYLM7LtRXL2vjGP7PFHNbyyTI9nBI4IAZ50DBvYDvVjQ/F0WuXkNv8AYJ7X7Rbtcws7qwdVfY3ToQfXrRYLHQUUUUhBS0lFABRS0lAC0UUUAJRS0lABS0lLTAKKWigBMUYpaKAEooooAKcn31+optOT76/UUAbZ6Gvnv4hf8jlrB/6bn+Qr6EPQ189/EE58Z6wP+m5/kK1lsQtzl9J5jFfTHhf/AJFLSv8Ar1j/APQRXzRo/wByvpfwv/yKelf9esf/AKCKURyF1H/j6X/dH86p+PPFCeE/C5v3Zk8yRYBIF3eWWz82O/Tj3xVzUv8Aj6X/AHafJdWl7afZ762WdOMqyhlOO+DWlKcYzvLYzqRco2ieMaj8RdGexiW1nuFi3COSURktEp5z9Sc8nuc1as/FcXiFLbSfCsTy3hxEisu1YE7uT7dSfU+pr1VLTQI45Y49Kt0SXHmAQKA+OmfWpLCLRNMleSx02G1eQYdooVUt9SK9Z5jBK0Y27a/8A8j+zG3eUnruR6H4atfDHhuS0gJklkBknnb700h6sf6DsKztS0qx1e2+z6hax3MQYMFcdCOhB6g+4rcu9SWWAxxK3zdSfSs2vGqz55XuezShyR5UrGPH4S0KKCKFNNiRIWZ02lgQW+8dwOTnAzzzVptF01nDmzi3ef8Aac4P+t27d31xxV+isjUy4fDekW0McUNiipFIsyLuYhGXO0gE8YyeBxzSv4d0iS+e8ksImuXcSmTJ5cDG7GcZxxn0rTooAzp9A0u50mHTJrKN7OAKI4uQEx0wc5GKzD4H0g6tDObSH7HDbCCO1CkKD5m/ceeeexzXSUUBcyl8NaOJbtjp8RF4GE65O1933srnGTgcgU2bwroc9tDby6dHLHDu2B2ZiNwwwyTkg4HB44rXpKAMn/hFtEa+S7bToTNEIwj88bPud+o7GofDfhWy8O2yCNUlu9hSS4wQXG4tjBJwOegrdo7UBcKKKKQgooooAWikopgFFFFIAooooAKWkooAWlptLTAU0lFFABRRRQAU5Pvr9RTKen31+ooA2z0r57+II/4rPV/+u5/kK+hD3r58+IP/ACOer/8AXc/yFay2IW5y2kfcFfS/hf8A5FLSv+vWP/0EV80aT9z8K+mPC/8AyKelf9esf/oIpRHIkv1DTjI/hqusG4/KjH6Vavf9eP8AdqXUtUtNCsIpbgsqPIkKBQMl2OAOSByfWqjDndkRKfKrspC2fP8Aq3/I0G2cH/Vv+RpLzxdZ6bCJb63uraNpFiRnVcMzHAGQ3HPrgVYh8QwyXiQTW1xbCRtiSShdpbsvBOCe2a09g7XsZ+3jtcrNDtPzKR9aTy19K2rxQ1o+RkgZFcP4p8Tnw4bBEtoZXvpWiV7icQQxkLn5nIOCeg96xlGzNovmN7y1pfLX0rNTxBpy3dvY3V3b29/MisLfzAxBYZAyODnnHr2rHuvH9jbeEY9VlES3k0TSx2XmfM+H2HBx096VitTqvLX0o8tc9KxYvFWnwpePqNzbWi29y1up83eWwoY5AGQcHkdhzVyLX9JuNTGnw6hBJdkZ8pWy3QN/Ig/SkGpe8tc9KPLX0rmzr+uDxSdIOj2gURi4Mv2w58kvszjb97jOP1q6PF3h9rdrhNWt3iQgMy5OCc47ex/KiwamsY19KPLX0rHTxTp32qXzby0SzWKGSO484HeZCQoxjgHHB70h8V6YbiBo7y0aykhlme4M2NgjIB+XHIyefSiwam15a+lJsX0rN/4SjQzay3A1S3MMUghZt3Rz0XHXJHIq7Y39rqVml3ZTpcW8mdsiHKnBwf1FFg1JvLX0o8tfSnUUWEN8tfSjy19KdRRYBvlr6UeWvpTqKLAN8tfSjy19KdRQA3y19KPLX0p1FFgG+WvpR5a+lOoosA3y19KNi+lPoosAzy19KBGvpTqKLAN8tfSjy19KdRRYBvlr6U5UXcOO9FOX7w+tFgNQ96+e/iD/AMjprH/Xc/yFfQhr57+IH/I56x/18H+Qq5bCW5y+k/c/Cvpfwv8A8inpX/XrH/6CK+Z9J+4PpX0z4X/5FLSv+vWP/wBBFKI5E95/x8L9Kk1zRrLxBok+l38fmQXC4OOCp6hgexB5B9qivf8AXj6VwPjjxXrVt46j0rTLG51C3htVkkjt7tbbY5zyzHqcYwOla02020ZTV0ammJM2maj4d8S+XcGzxAbqQfu7uJhlSfRwOo+h70zw9NA0V9ol3crdQWIVY7tycSIwJWNj18xQOo7bT1rhLvxjHY3tzaX1xJA29ShmzI0W/lyxH3iD/TtirsfiqxvY7bSvDJa9vpG8uKPYRgnrIxI/EmvoacHUpczej1fZef8AX+R89VquFVxUdvx/r+up6bo2tpfpf6cbhbmewVd0inO5Wztz/tfKc/ge9ZniLRrrWrRYLfUfsa/MJFa3SdJARjBVvTsa0vDnha38LaFPGH8+8uf3l1cHrK/+A6AVz3jVtRSCyeyuZUhSR2uYbe5S3nlQLxsZuDg8kd6+fr8vP7mx9Bh+fkXPuVbb4e29pHbxQalP9lRrZ5ImRS0jwfcO/qo9QPTioT8Ol+yfZotXmiSS0NpOfJVvMTzTIMZ+6QT26iorb4hKHh8m0e6sE+yI1zLMFmcTjAbZjBII55+lSL8RJZNJbUBokqwzPGlo+87ZC8hQBjt4IxnjPp1rA6dSfUvAUN5fy3i3xWWS6kuCJIQ6YkjVGQrkZGFBzmtzRtFi0mS9eN932qRHC7Aoj2xqgAx2wtcj4g8Z6lJ4fuYILFtOvVtPtMzyTbGiHneWNgx82cE844PrWtL42W3umt/sitIl9NZY83BPlwmTfjHfGKBam5/ZIPiV9XM7FjaC1EW0YADlt2fxrLbwdjw1p+kQ6nNELKRpC4T/AFoJY7WAI6buOeop/hrxRLrl7Lbz2SWzi1gvEKTeYCkoOAeBhhjpXRUC1Rx+n/D6CxsreH+0ZZPs4tlBMYGRDI0g/Pdg/SpLrwFb3X2o/bpUNwLwHCDj7QVJ/Lbx65rraSgLs43VPDEltfPq9q15PdfabeZFgjRzGY4jHnaxAYEH1yK1/Bum3WkeE7OzvV2XCb2dcg4LOzYOOM89q28ZFFAXFooooEFFFFABRS0UAJRRRQAUUUtABRRRQAUUUUAFFFFABRSUUAFOX7w+tJSr94fWgDUPSvnv4gH/AIrPWP8Aruf5CvoQ189/EEf8VprH/Xc/yFVLYS3OW0gYjAJ7V9MeF/8AkUtK/wCvWP8A9BFfNGk/cFfTHhf/AJFLSv8Ar0j/APQRSiORNe/68f7tcjqvgxdS8US63b6rJZS3MaxzRmPerEDGQQQRwBxXV6g5W4GP7tVd7egqo1ZU23EidNVFaRS0jwjolhBMl6ItTkmARmnt1wFBztC49eT3JrU0/R/DmlXj3Wn6bZ2lw42tJDAFYj0yBUHmsB0pPMb0puvJ6sUaMYqyNW6vY3hMceWLcE46ViajpOn6vCkeoWNvdpGdyiaMOFPtmpvNbPal81vQVm5XNFG2xkweE9Mi8QXGrtbwyTSLCsKtEuLfy1KjZ6dfwq2vh/RlhniGlWYS55mXyRiTnPP48/WrfmH2o80+gpXHqUX8OaNIsKSaVZukClI1aFSEBOSB7ZpLrw5pVxNcXH2C2S6mRl+0CIbwSpXOfUA1f8w+gpPMPtRcNSnoehWOgabDa2cESMsaJJKqBWlKjG5sd60qh8xvQUvmt6Ci4WJaSo/MPoKPMOegouFiSlqLzD7UeY3oKLhYloqHzG9qPMPoKLhYmoqLzD7UeYfai4WJaKi80+1HmH2ouFiWiovMPtR5h9BRcLEtFReafQUeafai4WJaWofMPtR5h9qLhYmoqLzD7UeYfQUXCxJRUXmN6CjzD7UXCxLRUXmN6CjzT7UXCxLTk+8PrUHmH2pySHevTqKLhY2TXz38Qf8AkdNY/wCu5/kK+hDXz38Qv+R01f8A67n/ANBFXLYlbnLaV9yvpjwv/wAilpP/AF6x/wDoIr5o0j7lfS/hf/kUtK/69Y//AEEUojkP1Hm6X/dFW7u8stHso5JzsV3WJcLuLO3AAA7mqmo/8fS/7o/nUniPQbXxLoM2mXTPGsgDJJGcPE4OVce4ODWtJLm97YzqX5dCK48U6XaBftTS2+9ljTzIGG9icBV45JJ6VYg1uynukt9ssUknCebEUDHrgE98dq5DSoptcsNR0DxLbp9tsdsU7n5Y51IzHMjdmOM+oIp+hO15JeaLf3Cz3WnhG+0hgBKhz5b7hwsgxyPbI4Nek8NHlbUtv6/r/hzzvrE1JJo7W/hR7N2KjcoyDiuN1zXo9GFtGtrPe3d5IYre2gxukIGTyeAAOSTW9Zaqby1vLCeWOS8tEBkaMgh1bO1uOhODkeo9K53XtCn1WewvLG8WzvtOkaSJ5I/MRgy7WVlyOCPQ15VaNpWZ6dKSlG6LMOtwCxgm1FP7JmmYoILuRFfcDjjnB9iKnTU7B7o2q31sbgZzEJV38deM54rmNW8HapraPNd6nZPczWkllKxtDtVGYNmMbuGGMZPWpI/AyrKZBcQs/wDaD3mXiySrQ+XsJzk+prI1NmbxNosVxawHU7VnunaOLZKrAsBkjIPH/wBcVZj1XTp2CQ6hayuTjakysc4z0B9BmuU0jwNe6dLYOb+1f7FctJHE0LMiRtHsKAk7vcEk4qyPBkttpWixWVzaxXmlO7GVoMrMGVlOQCDkBuOaQaHRrqunl4U+32oecbo1My5ceo55FUbXxPp2o3NsLGZLiCdZGMyyKBHsxnIJz+lY/h/wZc6DcW0y3dncqsEMEvnWxLDyy2DGc/Lnd+dVovh9M+nx2U2oQrHDFdQo8UJVis3IJ55IP5ijQNDrDrOli3+0f2laGEkqJPPXaSBkjOeuKtRSxzwpLE6yRuAyspyGHqCK5O38Fyf2rb393cWsjpdrcPFFb7YyFhMQABJ55yTW9oGlnRdAtNNMiy/Z1KblXaCNxI4/GgDRooooEFFFFIAooooAKKKKACiiigAooooAKKKKAFooopgFJS0lABRRRSAKcn31+optOT76/UUwNyvnz4gjPjPVz/03P/oIr6DPevnv4gH/AIrPWP8Aruf5CtZbELc5jSfuV9LeFv8AkUtK/wCvWP8A9BFfNOkfdr6X8L/8ilpX/XrH/wCgilEchdR/4+l/3R/OuJ8b+Lxaaxc2F5mO3t9qpCCQZtwB3EfxdwB04Pfp22p8XIP+zVTWND8OeKLNU1ixgmkKhA7LiRMHPysORz6VpSmoydyJxukeUaX41ifRXe4u40me4dI1mfLRjOAZT6gD8gBWh/wkdhBp0Nro8y6leyvtSKP5nmlb+Jv88AY6Cui0L4Z6HZzamdZa01IXexFBQjCqcgn/AGjxkj0rodE8IeEPD2om+0uwt7e5Kld4LMQD1xk8fhXq0swiqSUo2l66XPHq5dKVWUlPR+WthvhjwufDuhXU11J5+p3wEl3LnjI6IP8AZXJH51heMbvWrO3s5NK+0CDzG+1vaxJLOiBeCqtwRnr3xXc3t9CbZo42DluOO1cxq+hadrsUceo23niIkp87KVz15UjrXk1puc+Zu7PYoQVOKilZIwo/HtoohCw3F5bL9mWW+UKi5mHytsznr1A6UH4h2TWj3S6deeWSggJAxOXcoMHopyM4PbmrVr4K0yHW7i+kt4nixALaAAhYTEpAOM4PXIyOKtp4U0VbSS1+wjyJGDGPzH2qQ24FRn5eeeMVhob6HPa947nHh+V9LsLuG+W2FzI0gUfZ183ZyD97JBxjtzWxP4xtYJmQ2s7FbuWzOCPvJEZCfoQMVbuPCuiXiotzYLMEjMQLyOSVJ3YJzlhnnnNQ3XhHSZ7ie7W0RLuTeyy7m+V2QpuxnGcHn1p6C0DQfEya3dy2/wBintHW3iukErK2+OQEqRtPHQ8VuVk+H/Dtn4fsIo4Y1NwYY45pssTIUXA6k4HXA7ZrXpAwooopCEopaSgBaKKKACiiigAooooAKKKKACiiigAooopgFFFFABRRRQAUUUUgCnJ99fqKbTk++v1FMDcPevnr4hf8jpq//Xc/yFfQpr57+IP/ACOur/8AXc/yFay2IW5y+k/cr6X8L/8AIp6V/wBesf8A6CK+adJ+7X0v4Y/5FPSv+vWP/wBBFKI5D9Qj33CnP8NVTF79KvXv+vH+7U9zLY6XZiW6dI0JC7mGck9AB1NNQ5mS5cqMoRD+9R5fvVg+JdBVGLXcMYUD76MuckDAyOTkjgVPZaxpN/cCC3mjaVgWClCpIHXGQM1XsWT7VFHyuetHle9a93bxGBnChWUZyBWZUSjYtSuR+V70eV71JRU2KuR+V70eV71JRRYLkfle9Hle9SUUWC5H5XvR5XvUlFFguR+UPWjyvepKKLBcj8v3o8r3qSiiwXI/L96PK96koosFyPyvejyvepKKLBcj8r3pfK96fRRYLjPK96TyvepKKLBcj8r3o8r3qSiiwrkfle9L5XvUlFFh3IvK96PKHrUlFFguR+V70eV71JR2osFyPyvelSPDrz3FPpVHzD60WFc1T0NfPXxBH/Faax/13P8AIV9Cmvnv4gf8jprH/Xc/yFXLYS3OX0n7tfTHhf8A5FPSv+vWP/0EV8z6T9yvpjwv/wAilpP/AF6R/wDoIpRHInvP+PhfpTPE2gp4i0GSx+0SWswZZYLiM4aKRTlW98Ht6U+8/wBePpXOap42aNtUjjkjs/7PkEZ8yIuzdsnnCjPGfoe9a058srrcyqJNalC1STxZpF7o2uwNb6vYOqz+W23a/WOeJvfGR+Iq5pL3WoRTaTqL/wDE207YzTRkDepzsnTsCcEEeoI6Gua1jXEtblLlLqWY3jhpDNIAmSoCkngKAeOOMZqGbWbHTtLf7NcJe3M0g+WFgz3Ep4HA7dgOwr3aNq9Jv+k+vy/roeDXmqFS1v6/r+tT06z1Jrq0urW42re2yjzVXoQc7XHscHjsQRXO6/rlzpFzpltaWcV1NfzNEoln8pV2oWyTg+lXfCXhy40TRLq71F9+qagBJcYPyxgfdQfTJ59Saq694ZsfEclj/aC+ZBaSPIYSMiTchXB9MZzx3FeHXUVO0XdHu4dycE5qzK2n+NtKu9IsL27mSwe93bYpH3EEPsPI4xu43dORV8+JdFVLpzqUGLRtsxyflOcY6cnPGBnmsAfD2LZYbtQM32OA2mJrdWV4d+5QRkDIxjPf0pbj4ew3Ut7I2pSRieVZ0ijiCxo6vvDFc4Y9ieMj3rA6NDb/AOEp0MC2ZtTgC3QBibJw2TtHOMDnjnHNMk8X6An2kHVbcG1JEvJ+UhtpHTru4wOaxbr4epdxRRDU3giSIRmOOEBNwk8zeq5wCT165q9L4PRtKe0jvpI5f7QOoxz+WDskL7wNp4IzxQLQe3jbSU1VLaS5hjtpbZJ4rlmOHLSFNuMccjqaPEXih9D1DT7SO1hke9D4kuLgQRArj5dxBG454FM1Dwj/AGml59r1F3lu7NbR5FhVR8shk3BR9cYqz4i0G412xFpHqRtYXRo5YzbpMsgPfDdGHYigNCwniTSDqQ0+S/t473dsMBflX27tuemcc+9NHirQmtJrpdUt2hicRswJPzHoAMZOe2M5rmrPwG8mpXsF3cTJpcdzFLBHhS0+y3EYYv1GOeO5FTJ8OoI9Pgt1vh5lvLFJFKLYA4RSoDjPzcMfT2oHoaeqeNdK0+G28i4hu57lofLiR+WSRwofOOnOeeuKvyeI9HijaV9RgWNfN+Ytx+7OJP8AvnvWJL4Ci8xTBqLW8RW282JLdArtA25CP7o9QKoa14Cn/svUGs76a5Zorw21oY1HzT8kbup56ZoDQ7HT9WsNXikk0+7juVibY5Q/dbGcH8OauVieHdDk0hbue5umuru8ZGlYoEC7UCqoA9AOvetqgkWikpaACiiigAooooAKKKKACiiigBaKM0UAJRRRQAUUUUAFOX7w+tNpV+8PrQBqmvnv4gf8jnrH/Xwf5CvoQ189/ED/AJHLWP8Ar4P8hVS2EtzmNK+5X0t4X/5FPSv+vWP/ANBFfNOkfdr6X8Mf8ippX/XrH/6CKURyJr3/AF4/3a5DxP4VvtV8TJf6Rcw2q3luYLxpCDjpztPXIx+VdbqD7Zxx/DVQS5PI6Um7MVrnJaT8IdMhgu7XWtTl1K3kCrCBKYyi9SDg889Pat3w78NvCXhjVRqOn27faFBCtLOZAue4B6H3rQ83P8NKZfatY13FNLZkSpKTTfQ17q4iFuyBgxYYAFZdM832o832rOUrlqNiSio/N9qPN9qm5ViSio/N9qPN9qLhYfRTPN/2aPN9qLhYkpKZ5vtR5vtRcLD6UVH5vtR5vtRcLEh60VH5vtR5vtRcLD6Wo/N/2aPN9qLhYkoqPzfajzv9mi4WJKKj83/Zo832ouFh9FM832o832ouFh9FM83/AGaPN9qLhYkoqPzfajzfai4WJKKj83/Zo83/AGaLhYkoqPzf9mjzfai4WJKVfvD61F5vtTkk+ZeO9FwsbBr57+IP/I6ax/13P8hX0Ie9fPnxB/5HPWP+u5/kKuWxK3OW0k/IK+mPDH/Ip6V/16x/+givmjSR8tfS/hj/AJFPSv8Ar1j/APQRSiOQuo/8fK/7tXfs9nZW3mXBjUcbnkIA/M1S1H/j6X/dH86PFehza/oDWtrdG0u43Se3lxkLIhyu4d1PQ+xrSlFOXvGdRtR0LaXOjuGKXFmwQZbbIp2j35pbefSruUpbzWkzgZ2xurHHrgGuHiVPGOgT2U9u+m6vZSBbiOMfPbTKcq6/3kOAR2I4q1o8s2pRPZzRiz1vT2BmEa4IP8MqDvGwzx9Qa9B4S0W7rT+r+n9dTg+tPmtY669s4RbPIiBGUZ471kVowaiL7TriORRFdQjbNF/dPYj1U9Qf6iufv9Wi0/UdNtHid21CVoUZSMIQhbJ/AV5lWNmejTd1cv0uKhlvbSCeKGe6hilmOI0eQKzn2B61D/bGm5mUahalrf8A1o85f3fOPm54545rI0LdFUhrmk7Fb+1LLDnC/v1+Y5xxz68VEmu2SfaDeTw2awTNCGmnQb9oBJHPHXoeaANKiqkmradDJGkl9bI0qhkDSqCwPQjnkVn6p4nTTddg0iKwnvLmaLzyEdE2pu25G4jcc9hQM26KrrqentO0C31s0qglkEqlhjrkZ4x3qI6xpi2ouTqNoLctsEvnLtLemc4zQIu0Vmah4hsNPvrOzaVJbi7mWERpIu5MqSGI644q2NSsPIEpvbcIy71YyrgrnGc56Z4zQMsUVTTWNNZInGoWu2ZtsZ85cOemBzyauUCCiiikAUUUUAFFFFABRRRQAUUUtACUUtFMBKKKKQBRRRQAU5Pvr9RTacn31+opgbhr57+IP/I6ax/13P8AIV9CV8+fEH/kdNX/AOu5/wDQRWstiFucxpPSvpbwx/yKelf9esf/AKCK+aNK+7X0v4X/AORT0r/r1j/9BFKI5DtR/wCPpf8AdH86wPHnxR0jwRC8Df6XqIQMLdTgJnoXbsPbqa3tSP8ApK/7orkfiZ4Ibxbp9rf6NZWUuqwyqzNO2zegBwpPcA44NdGH5PaWnsZVb8t0cZpvxUg1V5rh1C306iSRoMruA4VDnlQufUjknvXQzahHoVlLqElwXup8ec6Md0rD7sa99ozgD3JPJrNX4ceKvE+opL4jtNI05PINtK1nJ95CVIIAH3ht4J4rr/Dfwk0Dw5rEeoJc3d5JEcxpcupRW7NgAZI7V6dPFwjFxlHbtr+P/APJrYSdSXPB2v3/AELPg/Q9SsNM1DVtYkb7dqSqTBnIgjXO1fr8xJqn4g0e91O50y5sLuC2nsJ2mHnRGRWyhXGAR6121/NGlm6FhuYYAzzWJXkYibnPmZ6+HgqcFGPQ5O98I3eoapbaje3VpcTrEkM6GJ1QhJN6lAGyD9c9M1n3Pw8u7y4uZLjVopGuLee3LGE5IeQOCRnHGMYHFd5RXPc3ucrr3gqLVp754ZLe3F1YCzUeQDsbzN+/ih/BYk1QXclzFIgup7kxtFnPmQrHj8MZzXVUlFwueY6h4UvNPFrptrHJeySw2UDyfZCUAhkzuWTOEGM5B9sV1Pizwvc+J5FiF1aQ26gYaS23zRNuzvjcEbTjiumoouFzze38D3mtS6iLuYWUAvL3yiIf3z+aoQMWzyuOcd605vh80tpbZmsxPE7mQCOTy5g0QjO758g4HY47V2veii4XZxsPgaW31mOeO8t1tlu4rvZ5BMgKReXsD5+7jkZrH1TwTqljoQjiuor77Pbx2cMUduQSn2lZNzcnOADnFelUdDRcdziJPAFz9tS6jv7WG6a7e5kligYBQzKSiLnG0hR94Hnmu37miigQUUUUhBRRRQAUUUUAFFFFACiigUUwCiiigBKKKKQBS0lFAC0qffX6ikpyffX6imBtmvnz4gDPjTWP+u5/kK+gzXz38QP+R11j/ruf/QRWstiFuczpR+X8K+lvDH/Ip6V/16x/+givmnSfu19L+GP+RT0r/r1j/wDQRSiOQ7UELXAI/u1V8s+1Xb3/AF4/3atR2MKxAyjJxzzgCjl5mLmsjI8sn0o8s+orYFraNnaFOOuG6UotrViQoBx1w2afsmLnRi+Wc5yKURn1Fal3ZRpAZIwVK84z1rD1PV9O0W2WfUr2GzjZtqtK2Mn0HrUuNtylK+xZ8s+opPLPtSwzxXMSTQyLJFIoZXU5DA8gg1D/AGpYf2X/AGl9sh+xbd3n7vkxnGc/XilYdyXyz6ijyj7UlveW148y288crQSGKQIc7GAztPocEVMOuKLBci8s+oo8o+oqBdW09reWf7ZD5UU3kO+7hZMhdp98kCrh+9jvRYLkXln2o8s+oqG+1Wx059t3dwwN5bzYdsfIv3m+gyM1ajZZY1kQhlYAgjoQaLBcj8s+1HlH1FS98UUWC5F5R9RR5R9RUtFFguReUfajyj7VLRRYLkXlH2o8o+oqWiiwXIvLPqKPLPtUtFFguReWfUUeWfapaKLBci8s+1L5Z9RUlFFguR+Wfajyj6ipaKLBch8o+1Hln1FTUlFguReWfUUeWfUVLRRYLkXlt7U5IzvXkdRT6Vfvj60WC5qmvnz4gD/itNX/AOu5/kK+gzXz54//AOR01j/ruf5CrlsStzl9JPy19L+F+fCelf8AXrH/AOgivmfSvuV9MeF/+RS0r/r1j/8AQRSiORNef8fC/Sq/jDSr7VfDckWmzJHewuk8IcZSRkOdjezdPxqxe/8AHwv+6KXUNbhs5TbopmmRA7jO1I19Xbt9OSfStqTaldGNRJqzOHtorfxb4VknsUOlahDIBLHtwYJ0OTHIv8SEjoeo5q/ocxvrb7XbwR2Gp2j+XcQgcI+OVbHVGHIPpgjkVnXusnSb+91URJbyaiVJuIBvSRVBCIDj7/XORkk+gFRQ6pLo63Gs3k5jvLiNVnkyD5aLnbGPUjJye5PoK9yNP2tN2S1/pr+vI8KdaNKpZt6HocGoR6npckiAoy5SSNvvIw6g/wCeRzXE+NbGS6jsp7a01CW7tmcwzWQjZomK4+ZH4ZW6Gr3geLVruy1HXdVLRrqCoLaFhhliXOGb3bd+QFR+J/Ev/CPCyRbaOaW9laNDNOIIlIXPzOQQCegHc14deKjPlTue7h5ucFJq1znLeHxkNUsDcRXMUym1OLdlFokYH78Ov970/DFZd5o/iY+GY9May1ExGxZY4IHUKJvPLHzRnkbMYr0GDxFpv2iG1u7y3tr+UIDbNKCyswyFyODnt61I3iDRmWdxqdqVtuJj5gwnOOfx4471gdFzj9StPFMclyLc30dpJqEz7rfBlCGJfLIAIJUPnjP14rc0LT9VGr3t1qd5fFY3jECM4EUimFd52D/bz9DTtf8AGWlaTo322O6gumZPMhiWUAzDcFOPpn9MVq/21poLBr2BSsjQkF+jqu5l+oHP0oC7OGk8La3Lp+pSJcXiiTWvtCWAWPY8fnI2/ON3QE9e1EUfjGK01S4uBqVxdMWXyVbahzNw8Tg9o/4QBn613OnaxpuqNKthfQXRiALiJ87QRkE/Wr2OMUBc8xXSvFV3btLPb3r3FvDqMVvJIQX2uqeSMk85II59Oa1BaeKIdTFys18FXUYQImkHlfZjCPMJX0D/AIjtXdDjpSYBPIoFc4HwVf6pL4jS11C6vJJf7NM1ws0qyIZTNjcm0nC46V39VrXTbGwaQ2dlb2xkOX8qMJu+uBVmgGwooooEFFFFABRRRQAUUUUAFJS0lAC0UUUAFLSUtABiiijNACUUUUAFOX7w+tNpy/fH1oA1D0r598fn/itNY/67n+Qr6CPSvn3x/wD8jpq//Xc/yFVLYS3OV0ofLX0v4X/5FPSv+vWP/wBBFfNOlfdr6X8Mf8inpX/XrH/6CKURyJr3/Xj/AHa53xD4d1rUNQvZbFLG4s71EJSeVkZWVQvYEdga6G+YLOMkD5e5qFblkXCTbR6BquE+SV0ZzgpqzOFn+H3ifUNMTTln0/So0kWVZoZGkYMDnpgdfWpNC+E2ox6tFL4j17+1rGFvMS22sAzjpuyent3ruftkuP8AXn/vqk+2S/8APc/99V0LGTScU9Gc7wdNtNrY07whbNx04wK5PxFpN1rFktvb3sdshyJEltlnSQEY5VuhHY1rvOZSN8u7Hq1M3rn7y/nXLKV2dcVY4Cx8BXC6xcWr3Usek262JVmjBe5MIJ4bPy4OM8fSrlt8OoYtMezN8CUdGt5vI+dAknmBWO75hk9sevWu03Lj7w/Ojev95fzqSrs4y6+Hyzh1h1BbUXFqbWcR2w2uPMMmVBPynceeTmn3nguUXl1dxag7oZ5r1LYQjJleExkbs9PSuv3r/eX86NyEfeX86AuzmvCHh240qGK+v5y95LY29qYvLCCJY1+7wTk5Jya6em71/vL+dLuXpuH50ALRXPSePPDUUrxvqsYZGKsPLfgg4Pam/wDCf+GP+gtH/wB+3/wqOePc6/qGKf8Ay6l/4C/8joqWuc/4T/wx/wBBaP8A79v/APE0f8J/4Y/6C0f/AH7f/Cjnj3D6hiv+fUv/AAF/5HR0Vzn/AAn/AIY/6Cyf9+3/AMKP+E/8Mf8AQWj/AO/b/wDxNHPHuH1DFf8APqX/AIC/8jo6K5z/AIT/AMMf9BaP/v2//wATR/wn/hj/AKC0f/ft/wDCj2ke4fUMV/z6l/4C/wDI6Ois3SvEOla2ZRp14lx5ON+AVxnp1A9K0N6/3h+dUmnsc06c6cuWaafZjqKbvX+8Pzo3L/eH50EC0Um5f7w/Ojev95fzoAdRTd6/3h+dG9f7y/nQA6im71/vL+dLvX+8v50ALRSb0/vL+dG9f7y/nQAtFN3r/eH50b1/vL+dADqVfvD60zev95fzpVddw+YdfWmBrmvn34gf8jprH/Xc/wDoIr6CNfPvj/8A5HTV/wDruf5CqlsJbnL6V92vpbwx/wAinpX/AF6x/wDoIr5q0r7lfSvhj/kU9K/69Y//AEEUojkVdd/4/k/3B/M1mfhWnrn/AB/J/uD+ZrNrCfxM1jsVdR1O10m3jkuQ7tKSEjjxkgdSSegrMPi+w/58rn/vtf8ACoPGY+bTz/0zf/0KuY60bCO90vV7PVfNWFZYpkXdskwdy9yCPT0q6MCuR8Jj/iekdvIk/kKu+I3nbWNEtI9QnsYbiWVZWhcISBHkckHuKTQ0dERzQRxXFQeL59P0t/MePUnjubiOKV32NPFGAdw2qQTzjPA4qe58bM0j21vYt9okjEkILj/VmAy7+nbGMetLlZR12OOlGK5mw1o28+l6LcQs8N1bR/6ZLKcyO6kkDg89epHXjpWh4YnmuPDdnJM5kfay72OSwDEAn8AKGgNbHtSqBuH1pKVfvD60hHPeDUVtDlJRSftk/Uf7Zrf8qLBLBERQWZiowABkmsHwZ/yApf8Ar8uP/QzW1dkjTb3Ayfs0n/oJpQV0jtx7axNT1ZjnxTpYyVsp3XOA3yDP4YpF8WaR5mJbSeNcgFvkbbnpniuEtLqG8ggaN2gkU4lZssd38QZf5YqLU9Qd4jpVgmXcHcGPY9Xc+voPyrVJHxcuIYzmqNCDc72s9NF1/r5nrpiiwGVY2VgGVgowQeQaTyoz/wAs0/75FV4SY9CtMMdy2ac++wc1xVp4p1eLS/D9xc21wqvFNJLK8qEXW2FmHA5HIzU8up9Qm7He+Un9xP8AvkUeUn/PNP8AvkVzX/CWXUEOnS3emRwQ3+1hKbjKIrbduSF4Y7uh44611BGMj0pWC7Of0kAeMteAAA2wcAf7JrfxWDpX/I569/uwf+gmt+ojsdmN/iL/AAx/9JQmBS0UVRxidqoalrNnpUiRTJLLMy7iseBtB6ZJ71fNch4s/wCRilHby4//AEAVSJZpf8JdY/8APnc/99r/AIVp6fqFtqlo01sHUxsFeN8ZXPQ5HUcV5/XT+Dvu3/oRH/NqYHRYFLjjNch4h1q+0fxjaSK7vpkdo0t1Coz8u8LvA65GR+FUNP8AEOqRSu2pSSl2v5NsKuFVE+z+YsZ45A/nS5SjvsUYrF0PxBJq9wYprMWzG1iu02y7wUkzgHgYIxW1StYAxRRS0gEp8Q/ep/vD+dMp8f8ArU/3h/OmI6096+ffH/8AyOmr/wDXc/yFfQR718+fEDjxpq//AF3P8hXVLYwjucxpf3K+lvDH/Ip6V/16x/8AoIr5p0w/LX0t4X/5FPSv+vWP/wBBFKI5FbXVIvI27FMD86zK6q7tI7yLZJxjkEdRWYdBbPE6491rOcG3dFxkrWZyfiHSLnVYbZ7QK8kG5WjLAEgnIIz1rBHhfWf+fFv++1/xr0n+wX/57p/3yaP7Af8A57p/3zS5X2C67nHeH9Du9Oupbq8QQ/umjRNwLMT346AVpXWn2V+EF5aQXKocqJUDAH2zW/8A2A//AD3T/vk0f2A//Pwv/fJpOEuw1JI52bStPniijlsrd0hP7tTGMJ9B2qnb+G7aDXxqpk8xo4Tb28QiVVgjPVRgc+nPQV139gv/AM91/wC+TS/2C/8Az3X/AL5NHJIOdHNf2Lpm+JhYwBok8tH2/Mq88A9R1P0q1BDHbQJBCgjijUKir0UDoK2v7Bf/AJ7r/wB8mj+wX/57r/3yaOSQcyMmlX7w+tav9gv/AM91/wC+TThoT5H79ev900uSXYOZHEeDP+QFL/1+T/8AoZreeMTQSws2wTRtHu9MjGa5zRV1nRbOazk8M6rOftM0gkiRdrBnJGMn0q//AGnqv/Qp61/3wn/xVZw0SPXxmGqVa85xs02/tR/zOTvvAmtS3IntIRHOvys4ZSki+/P5GpNN8DapakobX55DmSaR1G4+pOeldR/aWqf9ClrX/ftP/iqP7S1T/oUta/79p/8AFVfMux5scqcarrKMeZ9bx/zNMRLFBFbhg6xRrFnH3sDGagOnWTRxRNaQGKEFY0KDCAjBAHbIOKqf2pqv/Qpa1/3wn/xVH9p6r/0KWtf98J/8VU3On6lV8v8AwKP+ZZk0uwmMHm2UEn2cAQ7owfLx0x6dKt1l/wBp6r/0KWtf98J/8VR/aeq/9ClrX/fCf/FUXD6nW8v/AAKP+ZV0n/kc9e/3YP8A0E1v1m+F9H1G91/WL66sLnTI5xCI1uUALYBB6Guo/sJ/+e6/98mnCEmtgx0kqtr7KPn9lGRS1rf2E/8Az3X/AL5NJ/YL/wDPdf8Avk1XJLscPMjJNYGvaHe6hf8A2u1jEyuiqyhgCpAx0Pbiu1/sF/8An4X/AL5NB0ByP9en/fJpqEuwOSPNj4X1j/nyb/vtf8a3/D2lT6XZ3P2sKkszLiMMCQBnk4+tdT/wj7f890/75pRoL/8APdf++TT5X2FddzFNvC1wLgxJ5wXYHx823OcZ9M1E+n2cspke0hZyxckoMliu0n644+lb/wDYL/8APwv/AHyaP7Bf/nuv/fJqeSQ+ZGHFZ21vJvhgjjYIIgVUAhB0X6D0qbFa39gv/wA91/75NL/YT/8APdf++TRySDmRk0Vrf2E//Pdf++TR/YT/APPdf++TRyS7BzIyakgUtOigZJYfzrS/sJ/+e6/98mrdnpkdq/mM3mOOhxgCmqbvqDki8a+e/iB/yOusf9dz/IV9Cdq+e/iB/wAjprH/AF8H+QreWxktzmdN6V9K+GOPCelD/p1j/wDQRXzTpv3RXtHgjx3YR6NBp2qTC2lt12JIw+V17c9iKURyPQ6KyP8AhLNA/wCgxZ/9/BR/wlegH/mMWf8A38FWSa9L3rI/4SvQP+gxZ/8Af0Uf8JXoH/QYs/8Av4KANekrI/4SvQP+gxZ/9/BR/wAJZoH/AEGLP/v4KANiisf/AISvQP8AoMWf/f0Uf8JXoH/QYs/+/goA16KyP+Er0D/oMWf/AH8FH/CV6B/0GLP/AL+CgDXorJ/4SvQf+gxZ/wDfwUn/AAlegf8AQYs/+/goA18UYrI/4SvQP+gxZ/8AfwUv/CV6D/0GLP8A7+CgDWorI/4SzQP+gxZ/9/RR/wAJXoH/AEGLP/v6KANeisn/AISvQP8AoMWf/fwUn/CV6B/0GLP/AL+CgDXorI/4SvQP+gxZ/wDfwUf8JXoH/QYs/wDv4KANeisj/hK9A/6DFn/38FH/AAlegf8AQYs/+/goA16KyP8AhK9A/wCgxZ/9/BS/8JVoP/QYs/8Av6KANalrH/4SvQP+gxZ/9/RR/wAJXoH/AEGLP/v4KANikrI/4SvQP+gxZ/8Af0Uf8JXoH/QYs/8Av4KANeisj/hLNA/6DFn/AN/BR/wlegf9Biz/AO/goA16KyP+Er0D/oMWf/fwUf8ACV6B/wBBiz/7+CgDXorI/wCEr0D/AKDFn/38FL/wlWg/9Bez/wC/ooA1qKyP+Er0DP8AyGLP/v4KP+Er0D/oMWf/AH8FAjX7V8+/EAf8VnrHGP35/kK9h1DxzoFjatIt/HdPj5Y4TuLH+leH6/fyapqFzfTACSdy5A6DPapkyomNpg+UVsL0rI0z7orXXoKgofTgKQClFMQYopaSkAlGKWigBKXFJS0DExRS0UAJRS0lAgoNFFACYoFLRQAUUUUAFFLSUwCilpKQAKWkpaAExSUtFAxKKWigQUtFFMBKUUUUhhRRRQIQ0lLSUwCqV79w1eqneD5DQMoaX0FbKjisfSj8oraHSkACnU0dadmmIKKSjNAC0lFFIBKM0UlAxaKSloAKKKWgApKWigQlFFFACUtJRQAtFFFAwopaSgBaKTNGaYBS0lLSAKKKWgBKKDSUwDNGaSloAKKKKACiikoAWqd7/qzVuqd4fkNIChpXQVtL92iigB1GaKKACiiimAoooopAFIaKKACloooEFLRRQAlFFFMApKKKQCUUUUAFKKKKYBRRRSAKSiigYtFFFAgpe1FFAwpKKKYBRRRQIKKKKBhSUUUCCqd5/qzRRQM//9k=" alt="How to screenshot speedups" style="width:140px;border-radius:6px;border:1px solid var(--border);flex-shrink:0">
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
        <div style="font-size:22px">📸</div>
        <div style="font-size:13px;color:var(--text);font-weight:600;margin-top:4px">Upload your Speedups screenshot</div>
        <div style="font-size:11px;color:var(--text3);margin-top:2px">Tap to take a photo or choose from your gallery</div>
      </label>
      <input type="file" id="msFileInput" accept="image/*" style="display:none">
      <div id="msImgPreviewWrap" style="display:none;margin:12px 0">
        <img id="msImgPreview" style="max-width:280px;border-radius:8px;border:1px solid var(--border)">
      </div>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
        <button class="btn btn-primary" id="msScanBtn" onclick="msRunOCR()">🔍 Scan Screenshot</button>
        <button class="btn btn-ghost" onclick="msSkipToManual()">Skip — enter manually</button>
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
      <div class="card-title" style="display:flex;align-items:center;gap:10px">✅ Step 3 — Verify &amp; Correct <span onclick="msGoStep(1)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Confirm the detected speedup amounts below. If a number looks wrong, correct it manually — OCR isn't perfect. Enter the raw amount and pick its unit; it converts to hours automatically.</p>
      <div id="msVerifyGrid" style="display:grid;grid-template-columns:1fr 1fr;gap:14px"></div>
      <button class="btn btn-primary" style="margin-top:16px" onclick="msMarkStepComplete(2);msGoStep(3)">Continue to Commitment →</button>
    </div>
  </div>

  <!-- STEP 3: COMMITMENT SLIDERS -->
  <div id="msStep3" class="ms-step" style="display:none">
    <div class="card">
      <div class="card-title" style="display:flex;align-items:center;gap:10px">🎯 Step 4 — Expected Usage This KvK <span onclick="msGoStep(2)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">For each category, set how much of your speedups you plan to commit this KvK. This determines your ranking priority for minister spots.</p>
      <div id="msSliderGrid"></div>
      <button class="btn btn-primary" style="margin-top:10px" onclick="msMarkStepComplete(3);msGoStep(4)">Continue to Timeslots →</button>
    </div>
  </div>

<!-- STEP 4: TIMESLOT PICKS -->
  <div id="msStep4" class="ms-step" style="display:none">
    <div class="card">
      <div class="card-title" style="display:flex;align-items:center;gap:10px">🕐 Step 5 — Signup <span onclick="msGoStep(3)" style="margin-left:auto;font-size:11px;font-weight:400;color:var(--accent2);cursor:pointer;letter-spacing:0;text-transform:none">← Back</span></div>
      <div id="msSignupSummary" style="background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:10px 14px;margin-bottom:14px"></div>
      <div id="msBoardSwitcher" style="display:none;gap:6px;flex-wrap:wrap;margin-bottom:8px"></div>
      <p id="msPerBoardHint" style="display:none;color:var(--text2);font-size:12px;margin-bottom:10px">Each minister spot has its <strong style="color:var(--text)">own timeslot board</strong> — use the tabs above to fill in every board you applied for.</p>
      <p style="color:var(--text2);font-size:12px;margin-bottom:6px">Select at least <strong style="color:var(--text)">4 timeslots</strong> that work best for you (UTC).</p>
      <div style="background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:8px 12px;font-size:12px;color:var(--text2);margin-bottom:10px">⭐ <strong style="color:var(--gold)">What the star means:</strong> after selecting a slot, tap its ☆ to mark it as a <strong style="color:var(--text)">priority favourite</strong> (max 2 per board). When spots are assigned, the system tries to give you one of your starred slots first — before falling back to your other picks.</div>
      <div id="msSlotPickCount" style="font-size:12px;color:var(--text3);margin-bottom:10px">0 slots selected</div>

      <div style="display:flex;gap:8px;align-items:flex-end;flex-wrap:wrap;margin-bottom:12px">
        <div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">From</div>
        <select id="msRangeFrom" class="ms-range-sel"></select></div>
        <div><div style="font-size:11px;color:var(--text3);margin-bottom:4px">To</div>
        <select id="msRangeTo" class="ms-range-sel"></select></div>
        <button class="btn btn-sm" onclick="msSelectRange()">Select range</button>
        <button class="btn btn-sm btn-ghost" onclick="msClearPicks()">Clear all</button>
      </div>

        <div id="msSlotLegend" style="display:flex;gap:12px;flex-wrap:wrap;font-size:11px;color:var(--text2);margin-bottom:12px">
        <span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:var(--bg4);border:1px solid var(--border);vertical-align:-1px"></span> free</span>
        <span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:#97C459;vertical-align:-1px"></span> wide open</span>
        <span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:#EF9F27;vertical-align:-1px"></span> some interest</span>
        <span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:#E24B4A;vertical-align:-1px"></span> high demand</span>
        <span><span style="display:inline-block;width:10px;height:10px;border-radius:3px;background:var(--accent);vertical-align:-1px"></span> your pick</span>
      </div>

      <div id="msSlotGrid"></div>

      <div id="msDeadlineBanner" style="display:none;margin:12px 0"></div>
      <button class="btn btn-primary" id="msSubmitBtn" onclick="msSubmitEntry()" style="margin-top:4px">✅ Submit My Entry</button>
    <div id="msSubmitHint" style="font-size:12px;margin-top:8px"></div>
    </div>
  </div>

  <!-- STEP 5: RESULTS / LEADER VIEW -->
  <div id="msStep5" class="ms-step" style="display:none">
    <div class="card" style="margin-bottom:14px">
<div class="card-title">📊 All Submissions</div>
      <div style="display:flex;justify-content:space-between;gap:20px;flex-wrap:wrap;margin-bottom:14px">
        <div style="display:flex;gap:14px;flex-wrap:wrap">
          <div class="stat-box"><div class="stat-val" id="msTotalSubs">0</div><div class="stat-lbl">Total submissions</div></div>
          <div class="stat-box"><div class="stat-val" style="color:var(--green)" id="msWinnerCount">0</div><div class="stat-lbl">Spots filled (of 48)</div></div>
          <div class="stat-box"><div class="stat-val" style="color:var(--enemy)" id="msRejectedCount">0</div><div class="stat-lbl">Not selected</div></div>
        </div>
        <div id="msBoardTimersPanel" style="display:flex;flex-direction:column;gap:8px;min-width:260px"></div>
      </div>
      <div id="msAdminGuard" style="display:none;background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:14px;margin-bottom:10px">
        <div style="font-size:13px;color:var(--text2);margin-bottom:10px">🔒 Admin password required to manage results.</div>
        <div style="display:flex;gap:8px">
          <input type="password" id="msAdminPwInput" placeholder="Admin password" style="width:160px" onkeydown="if(event.key==='Enter')msUnlockAdmin()">
          <button class="btn btn-primary btn-sm" onclick="msUnlockAdmin()">Unlock</button>
        </div>
        <div id="msAdminPwErr" style="display:none;color:#ff7070;font-size:12px;margin-top:6px">Incorrect password.</div>
      </div>
<div id="msR4NoticeBanner" style="display:none;background:rgba(201,165,92,.08);border:1px solid var(--border);border-radius:7px;padding:10px 14px;margin-bottom:12px;font-size:12.5px;color:var(--text2)">
        ℹ️ Running allocation, clearing submissions, and overriding the deadline or KvK schedule are <strong>Admin-only</strong>. You can still assign, swap, lock and search players in Manage Spots below.
      </div>
      <div id="msAdminActions" style="display:none">
        <div id="msDeadlineAdminBanner" style="display:none;background:rgba(255,157,77,.1);border:1px solid rgba(255,157,77,.4);border-radius:7px;padding:10px 14px;margin-bottom:12px"></div>
        <div id="msSpotSchedule" style="margin-bottom:14px"></div>
        <button class="btn btn-gold" onclick="msRunAllocation()">⚙️ Run Allocation (rank + assign slots)</button>
        <button class="btn btn-ghost btn-sm" onclick="msClearAllSubs()" style="margin-left:8px">🗑 Clear all submissions</button>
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

    <div class="card" id="msManagePanel" style="margin-bottom:14px;display:none">
      <div id="msManageBoardTabs" style="display:none;gap:6px;flex-wrap:wrap;margin-bottom:12px"></div>
      <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:4px">
        <div class="card-title" style="margin:0">👑 Manage Spots — Assign & Move</div>
          <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
          <span id="msPanelCounter" style="font-size:12px;color:var(--text3)"></span>
          <select id="msCopyFilter" style="font-size:12px;padding:3px 6px">
            <option value="">Copy: All</option>
            <option>FIR</option><option>LOC</option><option>LYL</option><option>KNG</option><option>KOV</option><option>TLA</option>
          </select>
          <button class="btn btn-sm" onclick="msCopyByAlliance()">📋 Copy</button>
          <span id="msCopiedMsg" style="font-size:12px;color:var(--green);opacity:0;transition:opacity .2s">Copied ✓</span>
          <button class="btn btn-ghost btn-sm" onclick="msUndoLast()">↩ Undo</button>
        </div>
      </div>
      <div style="font-size:11px;color:var(--text3);margin-bottom:12px">Tap a bench player, then tap a slot to place them. Their own picked slots show a blue dot.</div>
      <div style="display:grid;grid-template-columns:320px 1fr;gap:14px" id="msPanelGrid">
        <div style="background:var(--bg4);border-radius:10px;padding:12px">
          <div style="font-size:13px;font-weight:600;color:var(--text);margin-bottom:8px">Bench</div>
          <input id="msBenchSearch" placeholder="Search players" style="width:100%;margin-bottom:8px;font-size:13px" oninput="msRenderBench()">
          <div style="display:flex;gap:6px;margin-bottom:10px">
            <input id="msAddPlayerId" placeholder="Add by Player ID" style="flex:1;font-size:12px;min-width:0">
            <button class="btn btn-sm" onclick="msAddPlayerById()">+</button>
          </div>
          <div id="msBenchList" style="display:grid;grid-template-columns:1fr 1fr;gap:4px"></div>
        </div>
        <div style="background:var(--bg4);border-radius:10px;padding:12px">
          <div id="msBoardHint" style="font-size:12px;color:var(--text3);margin-bottom:10px">Select a bench player to begin.</div>
          <div id="msBoard" style="display:grid;grid-template-columns:repeat(3,1fr);gap:5px"></div>
        </div>
      </div>
      <div style="margin-top:14px;padding-top:12px;border-top:1px solid var(--border)">
        <div style="font-size:12px;font-weight:600;color:var(--text2);margin-bottom:8px">📋 Recent changes</div>
        <div id="msAuditFeed" style="font-size:11px;color:var(--text3)"></div>
      </div>
    </div>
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
const CLIENT_MERGE_KEYS = ['rally', 'teamRally', 'msSubmissionsByPlayer', 'msAllocByBoard', 'bstatByPlayer'];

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
  // Battle Stats (bstat*) — a rally leader's own combat stats from their Battle Report,
  // scored into an attack/defense number for battle-assignment ranking. Owner-keyed by
  // player id. Admin-only for now; to open it to rally leaders later, change
  // bstatByPlayer to 'rallyleader' here AND in the server KEY_MIN_ROLE, and show the tab
  // for isRallyLeader(). bstatWeights (the scoring weights + march ratio) stays admin-only.
  bstatByPlayer: 'admin', bstatWeights: 'admin'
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
  if(p==='battlesim'){
    if(!(typeof isAdmin==='function' && isAdmin())){
      if(typeof toast==='function') toast('Battle Simulator is admin-only for now.');
      return;
    }
    bsimTab('start');
  }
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
  var me = (typeof bstatPid === 'function') ? bstatPid() : null;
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
  var pg = document.getElementById('page-roster'); if (!pg || pg._wired) return; pg._wired = true;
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
  if (!k){ el.innerHTML = kdEmpty('No kingdom data yet. An admin can press Sync now on the Roster page.'); return; }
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
      + (x.widget ? '<div class="lkDSub">Widget ' + lg2Esc(x.widget.name) + ' lv ' + x.widget.level + ': ' + x.widget.attrs.map(function(a){ return lg2Esc(a.label) + ' ' + a.value + ' (raw)'; }).join(', ') + '</div>' : '')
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

  // Swordland / Tri Alliance — R4/R5, Admin, Rally Leaders (view only)
  ['tabSwordland','tabTrialliance'].forEach(id => {
    const el = document.getElementById(id);
    if(el) el.style.display = (isRally || isR4 || isAdm) ? '' : 'none';
  });

  // Enemy Scout — ADMIN ONLY
  const scoutTab = document.getElementById('tabScout');
  if(scoutTab) scoutTab.style.display = isAdm ? '' : 'none';

  // Admin tab
  const adminTab = document.getElementById('tabAdmin');
  if(adminTab) adminTab.style.display = isAdm ? '' : 'none';

  // Battle Sim top-level tab (deterministic engine preview) — ADMIN ONLY
  const bsimTabEl = document.getElementById('tabBattleSim');
  if(bsimTabEl) bsimTabEl.style.display = isAdm ? '' : 'none';

  // Battle Stats — admin only for now. To open to rally leaders later, change this to
  // (isRally || isR4 || isAdm) AND relax the server /battle-stats + KEY_MIN_ROLE gates.
  const kdTab = document.getElementById('tabKingdom');
  if(kdTab) kdTab.style.display = '';
  const lkTab = document.getElementById('tabLookup');
  if(lkTab) lkTab.style.display = (isRally || isR4 || isAdm) ? '' : 'none';
  const rsTab = document.getElementById('tabRoster');
  if(rsTab) rsTab.style.display = isAdm ? '' : 'none';

  const bstatTab = document.getElementById('tabBattleStats');
  if(bstatTab) bstatTab.style.display = isAdm ? '' : 'none';

  // Show user bar
  const stored = verifiedPlayer || (() => { try { const s = sessionStorage.getItem('verifiedPlayer'); return s ? JSON.parse(s) : null; } catch(e) { return null; } })();
  showUserBar(stored, role);

  // Default page by role
if(isMemberOnly) showPageDirect('minister');
  else showPageDirect('strategy');
}

function showPage(p) { showPageDirect(p); }

// Pages that only admin may open, whatever the tab state says.
const ADMIN_ONLY_PAGES = ['admin','scout','battlesim','battlestats','roster'];

function showPageDirect(p) {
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
  if (p === 'swordland')   { renderAttendance('sw'); }
  if (p === 'trialliance') { renderAttendance('ta'); }
  if (p === 'battlestats') { if (typeof bstatInit==='function') bstatInit(); }
  if (p === 'scout')       { if (typeof scoutInit==='function') scoutInit(); }
  if (p === 'lookup')      { lkWire(); lkInit(); }
  if (p === 'kingdom')     { kdInit(); }
  if (p === 'roster')      { rsInit(); }
  if (p === 'admin') {
    adminRefreshPasswordDisplay();
    adminLoadGiftLog();
    adminLoadMembers();
  }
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
    if (panel) panel.style.display = t === tab ? 'block' : 'none';
    if (btn) {
      btn.className = t === tab ? 'btn' : 'btn btn-ghost';
      btn.style.background = t === tab ? 'rgba(201,165,92,.2)' : '';
      btn.style.color = t === tab ? 'var(--accent2)' : '';
      btn.style.border = t === tab ? '1px solid var(--accent)' : '';
    }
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
    const delBtn = canEdit ? '<button class="btn btn-danger btn-sm" onclick="attRemoveEvent(\\'' + prefix + '\\',\\'' + evt.id + '\\')">🗑</button>' : '';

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
    'style="background:rgba(201,165,92,.2);color:var(--accent2);border:1px solid var(--accent)">📋 Signed Up (' + (evt.signedUp||[]).length + ')</button>' +
    '<button class="btn btn-ghost btn-sm" id="etab-sh-' + tabId + '" onclick="attShowEventTab(\\'' + prefix + '\\',\\'' + evt.id + '\\',\\'showedUp\\')">✅ Showed Up (' + (evt.showedUp||[]).length + ')</button>' +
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
  if (active && active.id === 'page-swordland') renderAttendance('sw');
  if (active && active.id === 'page-trialliance') renderAttendance('ta');
};

document.addEventListener('DOMContentLoaded', initApp);

</script>

<!-- ══════════════════ BATTLE STATS (bstat*) ══════════════════ -->
<!-- Admin-only for now. Data lives in bstatByPlayer, kept OUT of the shared snapshot and
     served by GET /battle-stats, so it has its own load/save path (bstatLoad/bstatSave)
     rather than riding the normal sync. Scores are computed on the server on save. -->
<div id="page-battlestats" class="page">
  <div class="bstatWrap">
    <div class="bstatSubtabs">
      <div class="bstatSubtab active" data-p="mine" onclick="bstatTab('mine')">My Stats</div>
      <div class="bstatSubtab" data-p="rank" onclick="bstatTab('rank')">Rankings</div>
      <div class="bstatSubtab" data-p="prog" onclick="bstatTab('prog')">My Progress</div>
      <div class="bstatSubtab" data-p="wt" onclick="bstatTab('wt')">Weights</div>
      <div class="bstatSubtab" data-p="how" onclick="bstatTab('how')">How scoring works</div>
    </div>

    <!-- ── MY STATS ── -->
    <div class="bstatPane active" id="bstatPane-mine">
      <div class="bstatCard">
        <div class="bstatCardT">Battle Report</div>
        <label for="bstatFile" id="bstatDrop" class="bstatDrop" style="display:block;cursor:pointer">
          <div class="bstatDropIcon">🖼️</div>
          <div class="bstatDropT">Upload your Battle Report screenshot</div>
          <div class="bstatDropS">Use a BEAST attack report (no widgets) — the app adds widgets on top</div>
        </label>
        <input type="file" id="bstatFile" accept="image/*" style="display:none">
        <div id="bstatScanStatus" class="bstatNote" style="display:none;margin:14px 0 0"></div>
        <div class="bstatNote" style="margin:14px 0 0">
          <b>Left column only.</b> The scan reads the 12 left-hand percentages — your troops. The right column is the enemy and is ignored. Everything below the stats you fill in yourself.
        </div>
      </div>

      <div class="bstatCard" id="bstatReviewCard">
        <div class="bstatCardT">Review &amp; correct <span class="bstatHint"><span class="bstatFlag"></span> filled by scan — check before saving</span></div>
        <div id="bstatReview"></div>
      </div>

      <div class="bstatCard">
        <div class="bstatCardT">Army</div>
        <div class="bstatGrid3">
          <div><label>Base march capacity</label><input type="number" id="bstatMarchCap" value="" placeholder="e.g. 415000" oninput="bstatRecalcPreview()"></div>
          <div><label>Fearless Roar lv (Mighty Bison)</label><select id="bstatPetRoar" onchange="bstatRecalcPreview()"></select></div>
          <div><label>Effective march</label><input type="text" id="bstatEffMarch" value="—" readonly style="opacity:.7"></div>
        </div>
        <div class="bstatWarn" style="margin:14px 0 0">
          <b>Set each troop type's tier above</b> (T9 → T11 TG5) — Truegold is the decimal, e.g. T10 TG3. The base stats behind your percentages come straight from the tier.
        </div>
      </div>

      <div class="bstatCard">
        <div class="bstatCardT">Rally capacity</div>
        <div class="bstatNote" style="margin:0 0 14px">
          <b>Base rally capacity plus Antler Impact.</b> Great Moose (Antler Impact) raises the whole rally; the total feeds the √-capacity term (more troops = more kills, at diminishing returns). Fearless Roar is your <i>own</i> march, so it lives in the Army card above, not here.
        </div>
        <div class="bstatGrid3">
          <div><label>Base rally capacity</label><input type="number" id="bstatRallyCap" value="" placeholder="e.g. 1250000" oninput="bstatRecalcPreview()"></div>
          <div><label>Antler Impact lv (Great Moose)</label><select id="bstatPetAntler" onchange="bstatRecalcPreview()"></select></div>
          <div><label>Effective rally capacity</label><input type="text" id="bstatEffCap" value="—" readonly style="opacity:.7"></div>
        </div>
      </div>

      <div class="bstatCard">
        <div class="bstatCardT">Offensive heroes <span class="bstatHint">feed the attack score</span></div>
        <div class="bstatNote" style="margin:0 0 14px">
          <b>Your rally lead-set.</b> Each hero's widget boosts one stat across the whole squad (Amadeus→attack, Rosa→lethality…). Since your Battle Report is <b>widget-free</b> (a beast attack strips widgets), the app adds the widget on top — no double-count. Enter each widget's in-game level, 1–10.
        </div>
        <div class="bstatHeroHead"><span></span><span>Hero</span><span>Widget lvl</span></div>
        <div class="bstatHeroRow"><span class="bstatSlot inf">INF</span><select id="bstatOffInf" onchange="bstatRecalcPreview()"></select><select id="bstatOffWInf" onchange="bstatRecalcPreview()"></select></div>
        <div class="bstatHeroRow"><span class="bstatSlot cav">CAV</span><select id="bstatOffCav" onchange="bstatRecalcPreview()"></select><select id="bstatOffWCav" onchange="bstatRecalcPreview()"></select></div>
        <div class="bstatHeroRow"><span class="bstatSlot arc">ARC</span><select id="bstatOffArc" onchange="bstatRecalcPreview()"></select><select id="bstatOffWArc" onchange="bstatRecalcPreview()"></select></div>
      </div>

      <div class="bstatCard">
        <div class="bstatCardT">Defensive heroes <span class="bstatHint">feed the defense score</span></div>
        <div class="bstatNote" style="margin:0 0 14px">
          <b>Your garrison set.</b> Defensive widgets boost survival stats (Alcar→health, Triton→defense…). A defensive-set widget that boosts <i>lethality</i> (Margot, Jabel) won't lift the defense number — the defense factor is Defense × Health. That's the maths being honest, not a bug.
        </div>
        <div class="bstatHeroHead"><span></span><span>Hero</span><span>Widget lvl</span></div>
        <div class="bstatHeroRow"><span class="bstatSlot inf">INF</span><select id="bstatDefInf" onchange="bstatRecalcPreview()"></select><select id="bstatDefWInf" onchange="bstatRecalcPreview()"></select></div>
        <div class="bstatHeroRow"><span class="bstatSlot cav">CAV</span><select id="bstatDefCav" onchange="bstatRecalcPreview()"></select><select id="bstatDefWCav" onchange="bstatRecalcPreview()"></select></div>
        <div class="bstatHeroRow"><span class="bstatSlot arc">ARC</span><select id="bstatDefArc" onchange="bstatRecalcPreview()"></select><select id="bstatDefWArc" onchange="bstatRecalcPreview()"></select></div>
      </div>

      <div class="bstatCard">
        <div class="bstatCardT">Your scores <span class="bstatHint">preview — the server sets the final number on save</span></div>
        <div class="bstatDual">
          <div class="bstatBig atk"><div class="bstatBigL">Attack score</div><div class="bstatBigV" id="bstatPreviewAtk">—</div></div>
          <div class="bstatBig def"><div class="bstatBigL">Defense score</div><div class="bstatBigV" id="bstatPreviewDef">—</div></div>
        </div>
        <div id="bstatPreviewDetail" style="margin:2px 0 14px"></div>
        <div class="bstatFoot">
          <span class="bstatShare">
            <span class="bstatSw on" id="bstatShareSw" onclick="this.classList.toggle('on')"></span>
            Show my scores to other leaders
          </span>
          <div style="display:flex;gap:9px">
            <button class="bstatBtnGhost" onclick="bstatRecalcPreview()">Recalculate preview</button>
            <button class="bstatBtnPrimary" id="bstatSaveBtn" onclick="bstatSave()">Save stats</button>
          </div>
        </div>
        <div class="bstatFootNote">Sharing off = your row is hidden from everyone, leaders and admin alike. You keep it; nobody else sees it.</div>
      </div>
    </div>

    <!-- ── RANKINGS ── -->
    <div class="bstatPane" id="bstatPane-rank">
      <div class="bstatCard">
        <div class="bstatCardT" style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          Rankings <span id="bstatRankMeta" class="bstatHint"></span>
          <span style="margin-left:auto;display:flex;gap:6px">
            <button class="bstatBtnGold" id="bstatRankAtk" onclick="bstatRankMode('atk')">⚔ Attack</button>
            <button class="bstatBtnGhost" id="bstatRankDef" onclick="bstatRankMode('def')">🛡 Defense</button>
          </span>
        </div>
        <div class="bstatTblWrap"><table class="bstatTbl"><thead><tr>
          <th></th><th>Leader</th><th id="bstatRankScoreH">Attack</th><th>Lead hero</th><th>Tiers</th><th>Rally cap</th><th>Updated</th>
        </tr></thead><tbody id="bstatRankRows"></tbody></table></div>
        <div class="bstatNote" style="margin:16px 0 0">
          <b>Two lists, one toggle.</b> Attack ranks who hits hardest as a rally lead; Defense ranks who anchors a garrison. Composition and counters are still your call on the day; this ranks the leaders, not the battle.
        </div>
      </div>
    </div>

    <!-- ── MY PROGRESS ── -->
    <div class="bstatPane" id="bstatPane-prog">
      <div class="bstatCard">
        <div class="bstatCardT">My progress</div>
        <div id="bstatProg"></div>
        <div class="bstatWarn" style="margin-top:16px">
          <b>Past uploads are re-scored under today's weights</b>, so the trend is like-for-like even after the weights change. The weights version each row was first scored under is kept alongside it.
        </div>
      </div>
    </div>

    <!-- ── WEIGHTS ── -->
    <div class="bstatPane" id="bstatPane-wt">
      <div class="bstatCard">
        <div class="bstatCardT" style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          Weights <span id="bstatWtVer" class="bstatChip on">v1</span>
          <span style="margin-left:auto"><button class="bstatBtnGold" id="bstatWtEditBtn" onclick="bstatWtToggleEdit()">🔓 Unlock to edit</button></span>
        </div>
        <div class="bstatNote"><b>Everyone reads this. Only admin changes it.</b> No hidden maths — if a leader disputes a number, they can see exactly what it is.</div>
        <div id="bstatWtBody"></div>
      </div>
    </div>

    <!-- ── HOW SCORING WORKS ── -->
    <div class="bstatPane" id="bstatPane-how">
      <div class="bstatCard">
        <div class="bstatCardT">How the score is calculated</div>
        <div class="bstatNote" style="margin:0 0 16px">
          This is the game's real kill formula, not a made-up scoring system. Every troop's power comes from an <b>Attack factor</b> and a <b>Defense factor</b> — exactly the two quantities the damage engine multiplies. Change your stats, re-upload, and the number moves the way real power does.
        </div>

        <div class="bstatSecT">The two factors</div>
        <div class="bstatFormula">
<span class="bstatA">A</span>  (attack factor)  = (1 + Attack%) <span class="bstatK">×</span> (1 + Lethality%)
<span class="bstatD">D</span>  (defense factor) = (1 + Defense%) <span class="bstatK">×</span> (1 + Health%)
        </div>
        <p style="font-size:13px;color:var(--text2);line-height:1.7;margin:10px 0 14px">
          In the kill formula, attack and lethality <b>always</b> travel together and multiply; so do defense and health. That's why 1000 Attack / 300 Lethality is weaker than 650 / 650 — 11×4 &lt; 7.5×7.5. Your attack score is built from A, your defense score from D. Both use all the stats they should — nothing is thrown away.
        </p>

        <div class="bstatSecT">Widgets — added on top of a widget-free report</div>
        <p style="font-size:13px;color:var(--text2);line-height:1.7;margin:0 0 10px">
          Upload a <b>beast-attack</b> Battle Report — beasts strip widgets, so those 12 percentages are widget-free. The app then multiplies the right stat by the widget bonus, squad-wide. Each hero's widget boosts one stat (Rosa→lethality, Alcar→health…) using the confirmed level curve: lv1=0, then 5, 5, 7.5, 7.5, 10, 10, 12.5, 12.5, <b>15% at lv10</b>. Because the report was widget-free, this is the only place the widget enters — no double-count.
        </p>
        <div class="bstatFormula">
effective (1 + stat%)  =  (1 + reportStat%) <span class="bstatK">×</span> (1 + widget%)
        </div>

        <div class="bstatSecT">Base stats make the troop types comparable</div>
        <p style="font-size:13px;color:var(--text2);line-height:1.7;margin:0 0 10px">
          A "+900%" archer and a "+900%" infantry are <b>not</b> equal — an archer's base attack is ~4× an infantry's. So each type's factor is weighted by its real base stat for that tier (base_att for attack, base_hea for defense), taken from the authoritative table (T9 → T11, TrueGold 0–5). This is why you set a tier per troop type — the decimal is TrueGold (T10.3 = T10 TG3).
        </p>

        <div class="bstatSecT">Blend, capacity, done</div>
        <p style="font-size:13px;color:var(--text2);line-height:1.7;margin:0 0 10px">
          Each type's power is blended by the march ratio (attack uses the attack ratio; defense uses the wall ratio — no archers). Then the kill formula's <b>√ troops</b> term: double your rally ≈ 41% more, not double.
        </p>
        <div class="bstatFormula">
per type:  atkPower = base_att <span class="bstatK">×</span> <span class="bstatA">A</span>      defPower = base_hea <span class="bstatK">×</span> <span class="bstatD">D</span>
<span class="bstatA">Attack</span>  = Σ(ratio<span class="bstatK">×</span>atkPower) <span class="bstatK">×</span> <span class="bstatK">√</span>(cap/median) <span class="bstatK">×</span> scale
<span class="bstatD">Defense</span> = Σ(ratio<span class="bstatK">×</span>defPower) <span class="bstatK">×</span> <span class="bstatK">√</span>(cap/median) <span class="bstatK">×</span> scale
        </div>
        <p style="font-size:13px;color:var(--text2);line-height:1.7;margin:10px 0 0">
          The score card also shows your <b>per-type A and D factors</b>, so you can see exactly where you're strong. <b>scale</b> is cosmetic — it just makes a top leader read ~180 instead of thousands, and re-bases history consistently so your progress trend stays honest.
        </p>

        <div class="bstatWarn" style="margin-top:18px">
          <b>What's solid vs. what's still coming.</b> The stats engine — A/D factors, base-stat tables, widget curve, √ capacity — is straight from the documented kill formula, not guesswork. <b>Hero skills (SkillMod)</b> are now live — every hero's Expedition skills feed the attack and defense scores, and the <b>Battle Sim</b> tab runs full turn-by-turn fights with skills, procs and joiners. Still pending: <b>pets</b> (Antler Impact / Fearless Roar curves need confirming) and calibrating the simulator's absolute damage scale to a real battle report.
        </div>
      </div>
    </div>

  </div>
</div>



<style>
/* ── Battle Stats (bstat*) ── scoped to #page-battlestats to avoid clashing with app CSS */
#page-battlestats .bstatWrap{max-width:1140px;margin:0 auto;padding:22px 4px 60px}
#page-battlestats .bstatSubtabs{display:flex;gap:6px;margin-bottom:20px;border-bottom:1px solid var(--border);flex-wrap:wrap}
#page-battlestats .bstatSubtab{font-family:var(--head);font-size:11.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase;padding:10px 16px;cursor:pointer;color:var(--text3);border-bottom:2px solid transparent}
#page-battlestats .bstatSubtab:hover{color:var(--text2)}
#page-battlestats .bstatSubtab.active{color:var(--gold);border-bottom-color:var(--gold)}
#page-battlestats .bstatPane{display:none}
#page-battlestats .bstatPane.active{display:block}
#page-battlestats .bstatBattleSides{display:grid;grid-template-columns:1fr 1fr;gap:14px}
@media(max-width:820px){#page-battlestats .bstatBattleSides{grid-template-columns:1fr}}
#page-battlestats .bstatBrole{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3);margin:0 0 10px;display:flex;align-items:center;gap:8px}
#page-battlestats .bstatBrole select{flex:1}
#page-battlestats .bstatBrow{display:grid;grid-template-columns:34px 1fr 1fr 44px 44px 44px 44px 1fr 50px;gap:5px;align-items:center;margin:0 0 5px}
#page-battlestats .bstatBrow input,#page-battlestats .bstatBrow select{padding:5px 4px;font-size:11px;min-width:0}
#page-battlestats .bstatBhead{font-size:9px;text-transform:uppercase;color:var(--text3);letter-spacing:.02em}
#page-battlestats .bstatBhead span{text-align:center}
#page-battlestats .bstatBverdict{font-size:15px;margin:0 0 10px}
#page-battlestats .bstatBbar{display:flex;height:12px;border-radius:6px;overflow:hidden;margin:0 0 16px;background:var(--border)}
#page-battlestats .bstatBbarY{background:var(--gold)}#page-battlestats .bstatBbarD{background:var(--text3)}#page-battlestats .bstatBbarE{background:#c65}
#page-battlestats .bstatBcols{display:grid;grid-template-columns:1fr 1fr;gap:18px}
@media(max-width:820px){#page-battlestats .bstatBcols{grid-template-columns:1fr}}
#page-battlestats .bstatBcolT{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;margin:0 0 4px}
#page-battlestats .bstatBstat{font-size:13px;margin:0 0 2px}
#page-battlestats .bstatBhistax{display:flex;justify-content:space-between;font-size:9px;color:var(--text3);margin-top:2px}
#page-battlestats .bstatBjoin{margin:10px 0 0;border-top:1px solid var(--border);padding-top:10px}
#page-battlestats .bstatBjoinT{font-family:var(--head);font-size:10px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3);margin:0 0 6px}
#page-battlestats .bstatBjoinRow{display:grid;grid-template-columns:1fr 1fr 1fr 1fr;gap:5px}
#page-battlestats .bstatBjoinRow select{padding:5px 4px;font-size:11px;min-width:0}
#page-battlestats .bstatCard{background:linear-gradient(180deg,var(--bg4) 0%,var(--bg3) 100%);border:1px solid var(--border);border-radius:10px;padding:18px 20px;margin-bottom:18px}
#page-battlestats .bstatCardT{font-family:var(--head);font-size:14px;font-weight:600;color:var(--gold);margin-bottom:14px;letter-spacing:.03em;display:flex;align-items:center;gap:9px;flex-wrap:wrap}
#page-battlestats .bstatHint{font-family:var(--body);font-size:11px;font-weight:400;color:var(--text3);letter-spacing:0;display:inline-flex;align-items:center;gap:5px}
#page-battlestats label{font-size:12px;color:var(--text2);display:block;margin-bottom:4px}
#page-battlestats input,#page-battlestats select{background:var(--bg4);border:1px solid var(--border2);border-radius:5px;color:var(--text);font-family:var(--body);font-size:13px;padding:7px 10px;outline:none;width:100%}
#page-battlestats input:focus,#page-battlestats select:focus{border-color:var(--gold)}
#page-battlestats .bstatBtnPrimary{background:var(--accent);color:#fff;border:1px solid var(--accent);font-family:var(--head);font-weight:600;font-size:12px;border-radius:6px;padding:9px 16px;cursor:pointer}
#page-battlestats .bstatBtnGhost{background:transparent;color:var(--text2);border:1px solid var(--border2);font-family:var(--head);font-weight:600;font-size:12px;border-radius:6px;padding:9px 16px;cursor:pointer}
#page-battlestats .bstatBtnGold{background:rgba(217,166,72,.15);color:var(--gold);border:1px solid rgba(217,166,72,.35);font-family:var(--head);font-weight:600;font-size:11px;border-radius:6px;padding:6px 14px;cursor:pointer}
#page-battlestats .bstatDrop{border:1.5px dashed var(--border2);border-radius:10px;padding:34px 20px;text-align:center;background:rgba(47,36,26,.35);cursor:pointer}
#page-battlestats .bstatDrop:hover{border-color:var(--gold);background:rgba(217,166,72,.06)}
#page-battlestats .bstatDropIcon{font-size:32px;margin-bottom:9px;opacity:.55}
#page-battlestats .bstatDropT{font-family:var(--head);font-size:14px;color:var(--text);margin-bottom:5px}
#page-battlestats .bstatDropS{font-size:12px;color:var(--text3)}
#page-battlestats .bstatFlag{width:5px;height:5px;border-radius:50%;background:var(--gold);box-shadow:0 0 5px var(--gold);flex-shrink:0;display:inline-block}
#page-battlestats .bstatTT{border:1px solid var(--border);border-radius:9px;margin-bottom:12px;overflow:hidden}
#page-battlestats .bstatTTHead{display:flex;align-items:center;gap:9px;padding:10px 14px;background:var(--bg4);border-bottom:1px solid var(--border)}
#page-battlestats .bstatDot{width:9px;height:9px;border-radius:50%;flex-shrink:0}
#page-battlestats .bstatTTName{font-family:var(--head);font-size:12.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase}
#page-battlestats .bstatT11{margin-left:auto;display:flex;align-items:center;gap:7px;font-size:11px;color:var(--text2)}
#page-battlestats .bstatTTBody{display:grid;grid-template-columns:repeat(4,1fr);gap:1px;background:var(--border)}
#page-battlestats .bstatStat{background:var(--bg3);padding:11px 13px}
#page-battlestats .bstatStatL{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:var(--text3);margin-bottom:5px;display:flex;align-items:center;gap:5px}
#page-battlestats .bstatStat input{border:none;background:transparent;font-family:var(--mono);font-size:15px;font-weight:600;color:var(--text);padding:0}
#page-battlestats .bstatStat input:focus{color:var(--gold)}
#page-battlestats .bstatSw{position:relative;width:36px;height:19px;background:var(--bg);border:1px solid var(--border2);border-radius:10px;cursor:pointer;flex-shrink:0;transition:all .2s}
#page-battlestats .bstatSw::after{content:"";position:absolute;top:2px;left:2px;width:13px;height:13px;border-radius:50%;background:var(--text3);transition:all .2s}
#page-battlestats .bstatSw.on{background:rgba(46,204,113,.2);border-color:var(--green)}
#page-battlestats .bstatSw.on::after{left:18px;background:var(--green)}
#page-battlestats .bstatGrid3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px}
#page-battlestats .bstatHeroHead{display:grid;grid-template-columns:44px 1.7fr .9fr;gap:10px;margin-bottom:6px;font-size:12px;color:var(--text2)}
#page-battlestats .bstatHeroRow{display:grid;grid-template-columns:44px 1.7fr .9fr;gap:10px;align-items:center;margin-bottom:9px}
#page-battlestats .bstatSlot{font-family:var(--mono);font-size:11px;text-align:center}
#page-battlestats .bstatSlot.inf{color:var(--accent2)}
#page-battlestats .bstatSlot.cav{color:#6ab0ff}
#page-battlestats .bstatSlot.arc{color:var(--green)}
#page-battlestats .bstatDual{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:16px}
#page-battlestats .bstatBig{background:var(--bg3);border:1px solid var(--border);border-radius:10px;padding:18px 20px;position:relative;overflow:hidden}
#page-battlestats .bstatBig::before{content:"";position:absolute;left:0;top:0;bottom:0;width:3px}
#page-battlestats .bstatBig.atk::before{background:var(--accent)}
#page-battlestats .bstatBig.def::before{background:#6ab0ff}
#page-battlestats .bstatBigL{font-family:var(--head);font-size:11px;letter-spacing:.1em;text-transform:uppercase;color:var(--text3);margin-bottom:8px}
#page-battlestats .bstatBigV{font-family:var(--mono);font-size:38px;font-weight:600;line-height:1}
#page-battlestats .bstatBig.atk .bstatBigV{color:var(--accent2)}
#page-battlestats .bstatBig.def .bstatBigV{color:#6ab0ff}
#page-battlestats .bstatFoot{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-top:6px;padding-top:16px;border-top:1px solid var(--border);flex-wrap:wrap}
#page-battlestats .bstatShare{display:flex;align-items:center;gap:9px;font-size:12.5px;color:var(--text2)}
#page-battlestats .bstatFootNote{font-size:11.5px;color:var(--text3);margin-top:10px;text-align:right}
#page-battlestats .bstatNote{background:rgba(106,176,255,.07);border:1px solid rgba(106,176,255,.22);border-left:3px solid #6ab0ff;border-radius:6px;padding:11px 14px;font-size:12.5px;color:var(--text2)}
#page-battlestats .bstatNote b{color:#6ab0ff;font-weight:600}
#page-battlestats .bstatWarn{background:rgba(217,166,72,.07);border:1px solid rgba(217,166,72,.22);border-left:3px solid var(--gold);border-radius:6px;padding:11px 14px;font-size:12.5px;color:var(--text2)}
#page-battlestats .bstatWarn b{color:var(--gold);font-weight:600}
#page-battlestats .bstatTblWrap{overflow-x:auto}
#page-battlestats .bstatTbl{width:100%;border-collapse:collapse}
#page-battlestats .bstatTbl th{font-family:var(--head);font-size:10.5px;letter-spacing:.08em;color:var(--text3);text-transform:uppercase;padding:9px 11px;border-bottom:1px solid var(--border);text-align:left;white-space:nowrap}
#page-battlestats .bstatTbl td{padding:10px 11px;border-bottom:1px solid var(--border);font-size:13px;white-space:nowrap}
#page-battlestats .bstatTbl tbody tr:hover{background:rgba(217,166,72,.04)}
#page-battlestats .bstatRk{font-family:var(--mono);font-size:12px;color:var(--text3)}
#page-battlestats .bstatRk.top{color:var(--gold);font-weight:600}
#page-battlestats .bstatNum{font-family:var(--mono);font-size:13px;font-weight:600}
#page-battlestats .bstatNum.atk{color:var(--accent2)}
#page-battlestats .bstatNum.def{color:#6ab0ff}
#page-battlestats .bstatChip{font-family:var(--mono);font-size:9.5px;font-weight:600;padding:2px 5px;border-radius:3px;border:1px solid var(--border);color:var(--text3);background:var(--bg4)}
#page-battlestats .bstatChip.on{color:var(--gold);border-color:rgba(217,166,72,.4);background:rgba(217,166,72,.12)}
#page-battlestats .bstatFresh{display:inline-flex;align-items:center;gap:5px;font-size:11px;color:var(--text3)}
#page-battlestats .bstatFDot{width:6px;height:6px;border-radius:50%;flex-shrink:0}
#page-battlestats .bstatWtRow{display:grid;grid-template-columns:1.3fr 90px 2fr;gap:10px;align-items:center;padding:7px 0;border-bottom:1px solid var(--border);font-size:12.5px}
#page-battlestats .bstatWtRow .bstatWtL{color:var(--text2)}
#page-battlestats .bstatWtRow .bstatWtD{font-size:11.5px;color:var(--text3)}
#page-battlestats .bstatWtRow input{font-family:var(--mono);text-align:right}
#page-battlestats .bstatSecT{font-family:var(--head);font-size:10.5px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--text2);margin:18px 0 8px;border-left:3px solid var(--gold);padding-left:10px}
#page-battlestats .bstatFormula{background:var(--bg);border:1px solid var(--border);border-radius:7px;padding:13px 15px;font-family:var(--mono);font-size:12px;color:var(--text2);line-height:1.9;white-space:pre-wrap;overflow-x:auto}
#page-battlestats .bstatFormula .bstatK{color:var(--gold)}
#page-battlestats .bstatFormula .bstatA{color:var(--accent2)}
#page-battlestats .bstatFormula .bstatD{color:#6ab0ff}
@media(max-width:860px){
  #page-battlestats .bstatDual{grid-template-columns:1fr}
  #page-battlestats .bstatTTBody{grid-template-columns:repeat(2,1fr)}
  #page-battlestats .bstatGrid3{grid-template-columns:1fr}
}

/* ── Battle Sim page: reuses the bstat rules above, plus its own ── */
/* ── Battle Stats (bstat*) ── scoped to #page-battlestats to avoid clashing with app CSS */
#page-battlesim .bstatWrap{max-width:1140px;margin:0 auto;padding:22px 4px 60px}
#page-battlesim .bstatSubtabs{display:flex;gap:6px;margin-bottom:20px;border-bottom:1px solid var(--border);flex-wrap:wrap}
#page-battlesim .bstatSubtab{font-family:var(--head);font-size:11.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase;padding:10px 16px;cursor:pointer;color:var(--text3);border-bottom:2px solid transparent}
#page-battlesim .bstatSubtab:hover{color:var(--text2)}
#page-battlesim .bstatSubtab.active{color:var(--gold);border-bottom-color:var(--gold)}
#page-battlesim .bstatPane{display:none}
#page-battlesim .bstatPane.active{display:block}
#page-battlesim .bstatBattleSides{display:grid;grid-template-columns:1fr 1fr;gap:14px}
@media(max-width:820px){#page-battlesim .bstatBattleSides{grid-template-columns:1fr}}
#page-battlesim .bstatBrole{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3);margin:0 0 10px;display:flex;align-items:center;gap:8px}
#page-battlesim .bstatBrole select{flex:1}
#page-battlesim .bstatBrow{display:grid;grid-template-columns:34px 1fr 1fr 44px 44px 44px 44px 1fr 50px;gap:5px;align-items:center;margin:0 0 5px}
#page-battlesim .bstatBrow input,#page-battlesim .bstatBrow select{padding:5px 4px;font-size:11px;min-width:0}
#page-battlesim .bstatBhead{font-size:9px;text-transform:uppercase;color:var(--text3);letter-spacing:.02em}
#page-battlesim .bstatBhead span{text-align:center}
#page-battlesim .bstatBverdict{font-size:15px;margin:0 0 10px}
#page-battlesim .bstatBbar{display:flex;height:12px;border-radius:6px;overflow:hidden;margin:0 0 16px;background:var(--border)}
#page-battlesim .bstatBbarY{background:var(--gold)}#page-battlesim .bstatBbarD{background:var(--text3)}#page-battlesim .bstatBbarE{background:#c65}
#page-battlesim .bstatBcols{display:grid;grid-template-columns:1fr 1fr;gap:18px}
@media(max-width:820px){#page-battlesim .bstatBcols{grid-template-columns:1fr}}
#page-battlesim .bstatBcolT{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;margin:0 0 4px}
#page-battlesim .bstatBstat{font-size:13px;margin:0 0 2px}
#page-battlesim .bstatBhistax{display:flex;justify-content:space-between;font-size:9px;color:var(--text3);margin-top:2px}
#page-battlesim .bstatBjoin{margin:10px 0 0;border-top:1px solid var(--border);padding-top:10px}
#page-battlesim .bstatBjoinT{font-family:var(--head);font-size:10px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3);margin:0 0 6px}
#page-battlesim .bstatBjoinRow{display:grid;grid-template-columns:1fr 1fr 1fr 1fr;gap:5px}
#page-battlesim .bstatBjoinRow select{padding:5px 4px;font-size:11px;min-width:0}
#page-battlesim .bstatCard{background:linear-gradient(180deg,var(--bg4) 0%,var(--bg3) 100%);border:1px solid var(--border);border-radius:10px;padding:18px 20px;margin-bottom:18px}
#page-battlesim .bstatCardT{font-family:var(--head);font-size:14px;font-weight:600;color:var(--gold);margin-bottom:14px;letter-spacing:.03em;display:flex;align-items:center;gap:9px;flex-wrap:wrap}
#page-battlesim .bstatHint{font-family:var(--body);font-size:11px;font-weight:400;color:var(--text3);letter-spacing:0;display:inline-flex;align-items:center;gap:5px}
#page-battlestats label{font-size:12px;color:var(--text2);display:block;margin-bottom:4px}
#page-battlestats input,#page-battlestats select{background:var(--bg4);border:1px solid var(--border2);border-radius:5px;color:var(--text);font-family:var(--body);font-size:13px;padding:7px 10px;outline:none;width:100%}
#page-battlestats input:focus,#page-battlestats select:focus{border-color:var(--gold)}
#page-battlesim .bstatBtnPrimary{background:var(--accent);color:#fff;border:1px solid var(--accent);font-family:var(--head);font-weight:600;font-size:12px;border-radius:6px;padding:9px 16px;cursor:pointer}
#page-battlesim .bstatBtnGhost{background:transparent;color:var(--text2);border:1px solid var(--border2);font-family:var(--head);font-weight:600;font-size:12px;border-radius:6px;padding:9px 16px;cursor:pointer}
#page-battlesim .bstatBtnGold{background:rgba(217,166,72,.15);color:var(--gold);border:1px solid rgba(217,166,72,.35);font-family:var(--head);font-weight:600;font-size:11px;border-radius:6px;padding:6px 14px;cursor:pointer}
#page-battlesim .bstatDrop{border:1.5px dashed var(--border2);border-radius:10px;padding:34px 20px;text-align:center;background:rgba(47,36,26,.35);cursor:pointer}
#page-battlesim .bstatDrop:hover{border-color:var(--gold);background:rgba(217,166,72,.06)}
#page-battlesim .bstatDropIcon{font-size:32px;margin-bottom:9px;opacity:.55}
#page-battlesim .bstatDropT{font-family:var(--head);font-size:14px;color:var(--text);margin-bottom:5px}
#page-battlesim .bstatDropS{font-size:12px;color:var(--text3)}
#page-battlesim .bstatFlag{width:5px;height:5px;border-radius:50%;background:var(--gold);box-shadow:0 0 5px var(--gold);flex-shrink:0;display:inline-block}
#page-battlesim .bstatTT{border:1px solid var(--border);border-radius:9px;margin-bottom:12px;overflow:hidden}
#page-battlesim .bstatTTHead{display:flex;align-items:center;gap:9px;padding:10px 14px;background:var(--bg4);border-bottom:1px solid var(--border)}
#page-battlesim .bstatDot{width:9px;height:9px;border-radius:50%;flex-shrink:0}
#page-battlesim .bstatTTName{font-family:var(--head);font-size:12.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase}
#page-battlesim .bstatT11{margin-left:auto;display:flex;align-items:center;gap:7px;font-size:11px;color:var(--text2)}
#page-battlesim .bstatTTBody{display:grid;grid-template-columns:repeat(4,1fr);gap:1px;background:var(--border)}
#page-battlesim .bstatStat{background:var(--bg3);padding:11px 13px}
#page-battlesim .bstatStatL{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:var(--text3);margin-bottom:5px;display:flex;align-items:center;gap:5px}
#page-battlesim .bstatStat input{border:none;background:transparent;font-family:var(--mono);font-size:15px;font-weight:600;color:var(--text);padding:0}
#page-battlesim .bstatStat input:focus{color:var(--gold)}
#page-battlesim .bstatSw{position:relative;width:36px;height:19px;background:var(--bg);border:1px solid var(--border2);border-radius:10px;cursor:pointer;flex-shrink:0;transition:all .2s}
#page-battlesim .bstatSw::after{content:"";position:absolute;top:2px;left:2px;width:13px;height:13px;border-radius:50%;background:var(--text3);transition:all .2s}
#page-battlesim .bstatSw.on{background:rgba(46,204,113,.2);border-color:var(--green)}
#page-battlesim .bstatSw.on::after{left:18px;background:var(--green)}
#page-battlesim .bstatGrid3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px}
#page-battlesim .bstatHeroHead{display:grid;grid-template-columns:44px 1.7fr .9fr;gap:10px;margin-bottom:6px;font-size:12px;color:var(--text2)}
#page-battlesim .bstatHeroRow{display:grid;grid-template-columns:44px 1.7fr .9fr;gap:10px;align-items:center;margin-bottom:9px}
#page-battlesim .bstatSlot{font-family:var(--mono);font-size:11px;text-align:center}
#page-battlesim .bstatSlot.inf{color:var(--accent2)}
#page-battlesim .bstatSlot.cav{color:#6ab0ff}
#page-battlesim .bstatSlot.arc{color:var(--green)}
#page-battlesim .bstatDual{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:16px}
#page-battlesim .bstatBig{background:var(--bg3);border:1px solid var(--border);border-radius:10px;padding:18px 20px;position:relative;overflow:hidden}
#page-battlesim .bstatBig::before{content:"";position:absolute;left:0;top:0;bottom:0;width:3px}
#page-battlesim .bstatBig.atk::before{background:var(--accent)}
#page-battlesim .bstatBig.def::before{background:#6ab0ff}
#page-battlesim .bstatBigL{font-family:var(--head);font-size:11px;letter-spacing:.1em;text-transform:uppercase;color:var(--text3);margin-bottom:8px}
#page-battlesim .bstatBigV{font-family:var(--mono);font-size:38px;font-weight:600;line-height:1}
#page-battlesim .bstatBig.atk .bstatBigV{color:var(--accent2)}
#page-battlesim .bstatBig.def .bstatBigV{color:#6ab0ff}
#page-battlesim .bstatFoot{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-top:6px;padding-top:16px;border-top:1px solid var(--border);flex-wrap:wrap}
#page-battlesim .bstatShare{display:flex;align-items:center;gap:9px;font-size:12.5px;color:var(--text2)}
#page-battlesim .bstatFootNote{font-size:11.5px;color:var(--text3);margin-top:10px;text-align:right}
#page-battlesim .bstatNote{background:rgba(106,176,255,.07);border:1px solid rgba(106,176,255,.22);border-left:3px solid #6ab0ff;border-radius:6px;padding:11px 14px;font-size:12.5px;color:var(--text2)}
#page-battlesim .bstatNote b{color:#6ab0ff;font-weight:600}
#page-battlesim .bstatWarn{background:rgba(217,166,72,.07);border:1px solid rgba(217,166,72,.22);border-left:3px solid var(--gold);border-radius:6px;padding:11px 14px;font-size:12.5px;color:var(--text2)}
#page-battlesim .bstatWarn b{color:var(--gold);font-weight:600}
#page-battlesim .bstatTblWrap{overflow-x:auto}
#page-battlesim .bstatTbl{width:100%;border-collapse:collapse}
#page-battlesim .bstatTbl th{font-family:var(--head);font-size:10.5px;letter-spacing:.08em;color:var(--text3);text-transform:uppercase;padding:9px 11px;border-bottom:1px solid var(--border);text-align:left;white-space:nowrap}
#page-battlesim .bstatTbl td{padding:10px 11px;border-bottom:1px solid var(--border);font-size:13px;white-space:nowrap}
#page-battlesim .bstatTbl tbody tr:hover{background:rgba(217,166,72,.04)}
#page-battlesim .bstatRk{font-family:var(--mono);font-size:12px;color:var(--text3)}
#page-battlesim .bstatRk.top{color:var(--gold);font-weight:600}
#page-battlesim .bstatNum{font-family:var(--mono);font-size:13px;font-weight:600}
#page-battlesim .bstatNum.atk{color:var(--accent2)}
#page-battlesim .bstatNum.def{color:#6ab0ff}
#page-battlesim .bstatChip{font-family:var(--mono);font-size:9.5px;font-weight:600;padding:2px 5px;border-radius:3px;border:1px solid var(--border);color:var(--text3);background:var(--bg4)}
#page-battlesim .bstatChip.on{color:var(--gold);border-color:rgba(217,166,72,.4);background:rgba(217,166,72,.12)}
#page-battlesim .bstatFresh{display:inline-flex;align-items:center;gap:5px;font-size:11px;color:var(--text3)}
#page-battlesim .bstatFDot{width:6px;height:6px;border-radius:50%;flex-shrink:0}
#page-battlesim .bstatWtRow{display:grid;grid-template-columns:1.3fr 90px 2fr;gap:10px;align-items:center;padding:7px 0;border-bottom:1px solid var(--border);font-size:12.5px}
#page-battlesim .bstatWtRow .bstatWtL{color:var(--text2)}
#page-battlesim .bstatWtRow .bstatWtD{font-size:11.5px;color:var(--text3)}
#page-battlesim .bstatWtRow input{font-family:var(--mono);text-align:right}
#page-battlesim .bstatSecT{font-family:var(--head);font-size:10.5px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--text2);margin:18px 0 8px;border-left:3px solid var(--gold);padding-left:10px}
#page-battlesim .bstatFormula{background:var(--bg);border:1px solid var(--border);border-radius:7px;padding:13px 15px;font-family:var(--mono);font-size:12px;color:var(--text2);line-height:1.9;white-space:pre-wrap;overflow-x:auto}
#page-battlesim .bstatFormula .bstatK{color:var(--gold)}
#page-battlesim .bstatFormula .bstatA{color:var(--accent2)}
#page-battlesim .bstatFormula .bstatD{color:#6ab0ff}
@media(max-width:860px){
  #page-battlesim .bstatDual{grid-template-columns:1fr}
  #page-battlesim .bstatTTBody{grid-template-columns:repeat(2,1fr)}
  #page-battlesim .bstatGrid3{grid-template-columns:1fr}
}

#page-battlesim .bsimGrid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}
@media(max-width:860px){#page-battlesim .bsimGrid{grid-template-columns:1fr}}
#page-battlesim .bsimTile{background:var(--bg3);border:1px solid var(--border);border-radius:8px;padding:14px}
#page-battlesim .bsimTileT{font-family:var(--head);font-size:11px;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:var(--gold);margin-bottom:7px}
#page-battlesim .bsimTileB{font-size:12.5px;line-height:1.6;color:var(--text2)}
#page-battlesim .bsimProse{font-size:13px;line-height:1.7;color:var(--text2);max-width:780px}
#page-battlesim .bsimProse h4{font-family:var(--head);font-size:12px;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:var(--gold);margin:20px 0 7px}
#page-battlesim .bsimProse h4:first-child{margin-top:0}
#page-battlesim .bsimProse p{margin:0 0 10px}
#page-battlesim .bsimProse ul{margin:0 0 10px;padding-left:18px}
#page-battlesim .bsimProse li{margin-bottom:7px}
#page-battlesim .bsimTable{width:100%;border-collapse:collapse;font-size:12.5px}
#page-battlesim .bsimTable th{font-family:var(--head);font-size:10.5px;letter-spacing:.05em;text-transform:uppercase;color:var(--text3);text-align:left;padding:7px 10px;border-bottom:1px solid var(--border)}
#page-battlesim .bsimTable td{padding:8px 10px;border-bottom:1px solid var(--border);color:var(--text2)}

/* ── Battle Sim card layout ── */
#page-battlesim .bsimCard{border:1px solid var(--border);border-radius:8px;overflow:hidden;margin-bottom:12px;background:var(--bg2)}
#page-battlesim .bsimCardH{font-family:var(--head);font-size:12px;font-weight:700;letter-spacing:.05em;padding:9px 13px;color:#fff}
#page-battlesim .bsimH-stats{background:#1d2a52}
#page-battlesim .bsimH-troops{background:#4a1c1c}
#page-battlesim .bsimH-heroes{background:#123320}
#page-battlesim .bsimH-join{background:#5a4310}
#page-battlesim .bsimCardB{padding:12px 13px}
#page-battlesim .bsimBar{display:flex;align-items:center;gap:9px;margin-bottom:10px;flex-wrap:wrap}
#page-battlesim .bsimRoleBar{font-family:var(--head);font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--text3)}
#page-battlesim .bsimRoleBar select{flex:1;max-width:260px}
#page-battlesim .bsimHint{font-size:11px;color:var(--text3);line-height:1.5;max-width:60%}
#page-battlesim .bsimToggle{display:flex;align-items:center;gap:8px;font-size:12.5px;color:var(--text2);cursor:pointer}
#page-battlesim .bsimToggle input{appearance:none;width:34px;height:18px;border-radius:10px;background:var(--bg3);border:1px solid var(--border);position:relative;cursor:pointer;flex-shrink:0}
#page-battlesim .bsimToggle input:checked{background:var(--gold)}
#page-battlesim .bsimToggle input::after{content:"";position:absolute;top:2px;left:2px;width:12px;height:12px;border-radius:50%;background:#fff;transition:left .12s}
#page-battlesim .bsimToggle input:checked::after{left:18px}
#page-battlesim .bsimQ{width:16px;height:16px;border-radius:50%;border:1px solid var(--border);color:var(--text3);font-size:10px;display:inline-flex;align-items:center;justify-content:center;cursor:help;flex-shrink:0}
#page-battlesim .bsimBtnBlue,#page-battlesim .bsimBtnRed,#page-battlesim .bsimBtnGreen,#page-battlesim .bsimBtnGold{font-family:var(--head);font-size:11px;font-weight:600;letter-spacing:.03em;padding:7px 13px;border-radius:6px;border:0;cursor:pointer;white-space:nowrap}
#page-battlesim .bsimBtnBlue{background:#bcd8f7;color:#12233d}
#page-battlesim .bsimBtnRed{background:#f6c9c9;color:#4a1414}
#page-battlesim .bsimBtnGreen{background:#bfeccf;color:#123320}
#page-battlesim .bsimBtnGold{background:#f2d98a;color:#402f06}
#page-battlesim .bsimStatus{font-size:11.5px;color:var(--text2);background:var(--bg3);border:1px solid var(--border);border-radius:6px;padding:7px 10px;margin-bottom:10px}
#page-battlesim .bsimTbl{width:100%;border-collapse:collapse;font-size:12.5px}
#page-battlesim .bsimTbl th{font-family:var(--head);font-size:10.5px;letter-spacing:.04em;text-transform:uppercase;color:var(--text3);padding:7px 8px;border-bottom:1px solid var(--border);text-align:center}
#page-battlesim .bsimTbl th:first-child{text-align:left}
#page-battlesim .bsimTbl td{padding:5px 6px;border-bottom:1px solid var(--border);color:var(--text2)}
#page-battlesim .bsimTd-infantry{color:var(--accent2)}
#page-battlesim .bsimTd-cavalry{color:#6ab0ff}
#page-battlesim .bsimTd-archer{color:var(--green)}
#page-battlesim .bsimPct{display:flex;align-items:center;gap:4px}
#page-battlesim .bsimPct input{width:100%;text-align:right}
#page-battlesim .bsimPct span{font-size:11px;color:var(--text3)}
#page-battlesim .bsimRow{display:grid;gap:7px;align-items:center;margin-bottom:7px}
#page-battlesim .bsimRow-troop{grid-template-columns:1.4fr 1fr 1fr 1.2fr 34px}
#page-battlesim .bsimRow-hero{grid-template-columns:1.8fr 1fr 1fr 34px}
#page-battlesim .bsimRow-join{grid-template-columns:1fr 34px}
#page-battlesim .bsimRowHead{font-family:var(--head);font-size:10px;letter-spacing:.04em;text-transform:uppercase;color:var(--text3);margin-bottom:6px}
#page-battlesim .bsimDel{background:#8d2020;border:0;border-radius:5px;color:#fff;height:30px;cursor:pointer;font-size:12px}
#page-battlesim .bsimEmpty{font-size:12px;color:var(--text3);text-align:center;padding:12px 0}
#page-battlesim .bsimHeroNote{font-size:11px;color:var(--text3)}
</style>

<script>
// ══════════════════ BATTLE STATS (bstat*) client ══════════════════
// Battle Stats data is NOT in the shared snapshot, so it has its own load/save path.
// bstatLoad() → GET /battle-stats ; bstatSave() → PUT /state with only a bstatByPlayer patch.
// The preview score here mirrors the server's bstatScore so the number the user sees before
// saving matches what the server stamps. The server is authoritative — this is a preview only.

var BSTAT = { weights:null, rows:{}, mine:null, rankMode:'atk', wtEditing:false, loaded:false };

// Base URL for API calls. Strips one trailing slash WITHOUT a regex — a regex literal inside
// this template-literal page is a known escaping trap (it rendered to a // comment and broke
// the whole script). Plain string ops have no such pitfall.
function bstatApiBase(){
  var u = (typeof SYNC_API_URL!=='undefined' && SYNC_API_URL) ? String(SYNC_API_URL) : '';
  if(u.charAt(u.length-1)==='/') u=u.slice(0,-1);
  return u;
}

// The player id for Battle Stats. AUTH.pid is only set during a fresh /auth login; on a
// restored session (token loaded from storage) it can be null even though the user is fully
// verified. So fall back to verifiedPlayer.id, which is the app's real identity object.
function bstatPid(){
  if(typeof AUTH!=='undefined' && AUTH.pid) return String(AUTH.pid);
  if(typeof verifiedPlayer!=='undefined' && verifiedPlayer && verifiedPlayer.id) return String(verifiedPlayer.id);
  return null;
}

var BSTAT_BASE={infantry:{'1.0':[63,189],'1.1':[66,197],'1.2':[69,206],'1.3':[72,217],'1.4':[76,228],'1.5':[80,239],'2.0':[94,283],'2.1':[98,294],'2.2':[103,309],'2.3':[108,324],'2.4':[113,341],'2.5':[119,358],'3.0':[132,397],'3.1':[137,413],'3.2':[144,434],'3.3':[151,455],'3.4':[159,478],'3.5':[167,502],'4.0':[172,516],'4.1':[179,537],'4.2':[188,563],'4.3':[197,592],'4.4':[207,621],'4.5':[217,652],'5.0':[206,619],'5.1':[214,644],'5.2':[225,676],'5.3':[236,710],'5.4':[248,745],'5.5':[260,782],'6.0':[243,730],'6.1':[253,759],'6.2':[265,797],'6.3':[279,837],'6.4':[293,879],'6.5':[307,923],'7.0':[287,862],'7.1':[298,896],'7.2':[313,941],'7.3':[329,988],'7.4':[346,1038],'7.5':[363,1090],'8.0':[339,1017],'8.1':[353,1058],'8.2':[370,1111],'8.3':[389,1166],'8.4':[408,1224],'8.5':[429,1286],'9.0':[400,1200],'9.1':[416,1248],'9.2':[437,1310],'9.3':[459,1376],'9.4':[482,1445],'9.5':[506,1517],'10.0':[472,1416],'10.1':[491,1473],'10.2':[515,1546],'10.3':[541,1624],'10.4':[568,1705],'10.5':[597,1790],'11.0':[566,1699],'11.1':[589,1767],'11.2':[618,1855],'11.3':[649,1948],'11.4':[681,2045],'11.5':[716,2148]},cavalry:{'1.0':[189,63],'1.1':[197,66],'1.2':[206,69],'1.3':[217,72],'1.4':[228,76],'1.5':[239,80],'2.0':[283,94],'2.1':[294,98],'2.2':[309,103],'2.3':[324,108],'2.4':[341,113],'2.5':[358,119],'3.0':[397,132],'3.1':[413,137],'3.2':[434,144],'3.3':[455,151],'3.4':[478,159],'3.5':[502,167],'4.0':[516,172],'4.1':[537,179],'4.2':[563,188],'4.3':[592,197],'4.4':[621,207],'4.5':[652,217],'5.0':[619,206],'5.1':[644,214],'5.2':[676,225],'5.3':[710,236],'5.4':[745,248],'5.5':[782,260],'6.0':[730,243],'6.1':[759,253],'6.2':[797,265],'6.3':[837,279],'6.4':[879,293],'6.5':[923,307],'7.0':[862,287],'7.1':[896,298],'7.2':[941,313],'7.3':[988,329],'7.4':[1038,346],'7.5':[1090,363],'8.0':[1017,339],'8.1':[1058,353],'8.2':[1111,370],'8.3':[1166,389],'8.4':[1224,408],'8.5':[1286,429],'9.0':[1200,400],'9.1':[1248,416],'9.2':[1310,437],'9.3':[1376,459],'9.4':[1445,482],'9.5':[1517,506],'10.0':[1416,472],'10.1':[1473,491],'10.2':[1546,515],'10.3':[1624,541],'10.4':[1705,568],'10.5':[1790,597],'11.0':[1699,566],'11.1':[1767,589],'11.2':[1855,618],'11.3':[1948,649],'11.4':[2045,681],'11.5':[2148,716]},archer:{'1.0':[252,47],'1.1':[262,49],'1.2':[275,51],'1.3':[289,54],'1.4':[303,57],'1.5':[319,59],'2.0':[378,71],'2.1':[393,74],'2.2':[413,78],'2.3':[433,81],'2.4':[455,85],'2.5':[478,90],'3.0':[529,99],'3.1':[550,103],'3.2':[578,108],'3.3':[607,114],'3.4':[637,119],'3.5':[669,125],'4.0':[688,129],'4.1':[716,134],'4.2':[751,141],'4.3':[789,148],'4.4':[828,155],'4.5':[870,163],'5.0':[825,155],'5.1':[858,161],'5.2':[901,169],'5.3':[946,178],'5.4':[993,187],'5.5':[1043,196],'6.0':[974,183],'6.1':[1013,190],'6.2':[1064,200],'6.3':[1117,210],'6.4':[1173,220],'6.5':[1231,231],'7.0':[1149,215],'7.1':[1195,224],'7.2':[1255,235],'7.3':[1317,247],'7.4':[1383,259],'7.5':[1452,272],'8.0':[1356,254],'8.1':[1410,264],'8.2':[1481,277],'8.3':[1555,291],'8.4':[1633,306],'8.5':[1714,321],'9.0':[1600,300],'9.1':[1664,312],'9.2':[1747,328],'9.3':[1835,344],'9.4':[1926,361],'9.5':[2023,379],'10.0':[1888,354],'10.1':[1964,368],'10.2':[2062,387],'10.3':[2165,406],'10.4':[2273,426],'10.5':[2387,448],'11.0':[2266,390],'11.1':[2357,406],'11.2':[2474,426],'11.3':[2598,447],'11.4':[2728,470],'11.5':[2868,494]}};

// Widget level 1-10 -> bonus %, confirmed in-game table.
var BSTAT_WIDGET_PCT = {1:0,2:5,3:5,4:7.5,5:7.5,6:10,7:10,8:12.5,9:12.5,10:15};

// Hero roster for the pickers: troop type, which SET (off/def), and the stat its widget boosts.
// off = offensive widget (boosts atk or leth, feeds attack factor A);
// def = defensive widget (boosts def or hea, feeds defense factor D).
var BSTAT_HEROES = {
  'Amadeus':{type:'infantry',set:'off',stat:'atk'}, 'Helga':{type:'infantry',set:'off',stat:'leth'},
  'Petra':{type:'cavalry',set:'off',stat:'atk'}, 'Thrud':{type:'cavalry',set:'off',stat:'leth'},
  'Ava':{type:'cavalry',set:'off',stat:'leth'}, 'Marlin':{type:'archer',set:'off',stat:'leth'},
  'Rosa':{type:'archer',set:'off',stat:'leth'}, 'Yang':{type:'archer',set:'off',stat:'leth'},
  'Alcar':{type:'infantry',set:'def',stat:'hea'}, 'Charles':{type:'infantry',set:'def',stat:'hea'},
  'Triton':{type:'infantry',set:'def',stat:'def'}, 'Hilde':{type:'cavalry',set:'def',stat:'hea'},
  'Margot':{type:'cavalry',set:'def',stat:'leth'}, 'Jabel':{type:'cavalry',set:'def',stat:'leth'},
  'Vivian':{type:'archer',set:'def',stat:'def'}, 'Jaeger':{type:'archer',set:'def',stat:'hea'}
};
var BSTAT_HERO_WIDGET = BSTAT_HEROES; // same map; stat field drives widget maths
var BSTAT_TYPES = ['infantry','cavalry','archer'];

var BSTAT_SIDE = {
  leth:'atk', atk:'atk', dmgDealt:'atk', skillDmg:'atk', enDefDown:'atk', enDmgTakenUp:'atk',
  dmgTakenDown:'def', def:'def', hp:'def', enAtkDown:'def', enDmgDown:'def', enLethDown:'def'
};
function bstatMkStatic(name, op, vals, extra){ return Object.assign({ name:name, op:op, kind:'static', vals:vals,
  chance:null, period:null, active:null, dot:null, restrict:null, cond:null }, extra||{}); }
function bstatMkProc(name, op, vals, chance, extra){ return Object.assign(bstatMkStatic(name,op,vals,extra), { kind:'proc', chance:chance }); }

// widget helper: role 'off'|'def', stat 'atk'|'leth'|'def'|'hea'
function bstatMkWidget(role, stat){ return { role:role, stat:stat, vals:[5,7.5,10,12.5,15] }; }

var BSTAT_REGISTRY = {
  // ========================= GENERATION 7 (Mythic) =========================
  'Ava': { gen:7, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Dissolution','enDefDown',[5,10,15,20,25]),                                   // enemy total Defense down (static)
    bstatMkStatic('Chiaroscuro','enDmgTakenUp',[10,20,30,40,50],{kind:'periodic',period:4,active:2}), // enemy +dmg-taken 2 of every 4 turns
    bstatMkStatic('Light and Cold','leth',[5,10,15,20,25])
  ]},
  'Charles': { gen:7, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Intimidation','enLethDown',[4,8,12,16,20]),   // enemy Lethality down (reduces enemy damage)
    bstatMkStatic('Iron Bodies','dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Great Justice','hp',[5,10,15,20,25])
  ]},
  'Wee & Woo': { gen:7, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkStatic('Artillerymen','atk',[3,6,9,12,15],{pair:{op:'leth',vals:[2,4,6,8,10]}}),     // dual: +15 Atk & +10 Leth
    bstatMkStatic('Chain Shelling','dmgDealt',[6,12,18,24,30],{cond:'enemyType',note:'vs Archer +30 / vs Infantry +25'}),
    bstatMkProc('Boom Boom','dmgDealt',[50,50,50,50,50],0.50)
  ]},

  // ========================= GENERATION 6 (Mythic) =========================
  'Sophia': { gen:6, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkProc('Arcane Pact','dmgTakenDown',[50,50,50,50,50],0.40),  // 40% chance -50% dmg taken (chance scales 8..40; magnitude 50)
    bstatMkStatic('Terror - Deathblow','enDmgTakenUp',[40,80,120,160,200],{kind:'periodic',period:2,active:1,restrict:['cavalry'],cond:'terror'}),
    bstatMkStatic('Terror - Annihilation','dmgDealt',[15,30,45,60,75],{cond:'terror'})
  ]},
  'Triton': { gen:6, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Command of Power','def',[5,10,15,20,25]),
    bstatMkStatic('Warfare of Power','skillDmg',[6,12,18,24,30]),
    bstatMkStatic('Oath of Power','hp',[4,8,12,16,20],{note:'Inf +20 / Cav+Arc +30 — per-type'})
  ]},
  'Yang': { gen:6, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Avalanche','dmgDealt',[20,40,60,80,100],{kind:'periodic',period:4,active:1}), // extra strike every 4 turns
    bstatMkProc('Ice Zone','dmgDealt',[20,40,60,80,100],0.40,{restrict:['archer']}),
    bstatMkProc('Ambush','dmgDealt',[0,0,0,0,0],0.40,{note:'magnitude NOT on page — needs value'})
  ]},

  // ========================= GENERATION 5 (Mythic) =========================
  'Thrud': { gen:5, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Battle Hunger','dmgDealt',[3,6,9,12,15],{restrict:['infantry','archer'],pair:{op:'dmgTakenDown',vals:[3,6,9,12,15]}}),
    bstatMkProc('Reckless Charge','dmgDealt',[20,40,60,80,100],0.20,{restrict:['cavalry']}),
    bstatMkStatic('Ancestral Guidance','dmgDealt',[5,10,15,20,25],{kind:'periodic',period:4,active:2,note:'also -25% dmg-taken'})
  ]},
  'Long Fei': { gen:5, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkProc('Mighty Paragon','dmgTakenDown',[10,20,30,40,50],0.40),
    bstatMkStatic('Celestial Sustenance','def',[5,10,15,20,25]),
    bstatMkProc('Art of War','dmgDealt',[120,140,160,180,200],0.25)
  ]},
  'Vivian': { gen:5, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Crouching Tiger','enDmgTakenUp',[5,10,15,20,25]),                             // static, global — strong
    bstatMkStatic('Focus Fire','dmgDealt',[20,40,60,80,100],{kind:'periodic',period:4,active:1,note:'+15% enemy dmg-taken next hit'}),
    bstatMkStatic('Trap of Greed','dmgDealt',[12,24,36,48,60],{kind:'periodic',period:4,active:1,restrict:['archer']})
  ]},

  // ========================= GENERATION 4 (Mythic) =========================
  'Margot': { gen:4, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkStatic('Warbringer','atk',[5,10,15,20,25]),
    bstatMkStatic('Subterfuge','dmgTakenDown',[4,8,12,16,20],{note:'dodge — MEASURED static (1,1,1), not 20% proc [HANDOVER fix]'}),
    bstatMkProc('Sleight Hand','dmgDealt',[120,140,160,180,200],0.25,{restrict:['cavalry']})
  ]},
  'Alcar': { gen:4, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Rescuing Hands','dmgTakenDown',[14,28,42,56,70],{kind:'periodic',period:5,active:2,restrict:['infantry','archer']}),
    bstatMkStatic('Praetorian Will','dmgDealt',[20,40,60,80,100],{restrict:['infantry'],note:'Cav+Arc only +10'}),
    bstatMkStatic('Capre Diem','dmgDealt',[12,24,36,48,60],{restrict:['infantry'],note:'also +25% enemy dmg-taken 1 turn'})
  ]},
  'Rosa': { gen:4, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Chaos Gambit','dmgDealt',[10,20,30,40,50],0.40),
    bstatMkStatic('Rose of War','enDmgDown',[4,8,12,16,20]),
    bstatMkStatic('Golden Rhythm','atk',[6,12,18,24,30],{restrict:['archer']})
  ]},

  // ========================= GENERATION 3 (Mythic) =========================
  'Jaeger': { gen:3, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkProc('The Tempest','dmgDealt',[8,16,24,32,40],0.20,{active:3}),
    bstatMkProc('The Resistance','enLethDown',[10,20,30,40,50],0.20,{active:2}),
    bstatMkStatic('The Celebration','hp',[5,10,15,20,25])
  ]},
  'Eric': { gen:3, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Holy Warrior','enAtkDown',[4,8,12,16,20]),
    bstatMkStatic('Conviction','dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Exhortation','hp',[5,10,15,20,25])
  ]},
  'Petra': { gen:3, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','atk'), exp:[
    bstatMkProc('Evil Eye','enDmgTakenUp',[10,20,30,40,50],0.50),
    bstatMkProc('The Favor','atk',[10,20,30,40,50],0.50),
    bstatMkProc('The Shield','dmgTakenDown',[10,20,30,40,50],0.40,{note:'desc says 40% chance / 50% reduce'})
  ]},

  // ========================= GENERATION 2 (Mythic) =========================
  'Hilde': { gen:2, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Noble Path','atk',[3,6,9,12,15],{pair:{op:'def',vals:[2,4,6,8,10]}}),
    bstatMkProc('Elixir of Strength','dmgDealt',[120,140,160,180,200],0.25),
    bstatMkProc('Trial by Fire','dmgTakenDown',[50,50,50,50,50],0.40)
  ]},
  'Zoe': { gen:2, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkProc('Sundering Wound','dmgDealt',[8,16,24,32,40],0.20,{kind:'dot',dot:3}),
    bstatMkStatic('Stoic','atk',[5,10,15,20,25]),
    bstatMkProc('Infinite Arsenal','enDmgTakenUp',[10,20,30,40,50],0.50)
  ]},
  'Marlin': { gen:2, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Wild Card','dmgDealt',[50,50,50,50,50],0.40),
    bstatMkProc('Rumhead','enLethDown',[10,20,30,40,50],0.20,{active:2}),
    bstatMkProc('Dynamo','dmgDealt',[10,20,30,40,50],0.50)
  ]},

  // ========================= GENERATION 1 (Mythic) =========================
  'Jabel': { gen:1, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkProc('Rally Flag','dmgTakenDown',[50,50,50,50,50],0.40),   // CORRECTED: defensive proc (doc4 was wrong)
    bstatMkProc("Hero's Domain",'dmgDealt',[10,20,30,40,50],0.50),
    bstatMkStatic('Youthful Rage','leth',[5,10,15,20,25])
  ]},
  'Amadeus': { gen:1, type:'infantry', rarity:'mythic', widget:bstatMkWidget('off','atk'), exp:[
    bstatMkStatic('Battle Ready','leth',[5,10,15,20,25]),
    bstatMkStatic('Way of the Blade','atk',[5,10,15,20,25]),
    bstatMkProc('Unrighteous Strike','dmgDealt',[50,50,50,50,50],0.40)
  ]},
  'Helga': { gen:1, type:'infantry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Oath of Guardian','dmgTakenDown',[50,50,50,50,50],0.40),
    bstatMkStatic('Echoes of Valhalla','atk',[5,10,15,20,25]),
    bstatMkStatic("Nature's Balance",'leth',[5,10,15,20,25])
  ]},
  'Saul': { gen:1, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkStatic('Taskforce Training','def',[2,4,6,8,10],{pair:{op:'hp',vals:[3,6,9,12,15]}}),
    bstatMkStatic('Resourceful','noncombat',[0,0,0,0,0]),
    bstatMkStatic('Positional Batter','leth',[5,10,15,20,25])
  ]},

  // ============================ EPIC (no widget) ===========================
  'Chenko': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Stand of Arms','leth',[5,10,15,20,25]),
    bstatMkStatic('Shield Wall','dmgTakenDown',[4,8,12,16,20])
  ]},
  'Yeonwoo': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('On Guard','leth',[5,10,15,20,25]),
    bstatMkStatic('Well-Traveled','noncombat',[0,0,0,0,0])
  ]},
  'Amane': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Tri-Phalanx','atk',[5,10,15,20,25]),
    bstatMkStatic('Exorcism','noncombat',[0,0,0,0,0])
  ]},
  'Gordon': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Super Nutrients','hp',[5,10,15,20,25]),
    bstatMkStatic('Trash Talk','atk',[5,10,15,20,25])
  ]},
  'Howard': { gen:1, type:'infantry', rarity:'epic', widget:null, exp:[
    bstatMkStatic("Defenders' Edge",'dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Weaken','enAtkDown',[4,8,12,16,20])
  ]},
  'Quinn': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Sixth Sense','dmgTakenDown',[4,8,12,16,20]),
    bstatMkProc('Precision Shot','dmgDealt',[50,50,50,50,50],0.50)
  ]},
  'Fahd': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Desert Eclipse','enDmgDown',[4,8,12,16,20]),
    bstatMkStatic('Pathfinder','noncombat',[0,0,0,0,0])
  ]}
};

// ---------------------------------------------------------------------------
// EV contribution of one skill (for the deterministic Ranking tab).
//   static  -> magnitude
//   proc    -> magnitude × chance
//   periodic-> magnitude × (active/period)
//   dot     -> magnitude × chance × dot   (avg per-turn × turns, rough)
// Returns { op, side, value, applies(troopType) }.
// ---------------------------------------------------------------------------
function bstatSkillEVs(skill, level){
  if(skill.op === 'noncombat') return [];
  if(skill.cond) return [];   // conditional (terror/lowHealth/enemyType): sim-only, excluded from EV
  var lv = Math.max(1, Math.min(5, level||5));
  function ev(op, vals){
    var mag = (vals && vals[lv-1]) || 0, v = mag;
    if(skill.kind === 'proc')     v = mag * (skill.chance||0);
    if(skill.kind === 'periodic') v = mag * ((skill.active||1) / (skill.period||1));
    if(skill.kind === 'dot')      v = mag * (skill.chance||1) * (skill.dot||1);
    return { op:op, side:BSTAT_SIDE[op], value:v, restrict:skill.restrict };
  }
  var out = [ ev(skill.op, skill.vals) ];
  if(skill.pair) out.push(ev(skill.pair.op, skill.pair.vals));
  return out;
}

// Resolve a LEADER's SkillMod for one troop type + side ('atk'|'def').
// Leader fires ALL expedition skills of ALL heroes in the trio (+ any 'extra' paired ops).
// Rule: sum within an op, multiply across distinct ops.
function bstatLeaderMod(heroNames, troopType, side, levels){
  var byOp = {};
  (heroNames||[]).forEach(function(name){
    var h = BSTAT_REGISTRY[name]; if(!h) return;
    (h.exp||[]).forEach(function(sk){
      bstatSkillEVs(sk, (levels && levels[name]) || 5).forEach(function(ev){
        if(ev.side !== side) return;
        if(ev.restrict && ev.restrict.indexOf(troopType) === -1) return; // restricted, wrong type
        byOp[ev.op] = (byOp[ev.op] || 0) + ev.value;
      });
    });
  });
  var mult = 1;
  Object.keys(byOp).forEach(function(op){ mult *= (1 + byOp[op] / 100); });
  return mult;
}

// Resolve JOINERS' SkillMod. Each joiner = FIRST expedition skill only.
// Proc first-skills DO NOT stack across identical copies (4 Marlin = 1 roll);
// static first-skills DO stack additively within their op.
function bstatJoinerMod(joinerNames, troopType, side){
  var byOp = {}, seenProc = {};
  (joinerNames||[]).forEach(function(name){
    var h = BSTAT_REGISTRY[name]; if(!h || !h.exp || !h.exp[0]) return;
    var sk = h.exp[0];
    if(sk.kind === 'proc' || sk.kind === 'dot'){
      var key = name + ':' + sk.name;
      if(seenProc[key]) return;            // identical proc copy -> count once
      seenProc[key] = true;
    }
    bstatSkillEVs(sk, 5).forEach(function(ev){
      if(ev.side !== side) return;
      if(ev.restrict && ev.restrict.indexOf(troopType) === -1) return;
      byOp[ev.op] = (byOp[ev.op] || 0) + ev.value;
    });
  });
  var mult = 1;
  Object.keys(byOp).forEach(function(op){ mult *= (1 + byOp[op] / 100); });
  return mult;
}

// [names] from a hero set { infantry:{hero}, cavalry:{hero}, archer:{hero} }
function bstatHeroNames(set){ return ["infantry","cavalry","archer"].map(function(t){ return set&&set[t]&&set[t].hero; }).filter(Boolean); }

function bstatN(v){ var n=Number(v); return isFinite(n)?n:0; }

function bstatBase(type, tierStr){
  var tbl=BSTAT_BASE[type]||{};
  if(tbl[tierStr]) return tbl[tierStr];
  var t=String(tierStr||'10.0').split('.')[0]+'.0';
  return tbl[t]||tbl['10.0']||[472,1416];
}
function bstatWidgetMult(heroSet, stat){
  var mult=1;
  BSTAT_TYPES.forEach(function(t){
    var h=heroSet&&heroSet[t]; if(!h||!h.hero) return;
    var meta=BSTAT_HERO_WIDGET[h.hero]; if(!meta||meta.stat!==stat) return;
    var pct=BSTAT_WIDGET_PCT[Math.max(1,Math.min(10,bstatN(h.widgetLv)))]||0;
    mult*=(1+pct/100);
  });
  return mult;
}
// Client mirror of server bstatScore — MUST match exactly.
function bstatScoreLocal(row,w){
  var rAtk=w.ratioAtk||{infantry:50,cavalry:20,archer:30};
  var rDef=w.ratioDef||{infantry:60,cavalry:40,archer:0};
  var sumA=(rAtk.infantry+rAtk.cavalry+rAtk.archer)||1;
  var sumD=(rDef.infantry+rDef.cavalry+rDef.archer)||1;
  var wAtk=bstatWidgetMult(row.heroesOff,'atk'), wLeth=bstatWidgetMult(row.heroesOff,'leth');
  var wDef=bstatWidgetMult(row.heroesDef,'def'), wHea=bstatWidgetMult(row.heroesDef,'hea');
  var offNames=bstatHeroNames(row.heroesOff), defNames=bstatHeroNames(row.heroesDef);
  var perType={}, blendA=0, blendD=0;
  BSTAT_TYPES.forEach(function(t){
    var s=(row.troops&&row.troops[t])||{};
    var base=bstatBase(t,(row.tiers&&row.tiers[t])||'10.0');
    var skA=bstatLeaderMod(offNames,t,'atk'), skD=bstatLeaderMod(defNames,t,'def');
    var A=(1+bstatN(s.atk)/100)*wAtk*(1+bstatN(s.leth)/100)*wLeth*skA;
    var D=(1+bstatN(s.def)/100)*wDef*(1+bstatN(s.hp)/100)*wHea*skD;
    perType[t]={A:Math.round(A*1000)/1000, D:Math.round(D*1000)/1000, skillA:Math.round(skA*1000)/1000, skillD:Math.round(skD*1000)/1000, atkPower:base[0]*A, defPower:base[1]*D};
    blendA+=(bstatN(rAtk[t])/sumA)*base[0]*A;
    blendD+=(bstatN(rDef[t])/sumD)*base[1]*D;
  });
  var cap=Math.max(1,bstatN(row.rallyCap));
  var capTerm=Math.sqrt(cap/(w.capMedian||1100000));
  var scale=w.scale||0.0008;
  return { perType:perType, atk:Math.round(blendA*capTerm*scale), def:Math.round(blendD*capTerm*scale) };
}

var TYPES = ['infantry','cavalry','archer'];
var COUNTER = { infantry:'cavalry', cavalry:'archer', archer:'infantry' }; // A counters COUNTER[A]

// seeded PRNG (mulberry32) so a run is reproducible
function bstatRng(seed){ var a = seed>>>0; return function(){
  a |= 0; a = (a + 0x6D2B79F5) | 0;
  var t = Math.imul(a ^ (a>>>15), 1 | a);
  t = (t + Math.imul(t ^ (t>>>7), 61 | t)) ^ t;
  return ((t ^ (t>>>14)) >>> 0) / 4294967296;
}; }

// Flatten a trio's Expedition skills into per-op contributors, tagged with the
// side they act on ('atk' = outgoing, 'def' = incoming mitigation).
function bstatSideEntries(heroNames, levels){
  var ents = [];
  (heroNames||[]).forEach(function(name){
    var h = REG[name]; if(!h) return;
    var lv = (levels && levels[name]) || 5;
    (h.exp||[]).forEach(function(sk){
      if(sk.op === 'noncombat') return;
      function push(op, vals){ ents.push({ op:op, side:SIDE[op], vals:vals, lv:lv,
        kind:sk.kind, chance:sk.chance, period:sk.period, active:sk.active||1,
        dot:sk.dot, restrict:sk.restrict, cond:sk.cond }); }
      push(sk.op, sk.vals);
      if(sk.pair) push(sk.pair.op, sk.pair.vals);
    });
  });
  return ents;
}

// Instantaneous multiplier for one side+direction, rolling procs/periodics this attack.
//   want='atk' (outgoing) or 'def' (incoming mitigation); terrorActive/hpFrac gate conditionals.
function bstatRollMult(ents, want, turn, rng, myType, enemyType, terrorActive, hpFrac){
  var byOp = {};
  for(var i=0;i<ents.length;i++){
    var e = ents[i]; if(e.side !== want) continue;
    if(e.kind === 'dot') continue;                            // DoT handled as over-time damage
    if(e.restrict && e.restrict.indexOf(myType) === -1) continue;
    if(e.cond === 'terror' && !terrorActive) continue;        // terror gate
    if(e.cond === 'lowHealth' && !(hpFrac < 0.5)) continue;   // low-health gate (hook)
    var mag = e.vals[Math.max(1,Math.min(5,e.lv))-1] || 0;
    var on = true;
    if(e.kind === 'proc') on = rng() < (e.chance||0);
    else if(e.kind === 'periodic') on = (turn % (e.period||1)) === 0;
    if(e.cond === 'enemyType'){                               // Chain Shelling vs target type
      if(enemyType === 'infantry') mag = mag * (25/30);
      else if(enemyType !== 'archer') on = false;
    }
    if(on) byOp[e.op] = (byOp[e.op]||0) + mag;
  }
  var mult = 1; for(var kk in byOp) mult *= (1 + byOp[kk]/100);
  return mult;
}

function bstatTotal(sq){ return sq.infantry.n + sq.cavalry.n + sq.archer.n; }
function bstatFront(sq, ambushArcher){
  if(ambushArcher && sq.archer.n > 0) return 'archer';
  if(sq.infantry.n > 0) return 'infantry';
  if(sq.cavalry.n > 0) return 'cavalry';
  if(sq.archer.n > 0) return 'archer';
  return null;
}

// One battle. Fully models Terror (self-enabling from round 2 when a terror hero is deployed)
// and DoT (proc registers an over-time damage stream on the target). Returns result.
function bstatOneBattle(A, B, rng, fatigue, k){
  fatigue = fatigue || 1; k = k || 0.05;
  function cp(s){ var o={}; TYPES.forEach(function(t){ o[t]={n:s[t].n, n0:s[t].n||1, atk:s[t].atk, hp:s[t].hp, def:s[t].def, dots:[]}; }); return o; }
  var a = cp(A.squads), b = cp(B.squads);
  var armyMin = Math.min(bstatTotal(a), bstatTotal(b)) || 1;
  function has(ents,f){ for(var i=0;i<ents.length;i++) if(f(ents[i])) return true; return false; }
  var aTerror = has(A.ents,function(e){return e.cond==='terror';});
  var bTerror = has(B.ents,function(e){return e.cond==='terror';});
  var aDots = A.ents.filter(function(e){return e.kind==='dot' && e.side==='atk';});
  var bDots = B.ents.filter(function(e){return e.kind==='dot' && e.side==='atk';});

  function sideAttack(att, attEnts, attTerror, attDots, def, defEnts, turn, dmgOut){
    TYPES.forEach(function(mt){
      var sq = att[mt]; if(sq.n <= 0) return;
      var ambush = (mt === 'cavalry' && rng() < 0.20);
      var tt = bstatFront(def, ambush); if(!tt) return;
      var hits = (mt === 'archer' && rng() < 0.10) ? 2 : 1;
      for(var h=0; h<hits; h++){
        var target = def[tt]; if(target.n <= 0){ tt = bstatFront(def,false); if(!tt) break; target = def[tt]; }
        var af = Math.sqrt(sq.n * armyMin);
        var typeBonus = (COUNTER[mt] === tt) ? 1.10 : 1.0;
        var terrorOn = attTerror && turn >= 2;
        var off   = bstatRollMult(attEnts, 'atk', turn, rng, mt, tt, terrorOn, sq.n/sq.n0);
        var mitig = bstatRollMult(defEnts, 'def', turn, rng, tt, mt, false, target.n/target.n0);
        var dmg = k * af * (sq.atk / target.def) * typeBonus * (off / mitig) * fatigue;
        dmgOut[tt] = (dmgOut[tt]||0) + dmg;
        for(var d=0; d<attDots.length; d++){                 // register DoTs on the target
          var ds = attDots[d];
          if(ds.restrict && ds.restrict.indexOf(mt) === -1) continue;
          if(rng() < (ds.chance||0)){
            var dm = ds.vals[Math.max(1,Math.min(5,ds.lv))-1] || 0;
            target.dots.push({ dpt: dmg * (dm/100), left: ds.dot||1 });
          }
        }
      }
    });
  }
  function applyDots(sq, dmgOut){
    TYPES.forEach(function(t){
      var s = sq[t]; if(!s.dots.length) return;
      var sum = 0, keep = [];
      for(var i=0;i<s.dots.length;i++){ sum += s.dots[i].dpt; s.dots[i].left--; if(s.dots[i].left>0) keep.push(s.dots[i]); }
      s.dots = keep; dmgOut[t] = (dmgOut[t]||0) + sum;
    });
  }

  var maxRounds = 60, turn = 0, winner = null;
  for(turn = 1; turn <= maxRounds; turn++){
    var dmgToB = {}, dmgToA = {};
    sideAttack(a, A.ents, aTerror, aDots, b, B.ents, turn, dmgToB);
    sideAttack(b, B.ents, bTerror, bDots, a, A.ents, turn, dmgToA);
    applyDots(b, dmgToB); applyDots(a, dmgToA);
    TYPES.forEach(function(t){
      if(dmgToB[t]) b[t].n = Math.max(0, b[t].n - dmgToB[t]/b[t].hp);
      if(dmgToA[t]) a[t].n = Math.max(0, a[t].n - dmgToA[t]/a[t].hp);
    });
    var ta = bstatTotal(a), tb = bstatTotal(b);
    if(ta <= 0 || tb <= 0){ winner = (ta>tb)?'A':(tb>ta)?'B':'draw'; break; }
  }
  if(!winner){ var ta2=bstatTotal(a), tb2=bstatTotal(b); winner = (ta2>tb2)?'A':(tb2>ta2)?'B':'draw'; }
  return { winner:winner, survA:Math.round(bstatTotal(a)), survB:Math.round(bstatTotal(b)), rounds:turn };
}

// Monte-Carlo: run N battles, aggregate win-rate + survivor distribution.
function bstatMonteCarlo(A, B, opts){
  opts = opts || {}; var N = opts.iters || 1000, fatigue = opts.fatigue || 1;
  var rng = bstatRng(opts.seed || 12345);
  var winA=0, winB=0, draw=0, sA=[], sB=[], rnds=0;
  for(var i=0;i<N;i++){
    var r = bstatOneBattle(A, B, rng, fatigue, opts.k);
    if(r.winner==='A') winA++; else if(r.winner==='B') winB++; else draw++;
    sA.push(r.survA); sB.push(r.survB); rnds += r.rounds;
  }
  function stats(arr){ var s=arr.slice().sort(function(x,y){return x-y;});
    var sum=arr.reduce(function(p,c){return p+c;},0);
    return { mean:Math.round(sum/arr.length), p10:s[Math.floor(N*0.10)], p50:s[Math.floor(N*0.5)], p90:s[Math.floor(N*0.90)], min:s[0], max:s[N-1] }; }
  // histogram of A's survivors (10 bins) for the distribution chart
  function hist(arr, bins){ var mx=Math.max.apply(null,arr)||1, h=new Array(bins).fill(0);
    arr.forEach(function(v){ var b=Math.min(bins-1, Math.floor(v/mx*bins)); h[b]++; }); return {max:mx,bins:h}; }
  return {
    iters:N, winRateA:winA/N, winRateB:winB/N, drawRate:draw/N, avgRounds:Math.round(rnds/N),
    survA:stats(sA), survB:stats(sB), histA:hist(sA,10), histB:hist(sB,10)
  };
}

// ── KSD: Deterministic battle engine (Laurent sos.battle port) ─────────────
// ADMIN-ONLY PREVIEW. Validated 31/31 winner calls on the PvP Tile dataset
// (26 train + 5 blind); blind residents within ±7%. Port fidelity flags
// F1-F7 and adapter notes: see HANDOVER_v2.md. Escaping-safe block (no template-literal tokens).
var KSD_TYPES = ['infantry','cavalry','ranged'];
var KSD_DFAMS = ['leth','atk','dmg','edt','edf'];   // damage families (multiplicative across, additive within)
var KSD_FFAMS = ['def','hp','dtd'];                  // defense families [(1+v) multiplier on defense]
var KSD_CFAMS = ['edd','ela','ell'];                 // defender's enemy-debuffs (divide attacker damage)
var KSD_OP2FAM = { atk:'atk', leth:'leth', dmgDealt:'dmg', skillDmg:'dmg',
  enDmgTakenUp:'edt', enDefDown:'edf', def:'def', hp:'hp', dmgTakenDown:'dtd',
  enDmgDown:'edd', enAtkDown:'ela', enLethDown:'ell' };

function ksdMkSkill(s){
  return { unitType:(s.unitType==='archer'?'ranged':s.unitType), roundFreq:s.roundFreq||1,
    roundLag:s.roundLag||0, value:s.value||0, effect:s.effect, effectTarget:s.effectTarget||0,
    target:null, trigger:null, effectRelation:s.effectRelation||1,
    rate:(s.rate==null?1:s.rate), lastRound:-1, protect:0, name:s.name||'' };
}
function ksdSkillFires(sk, fighter, unitType, vs, round){
  if(sk.effectTarget===31 && sk.unitType===unitType) return false;
  var prev=fighter.round[round-1];
  if(sk.effectRelation===2 && prev[sk.unitType].nbUnit<=0) return false;
  if((round-sk.roundLag)>0 && (round-sk.roundLag)%sk.roundFreq===0){
    if(sk.target===null || sk.target===(sk.effectTarget===20?vs:unitType)){
      if(sk.trigger===null || sk.trigger===vs){ if(prev[unitType].nbUnit>0) return true; }
    }
  }
  return false;
}
function ksdSkillDamage(f, unitType, vs, round){
  var coef=1;
  f.skills.forEach(function(sk){
    if(!ksdSkillFires(sk,f,unitType,vs,round)) return;
    var v=sk.value*sk.rate;
    switch(sk.effect){
      case 101: if(unitType===sk.unitType){ if(sk.lastRound===round) coef=coef-1;
        coef=coef*(1+v/100); sk.lastRound=round; } break;
      case 201: case 301: coef=coef+v/100; break;
      case 221: coef=coef+(v/3)/100; break;
      case 211: if(unitType===sk.unitType) coef=coef+v*1.4/100; break;
    }
  });
  return coef;
}
function ksdSkillDefense(f, unitType, vs, round){
  var coef=0;
  f.skills.forEach(function(sk){
    if(!ksdSkillFires(sk,f,unitType,vs,round)) return;
    if(sk.effect===202||sk.effect===302) coef=coef+(sk.value*sk.rate)/100;
  });
  return Math.min(coef,0.99);
}
function ksdHeroActive(sk, squadType, round){
  if(sk.only && squadType!==null){
    var alias=(squadType==='ranged')?'archer':squadType;
    if(sk.only.indexOf(alias)<0 && sk.only.indexOf(squadType)<0) return false;
  }
  var freq=sk.freq||1;
  if(freq>1 && round%freq!==0) return false;
  return true;
}
function ksdFamProduct(skills, fams, squadType, round){
  var sums={};
  (skills||[]).forEach(function(sk){
    if(fams.indexOf(sk.fam)<0) return;
    if(!ksdHeroActive(sk,squadType,round)) return;
    sums[sk.fam]=(sums[sk.fam]||0)+sk.value*(sk.rate==null?1:sk.rate);
  });
  var p=1;
  fams.forEach(function(fm){ if(sums[fm]) p*=(1+sums[fm]/100); });
  return p;
}
function ksdBuildFighter(stats, counts, opts){
  opts=opts||{};
  var f={ attackByType:{}, defenseByType:{}, troopsByType:{}, round:[],
    skills:(opts.skills||[]).map(ksdMkSkill), heroSkills:opts.heroSkills||[],
    hasBikers:opts.hasBikers!==false, hasSnipers:!!opts.hasSnipers };
  KSD_TYPES.forEach(function(t){
    var kt=(t==='ranged')?'archer':t;
    var s=stats[kt]||stats[t]||{atk:0,def:0,leth:0,hp:0};
    var b=(opts.base&&(opts.base[t]||opts.base[kt]))||[0,0];
    f.attackByType[t]=b[0]*(1+s.atk/100)*10*(1+s.leth/100)/100;
    f.defenseByType[t]=b[1]*(1+s.hp/100)*10*(1+s.def/100)/100;
    f.troopsByType[t]=(counts[kt]!=null?counts[kt]:counts[t])||0;
  });
  return f;
}
function ksdSum(f){ return KSD_TYPES.reduce(function(s,t){ return s+f.troopsByType[t]; },0); }
function ksdCalcDead(round, army, attack, defense){
  var d=army*attack/defense/100.0; d=d-d*0.0001*round; return Math.ceil(d);
}
function ksdUnitRound(unitType, fighter, opponent, armyMin, round, roundUnit){
  if(round===0){ roundUnit.nbUnit=fighter.troopsByType[unitType]; return; }
  var prev=fighter.round[round-1][unitType];
  roundUnit.nbUnit=prev.nbUnit;
  var cont=true, types=KSD_TYPES;
  if(round%20===0){ // periodic bypass (Laurent) — see HANDOVER Ambusher flag
    if(unitType==='cavalry'&&fighter.hasBikers) types=['ranged','infantry','cavalry'];
    if(unitType==='ranged'&&fighter.hasSnipers) types=['cavalry','infantry','ranged'];
  }
  types.forEach(function(vs){
    var det=roundUnit.details[vs];
    var army=Math.sqrt(prev.nbUnit)*Math.sqrt(armyMin);
    if(cont && opponent.defenseByType[vs]>0 && army>0 && opponent.round[round-1][vs].nbUnit>0){
      var attack=fighter.attackByType[unitType]*ksdSkillDamage(fighter,unitType,vs,round)
        *ksdFamProduct(fighter.heroSkills,KSD_DFAMS,unitType,round)
        /ksdFamProduct(opponent.heroSkills,KSD_CFAMS,null,round);
      var defense=opponent.defenseByType[vs]/(1-ksdSkillDefense(opponent,vs,unitType,round))
        *ksdFamProduct(opponent.heroSkills,KSD_FFAMS,vs,round);
      det.dead=ksdCalcDead(round,army,attack,defense);
      det.damage=army*attack;
      cont=false; // needContinue: no Kingshot skills use it yet
    }
  });
}
function ksdNewLine(f){
  var line={};
  KSD_TYPES.forEach(function(t){
    var d={}; KSD_TYPES.forEach(function(vs){ d[vs]={dead:0,damage:0}; });
    line[t]={nbUnit:0,details:d};
  });
  f.round.push(line); return line;
}
function ksdApplyDeaths(fighter, opponent, round){
  var total=0;
  KSD_TYPES.forEach(function(t1){
    var unit=fighter.round[round][t1].nbUnit;
    KSD_TYPES.forEach(function(t2){
      var det=opponent.round[round][t2].details[t1], dead=det.dead;
      if(unit<dead){ dead=unit; det.dead=dead; if(dead===0) det.damage=0; }
      unit-=dead;
    });
    total+=unit; fighter.round[round][t1].nbUnit=unit;
  });
  return total===0;
}
function ksdFight(attacker, attacked, maxRound){
  maxRound=maxRound||2000;
  var armyMin=Math.min(ksdSum(attacker),ksdSum(attacked));
  var end=false, round=0;
  while(!end){
    [attacker,attacked].forEach(function(f){
      var opp=(f===attacker)?attacked:attacker;
      var line=ksdNewLine(f);
      KSD_TYPES.forEach(function(t){ ksdUnitRound(t,f,opp,armyMin,round,line[t]); });
    });
    var e1=ksdApplyDeaths(attacker,attacked,round);
    var e2=ksdApplyDeaths(attacked,attacker,round);
    end=e1||e2; round++;
    if(round>maxRound) end=true;
  }
  function res(f){
    var last=f.round.length-1, start=0, endN=0, bt={start:{},end:{}};
    KSD_TYPES.forEach(function(t){ bt.start[t]=f.round[0][t].nbUnit; bt.end[t]=f.round[last][t].nbUnit;
      start+=bt.start[t]; endN+=bt.end[t]; });
    var tot=start-endN, minor=Math.round(0.65*tot), wound=tot-minor; // confirmed 35:65
    return { start:start, end:endN, total:tot, wound:wound, minorWound:minor, byType:bt };
  }
  return { rounds:round, attacker:res(attacker), attacked:res(attacked) };
}
// registry entry -> family specs (lv 1-5; widgets handled separately)
function ksdEntryToFam(sk, lv){
  var out=[];
  function one(op, vals){
    var fam=KSD_OP2FAM[op]; if(!fam) return;
    var v=vals[Math.max(0,Math.min(4,(lv||5)-1))];
    var spec={fam:fam,value:v,name:sk.name};
    if(sk.kind==='proc'&&sk.chance) spec.rate=sk.chance;
    if(sk.kind==='periodic'&&sk.period){ spec.freq=sk.period; spec.rate=sk.active||1; }
    if(sk.restrict) spec.only=sk.restrict;
    out.push(spec);
  }
  one(sk.op, sk.vals);
  if(sk.pair) one(sk.pair.op, sk.pair.vals);
  return out;
}
function ksdHeroFamSkills(names, lv){
  var out=[];
  (names||[]).forEach(function(n){
    var h=n&&REG[n]; if(!h||!h.exp) return;
    h.exp.forEach(function(sk){ ksdEntryToFam(sk,lv).forEach(function(s){ out.push(s); }); });
  });
  return out;
}
function ksdJoinerFamSkills(names, lv){
  var out=[], seen={};
  (names||[]).forEach(function(n){
    var h=n&&REG[n]; if(!h||!h.exp||!h.exp[0]) return;
    var sk=h.exp[0]; if(sk.op==='noncombat') return;
    if(sk.kind==='proc'||sk.kind==='dot'){ var k=n+':'+sk.name; if(seen[k]) return; seen[k]=true; }
    ksdEntryToFam(sk,lv).forEach(function(s){ out.push(s); });
  });
  return out;
}
function ksdWidgetFamSkills(typesInput, role){
  var out=[];
  BSTAT_TYPES.forEach(function(t){
    var q=typesInput[t]||{}; var h=q.hero&&REG[q.hero];
    if(!h||!h.widget) return;
    var want=(role==='defend')?'def':'off';
    if(h.widget.role!==want) return;
    var lvW=Math.max(1,Math.min(10,bstatN(q.widgetLv))); if(!bstatN(q.widgetLv)) return;
    var pct=BSTAT_WIDGET_PCT[lvW]||0; if(!pct) return;
    var fam={atk:'atk',leth:'leth',def:'def',hea:'hp'}[h.widget.stat];
    if(fam) out.push({fam:fam,value:pct,name:q.hero+' widget'});
  });
  return out;
}
// TG troop skills: EVs use TG5-CONFIRMED rates; applied when TG>=3
// (TG3-4 true values UNVERIFIED — flagged in the result note).
function ksdTroopSkills(typesInput){
  var out=[];
  function tg(t){ var p=String((typesInput[t]||{}).tier||'10.0').split('.'); return +p[1]||0; }
  if(tg('cavalry')>=3) out.push({name:'AssaultLance',unitType:'cavalry',effect:201,value:100,rate:0.15});
  if(tg('archer')>=3){
    out.push({name:'HowlingWind',unitType:'archer',effect:201,value:50,rate:0.30});
    out.push({name:'Volley',unitType:'archer',effect:201,value:100,rate:0.10});
  }
  if(tg('infantry')>=3) out.push({name:'UnyieldShield',unitType:'infantry',effect:302,value:36,rate:0.375});
  return out;
}
function ksdSideFighter(inp){
  var stats={}, counts={}, base={};
  BSTAT_TYPES.forEach(function(t){
    var q=inp.types[t]||{};
    stats[t]={atk:bstatN(q.atk),def:bstatN(q.def),leth:bstatN(q.leth),hp:bstatN(q.hp)};
    counts[t]=Math.max(0,bstatN(q.n));
    base[t]=bstatBase(t,q.tier||'10.0');
  });
  var names=[]; BSTAT_TYPES.forEach(function(t){ var q=inp.types[t]||{}; if(q.hero) names.push(q.hero); });
  var heroSkills=ksdHeroFamSkills(names,5)
    .concat(inp.widgetsIncluded ? [] : ksdWidgetFamSkills(inp.types, inp.role))
    .concat(ksdJoinerFamSkills(inp.joiners,5));
  var cavT=+String((inp.types.cavalry||{}).tier||'10.0').split('.')[0];
  return ksdBuildFighter(stats,counts,{ base:base, skills:ksdTroopSkills(inp.types),
    heroSkills:heroSkills, hasBikers:cavT>=7 });
}
// ── end KSD ────────────────────────────────────────────────────────────────

// ── Battle Simulator (client) ──────────────────────────────────────────────
var REG = BSTAT_REGISTRY, SIDE = BSTAT_SIDE;   // engine hooks to the embedded registry

function bstatBattleSide(inp){
  var names=[], wExtra=[];
  BSTAT_TYPES.forEach(function(ht){
    var hq=inp.types[ht]||{}; if(hq.hero) names.push(hq.hero);
    var h=hq.hero && REG[hq.hero]; if(!h||!h.widget) return;
    // Scouted PvP report %s already include the widget STAT block; the widget's
    // EXPEDITION skill (the +15% line) is hidden SkillMod, fed in here.
    var op={atk:'atk',leth:'leth',def:'def',hea:'hp'}[h.widget.stat];
    var pct=BSTAT_WIDGET_PCT[Math.max(1,Math.min(10,bstatN(hq.widgetLv)||10))]||0;
    wExtra.push({op:op, side:BSTAT_SIDE[op], vals:[pct,pct,pct,pct,pct], lv:5,
      kind:'static', chance:null, period:null, active:1, dot:null, restrict:null, cond:null});
  });
  var squads={};
  BSTAT_TYPES.forEach(function(t){
    var q=inp.types[t]||{}, base=bstatBase(t, q.tier||'10.0');
    squads[t]={ n:Math.max(0,bstatN(q.n)),
      atk: base[0]*(1+bstatN(q.atk)/100)*(1+bstatN(q.leth)/100),
      hp:  base[1]*(1+bstatN(q.hp)/100),
      def: 10*(1+bstatN(q.def)/100) };
  });
  var ents = bstatSideEntries(names, {}).concat(wExtra).concat(bstatJoinerEntries(inp.joiners));
  return { squads:squads, ents: ents };
}

// tier <option>s built from the base table keys (same set for every type)
function bstatTierOpts(sel){
  var keys=Object.keys(BSTAT_BASE.infantry), out='';
  keys.forEach(function(k){
    var p=k.split('.'), lab='T'+p[0]+(p[1]==='0'?'':' TG'+p[1]);
    out+='<option value="'+k+'"'+(k===sel?' selected':'')+'>'+lab+'</option>';
  });
  return out;
}
function bstatHeroOpts(type, sel){
  var out='<option value="">\u2014</option>';
  Object.keys(REG).forEach(function(n){ if(REG[n].type!==type) return;
    out+='<option value="'+n+'"'+(n===sel?' selected':'')+'>'+n+'</option>'; });
  return out;
}
function bstatWlvOpts(sel){
  var out='<option value="0">\u2014</option>';
  for(var i=1;i<=10;i++) out+='<option value="'+i+'"'+(i===sel?' selected':'')+'>lv'+i+'</option>';
  return out;
}
function bstatAllHeroOpts(sel){
  var out='<option value="">\u2014</option>';
  Object.keys(REG).forEach(function(n){ if(REG[n].exp && REG[n].exp.length===0) return;
    out+='<option value="'+n+'"'+(n===sel?' selected':'')+'>'+n+' ('+REG[n].type.slice(0,3)+')</option>'; });
  return out;
}
// Joiner entries: first Expedition skill only; identical proc/dot copies count once.
function bstatJoinerEntries(names){
  var ents=[], seen={};
  (names||[]).forEach(function(n){ var h=REG[n]; if(!h||!h.exp||!h.exp[0]) return;
    var sk=h.exp[0]; if(sk.op==='noncombat') return;
    if(sk.kind==='proc'||sk.kind==='dot'){ var key=n+':'+sk.name; if(seen[key]) return; seen[key]=true; }
    function push(op,vals){ ents.push({op:op,side:SIDE[op],vals:vals,lv:5,kind:sk.kind,chance:sk.chance,period:sk.period,active:sk.active||1,dot:sk.dot,restrict:sk.restrict,cond:sk.cond}); }
    push(sk.op, sk.vals); if(sk.pair) push(sk.pair.op, sk.pair.vals);
  });
  return ents;
}

// ── Battle Sim side form: four cards (Stats / Troops / Heroes / Joiners) ──
// side = 'you' | 'enemy'. Rows are dynamic; state lives in the DOM and is read
// back by bstatReadSide(). Tier and TG are separate pickers and recombined into
// the "tier.tg" key the engine looks up.
var BSIM_TYPE_LABEL={infantry:'Infantry',cavalry:'Cavalry',archer:'Archer'};

function bsimTypeOpts(sel){
  return BSTAT_TYPES.map(function(t){
    return '<option value="'+t+'"'+(t===sel?' selected':'')+'>'+BSIM_TYPE_LABEL[t]+'</option>';
  }).join('');
}
function bsimTierOnlyOpts(sel){
  var o='';
  for(var i=1;i<=11;i++){ o+='<option value="'+i+'"'+(String(i)===String(sel)?' selected':'')+'>T'+i+'</option>'; }
  return o;
}
function bsimTgOpts(sel){
  var o='';
  for(var i=0;i<=5;i++){ o+='<option value="'+i+'"'+(String(i)===String(sel)?' selected':'')+'>'+(i?'TG'+i:'—')+'</option>'; }
  return o;
}

// ── card 1: stats ──
function bsimStatsCard(side){
  var h='<div class="bsimCard"><div class="bsimCardH bsimH-stats">Stats</div><div class="bsimCardB">';
  h+='<div class="bsimBar">'
    +'<label class="bsimToggle"><input type="checkbox" id="'+side+'_winc" checked><span></span>'
    +'Hero &amp; widget stats already included</label>'
    +'<span class="bsimQ" title="Scouted and Battle Report percentages already contain hero base stats, hero gear and widget stat lines. Leave this ON when you paste those numbers, or they get counted twice. Turn it OFF only for raw research-only stats.">?</span>'
    +'<span style="flex:1"></span>'
    +'<label class="bsimBtnBlue" for="'+side+'_ocrFile">Import from Screenshot</label>'
    +'<input type="file" id="'+side+'_ocrFile" accept="image/*" style="display:none">'
    +'</div>';
  h+='<div class="bsimStatus" id="'+side+'_ocrStatus" style="display:none"></div>';
  h+='<table class="bsimTbl"><tr><th>Type</th><th>Attack</th><th>Defense</th><th>Lethality</th><th>Health</th></tr>';
  BSTAT_TYPES.forEach(function(t){
    h+='<tr><td class="bsimTd-'+t+'">'+BSIM_TYPE_LABEL[t]+'</td>';
    ['atk','def','leth','hp'].forEach(function(k){
      h+='<td><div class="bsimPct"><input type="number" id="'+side+'_'+t+'_'+k+'" value="0"><span>%</span></div></td>';
    });
    h+='</tr>';
  });
  h+='</table></div></div>';
  return h;
}

// ── card 2: troops ──
function bsimTroopRow(side,type,tier,tg,qty){
  return '<div class="bsimRow bsimRow-troop">'
    +'<select class="'+side+'_tType">'+bsimTypeOpts(type)+'</select>'
    +'<select class="'+side+'_tTier">'+bsimTierOnlyOpts(tier)+'</select>'
    +'<select class="'+side+'_tTg">'+bsimTgOpts(tg)+'</select>'
    +'<input type="number" class="'+side+'_tQty" value="'+qty+'">'
    +'<button class="bsimDel" onclick="bsimDelRow(this)" title="Remove">&#128465;</button>'
    +'</div>';
}
function bsimTroopsCard(side){
  var d=[['infantry',10,5,20000],['cavalry',10,5,8000],['archer',10,5,12000]];
  var h='<div class="bsimCard"><div class="bsimCardH bsimH-troops">Troops</div><div class="bsimCardB">';
  h+='<div class="bsimBar"><span style="flex:1"></span><button class="bsimBtnRed" onclick="bsimAddTroop(\\''+side+'\\')">Add Unit</button></div>';
  h+='<div class="bsimRow bsimRowHead bsimRow-troop"><span>Type</span><span>Tier</span><span>TG level</span><span>Quantity</span><span></span></div>';
  h+='<div id="'+side+'_troopList">';
  d.forEach(function(r){ h+=bsimTroopRow(side,r[0],r[1],r[2],r[3]); });
  h+='</div></div></div>';
  return h;
}
function bsimAddTroop(side){
  var el=document.getElementById(side+'_troopList'); if(!el) return;
  el.insertAdjacentHTML('beforeend', bsimTroopRow(side,'infantry',10,5,0));
}
function bsimDelRow(btn){ var r=btn.closest('.bsimRow'); if(r) r.remove(); }

// ── card 3: leader heroes (one per troop type; widget level per hero) ──
function bsimHeroRow(side,hero,wlv){
  return '<div class="bsimRow bsimRow-hero">'
    +'<select class="'+side+'_hName">'+bstatAllHeroOpts(hero||'')+'</select>'
    +'<select class="'+side+'_hWlv">'+bstatWlvOpts(wlv||10)+'</select>'
    +'<span class="bsimHeroNote"></span>'
    +'<button class="bsimDel" onclick="bsimDelRow(this)" title="Remove">&#128465;</button>'
    +'</div>';
}
function bsimHeroesCard(side){
  var h='<div class="bsimCard"><div class="bsimCardH bsimH-heroes">Heroes</div><div class="bsimCardB">';
  h+='<div class="bsimBar"><span class="bsimHint">Leader trio &mdash; one per troop type. All three Expedition skills fire, plus the widget.</span>'
    +'<span style="flex:1"></span><button class="bsimBtnGreen" onclick="bsimAddHero(\\''+side+'\\')">Add Hero</button></div>';
  h+='<div class="bsimRow bsimRowHead bsimRow-hero"><span>Hero</span><span>Widget lv</span><span></span><span></span></div>';
  h+='<div id="'+side+'_heroList"></div>';
  h+='<div class="bsimEmpty" id="'+side+'_heroEmpty">No heroes selected</div>';
  h+='</div></div>';
  return h;
}
function bsimAddHero(side){
  var el=document.getElementById(side+'_heroList'); if(!el) return;
  if(el.children.length>=3){ if(typeof toast==='function') toast('Three leader heroes maximum.'); return; }
  el.insertAdjacentHTML('beforeend', bsimHeroRow(side,'',10));
  var e=document.getElementById(side+'_heroEmpty'); if(e) e.style.display='none';
}

// ── card 4: joiner heroes (first Expedition skill only, up to 4) ──
function bsimJoinRow(side,hero){
  return '<div class="bsimRow bsimRow-join">'
    +'<select class="'+side+'_jName">'+bstatAllHeroOpts(hero||'')+'</select>'
    +'<button class="bsimDel" onclick="bsimDelRow(this)" title="Remove">&#128465;</button>'
    +'</div>';
}
function bsimJoinersCard(side){
  var h='<div class="bsimCard"><div class="bsimCardH bsimH-join">Joiner Heroes</div><div class="bsimCardB">';
  h+='<div class="bsimBar"><span class="bsimHint">First Expedition skill only, up to 4. Identical proc skills count once.</span>'
    +'<span style="flex:1"></span><button class="bsimBtnGold" onclick="bsimAddJoin(\\''+side+'\\')">Add Hero</button></div>';
  h+='<div id="'+side+'_joinList"></div>';
  h+='<div class="bsimEmpty" id="'+side+'_joinEmpty">No joiner heroes selected</div>';
  h+='</div></div>';
  return h;
}
function bsimAddJoin(side){
  var el=document.getElementById(side+'_joinList'); if(!el) return;
  if(el.children.length>=4){ if(typeof toast==='function') toast('Four joiner skills maximum.'); return; }
  el.insertAdjacentHTML('beforeend', bsimJoinRow(side,''));
  var e=document.getElementById(side+'_joinEmpty'); if(e) e.style.display='none';
}

// Role picker — plain wording. Which widgets fire is decided by each hero's own
// widget (offensive vs defensive), not by this control.
function bstatBattleForm(side, role){
  var h='<div class="bsimBar bsimRoleBar">Role '
    +'<select id="'+side+'_role">'
    +'<option value="attack"'+(role==='attack'?' selected':'')+'>Attacking</option>'
    +'<option value="defend"'+(role==='defend'?' selected':'')+'>Defending</option>'
    +'</select></div>';
  return h+bsimStatsCard(side)+bsimTroopsCard(side)+bsimHeroesCard(side)+bsimJoinersCard(side);
}

// ── build both sides once, on first visit to the Simulator pane ──
function bstatRenderBattle(){
  var you=document.getElementById('bstatBattleYou'), en=document.getElementById('bstatBattleEnemy');
  if(you && !you.getAttribute('data-built')){ you.innerHTML=bstatBattleForm('you','attack'); you.setAttribute('data-built','1'); }
  if(en && !en.getAttribute('data-built')){ en.innerHTML=bstatBattleForm('enemy','defend'); en.setAttribute('data-built','1'); }
}

// ── read one side back out of the DOM ──
function bstatReadSide(side){
  function el(id){ return document.getElementById(side+'_'+id); }
  function val(id){ var e=el(id); return e?e.value:''; }
  function all(cls){ return Array.prototype.slice.call(document.querySelectorAll('.'+side+'_'+cls)); }

  // troops: aggregate rows by type; first row of a type sets its tier/TG
  var types={};
  BSTAT_TYPES.forEach(function(t){
    types[t]={ n:0, tier:'10.0', atk:val(t+'_atk'), leth:val(t+'_leth'),
               def:val(t+'_def'), hp:val(t+'_hp'), hero:'', widgetLv:0 };
  });
  var tT=all('tType'), tR=all('tTier'), tG=all('tTg'), tQ=all('tQty'), seenT={};
  for(var i=0;i<tT.length;i++){
    var ty=tT[i].value; if(!types[ty]) continue;
    types[ty].n = bstatN(types[ty].n) + bstatN(tQ[i]?tQ[i].value:0);
    if(!seenT[ty]){ types[ty].tier=(tR[i]?tR[i].value:'10')+'.'+(tG[i]?tG[i].value:'0'); seenT[ty]=1; }
  }
  // leader heroes: each hero maps onto its own troop type
  var hN=all('hName'), hW=all('hWlv');
  for(var j=0;j<hN.length;j++){
    var nm=hN[j].value; if(!nm||!REG[nm]) continue;
    var ht=REG[nm].type; if(!types[ht]) continue;
    types[ht].hero=nm; types[ht].widgetLv=hW[j]?hW[j].value:10;
  }
  var joiners=all('jName').map(function(e){ return e.value; }).filter(Boolean).slice(0,4);
  var wincEl=el('winc');
  return { role:val('role')||'attack', types:types, joiners:joiners,
           widgetsIncluded: wincEl ? !!wincEl.checked : true };
}

function bstatBattleHisto(bins, max, color){
  var w=280,hh=70,n=bins.length,bw=w/n, mx=Math.max.apply(null,bins)||1, out='';
  for(var i=0;i<n;i++){ var bh=Math.round(bins[i]/mx*hh);
    out+='<rect x="'+(i*bw+1).toFixed(1)+'" y="'+(hh-bh)+'" width="'+(bw-2).toFixed(1)+'" height="'+bh+'" fill="'+color+'" opacity="0.85"></rect>'; }
  return '<svg viewBox="0 0 '+w+' '+hh+'" width="100%" height="70" preserveAspectRatio="none">'+out+'</svg>'
    +'<div class="bstatBhistax"><span>0 residents</span><span>'+Math.round(max).toLocaleString()+'</span></div>';
}

function bstatRunBattle(){
  // PRIMARY: deterministic Laurent-port engine (admin preview).
  if(!(typeof isAdmin==='function'&&isAdmin())){ if(typeof toast==='function') toast('Admin only.'); return; }
  var inA=bstatReadSide('you'), inB=bstatReadSide('enemy');
  var fA=ksdSideFighter(inA), fB=ksdSideFighter(inB);
  var r=ksdFight(fA,fB,2000);
  var card=document.getElementById('bstatBattleResultCard'); if(card) card.style.display='block';
  var youWin=r.attacker.end>0&&r.attacked.end===0, enWin=r.attacked.end>0&&r.attacker.end===0;
  var verdict=youWin?'You win':(enWin?'Enemy wins':(r.attacker.end>r.attacked.end?'You win (attrition)':'Enemy wins (attrition)'));
  function sideHtml(tt,res){
    return '<div><div class="bstatBcolT '+(tt==='you'?'atk':'def')+'">'+(tt==='you'?'Your side':'Enemy side')+'</div>'
      +'<div class="bstatBstat">residents <b>'+res.end.toLocaleString()+'</b> of '+res.start.toLocaleString()+'</div>'
      +'<div class="bstatHint">injured '+res.wound.toLocaleString()+' \u00b7 lightly '+res.minorWound.toLocaleString()
      +' \u00b7 inf/cav/arc left '+res.byType.end.infantry.toLocaleString()+'/'+res.byType.end.cavalry.toLocaleString()+'/'+res.byType.end.ranged.toLocaleString()+'</div></div>';
  }
  var html='<div class="bstatBverdict">'+verdict+' <span class="bstatHint">deterministic \u00b7 '+r.rounds+' rounds</span></div>'
    +'<div class="bstatBcols">'+sideHtml('you',r.attacker)+sideHtml('enemy',r.attacked)+'</div>'
    +'<div class="bstatNote" style="margin:14px 0 0"><b>Admin preview \u2014 read the flags.</b> '
    +'Winner calls validated 31/31 on tile battles (26 train + 5 blind); blind residents within \u00b17%. '
    +'Casualty counts have a hard floor: identical real battles vary \u00b122%. '
    +'UNVERIFIED here: rally widgets (tile data cannot test them), Gen 6\u20137 hero values, TG3\u20134 troop-skill rates (TG5 rates applied), '
    +'small armies (&lt;5k residents drift), and the Ambusher bypass model (periodic vs per-round \u2014 unresolved). '
    +'Validated vs ONE NPC target + 3 KvK reports; player-vs-player accuracy is not yet established.</div>';
  var out=document.getElementById('bstatBattleResult'); if(out) out.innerHTML=html;
}

function bstatRunBattleMC(){
  var A=bstatBattleSide(bstatReadSide('you')), B=bstatBattleSide(bstatReadSide('enemy'));
  var r=bstatMonteCarlo(A,B,{iters:1000, k:0.1});
  var card=document.getElementById('bstatBattleResultCard'); if(card) card.style.display='block';
  var startA=A.squads.infantry.n+A.squads.cavalry.n+A.squads.archer.n;
  var startB=B.squads.infantry.n+B.squads.cavalry.n+B.squads.archer.n;
  function bstatInj(sv,start){ var res=Math.round(sv.mean), dmg=Math.max(0,start-res);
    return { res:res, inj:Math.round(dmg*0.35), lig:Math.round(dmg*0.65), p10:sv.p10, p90:sv.p90 }; }
  var sA=bstatInj(r.survA,startA), sB=bstatInj(r.survB,startB);
  var pa=(r.winRateA*100), pb=(r.winRateB*100), pd=(r.drawRate*100);
  var verdict = pa>=65?'Favoured':(pa>=45?'Coin-flip':(pa>=20?'Underdog':'Unfavoured'));
  var html=''
    +'<div class="bstatBverdict">'+verdict+' \u2014 you win <b>'+pa.toFixed(1)+'%</b> of 1000 battles'
    +' <span class="bstatHint">enemy '+pb.toFixed(1)+'% \u00b7 draw '+pd.toFixed(1)+'% \u00b7 ~'+r.avgRounds+' rounds</span></div>'
    +'<div class="bstatBbar"><div class="bstatBbarY" style="width:'+pa.toFixed(1)+'%"></div>'
      +'<div class="bstatBbarD" style="width:'+pd.toFixed(1)+'%"></div>'
      +'<div class="bstatBbarE" style="width:'+pb.toFixed(1)+'%"></div></div>'
    +'<div class="bstatBcols">'
    +'<div><div class="bstatBcolT atk">Your side residents</div>'
      +'<div class="bstatBstat">residents <b>'+sA.res.toLocaleString()+'</b> <span class="bstatHint">(p10\u2013p90 '+sA.p10.toLocaleString()+'\u2013'+sA.p90.toLocaleString()+')</span></div>'
      +'<div class="bstatHint">injured '+sA.inj.toLocaleString()+' \u00b7 lightly '+sA.lig.toLocaleString()+'</div>'
      +bstatBattleHisto(r.histA.bins, r.histA.max, 'var(--gold)')+'</div>'
    +'<div><div class="bstatBcolT def">Enemy side residents</div>'
      +'<div class="bstatBstat">residents <b>'+sB.res.toLocaleString()+'</b> <span class="bstatHint">(p10\u2013p90 '+sB.p10.toLocaleString()+'\u2013'+sB.p90.toLocaleString()+')</span></div>'
      +'<div class="bstatHint">injured '+sB.inj.toLocaleString()+' \u00b7 lightly '+sB.lig.toLocaleString()+'</div>'
      +bstatBattleHisto(r.histB.bins, r.histB.max, '#c65')+'</div>'
    +'</div>'
    +'<div class="bstatNote" style="margin:14px 0 0"><b>Reading it.</b> Winner keeps <b>residents</b> (intact troops); injured need healing, lightly injured return home free (35/65 of the damaged). Winner prediction is validated against real battle reports; absolute resident counts are a ballpark \u2014 composition and counter effects make close fights swingier than the exact numbers imply.</div>';
  var out=document.getElementById('bstatBattleResult'); if(out) out.innerHTML=html;
}

// ── sub-tab switching ──
// Battle Sim lives on its own top-level page now; see bsimTab below.
function bstatTab(p){
  var subs=document.querySelectorAll('#page-battlestats .bstatSubtab');
  for(var i=0;i<subs.length;i++){ subs[i].classList.toggle('active', subs[i].getAttribute('data-p')===p); }
  var panes=document.querySelectorAll('#page-battlestats .bstatPane');
  for(var j=0;j<panes.length;j++){ panes[j].classList.remove('active'); }
  var pane=document.getElementById('bstatPane-'+p); if(pane) pane.classList.add('active');
  if(p==='rank') bstatRenderRank();
  if(p==='prog') bstatRenderProg();
  if(p==='wt') bstatRenderWeights();
}

// ── Battle Sim page router (ADMIN ONLY) ──
function bsimTab(p){
  var subs=document.querySelectorAll('#page-battlesim .bstatSubtab');
  for(var i=0;i<subs.length;i++){ subs[i].classList.toggle('active', subs[i].getAttribute('data-p')===p); }
  var panes=document.querySelectorAll('#page-battlesim .bstatPane');
  for(var j=0;j<panes.length;j++){ panes[j].classList.remove('active'); }
  var pane=document.getElementById('bsimPane-'+p); if(pane) pane.classList.add('active');
  if(p==='sim') bstatRenderBattle();
}

// ── hero pickers ──
function bstatFillHeroes(){
  // Two sets: offensive (set==='off') and defensive (set==='def'), one hero per troop type.
  ['off','def'].forEach(function(setKey){
    BSTAT_TYPES.forEach(function(t){
      var list=[]; Object.keys(BSTAT_HEROES).forEach(function(name){
        var m=BSTAT_HEROES[name]; if(m.type===t && m.set===setKey) list.push(name);
      });
      var sfx=t.charAt(0).toUpperCase()+t.slice(1,3);
      var id='bstat'+(setKey==='off'?'Off':'Def')+sfx;
      var sel=document.getElementById(id); if(!sel) return;
      var statTag={atk:'⚔ atk',leth:'⚔ leth',def:'🛡 def',hea:'🛡 hp'};
      sel.innerHTML='<option value="">— none —</option>'+list.map(function(n){
        return '<option value="'+n+'">'+n+' ('+(statTag[BSTAT_HEROES[n].stat]||'')+')</option>';
      }).join('');
      // widget level dropdown for this slot
      var wid=document.getElementById('bstat'+(setKey==='off'?'Off':'Def')+'W'+sfx);
      if(wid) wid.innerHTML=bstatLevelOpts();
    });
  });
  ['Roar','Antler'].forEach(function(p){
    var el=document.getElementById('bstatPet'+p); if(el) el.innerHTML=bstatLevelOptsN(10, 0);
  });
}
// Reusable 1–10 option list (widgets share it), default selected = 10.
function bstatLevelOpts(){
  var o=''; for(var i=1;i<=10;i++){ o+='<option value="'+i+'"'+(i===10?' selected':'')+'>'+i+'</option>'; }
  return o;
}
// Option list 0..max, default 0 shown as "—", for optional capacity skills.
function bstatLevelOptsN(max, def){
  var o='<option value="0"'+(def===0?' selected':'')+'>—</option>';
  for(var i=1;i<=max;i++){ o+='<option value="'+i+'"'+(i===def?' selected':'')+'>Lv '+i+'</option>'; }
  return o;
}
// Capacity contributions from rally-boosting pet skills, by level.
// Great Moose "Antler Impact": +150,000 RALLY cap at max (whole rally). Per-level curve
//   unconfirmed — treated as level/10 × 150,000 pro-rata until we have the table.
// Mighty Bison "Fearless Roar": +15,000 to your OWN march/squad at max (same pro-rata caveat).
function bstatAntlerCap(lv){ return Math.round(Math.max(0,Math.min(10,bstatN(lv)))/10*150000); }
function bstatRoarCap(lv){ return Math.round(Math.max(0,Math.min(10,bstatN(lv)))/10*15000); }
// Effective RALLY capacity = base rally + Antler (this feeds the √ term in the score).
function bstatEffectiveCap(){
  var base=bstatN((document.getElementById('bstatRallyCap')||{}).value);
  var a=bstatAntlerCap((document.getElementById('bstatPetAntler')||{}).value);
  return base+a;
}
// Effective MARCH size = base march + Fearless Roar (your own march, tracked separately).
function bstatEffectiveMarch(){
  var base=bstatN((document.getElementById('bstatMarchCap')||{}).value);
  var r=bstatRoarCap((document.getElementById('bstatPetRoar')||{}).value);
  return base+r;
}

// ── init (called by showPageDirect) ──
function bstatInit(){
  bstatFillHeroes();
  if(!BSTAT.loaded) bstatLoad();
}

// ── load rows + weights from the server ──
function bstatLoad(){
  fetch(bstatApiBase()+'/battle-stats', {
    headers: stateHeaders()
  }).then(function(r){ return r.json(); }).then(function(d){
    if(!d || d.ok===false){ return; }
    BSTAT.weights = d.weights || null;
    BSTAT.rows = d.bstatByPlayer || {};
    BSTAT.mine = (bstatPid() && BSTAT.rows[bstatPid()]) ? BSTAT.rows[bstatPid()] : null;
    BSTAT.loaded = true;
    bstatHydrateMine();
    bstatRenderRank();
  }).catch(function(){ /* leave empty; the user can still enter fresh stats */ });
}

// If I already have a saved row, fill My Stats from it.
function bstatHydrateMine(){
  if(!BSTAT.mine){ bstatRenderReview(null); return; }
  var m=BSTAT.mine;
  bstatRenderReview(m.troops||null, m.tiers||{});
  if(m.rallyCapBase) document.getElementById('bstatRallyCap').value=m.rallyCapBase;
  else if(m.rallyCap) document.getElementById('bstatRallyCap').value=m.rallyCap;
  if(m.marchCapBase) document.getElementById('bstatMarchCap').value=m.marchCapBase;
  else if(m.marchCap) document.getElementById('bstatMarchCap').value=m.marchCap;
  if(m.pets){
    if(m.pets.fearlessRoar && document.getElementById('bstatPetRoar')) document.getElementById('bstatPetRoar').value=String(m.pets.fearlessRoar);
    if(m.pets.antlerImpact && document.getElementById('bstatPetAntler')) document.getElementById('bstatPetAntler').value=String(m.pets.antlerImpact);
  }
  function fillSet(setObj, pfx){
    if(!setObj) return;
    BSTAT_TYPES.forEach(function(t){ var h=setObj[t]; if(!h) return;
      var sfx=t.charAt(0).toUpperCase()+t.slice(1,3);
      var hs=document.getElementById(pfx+sfx); if(hs && h.hero) hs.value=h.hero;
      var ws=document.getElementById(pfx+'W'+sfx); if(ws && h.widgetLv!==undefined) ws.value=String(h.widgetLv);
    });
  }
  fillSet(m.heroesOff, 'bstatOff');
  fillSet(m.heroesDef, 'bstatDef');
  if(m.shared===false) document.getElementById('bstatShareSw').classList.remove('on');
  bstatRecalcPreview();
}

// ── OCR upload ──
// File upload is wired the same way the (working) Minister Spots upload is: a native
// <label for="bstatFile"> opens the picker, and a DELEGATED change listener catches the
// file. This avoids the hidden-input .click() trick, which mobile browsers often ignore —
// which is exactly why an inline onclick/onchange version "did nothing" after selecting a file.
document.addEventListener('change', function(e){
  if(e.target && e.target.id==='bstatFile'){
    var f=e.target.files && e.target.files[0]; if(!f) return;
    var reader=new FileReader();
    reader.onload=function(ev){ bstatScan(ev.target.result); };
    reader.readAsDataURL(f);
  }
});

// Battle Sim per-side screenshot import — reuses /ocr-battlestats.
document.addEventListener('change', function(e){
  var id=e.target && e.target.id;
  if(id!=='you_ocrFile' && id!=='enemy_ocrFile') return;
  var side=id.split('_')[0];
  var f=e.target.files && e.target.files[0]; if(!f) return;
  var st=document.getElementById(side+'_ocrStatus');
  if(st){ st.style.display='block'; st.textContent='Reading the screenshot…'; }
  var reader=new FileReader();
  reader.onload=function(ev){
    fetch(bstatApiBase()+'/ocr-battlestats', {
      method:'POST', headers: stateHeaders({'Content-Type':'application/json'}),
      body: JSON.stringify({ image: String(ev.target.result).split(',')[1] })
    }).then(function(r){ return r.json(); }).then(function(d){
      if(d && d.ok && d.values){
        BSTAT_TYPES.forEach(function(t){
          var v=d.values[t]||{};
          ['atk','def','leth','hp'].forEach(function(k){
            var inp=document.getElementById(side+'_'+t+'_'+k);
            if(inp && v[k]!==undefined && v[k]!=='') inp.value=v[k];
          });
        });
        if(st) st.textContent='Scan complete — check every value, OCR misreads are common.';
      } else if(st){ st.textContent='Could not read that screenshot — enter the values by hand.'; }
    }).catch(function(){ if(st) st.textContent='Scan failed — enter the values by hand.'; });
  };
  reader.readAsDataURL(f);
  e.target.value='';
});

function bstatScan(dataUrl){
  var st=document.getElementById('bstatScanStatus');
  st.style.display='block'; st.textContent='🤖 Reading the report with AI…';
  var base64=dataUrl.split(',')[1];
  fetch(bstatApiBase()+'/ocr-battlestats', {
    method:'POST', headers: stateHeaders({'Content-Type':'application/json'}), body: JSON.stringify({ image: base64 })
  }).then(function(r){ return r.json(); }).then(function(d){
    if(d && d.ok && d.values){
      st.textContent='✅ Scan complete — check every value below before saving';
      bstatRenderReview(d.values, (BSTAT.mine&&BSTAT.mine.tiers)||{}, true);
      bstatRecalcPreview();
    } else {
      st.textContent='⚠️ Could not read that screenshot — enter the values by hand below.';
      bstatRenderReview(null);
    }
  }).catch(function(){ st.textContent='⚠️ Scan failed — enter the values by hand below.'; bstatRenderReview(null); });
}

// ── review grid ──
function bstatRenderReview(troops, tiers, fromScan){
  tiers=tiers||{};
  var colors={infantry:'var(--accent2)',cavalry:'#6ab0ff',archer:'var(--green)'};
  var html='';
  BSTAT_TYPES.forEach(function(t){
    var s=(troops&&troops[t])||{atk:'',def:'',leth:'',hp:''};
    var flag=fromScan?'<span class="bstatFlag"></span>':'';
    html+='<div class="bstatTT"><div class="bstatTTHead">'
      +'<span class="bstatDot" style="background:'+colors[t]+'"></span>'
      +'<span class="bstatTTName" style="color:'+colors[t]+'">'+t+'</span>'
      +'<span class="bstatT11">Tier '+bstatTierSelect(t, tiers[t]||'10.0')+'</span>'
      +'</div><div class="bstatTTBody">'
      +bstatStatCell(t,'atk','Attack',s.atk,flag)
      +bstatStatCell(t,'def','Defense',s.def,flag)
      +bstatStatCell(t,'leth','Lethality',s.leth,flag)
      +bstatStatCell(t,'hp','Health',s.hp,flag)
      +'</div></div>';
  });
  document.getElementById('bstatReview').innerHTML=html;
}
// Per-type tier picker: T9 up to T11.5. Value is the "tier.tg" key the engine looks up.
function bstatTierSelect(t, val){
  var opts=[['9.0','T9']];
  [10,11].forEach(function(tier){
    for(var tg=0;tg<=5;tg++){ var k=tier+'.'+tg; opts.push([k, 'T'+tier+(tg?(' TG'+tg):'')]); }
  });
  var o=opts.map(function(p){ return '<option value="'+p[0]+'"'+(p[0]===val?' selected':'')+'>'+p[1]+'</option>'; }).join('');
  return '<select data-tier="'+t+'" onchange="bstatRecalcPreview()" style="font-family:var(--body);font-size:11px;padding:3px 6px;width:auto">'+o+'</select>';
}
function bstatStatCell(t,key,label,val,flag){
  return '<div class="bstatStat"><div class="bstatStatL">'+flag+label+'</div>'
    +'<div style="display:flex;align-items:baseline;gap:3px">'
    +'<input data-stat="'+t+'.'+key+'" value="'+(val===undefined||val===null?'':val)+'" oninput="bstatRecalcPreview()">'
    +'<span style="font-family:var(--mono);font-size:12px;color:var(--text3)">%</span></div></div>';
}

// ── gather the current form into a row object (new A/D-engine shape) ──
function bstatGatherRow(){
  var troops={}, tiers={};
  BSTAT_TYPES.forEach(function(t){ troops[t]={}; });
  var cells=document.querySelectorAll('#bstatReview input[data-stat]');
  for(var i=0;i<cells.length;i++){ var parts=cells[i].getAttribute('data-stat').split('.'); troops[parts[0]][parts[1]]=bstatN(cells[i].value); }
  var tsel=document.querySelectorAll('#bstatReview select[data-tier]');
  for(var j=0;j<tsel.length;j++){ tiers[tsel[j].getAttribute('data-tier')]=tsel[j].value; }
  // two hero sets, each 3 heroes with a widget level
  var heroesOff={}, heroesDef={};
  BSTAT_TYPES.forEach(function(t){ var sfx=t.charAt(0).toUpperCase()+t.slice(1,3);
    heroesOff[t]={ hero:(document.getElementById('bstatOff'+sfx)||{}).value||'',
                   widgetLv:bstatN((document.getElementById('bstatOffW'+sfx)||{}).value) };
    heroesDef[t]={ hero:(document.getElementById('bstatDef'+sfx)||{}).value||'',
                   widgetLv:bstatN((document.getElementById('bstatDefW'+sfx)||{}).value) };
  });
  return {
    pid: bstatPid() || null,
    ign: (verifiedPlayer&&verifiedPlayer.name)||AUTH.role||'',
    troops: troops, tiers: tiers,
    rallyCapBase: bstatN(document.getElementById('bstatRallyCap').value),
    rallyCap: bstatEffectiveCap(),   // base rally + Antler → feeds the √ term
    marchCap: bstatEffectiveMarch(), // base march + Roar (your own march)
    marchCapBase: bstatN(document.getElementById('bstatMarchCap').value),
    heroesOff: heroesOff, heroesDef: heroesDef,
    pets: { antlerImpact: bstatN((document.getElementById('bstatPetAntler')||{}).value),
            fearlessRoar: bstatN((document.getElementById('bstatPetRoar')||{}).value) },
    shared: document.getElementById('bstatShareSw').classList.contains('on')
  };
}

// ── preview score (mirrors server) ──
function bstatRecalcPreview(){
  var w=BSTAT.weights; if(!w){ return; }
  var ec=document.getElementById('bstatEffCap');
  if(ec){ var eff=bstatEffectiveCap(); ec.value=eff?eff.toLocaleString():'—'; }
  var em=document.getElementById('bstatEffMarch');
  if(em){ var effM=bstatEffectiveMarch(); em.value=effM?effM.toLocaleString():'—'; }
  var row=bstatGatherRow();
  var sc=bstatScoreLocal(row,w);
  document.getElementById('bstatPreviewAtk').textContent=sc.atk;
  document.getElementById('bstatPreviewDef').textContent=sc.def;
  // per-type A/D detail
  var det=document.getElementById('bstatPreviewDetail');
  if(det && sc.perType){
    var names={infantry:'INF',cavalry:'CAV',archer:'ARC'};
    var rows=BSTAT_TYPES.map(function(t){
      var p=sc.perType[t]||{A:0,D:0};
      return '<div style="display:flex;justify-content:space-between;font-family:var(--mono);font-size:11px;padding:2px 0">'
        +'<span style="color:var(--text3)">'+names[t]+'</span>'
        +'<span style="color:var(--accent2)">A '+p.A+'</span>'
        +'<span style="color:#6ab0ff">D '+p.D+'</span></div>';
    }).join('');
    det.innerHTML='<div style="font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:var(--text3);margin-bottom:4px">Per-type factors</div>'+rows;
  }
}

// ── save: PUT /state with only a bstatByPlayer patch (own row) ──
function bstatSave(){
  if(!bstatPid()){ if(typeof toast==='function') toast('You need a verified Player ID to save Battle Stats.'); return; }
  var row=bstatGatherRow();
  var patch={}; patch.bstatByPlayer={}; patch.bstatByPlayer[bstatPid()]=row;
  var btn=document.getElementById('bstatSaveBtn'); btn.disabled=true; btn.textContent='Saving…';
  fetch(bstatApiBase()+'/state', {
    method:'PUT', headers: stateHeaders({'Content-Type':'application/json'}),
    body: JSON.stringify({ _baseRev: (typeof syncRev!=='undefined'?syncRev:0), patch: patch, _client: (typeof SYNC_CLIENT_ID!=='undefined'?SYNC_CLIENT_ID:null) })
  }).then(function(r){ return r.json(); }).then(function(d){
    btn.disabled=false; btn.textContent='Save stats';
    if(d && d.ok!==false){ if(typeof toast==='function') toast('Battle Stats saved.'); BSTAT.loaded=false; bstatLoad(); }
    else { if(typeof toast==='function') toast('Save failed'+(d&&d.error?': '+d.error:'')); }
  }).catch(function(){ btn.disabled=false; btn.textContent='Save stats'; if(typeof toast==='function') toast('Save failed.'); });
}

// ══════════════════ RANKINGS ══════════════════
function bstatRankMode(m){
  BSTAT.rankMode=m;
  document.getElementById('bstatRankAtk').className=(m==='atk')?'bstatBtnGold':'bstatBtnGhost';
  document.getElementById('bstatRankDef').className=(m==='def')?'bstatBtnGold':'bstatBtnGhost';
  bstatRenderRank();
}
function bstatFreshDot(updatedAt){
  var days = updatedAt ? (Date.now()-updatedAt)/86400000 : 999;
  if(days<=3) return ['#2ecc71', (days<1?'today':(Math.round(days)+'d'))];
  if(days<=10) return ['#d9a648', Math.round(days)+'d'];
  return ['#e04545', Math.round(days)+'d'];
}
function bstatRenderRank(){
  var body=document.getElementById('bstatRankRows'); if(!body) return;
  var mode=BSTAT.rankMode||'atk';
  var scoreKey = (mode==='atk')?'scoreAtk':'scoreDef';
  document.getElementById('bstatRankScoreH').textContent = (mode==='atk'?'Attack':'Defense')+' ↓';
  var rows=[];
  Object.keys(BSTAT.rows||{}).forEach(function(k){ var r=BSTAT.rows[k]; if(r) rows.push(r); });
  rows.sort(function(a,b){ return (bstatN(b[scoreKey])) - (bstatN(a[scoreKey])); });
  // meta line: how many shared vs hidden (admin sees all; the hidden count is informational)
  var meta=document.getElementById('bstatRankMeta');
  if(meta){ var shared=rows.filter(function(r){return r.shared!==false;}).length;
    var hidden=rows.length-shared;
    meta.textContent = rows.length+' leader'+(rows.length===1?'':'s')+(hidden?(' · '+hidden+' opted out'):''); }
  if(!rows.length){ body.innerHTML='<tr><td colspan="8" style="color:var(--text3);padding:18px;text-align:center">No stats saved yet.</td></tr>'; return; }
  body.innerHTML = rows.map(function(r,i){
    var leadGear = bstatLeadHero(r, mode);
    var fd = bstatFreshDot(r.updatedAt);
    var tiers=r.tiers||{};
    var chip=function(on,ltr){ return '<span class="bstatChip'+(on?' on':'')+'">'+ltr+'</span>'; };
    return '<tr>'
      +'<td class="bstatRk'+(i<3?' top':'')+'">'+(i+1<10?'0':'')+(i+1)+'</td>'
      +'<td><div style="font-weight:600;color:var(--text)">'+bstatEsc(r.ign||r.pid||'')+'</div>'
        +'<div style="font-size:11px;color:var(--text3)">'+bstatEsc(r.alliance||'')+'</div></td>'
      +'<td class="bstatNum '+mode+'">'+bstatN(r[scoreKey])+'</td>'
      +'<td>'+leadGear+'</td>'
      +'<td class="bstatNum" style="font-size:11px">'+bstatTierSummary(tiers)+'</td>'
      +'<td class="bstatNum">'+bstatCap(r.rallyCap)+'</td>'
      +'<td><span class="bstatFresh"><span class="bstatFDot" style="background:'+fd[0]+'"></span>'+fd[1]+'</span></td>'
      +'</tr>';
  }).join('');
}
// The lead whose gear matches the current mode (offensive gear for attack, defensive for
// defense). This is informational — it shows WHY a leader ranks where they do on this side.
function bstatLeadHero(r, mode){
  var setObj = (mode==='def') ? r.heroesDef : r.heroesOff;
  var found=null;
  BSTAT_TYPES.forEach(function(t){
    var h=setObj&&setObj[t]; if(!h||!h.hero||found) return;
    if(bstatN(h.widgetLv)>1) found={name:h.hero};
  });
  if(!found) return '<span style="font-size:11px;color:var(--text3)">—</span>';
  var col = (mode==='def')?'#6ab0ff':'var(--accent2)';
  return '<span style="display:inline-flex;align-items:center;gap:5px;font-size:11.5px;color:var(--text2)">'
    +'<span style="width:7px;height:7px;border-radius:50%;background:'+col+';flex-shrink:0"></span>'+bstatEsc(found.name)+'</span>';
}
// Compact tier readout for the rankings row, e.g. "11.3/11.3/11.0".
function bstatTierSummary(tiers){
  return BSTAT_TYPES.map(function(t){ return (tiers&&tiers[t])?String(tiers[t]).replace(/\.0$/,''):'—'; }).join('/');
}
function bstatCap(v){ v=bstatN(v); if(!v) return '—'; if(v>=1000000) return (v/1000000).toFixed(2)+'M'; if(v>=1000) return Math.round(v/1000)+'K'; return String(v); }
function bstatEsc(s){ return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }

// ══════════════════ MY PROGRESS ══════════════════
// Re-score every saved snapshot under CURRENT weights, so the trend is like-for-like even
// after the weights change. The stored per-snapshot score is what it was scored at the time;
// the "now" column re-runs it under today's weights.
function bstatRenderProg(){
  var host=document.getElementById('bstatProg'); if(!host) return;
  var mine=BSTAT.mine;
  if(!mine || !Array.isArray(mine.history) || !mine.history.length){
    host.innerHTML='<div style="color:var(--text3);padding:8px 0">No saved uploads yet. Save your stats and your progress trend will appear here.</div>';
    return;
  }
  var w=BSTAT.weights||null;
  var hist=mine.history.slice();
  // re-score each snapshot under current weights
  var reAtk=[], reDef=[];
  hist.forEach(function(h){
    if(w){ var sc=bstatScoreLocal({troops:h.troops,tiers:h.tiers,rallyCap:h.rallyCap,heroesOff:h.heroesOff,heroesDef:h.heroesDef}, w); reAtk.push(sc.atk); reDef.push(sc.def); }
    else { reAtk.push(bstatN(h.scoreAtk)); reDef.push(bstatN(h.scoreDef)); }
  });
  var html='';
  html+='<div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:18px">';
  html+=bstatSpark('Attack score', reAtk);
  html+=bstatSpark('Defense score', reDef);
  html+='</div>';
  // table
  html+='<div class="bstatTblWrap"><table class="bstatTbl"><thead><tr>'
    +'<th>Saved</th><th>Attack (now)</th><th>Defense (now)</th><th>Rally cap</th><th>Tiers</th><th>Weights then</th></tr></thead><tbody>';
  for(var i=hist.length-1;i>=0;i--){ var h=hist[i];
    html+='<tr><td class="bstatNum">'+bstatDate(h.savedAt)+'</td>'
      +'<td class="bstatNum atk">'+reAtk[i]+'</td>'
      +'<td class="bstatNum def">'+reDef[i]+'</td>'
      +'<td class="bstatNum">'+bstatCap(h.rallyCap)+'</td>'
      +'<td class="bstatNum" style="font-size:11px">'+bstatTierSummary(h.tiers)+'</td>'
      +'<td><span class="bstatChip'+((BSTAT.weights&&h.weightsVer===BSTAT.weights.ver)?' on':'')+'">v'+bstatN(h.weightsVer)+'</span></td></tr>';
  }
  html+='</tbody></table></div>';
  host.innerHTML=html;
}
function bstatSpark(label, arr){
  var max=Math.max.apply(null, arr.concat([1]));
  var bars=arr.map(function(v,i){ var h=Math.max(3,Math.round(v/max*100)); var last=(i===arr.length-1);
    return '<div style="flex:1;border-radius:2px 2px 0 0;min-height:3px;height:'+h+'%;background:'+(last?'linear-gradient(180deg,var(--gold),rgba(217,166,72,.25))':'linear-gradient(180deg,var(--accent2),rgba(224,141,94,.2))')+'"></div>';
  }).join('');
  var first=arr.length?arr[0]:0, now=arr.length?arr[arr.length-1]:0;
  return '<div style="background:var(--bg3);border:1px solid var(--border);border-radius:8px;padding:15px">'
    +'<div class="bstatBigL" style="margin-bottom:9px">'+label+' — last '+arr.length+'</div>'
    +'<div style="display:flex;align-items:flex-end;gap:3px;height:34px">'+bars+'</div>'
    +'<div style="display:flex;justify-content:space-between;font-family:var(--mono);font-size:11px;color:var(--text3);margin-top:7px"><span>'+first+'</span><span style="color:var(--gold)">'+now+' now</span></div></div>';
}
function bstatDate(ms){ if(!ms) return '—'; var d=new Date(ms); var mo=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']; return d.getUTCDate()+' '+mo[d.getUTCMonth()]; }

// ══════════════════ WEIGHTS ══════════════════
function bstatRenderWeights(){
  var host=document.getElementById('bstatWtBody'); if(!host) return;
  var w=BSTAT.weights;
  if(!w){ host.innerHTML='<div style="color:var(--text3);padding:8px 0">Weights not loaded.</div>'; return; }
  document.getElementById('bstatWtVer').textContent='v'+bstatN(w.ver);
  var ed=BSTAT.wtEditing;
  var isAdm=(typeof isAdmin==='function'&&isAdmin());
  var editBtn=document.getElementById('bstatWtEditBtn');
  if(editBtn){ editBtn.style.display=isAdm?'':'none'; editBtn.textContent=ed?'💾 Save weights':'🔓 Unlock to edit'; }
  var ro = ed ? '' : ' readonly style="opacity:.65;pointer-events:none"';
  function row(path,label,val,desc){
    return '<div class="bstatWtRow"><span class="bstatWtL">'+label+'</span>'
      +'<input data-wt="'+path+'" value="'+val+'"'+ro+'>'
      +'<span class="bstatWtD">'+desc+'</span></div>';
  }
  var h='';
  var rA = w.ratioAtk || w.ratio || {infantry:50,cavalry:20,archer:30};
  var rD = w.ratioDef || {infantry:60,cavalry:40,archer:0};
  function ratioBar(r){
    return '<div style="display:flex;height:32px;border-radius:6px;overflow:hidden;border:1px solid var(--border);margin-bottom:8px">'
      +'<div style="display:flex;align-items:center;justify-content:center;font-family:var(--mono);font-size:12px;font-weight:600;color:#fff;background:rgba(224,141,94,.75);width:'+r.infantry+'%">'+r.infantry+'% INF</div>'
      +(r.cavalry>0?'<div style="display:flex;align-items:center;justify-content:center;font-family:var(--mono);font-size:12px;font-weight:600;color:#fff;background:rgba(106,176,255,.6);width:'+r.cavalry+'%">'+r.cavalry+'%</div>':'')
      +(r.archer>0?'<div style="display:flex;align-items:center;justify-content:center;font-family:var(--mono);font-size:12px;font-weight:600;color:#fff;background:rgba(46,204,113,.6);width:'+r.archer+'%">'+r.archer+'% ARC</div>':'')
      +'</div>';
  }
  h+='<div class="bstatSecT">Attack march ratio</div>';
  h+='<div style="font-size:11.5px;color:var(--text3);margin-bottom:6px">The mix your rallies march. Drives the <span style="color:var(--accent2)">attack</span> score.</div>';
  h+=ratioBar(rA);
  h+=row('ratioAtk.infantry','Infantry %',rA.infantry,'Share of every rally')
    + row('ratioAtk.cavalry','Cavalry %',rA.cavalry,'')
    + row('ratioAtk.archer','Archer %',rA.archer,'Should sum to ~100');
  h+='<div class="bstatSecT" style="margin-top:18px">Defense wall ratio</div>';
  h+='<div style="font-size:11.5px;color:var(--text3);margin-bottom:6px">The mix you garrison/wall with — usually no archers. Drives the <span style="color:#6ab0ff">defense</span> score.</div>';
  h+=ratioBar(rD);
  h+=row('ratioDef.infantry','Infantry %',rD.infantry,'Share of the wall')
    + row('ratioDef.cavalry','Cavalry %',rD.cavalry,'')
    + row('ratioDef.archer','Archer %',rD.archer,'Usually 0 on defense');
  h+='<div class="bstatSecT">Base stats &amp; widgets</div>';
  h+='<div style="font-size:11.5px;color:var(--text3);margin-bottom:8px;line-height:1.6">'
    +'Tier base stats come straight from the authoritative table (T9\u2013T11 \u00d7 TG0\u20135) and are not tunable \u2014 they are game data. '
    +'Widget bonuses use the confirmed 1\u201310 curve (lv1=0 \u2026 lv10=15%). These are baked into the engine, not weights.</div>';
  h+='<div class="bstatSecT">Capacity</div>';
  h+=row('capMedian','Median rally size',w.capMedian,'The \u221a-capacity baseline \u2014 a typical rally sits at \u00d71.00');
  h+='<div class="bstatSecT">Display</div>';
  h+=row('scale','Score scale',w.scale,'Cosmetic \u2014 shrinks the headline so a strong leader reads ~100\u2013200');
  h+='<div class="bstatWarn" style="margin-top:16px"><b>Now backed by the real formula.</b> The engine uses the documented kill-formula factors (A = attack\u00d7lethality, D = defense\u00d7health) weighted by authoritative base stats. What is left to tune here is just the march ratios and the display scale \u2014 the heavy maths is no longer guesswork.</div>';
  host.innerHTML=h;
}
function bstatWtToggleEdit(){
  if(!(typeof isAdmin==='function'&&isAdmin())){ if(typeof toast==='function') toast('Only admin can edit weights.'); return; }
  if(!BSTAT.wtEditing){ BSTAT.wtEditing=true; bstatRenderWeights(); return; }
  // Saving: gather inputs into a fresh weights object, bump ver, PUT it.
  var w=JSON.parse(JSON.stringify(BSTAT.weights));
  var inputs=document.querySelectorAll('#bstatWtBody input[data-wt]');
  for(var i=0;i<inputs.length;i++){
    var path=inputs[i].getAttribute('data-wt').split('.');
    var val=Number(inputs[i].value); if(!isFinite(val)) continue;
    if(path.length===2){ if(!w[path[0]]) w[path[0]]={}; w[path[0]][path[1]]=val; }
    else { w[path[0]]=val; }
  }
  w.ver = bstatN(BSTAT.weights.ver)+1;
  var btn=document.getElementById('bstatWtEditBtn'); btn.disabled=true; btn.textContent='Saving…';
  fetch(bstatApiBase()+'/state', {
    method:'PUT', headers: stateHeaders({'Content-Type':'application/json'}),
    body: JSON.stringify({ _baseRev:(typeof syncRev!=='undefined'?syncRev:0), patch:{ bstatWeights:w }, _client:(typeof SYNC_CLIENT_ID!=='undefined'?SYNC_CLIENT_ID:null) })
  }).then(function(r){ return r.json(); }).then(function(d){
    btn.disabled=false;
    if(d && d.ok!==false){ BSTAT.wtEditing=false; if(typeof toast==='function') toast('Weights saved. All scores re-calculated.'); BSTAT.loaded=false; bstatLoad(); bstatRenderWeights(); }
    else { btn.textContent='💾 Save weights'; if(typeof toast==='function') toast('Save failed'+(d&&d.error?': '+d.error:'')); }
  }).catch(function(){ btn.disabled=false; btn.textContent='💾 Save weights'; if(typeof toast==='function') toast('Save failed.'); });
}

// ══════════════════════════════════════════════════════════
// ENEMY SCOUT  (front-end; mock data — live jeabslist proxy is Phase 2)
// ══════════════════════════════════════════════════════════
var SCOUT = { kid:"924", view:"overview", board:"power", showAll:false, expanded:{} };

var SCOUT_TCTOTG = function(tc){ return Math.max(1, Math.min(9, 4 + Math.floor((tc-50)/5))); };
var SCOUT_WHALE = 700e6;      // >= this power = whale
var SCOUT_RALLY = 2700;       // >= this mystic = potential rally leader
var SCOUT_BOARDS = [
 {key:"power",t:3,label:"Personal Power"},{key:"kills",t:4,label:"Kill Count"},{key:"tc",t:5,label:"Town Center"},
 {key:"heroPower",t:7,label:"Hero Power"},{key:"heroTotal",t:8,label:"Hero Total"},{key:"petPower",t:16,label:"Pet Power"},
 {key:"mystic",t:20,label:"Mystic Trial"},{key:"coliseum",t:21,label:"Coliseum"},{key:"forest",t:22,label:"Forest of Life"},
 {key:"crystal",t:23,label:"Crystal Cave"},{key:"nexus",t:24,label:"Knowledge Nexus"},{key:"molten",t:25,label:"Molten Fort"},
 {key:"radiant",t:26,label:"Radiant Spire"},{key:"masterTotal",t:29,label:"Master Total"}
];
var SCOUT_BIGNUM = {power:1,kills:1,heroPower:1,heroTotal:1,petPower:1,masterTotal:1};

var SCOUT_DATA = {
 "924":{name:"Jenkins",snapshot:"2h ago",grade:"A",grades:{Whales:"A",Spending:"A+",Lethality:"A",Activity:"A"},tracked:172,
   kvk:{prep_wins:1,prep_losses:7,castles_taken:0,castles_lost:4,king:"Massa Disasta",reigns:19,sovereign:true,
     matchups:[{kid:"812",name:"Ironhold",grade:"A",power:1.71e9,result:"loss",note:"crushed in battle phase"},
       {kid:"1190",name:"Larkspur",grade:"C",power:0.62e9,result:"win",note:"rolled a weak kingdom"},
       {kid:"655",name:"Verdance",grade:"B",power:0.98e9,result:"loss",note:"lost sovereign mid-season"},
       {kid:"1402",name:"Ashfall",grade:"D",power:0.41e9,result:"win",note:"stomped, no contest"},
       {kid:"903",name:"Stormgate",grade:"A",power:1.55e9,result:"loss",note:"wiped, worst result"}]},
   players:[
     {n:"Massa Disasta",a:"ACE",fid:"116917976",power:1604481767,kills:413967990,tc:70,heroPower:19200000,heroTotal:126900000,petPower:38700000,mystic:3181,coliseum:769,forest:333,crystal:449,nexus:314,molten:480,radiant:794,masterTotal:21200000,vip:12},
     {n:"Tom & Jerry",a:"SUN",fid:"130928577",power:761800000,kills:301200000,tc:67,heroPower:19000000,heroTotal:97000000,petPower:32800000,mystic:2939,coliseum:745,forest:302,crystal:381,nexus:310,molten:433,radiant:730,masterTotal:14300000,vip:12},
     {n:"Sadden",a:"OLS",fid:"115239504",power:753500000,kills:288400000,tc:65,heroPower:17000000,heroTotal:94200000,petPower:30300000,mystic:2788,coliseum:678,forest:283,crystal:385,nexus:307,molten:425,radiant:710,masterTotal:12900000,vip:11},
     {n:"Rick",a:"ACE",fid:"136599431",power:684300000,kills:150900000,tc:67,heroPower:18800000,heroTotal:94600000,petPower:32700000,mystic:2885,coliseum:721,forest:307,crystal:367,nexus:316,molten:433,radiant:736,masterTotal:15200000,vip:11},
     {n:"SuperMario",a:"ACE",fid:"128328080",power:682200000,kills:142800000,tc:66,heroPower:19200000,heroTotal:100600000,petPower:32900000,mystic:2781,coliseum:702,forest:247,crystal:394,nexus:310,molten:434,radiant:694,masterTotal:18800000,vip:12},
     {n:"Smurfy",a:"ACE",fid:"134223697",power:676900000,kills:198300000,tc:70,heroPower:18600000,heroTotal:96100000,petPower:34300000,mystic:2922,coliseum:713,forest:304,crystal:407,nexus:310,molten:439,radiant:739,masterTotal:18300000,vip:12},
     {n:"Aura",a:"ACE",fid:"138008721",power:650700000,kills:121400000,tc:65,heroPower:18000000,heroTotal:92200000,petPower:28000000,mystic:2812,coliseum:717,forest:270,crystal:365,nexus:304,molten:403,radiant:681,masterTotal:13500000,vip:11},
     {n:"Bye Mate",a:"ACE",fid:"138320052",power:570300000,kills:95400000,tc:68,heroPower:17800000,heroTotal:80500000,petPower:30000000,mystic:2700,coliseum:654,forest:269,crystal:378,nexus:308,molten:404,radiant:685,masterTotal:15800000,vip:10},
     {n:"Astronaut Zed",a:"ACE",fid:"136534279",power:569800000,kills:88100000,tc:66,heroPower:14200000,heroTotal:69800000,petPower:21400000,mystic:2560,coliseum:601,forest:215,crystal:311,nexus:281,molten:372,radiant:598,masterTotal:11400000,vip:11},
     {n:"SteveWeinberg",a:"OLS",fid:"137533305",power:569600000,kills:130200000,tc:70,heroPower:14100000,heroTotal:81000000,petPower:24700000,mystic:2572,coliseum:609,forest:239,crystal:334,nexus:297,molten:391,radiant:625,masterTotal:11900000,vip:10},
     {n:"Gollum",a:"ACE",fid:"122790571",power:540200000,kills:76400000,tc:64,heroPower:17700000,heroTotal:83100000,petPower:21900000,mystic:2630,coliseum:638,forest:214,crystal:388,nexus:302,molten:408,radiant:642,masterTotal:13100000,vip:10},
     {n:"Mustachio",a:"ACE",fid:"137573332",power:512800000,kills:69200000,tc:65,heroPower:15100000,heroTotal:77200000,petPower:24900000,mystic:2617,coliseum:652,forest:233,crystal:356,nexus:288,molten:386,radiant:645,masterTotal:13500000,vip:10},
     {n:"Uhtred",a:"ACE",fid:"138336358",power:520400000,kills:71300000,tc:69,heroPower:13900000,heroTotal:71400000,petPower:23500000,mystic:2552,coliseum:608,forest:228,crystal:338,nexus:313,molten:384,radiant:629,masterTotal:12600000,vip:10},
     {n:"Nollo",a:"ACE",fid:"138418386",power:472900000,kills:64100000,tc:66,heroPower:16400000,heroTotal:80700000,petPower:26300000,mystic:2578,coliseum:668,forest:242,crystal:302,nexus:287,molten:381,radiant:639,masterTotal:14700000,vip:10}
   ]},
 "936":{name:"Doom Zebra",snapshot:"5h ago",grade:"F",grades:{Whales:"F",Spending:"F",Lethality:"F",Activity:"F"},tracked:172,
   kvk:{prep_wins:3,prep_losses:5,castles_taken:1,castles_lost:3,king:"nightmare",reigns:6,sovereign:false,
     matchups:[{kid:"1201",name:"Frostvale",grade:"D",power:0.34e9,result:"win",note:"close"},{kid:"770",name:"Emberfall",grade:"B",power:0.91e9,result:"loss",note:"outmatched"}]},
   players:[
     {n:"nightmare",a:"CRW",fid:"135671969",power:310042636,kills:120400000,tc:55,heroPower:9200000,heroTotal:48000000,petPower:14100000,mystic:2210,coliseum:540,forest:180,crystal:260,nexus:190,molten:280,radiant:430,masterTotal:9100000,vip:10},
     {n:"AZA",a:"CRW",fid:"134426917",power:291243993,kills:98200000,tc:55,heroPower:8800000,heroTotal:46000000,petPower:13600000,mystic:2180,coliseum:512,forest:172,crystal:250,nexus:185,molten:270,radiant:410,masterTotal:8700000,vip:9},
     {n:"Mini Killa",a:"CRW",fid:"141204426",power:253945718,kills:110300000,tc:50,heroPower:8200000,heroTotal:42000000,petPower:12100000,mystic:2010,coliseum:498,forest:160,crystal:230,nexus:170,molten:250,radiant:390,masterTotal:7800000,vip:10}
   ]},
 "1057":{name:"your kingdom",snapshot:"today",grade:"B",own:true,grades:{Whales:"B",Spending:"B",Lethality:"B",Activity:"A"},tracked:50,
   kvk:{prep_wins:4,prep_losses:4,castles_taken:2,castles_lost:2,king:"Olaf",reigns:5,sovereign:true,matchups:[]},
   players:[
     {n:"Olaf",a:"FIR",fid:"158134757",power:470400000,kills:171100000,tc:55,heroPower:14000000,heroTotal:70000000,petPower:20000000,mystic:2518,coliseum:620,forest:210,crystal:300,nexus:220,molten:320,radiant:470,masterTotal:11000000,vip:12},
     {n:"Ragnar",a:"FIR",fid:"151002211",power:445200000,kills:158300000,tc:55,heroPower:13500000,heroTotal:67000000,petPower:19000000,mystic:2470,coliseum:598,forest:200,crystal:290,nexus:215,molten:310,radiant:450,masterTotal:10500000,vip:11},
     {n:"Freya",a:"FIR",fid:"152880044",power:421900000,kills:142100000,tc:55,heroPower:13000000,heroTotal:64000000,petPower:18000000,mystic:2440,coliseum:572,forest:190,crystal:280,nexus:210,molten:300,radiant:430,masterTotal:10000000,vip:11},
     {n:"Bjorn",a:"FIR",fid:"153771290",power:398600000,kills:133700000,tc:54,heroPower:12500000,heroTotal:61000000,petPower:17000000,mystic:2390,coliseum:551,forest:180,crystal:270,nexus:205,molten:290,radiant:410,masterTotal:9500000,vip:10},
     {n:"Sigrid",a:"FIR",fid:"154662108",power:376400000,kills:120900000,tc:54,heroPower:12000000,heroTotal:58000000,petPower:16000000,mystic:2350,coliseum:530,forest:170,crystal:260,nexus:200,molten:280,radiant:390,masterTotal:9000000,vip:10},
     {n:"Ivar",a:"FIR",fid:"155553017",power:352800000,kills:108400000,tc:54,heroPower:11500000,heroTotal:55000000,petPower:15000000,mystic:2300,coliseum:508,forest:160,crystal:250,nexus:195,molten:270,radiant:370,masterTotal:8500000,vip:10}
   ]}
};

function scoutFmt(v,key){
  if(v===undefined||v===null)return "-";
  if(key==="mystic")return (v/1000).toFixed(3);
  if(!SCOUT_BIGNUM[key])return String(v);
  if(v>=1e9)return (v/1e9).toFixed(2)+"B";
  if(v>=1e6){var m=v/1e6;return (m>=100?Math.round(m):Math.round(m*10)/10)+"M";}
  return v.toLocaleString();
}
function scoutOwnTopPower(){ return Math.max.apply(null, SCOUT_DATA["1057"].players.map(function(p){return p.power;})); }
function scoutOwnTopName(){ var ps=SCOUT_DATA["1057"].players; return ps.slice().sort(function(a,b){return b.power-a.power;})[0].n; }
var SCOUT_GR = {"A+":9,"A":8,"B":6,"C":4,"D":2,"F":0};

function scoutAnalyze(k){
  var Y = SCOUT_DATA["1057"];
  var top = Math.max.apply(null,k.players.map(function(p){return p.power;}));
  var yTop = scoutOwnTopPower();
  var gap = top/yTop;
  // alliance blocks
  var m={}; k.players.forEach(function(p){var b=m[p.a]||(m[p.a]={name:p.a,players:[],power:0,whales:0,rally:0});b.players.push(p);b.power+=p.power;if(p.power>=SCOUT_WHALE)b.whales++;if(p.mystic>=SCOUT_RALLY)b.rally++;});
  var blocks=Object.keys(m).map(function(n){var b=m[n];b.count=b.players.length;b.top=Math.max.apply(null,b.players.map(function(p){return p.power;}));b.avgMystic=Math.round(b.players.reduce(function(s,p){return s+p.mystic;},0)/b.count);return b;}).sort(function(a,b){return b.power-a.power;});
  // TG countdown
  var tg={}; k.players.forEach(function(p){var t=SCOUT_TCTOTG(p.tc);tg[t]=(tg[t]||0)+1;});
  var tgRows=Object.keys(tg).map(Number).sort(function(a,b){return b-a;}).map(function(t){return {tg:t,tc:50+(t-4)*5,count:tg[t]};});
  // rally leaders
  var rallyEnemy=k.players.filter(function(p){return p.mystic>=SCOUT_RALLY;}).length;
  var rallyOurs=Y.players.filter(function(p){return p.mystic>=SCOUT_RALLY;}).length;
  // farm target: active-ish, no whales, lowest power, >=2 players (mock has no "active" flag; use no-whale + not-strongest)
  var farm=blocks.filter(function(b){return b.whales===0 && b.count>=2;}).sort(function(a,b){return a.power-b.power;})[0]
        || blocks.filter(function(b){return b.name!==blocks[0].name;}).sort(function(a,b){return a.power-b.power;})[0];
  // verdict
  var verdict = gap>=2.5?"SEVERE":gap>=1.5?"HIGH":gap>=1.0?"EVEN":"FAVORABLE";
  var vcolor  = gap>=1.5?"var(--enemy)":gap>=1.0?"var(--gold)":"var(--green)";
  // tactical CALL (one-liner)
  var strongest=blocks[0];
  var call = "Do NOT rally "+k.players[0].n+" or the "+strongest.name+" bloc. Farm "+
    blocks.filter(function(b){return b.whales===0;}).map(function(b){return b.name;}).slice(0,2).join(" & ")+" — active but no whale backing.";
  return {top:top,yTop:yTop,gap:gap,blocks:blocks,strongest:strongest,tgRows:tgRows,rallyEnemy:rallyEnemy,rallyOurs:rallyOurs,farm:farm,verdict:verdict,vcolor:vcolor,call:call};
}

// ── init / render ──
function scoutInit(){
  var kEl=document.getElementById('scoutKid'); if(kEl && !kEl.value) kEl.value=SCOUT.kid;
  scoutRun();
}
function scoutRun(){
  var kid=String((document.getElementById('scoutKid')||{}).value||SCOUT.kid).trim();
  if(!/^[0-9]+$/.test(kid)){ document.getElementById('scoutBody').innerHTML='<div class="card"><div style="text-align:center;padding:30px;color:var(--text3)">Enter a kingdom number.</div></div>'; return; }
  SCOUT.kid=kid; SCOUT.showAll=false; SCOUT.expanded={};
  document.getElementById('scoutSubtabs').innerHTML='';
  document.getElementById('scoutBody').innerHTML='<div class="card"><div style="text-align:center;padding:30px;color:var(--text3)"><div style="width:26px;height:26px;border:3px solid var(--border);border-top-color:var(--gold);border-radius:50%;animation:syncspin .9s linear infinite;margin:0 auto 12px"></div>Scouting Kingdom '+kid+'…</div></div>';
  scoutLoadLive(kid);
}

// Pull live data from the Phase 2 proxy, assemble into the shape the renderers expect,
// and fall back to sample data if the proxy is unreachable (e.g. jeabslist blocks Worker IPs).
function scoutLoadLive(kid){
  var boardTypes = SCOUT_BOARDS.map(function(b){return b;});
  var jget = function(path){ return fetch(path, { headers: stateHeaders() }).then(function(r){ return r.json(); }); };

  // 1) kingdom overview (grades, kvk, alliances) + matchups + the core boards
  Promise.all([
    jget('/scout/kingdom?kid='+kid),
    jget('/scout/matchups?kid='+kid),
    jget('/scout/board?kid='+kid+'&type=3')   // Personal Power = the roster spine
  ]).then(function(res){
    var kd=res[0], mm=res[1], pb=res[2];
    if(kd && kd.ok){ SCOUT_RETRY=0; }
    if(kd && kd.queued){ return scoutQueuedRetry(kid); }
    if(!kd || !kd.ok){ return scoutLiveFail(kid, (kd&&kd.error)||'kingdom fetch failed'); }
    var K = kd.data || {};
    // roster: from personal-power board (rank + player_id + score), enrich name/alliance from top_players if present
    var enrich = {};
    (K.top_players||K.players||[]).forEach(function(p){ var id=String(p.player_id||p.fid||p.id||''); if(id) enrich[id]=p; });
    var roster = ((pb&&pb.ok&&pb.data&&pb.data.entries)||[]).map(function(e){
      var id=String(e.player_id||e.uid||''); var ex=enrich[id]||{};
      return {
        n: ex.username||ex.name||('#'+id), a: ex.alliance_abbr||ex.alliance||ex.tag||'—', fid:id,
        power: e.score||ex.power||0, mystic:ex.mystic_trial_score||0, kills:ex.kills||0,
        tc: ex.town_hall_level||ex.tc||0, vip: ex.vip_label||ex.vip||0
      };
    });
    // if board gave nothing, fall back to top_players
    if(!roster.length && (K.top_players||[]).length){
      roster = K.top_players.map(function(p){ return {n:p.username||('#'+p.player_id),a:p.alliance_abbr||'—',fid:String(p.player_id),power:p.power||0,mystic:p.mystic_trial_score||0,kills:p.kills||0,tc:p.town_hall_level||0,vip:p.vip_label||0}; });
    }
    var kvkSrc = K.kvk||{};
    var matchups = ((mm&&mm.ok&&mm.data)|| kvkSrc.matchups || []);
    if(matchups && matchups.entries) matchups=matchups.entries;
    var mapped = (Array.isArray(matchups)?matchups:[]).map(function(o){
      return { kid:String(o.opponent_kid||o.kid||o.kingdom||'?'), name:o.opponent_name||o.name||'', grade:o.opponent_grade||o.grade||'?',
               power:o.opponent_power||o.power||0, result:(o.result||o.outcome||'').toLowerCase(), note:o.note||'' };
    });
    SCOUT_DATA[kid] = {
      name: K.name||K.kingdom_name||('K'+kid), snapshot: scoutAgo(K.snapshot||K.fetched_at||(pb&&pb.data&&pb.data.fetched_at)),
      grade: (K.grades&&K.grades.overall)||K.grade||'?',
      grades: scoutGrades(K.grades),
      tracked: K.tracked_players||K.tracked||roster.length,
      kvk: { prep_wins:kvkSrc.prep_wins||0, prep_losses:kvkSrc.prep_losses||0, castles_taken:kvkSrc.castles_taken||0,
             castles_lost:kvkSrc.castles_lost||0, king:kvkSrc.king_name||kvkSrc.king||'—', reigns:kvkSrc.reign_count||0,
             sovereign:!!kvkSrc.sovereign, matchups:mapped },
      players: roster.length?roster:(SCOUT_DATA[kid]?SCOUT_DATA[kid].players:[]),
      _live:true
    };
    // lazily pull the other boards so Player Board re-rank has real values (best-effort)
    scoutLoadBoards(kid, boardTypes);
    scoutRenderSubtabs(); scoutRenderView();
  }).catch(function(e){ scoutLiveFail(kid, e.message); });
}

var SCOUT_RETRY=0;
function scoutQueuedRetry(kid){
  SCOUT_RETRY++;
  if(SCOUT_RETRY>6){ SCOUT_RETRY=0; document.getElementById('scoutBody').innerHTML='<div class="card" style="border-color:rgba(224,140,60,.4)"><div style="color:#e0a05e;font-size:12.5px">⏳ Kingdom '+kid+' was queued for the relay but hasn\\'t come back yet. The Oracle relay may not be running, or jeabslist is slow. Try Scout again in a minute.</div></div>'; return; }
  document.getElementById('scoutBody').innerHTML='<div class="card"><div style="text-align:center;padding:30px;color:var(--text3)"><div style="width:26px;height:26px;border:3px solid var(--border);border-top-color:var(--gold);border-radius:50%;animation:syncspin .9s linear infinite;margin:0 auto 12px"></div>First scout of Kingdom '+kid+' — the relay is fetching it from jeabslist.<br><span class="scoutMuted">Auto-retrying… ('+SCOUT_RETRY+'/6)</span></div></div>';
  setTimeout(function(){ scoutLoadLive(kid); }, 6000);
}
function scoutLoadBoards(kid, boards){
  // enrich each player with every board's score, matched by fid — best effort, non-blocking
  var byId={}; (SCOUT_DATA[kid].players||[]).forEach(function(p){ byId[p.fid]=p; });
  boards.forEach(function(b){
    if(b.key==='power') return; // already have it
    fetch('/scout/board?kid='+kid+'&type='+b.t,{headers:stateHeaders()}).then(function(r){return r.json();}).then(function(d){
      if(d&&d.ok&&d.data&&d.data.entries){ d.data.entries.forEach(function(e){ var p=byId[String(e.player_id)]; if(p) p[b.key]=e.score; }); }
    }).catch(function(){});
  });
}

function scoutGrades(g){
  g=g||{};
  return [["Whales",g.whales||g.Whales||"?"],["Spending",g.spending||g.Spending||"?"],["Lethality",g.lethality||g.Lethality||"?"],["Activity",g.activity||g.Activity||"?"]]
    .reduce(function(o,x){o[x[0]]=x[1];return o;},{});
}
function scoutAgo(ts){
  if(!ts) return 'unknown';
  if(typeof ts==='string' && ts.indexOf('ago')>-1) return ts;
  var t=Date.parse(ts); if(isNaN(t)) return String(ts);
  var m=Math.round((Date.now()-t)/60000);
  if(m<60) return m+'m ago'; var h=Math.round(m/60); if(h<48) return h+'h ago'; return Math.round(h/24)+'d ago';
}
function scoutLiveFail(kid, reason){
  // graceful fallback: use sample data if we have it, else show the error
  if(SCOUT_DATA[kid] && !SCOUT_DATA[kid]._live){
    document.getElementById('scoutBody').innerHTML='<div class="card" style="border-color:rgba(224,140,60,.4)"><div style="color:#e0a05e;font-size:12.5px">⚠ Live data unavailable ('+reason+') — showing sample data. This usually means jeabslist is unreachable from the Worker (datacenter-IP block); the fix is the off-platform relay we discussed.</div></div>';
    SCOUT.showAll=false; SCOUT.expanded={}; scoutRenderSubtabs(); scoutRenderView(); return;
  }
  document.getElementById('scoutBody').innerHTML='<div class="card"><div style="text-align:center;padding:30px;color:#ff9a9a"><div style="font-size:26px">⚠</div><div style="margin-top:8px">Could not scout Kingdom '+kid+'</div><div class="scoutMuted" style="margin-top:6px">'+reason+'</div><div class="scoutMuted" style="margin-top:6px">If every scout fails, jeabslist is likely blocking the Worker IP — needs the off-platform relay.</div></div></div>';
}
function scoutSetView(v){ SCOUT.view=v; scoutRenderSubtabs(); scoutRenderView(); }
function scoutRenderSubtabs(){
  var tabs=[["overview","⚑ Threat Overview","Verdict · rally · TG · KvK"],["matchup","⚔ Matchup","5v5 · compare · alliances"],["board","☰ Player Board","Top 100 · re-rank"]];
  document.getElementById('scoutSubtabs').innerHTML = tabs.map(function(t){var on=SCOUT.view===t[0];
    return '<div class="scoutTab'+(on?' on':'')+'" onclick="scoutSetView(\\''+t[0]+'\\')"><div class="scoutTabT">'+t[1]+'</div><div class="scoutTabS">'+t[2]+'</div></div>';
  }).join('');
}
function scoutRenderView(){
  if(SCOUT.view==="overview") scoutRenderOverview();
  else if(SCOUT.view==="matchup") scoutRenderMatchup();
  else scoutRenderBoard();
}

// ── VIEW 1: THREAT OVERVIEW ──
function scoutRenderOverview(){
  var k=SCOUT_DATA[SCOUT.kid], A=scoutAnalyze(k);
  var gradeCells=["Whales","Spending","Lethality","Activity"].map(function(g){
    return '<div class="scoutGrade"><div class="scoutGradeL">'+g.toUpperCase()+'</div><div class="scoutGradeV">'+k.grades[g]+'</div></div>';
  }).join('');
  var tgMax=Math.max.apply(null,A.tgRows.map(function(r){return r.count;}));
  var tgRows=A.tgRows.map(function(r){
    return '<div class="scoutTgRow"><span class="scoutTgL">TG'+r.tg+'</span><div class="scoutTgBar"><div class="scoutTgFill" style="width:'+(r.count/tgMax*100)+'%"></div></div><span class="scoutTgN">'+r.count+'</span></div>';
  }).join('');
  var mm=k.kvk;
  var body=''
  // header + threat
  +'<div class="card scoutHead">'
  +  '<div class="scoutHeadL">'
  +    '<div class="scoutShield">'+SCOUT.kid+'</div>'
  +    '<div><div class="scoutKName">'+SCOUT.kid+' · '+k.name.toUpperCase()+'</div>'
  +      '<div class="scoutChip">'+k.tracked+' tracked</div> <div class="scoutChip warn">⚠ snapshot '+k.snapshot+' — stale</div></div>'
  +  '</div>'
  +  '<div class="scoutThreat"><div class="scoutThreatL">THREAT LEVEL</div><div class="scoutVerdict" style="color:'+A.vcolor+'">'+A.verdict+'</div>'
  +    '<div class="scoutGap" style="color:'+A.vcolor+'">'+A.gap.toFixed(1)+'x</div>'
  +    '<div class="scoutGapSub">their #1 outweighs ours<br><span class="mono">'+scoutFmt(A.top,"power")+' enemy #1 · '+scoutFmt(A.yTop,"power")+' ours</span></div>'
  +  '</div>'
  +'</div>'
  // grades + call
  +'<div class="card">'
  +  '<div class="scoutGrades">'+gradeCells+'</div>'
  +  '<div class="scoutCall"><span class="scoutCallTag">CALL</span> '+A.call+'</div>'
  +'</div>'
  // rally leaders
  +'<div class="card"><div class="sec-title">Potential rally leaders</div>'
  +  '<div class="scoutRally"><div class="scoutRallyCell enemy"><div class="scoutRallyN">'+A.rallyEnemy+'</div><div class="scoutRallyL">Enemy</div></div>'
  +    '<div class="scoutVs">vs</div>'
  +    '<div class="scoutRallyCell ours"><div class="scoutRallyN">'+A.rallyOurs+'</div><div class="scoutRallyL">Ours</div></div></div>'
  +  '<div class="scoutMuted">Governors capable of leading a full rally (mystic trial ≥ '+(SCOUT_RALLY/1000).toFixed(3)+' — tunable).</div>'
  +'</div>'
  // TG countdown
  +'<div class="card"><div class="sec-title">Troop-grade countdown <span class="scoutMuted" style="margin-left:auto;font-weight:400">'+k.players.length+' tracked</span></div>'
  +  tgRows
  +  '<div class="scoutMuted" style="margin-top:8px;font-style:italic">Mapping: 5 TC per tier (TC70=TG8, TC55=TG5).</div>'
  +'</div>'
  // KvK history
  +'<div class="card"><div class="sec-title">KvK history &amp; reputation</div>'
  +  '<div class="scoutKvkStats">'
  +    '<div class="scoutStat"><div class="scoutStatV" style="color:'+(mm.prep_wins>=mm.prep_losses?'var(--green)':'var(--enemy)')+'">'+mm.prep_wins+'–'+mm.prep_losses+'</div><div class="scoutStatL">Prep record</div></div>'
  +    '<div class="scoutStat"><div class="scoutStatV">'+mm.castles_taken+'</div><div class="scoutStatL">Castles taken</div></div>'
  +    '<div class="scoutStat"><div class="scoutStatV" style="color:'+(mm.castles_lost>0?'var(--enemy)':'var(--green)')+'">'+mm.castles_lost+'</div><div class="scoutStatL">Castles lost</div></div>'
  +  '</div>'
  +  '<div class="scoutKing">'+(mm.sovereign?'<span class="scoutSov">👑 SOVEREIGN</span> ':'')+'Current king: <b>'+mm.king+'</b></div>'
  +  (mm.matchups.length?'<div class="scoutMatchups">'+mm.matchups.map(function(o){var gc=SCOUT_GR[o.grade]>=8?'var(--enemy)':SCOUT_GR[o.grade]>=6?'var(--gold)':'var(--green)';
      return '<div class="scoutMatchup" style="background:'+(o.result==="win"?"rgba(46,204,113,.05)":"rgba(224,69,69,.05)")+'"><span><b>K'+o.kid+'</b> <span class="scoutMuted">'+o.name+'</span></span><span style="color:'+gc+';font-weight:600">'+o.grade+'</span><span style="color:'+(o.result==="win"?"var(--green)":"var(--enemy)")+';text-transform:uppercase;font-weight:600">'+o.result+'</span><span class="scoutMuted" style="text-align:right">'+o.note+'</span></div>';}).join('')+'</div>':'')
  +'</div>'
  // AI brief
  +'<div class="card"><div class="sec-title">AI tactical brief</div>'
  +  '<div class="scoutAiRow"><button class="btn" id="scoutBriefBtn" onclick="scoutGenerateBrief()" style="background:linear-gradient(180deg,#e3c15f,#b8912f);color:#2a1e0a;font-weight:700">✦ Generate tactical brief</button>'
  +  '<span class="scoutMuted">Synthesizes threat level, blocs, KvK record and matchup into a written war plan.</span></div>'
  +  '<div id="scoutBriefOut" style="margin-top:12px"></div>'
  +'</div>';
  document.getElementById('scoutBody').innerHTML=body;
}

// ── VIEW 2: MATCHUP (head-to-head vs 1057) ──
function scoutRenderMatchup(){
  var E=SCOUT_DATA[SCOUT.kid], Y=SCOUT_DATA["1057"];
  function agg(k){var ps=k.players;var s=function(f){return ps.reduce(function(a,p){return a+p[f];},0);};return {topPower:Math.max.apply(null,ps.map(function(p){return p.power;})),totPower:s("power"),avgMystic:Math.round(s("mystic")/ps.length),totKills:s("kills"),grade:k.grade};}
  var ea=agg(E),ya=agg(Y);
  function row(label,ev,yv,key){var eW=ev>yv,yW=yv>ev;return '<div class="scoutH2HRow"><div class="scoutH2HNum" style="color:'+(eW?'var(--enemy)':'var(--text2)')+'">'+(key==="raw"?ev:scoutFmt(ev,key))+'</div><div class="scoutH2HM">'+label+'</div><div class="scoutH2HNum r" style="color:'+(yW?'var(--green)':'var(--text2)')+'">'+(key==="raw"?yv:scoutFmt(yv,key))+'</div></div>';}
  var eTop=E.players.slice().sort(function(a,b){return b.power-a.power;}).slice(0,5);
  var yTop=Y.players.slice().sort(function(a,b){return b.power-a.power;}).slice(0,5);
  var face=''; for(var i=0;i<Math.min(5,eTop.length,yTop.length);i++){var ep=eTop[i],yp=yTop[i],eW=ep.power>yp.power;
    face+='<div class="scoutH2HRow"><div class="scoutH2HNum" style="color:'+(eW?'var(--enemy)':'var(--text2)')+';font-size:12px">'+ep.n+' <span class="scoutMuted">'+scoutFmt(ep.power,"power")+'</span></div><div class="scoutH2HM">#'+(i+1)+'</div><div class="scoutH2HNum r" style="color:'+(!eW?'var(--green)':'var(--text2)')+';font-size:12px"><span class="scoutMuted">'+scoutFmt(yp.power,"power")+'</span> '+yp.n+'</div></div>';}
  var body='<div class="card"><div class="scoutH2HTop"><div class="scoutH2HSide"><div class="scoutH2HK enemy">Kingdom '+SCOUT.kid+'</div><div class="scoutMuted">'+E.name+' · grade '+ea.grade+'</div></div><div class="scoutH2HVs">VS</div><div class="scoutH2HSide r"><div class="scoutH2HK ours">Kingdom 1057</div><div class="scoutMuted">you · grade '+ya.grade+'</div></div></div>'
   +row("Top power",ea.topPower,ya.topPower,"power")+row("Total power",ea.totPower,ya.totPower,"power")+row("Avg mystic",ea.avgMystic,ya.avgMystic,"mystic")+row("Total kills",ea.totKills,ya.totKills,"power")+row("Grade",ea.grade,ya.grade,"raw")
   +'<div class="sec-title" style="margin-top:16px">Top-5 power face-off</div>'+face+'</div>'
   +'<div class="card"><div class="sec-title">Enemy alliance blocs</div>'+scoutAllianceTable(E)+'</div>';
  document.getElementById('scoutBody').innerHTML=body;
}
function scoutAllianceTable(k){
  var A=scoutAnalyze(k);
  return '<div class="scoutTblWrap"><table class="scoutTbl"><thead><tr><th>#</th><th>Ally</th><th>Players</th><th class="num">Avg mystic</th><th class="num">Total power</th></tr></thead><tbody>'
    +A.blocks.map(function(b,i){return '<tr><td class="mono" style="color:var(--text3)">'+(i+1)+'</td><td><span class="scoutAlly'+(i===0?' top':'')+'">'+b.name+'</span></td><td class="scoutMuted">'+b.count+' · '+b.whales+' whale'+(b.whales!==1?'s':'')+'</td><td class="num mono">'+(b.avgMystic/1000).toFixed(3)+'</td><td class="num mono" style="color:'+(i===0?'var(--gold)':'var(--text)')+'">'+scoutFmt(b.power,"power")+'</td></tr>';}).join('')
    +'</tbody></table></div>';
}

// ── VIEW 3: PLAYER BOARD (top 100, re-rank) ──
function scoutRenderBoard(){
  var body='<div class="card"><div class="scoutBoardSel" id="scoutBoardSel"></div><div class="scoutTblWrap"><table class="scoutTbl"><thead><tr><th>#</th><th>Player</th><th>Ally</th><th class="num" id="scoutBoardHead">Power</th><th class="num">TC</th><th class="num">vs #1</th></tr></thead><tbody id="scoutBoardRows"></tbody></table></div><div id="scoutBoardMore" style="text-align:center;margin-top:12px"></div></div>';
  document.getElementById('scoutBody').innerHTML=body;
  document.getElementById('scoutBoardSel').innerHTML='<span class="scoutMuted" style="font-family:var(--head);text-transform:uppercase;font-size:10px;letter-spacing:.06em;margin-right:4px">Rank by</span>'
    +SCOUT_BOARDS.map(function(b){var on=SCOUT.board===b.key;return '<button class="scoutBoardBtn'+(on?' on':'')+'" onclick="scoutSetBoard(\\''+b.key+'\\')" title="board_type '+b.t+'">'+b.label+' <span style="opacity:.45;font-size:9px">'+b.t+'</span></button>';}).join('');
  scoutRenderBoardRows();
}
function scoutSetBoard(key){ SCOUT.board=key;
  document.querySelectorAll('.scoutBoardBtn').forEach(function(b){b.classList.remove('on');});
  if(window.event&&window.event.target){var t=window.event.target;(t.classList.contains('scoutBoardBtn')?t:t.closest('.scoutBoardBtn')).classList.add('on');}
  var lbl=SCOUT_BOARDS.filter(function(b){return b.key===key;})[0]; var h=document.getElementById('scoutBoardHead'); if(h&&lbl)h.textContent=lbl.label;
  scoutRenderBoardRows();
}
function scoutRenderBoardRows(){
  var k=SCOUT_DATA[SCOUT.kid], yTop=scoutOwnTopPower();
  var sorted=k.players.slice().sort(function(a,b){return b[SCOUT.board]-a[SCOUT.board];});
  var limit=SCOUT.showAll?sorted.length:Math.min(25,sorted.length);
  var out='';
  for(var i=0;i<limit;i++){var p=sorted[i],ratio=p.power/yTop,rc=ratio>=1?'over':'under',rt=ratio>=1?ratio.toFixed(1)+'x':ratio.toFixed(2)+'x';
    out+='<tr><td class="mono'+(i===0?' top':'')+'">'+(i+1)+'</td><td><span class="scoutName">'+p.n+'</span></td><td><span class="scoutAlly">'+p.a+'</span></td><td class="num mono" style="color:var(--gold)">'+scoutFmt(p[SCOUT.board],SCOUT.board)+'</td><td class="num mono">'+p.tc+'</td><td class="num"><span class="scoutRatio '+rc+'">'+rt+'</span></td></tr>';}
  document.getElementById('scoutBoardRows').innerHTML=out;
  document.getElementById('scoutBoardMore').innerHTML=sorted.length>25?'<button class="btn btn-ghost" onclick="scoutToggleAll()">'+(SCOUT.showAll?'Collapse to top 25':'Show all '+sorted.length)+'</button>':'';
}
function scoutToggleAll(){ SCOUT.showAll=!SCOUT.showAll; scoutRenderBoardRows(); }

// ── AI brief (front-end demo call; Phase 2 moves this server-side into the Worker) ──
function scoutGenerateBrief(){
  var btn=document.getElementById('scoutBriefBtn'), out=document.getElementById('scoutBriefOut');
  var k=SCOUT_DATA[SCOUT.kid], A=scoutAnalyze(k);
  btn.disabled=true; btn.textContent='Analyzing…'; out.innerHTML='<div class="scoutMuted" style="font-style:italic">Reading the intel and writing the brief…</div>';
  var payload={kingdom:SCOUT.kid,name:k.name,grade:k.grade,threat:A.verdict,powerGap:A.gap.toFixed(2)+"x",
    alliances:A.blocks.map(function(b){return {ally:b.name,players:b.count,power:scoutFmt(b.power,"power"),whales:b.whales,rallyLeaders:b.rally};}),
    rallyLeaders:{enemy:A.rallyEnemy,us:A.rallyOurs},farmTarget:A.farm?A.farm.name:"none",
    kvk:{prep:k.kvk.prep_wins+"-"+k.kvk.prep_losses,castlesTaken:k.kvk.castles_taken,castlesLost:k.kvk.castles_lost,king:k.kvk.king,sovereign:k.kvk.sovereign,
      opponents:k.kvk.matchups.map(function(o){return {kingdom:"K"+o.kid,grade:o.grade,power:(o.power/1e9).toFixed(2)+"B",result:o.result};})}};
  // add snapshot so the server can cache the brief per enemy snapshot
  payload.snapshot=k.snapshot; payload.threat=A.verdict;
  fetch("/scout/brief",{method:"POST",headers:stateHeaders({"Content-Type":"application/json"}),body:JSON.stringify({payload:payload})})
    .then(function(r){return r.json();}).then(function(d){
      if(d && d.ok && d.brief){ out.innerHTML='<div class="scoutBrief">'+d.brief.replace(/\\n/g,"<br>")+'</div>'; btn.disabled=false; btn.textContent='↻ Regenerate'; }
      else { out.innerHTML='<div style="color:#ff9a9a">Brief unavailable: '+((d&&d.error)||"unknown")+'</div>'; btn.disabled=false; btn.textContent='✦ Generate tactical brief'; }
    }).catch(function(e){ out.innerHTML='<div style="color:#ff9a9a">Brief failed: '+e.message+'</div>'; btn.disabled=false; btn.textContent='✦ Generate tactical brief'; });
}

</script>

<div id="page-scout" class="page">
  <div class="sec-title" style="margin-bottom:10px">Scout an enemy kingdom</div>
  <div class="card" style="margin-bottom:16px">
    <div style="display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap">
      <div class="field"><label>Enemy kingdom number</label><input type="number" id="scoutKid" value="924" style="width:150px;font-family:var(--mono);font-size:18px;letter-spacing:.05em"></div>
      <button class="btn" onclick="scoutRun()" style="background:linear-gradient(180deg,#b8423a,#962b25);color:#fff;font-weight:600">⚔ Scout</button>
      <div style="display:flex;gap:6px;align-items:center;margin-left:6px">
        <span class="scoutMuted" style="font-family:var(--head);font-size:10px;letter-spacing:.05em">RECENT:</span>
        <button class="scoutChipBtn" onclick="document.getElementById('scoutKid').value=924;scoutRun()">924 · Jenkins</button>
        <button class="scoutChipBtn" onclick="document.getElementById('scoutKid').value=936;scoutRun()">936 · Doom Zebra</button>
      </div>
    </div>
    <div class="scoutMuted" style="margin-top:10px">Pulls the enemy top-100 with hero gear, alliance blocs, KvK reputation and a live threat read — ranked against your Kingdom 1057.</div>
  </div>
  <div class="scoutSubtabs" id="scoutSubtabs"></div>
  <div id="scoutBody"></div>
</div>


<!-- ADMIN PAGE -->
<!-- ══════════════ KINGDOM (all players) — cached MightPulse data ══════════════ -->
<div id="page-kingdom" class="page">
  <div class="lkHead"><div><div class="lkKick">KINGDOM 1057 · MIGHTPULSE</div><h1 class="lkTitle">Kingdom</h1></div></div>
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
    <div><div class="lkKick">KINGDOM 1057 · OUR DATABASE</div><h1 class="lkTitle">Player Lookup</h1></div>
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

<!-- ══════════════ ROSTER & ROLES (admin only) ══════════════ -->
<div id="page-roster" class="page">
  <div class="lkHead"><div><div class="lkKick">ADMIN · ROSTER AND ROLES</div><h1 class="lkTitle">Who can do what</h1></div></div>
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
  <div class="card" style="margin-bottom:14px">
    <div class="card-title">⚙️ Admin Panel</div>
    <p style="color:var(--text2);font-size:13px">Full administrator access. Changes are saved to KV.</p>
  </div>
  <!-- Members by Alliance -->
  <div class="card" style="margin-bottom:14px">
    <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:14px">
      <div class="card-title" style="margin:0">👥 Registered Members <span id="adminMemberCount" style="font-weight:400;font-size:12px;color:var(--text3)"></span></div>
      <button class="btn btn-ghost btn-sm" onclick="adminLoadMembers()">🔄 Refresh</button>
    </div>
    <input id="adminMemberSearch" placeholder="🔍 Search name or Player ID" oninput="adminRenderMembers()" style="width:100%;max-width:320px;margin-bottom:12px;font-size:13px">
    <div id="adminMemberList"><div style="color:var(--text3);font-size:13px">Loading…</div></div>
  </div>
  <!-- Gift Code -->
  <div class="card" style="margin-bottom:14px">
    <div class="card-title">🎁 Gift Code Auto-Redemption</div>
    <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Redeems all active gift codes every 30 minutes for registered members.</p>
    <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:14px">
      <button class="btn btn-primary" id="adminRedeemBtn" onclick="adminRedeemNow()">🎁 Redeem Now for All Members</button>
      <button class="btn btn-ghost" onclick="adminLoadGiftLog()">📋 Refresh Log</button>
    </div>
    <div id="giftRedeemStatus" style="font-size:12px;color:var(--text3);margin-bottom:10px"></div>
    <div id="giftRedeemLog" style="font-size:12px;max-height:300px;overflow-y:auto"></div>
  </div>
  <!-- Reset -->
  <div class="card" style="border:1px solid rgba(224,58,58,.45)">
    <div class="card-title" style="color:#ff8080">🗑 Reset Data — danger zone</div>
    <div style="display:flex;gap:10px;flex-wrap:wrap;align-items:center">
      <button class="btn btn-danger" onclick="adminReset('ministers')">Reset All Minister Submissions</button>
      <button class="btn btn-danger" onclick="adminReset('leaders')">Reset All Rally Leaders</button>
      <button class="btn btn-danger" onclick="adminReset('teams')">Reset All Teams</button>
      <button class="btn btn-danger" onclick="adminReset('attendance')">Reset All Attendance</button>
      <button class="btn btn-danger" onclick="adminReset('all')">⚠️ Reset EVERYTHING</button>
      <span id="adminResetUndo"></span>
    </div>
  </div>
</div>

<!-- ══════════════════════ BATTLE SIM (top-level, ADMIN ONLY) ══════════════════════ -->
<!-- Promoted out of the Battle Stats sub-tab. Engine is experimental — see the
     Accuracy pane before trusting any number it prints. -->
<div id="page-battlesim" class="page">
  <div class="bstatWrap">
    <div class="bstatSubtabs">
      <div class="bstatSubtab active" data-p="start" onclick="bsimTab('start')">Overview</div>
      <div class="bstatSubtab" data-p="sim" onclick="bsimTab('sim')">Simulator</div>
      <div class="bstatSubtab" data-p="how" onclick="bsimTab('how')">How it works</div>
      <div class="bstatSubtab" data-p="acc" onclick="bsimTab('acc')">Accuracy &amp; limits</div>
    </div>

    <!-- ── OVERVIEW ── -->
    <div class="bstatPane active" id="bsimPane-start">
      <div class="bstatCard">
        <div class="bstatCardT">Battle Simulator <span class="bstatHint">experimental</span></div>
        <div class="bstatNote" style="margin:0 0 16px"><b>Scout both sides in, predicted outcome out.</b> Enter troops, tiers, the four stat percentages per troop type, and the heroes on each side. The engine fights the battle turn by turn and reports who wins and roughly what survives.</div>
        <div class="bsimGrid">
          <div class="bsimTile"><div class="bsimTileT">What it is good at</div><div class="bsimTileB">Calling the <b>winner</b>. Validated against real KvK reports, it picked the right side in every one tested so far. Use it to answer &ldquo;can I take this rally?&rdquo;</div></div>
          <div class="bsimTile"><div class="bsimTileT">What it is bad at</div><div class="bsimTileB">Exact survivor counts. Residents come out around <b>&plusmn;50%</b>. Treat the numbers as a direction, never as a plan.</div></div>
          <div class="bsimTile"><div class="bsimTileT">What it cannot see</div><div class="bsimTileB">Pets are not modelled at all. Joiner troop tiers vary more than the engine assumes. Composition effects are still too weak.</div></div>
        </div>
        <div class="bstatFoot" style="margin-top:18px">
          <span class="bstatFootNote">Admin only while the engine is in preview.</span>
          <button class="bstatBtnPrimary" onclick="bsimTab('sim')">Open the simulator</button>
        </div>
      </div>
    </div>

    <!-- ── SIMULATOR ── -->
    <div class="bstatPane" id="bsimPane-sim">

      <div class="bstatCard">
        <div class="bstatCardT">Battle Simulator <span class="bstatHint">deterministic engine</span></div>
        <div class="bstatNote" style="margin:0 0 14px"><b>Full scout in, predicted outcome out.</b> Enter both armies - troops, tiers, the four stat percentages per type, and the heroes on each side. One fight is run to depletion with chance skills at expected value. <b>Winner is the reliable output; survivor counts are &plusmn;50%.</b></div>
        <div class="bstatBattleSides">
          <div class="bstatCard" style="margin:0"><div class="bstatCardT">Your side</div><div id="bstatBattleYou"></div></div>
          <div class="bstatCard" style="margin:0"><div class="bstatCardT">Enemy side</div><div id="bstatBattleEnemy"></div></div>
        </div>
        <div class="bstatFoot" style="margin-top:14px">
          <span class="bstatFootNote">Widgets fire only in the matching role - offensive on attack, defensive on defense.</span>
          <button class="bstatBtnPrimary" id="bstatRunBtn" onclick="bstatRunBattle()">Run Simulator</button>
          <button class="bstatBtn" id="bstatRunMcBtn" onclick="bstatRunBattleMC()" title="Monte-Carlo spread — optional uncertainty view">Uncertainty (1000 MC)</button>
        </div>
      </div>
      <div class="bstatCard" id="bstatBattleResultCard" style="display:none">
        <div class="bstatCardT">Result</div>
        <div id="bstatBattleResult"></div>
      </div>
    </div>

    <!-- ── HOW IT WORKS ── -->
    <div class="bstatPane" id="bsimPane-how">
      <div class="bstatCard">
        <div class="bstatCardT">How the engine works</div>
        <div class="bsimProse">
          <h4>1 &middot; The damage formula</h4>
          <p>Every squad&rsquo;s output comes from the community-reconstructed kill formula. Attack and Lethality <b>multiply</b> each other; the defender&rsquo;s Defense and Health multiply on the other side of the division. Army size enters as a <b>square root</b>, so doubling troops raises damage by about 41%, not 100%.</p>
          <p>This structure is corroborated by two independent reverse-engineering projects. It is not published by Century Games, and it is not official.</p>

          <h4>2 &middot; Deterministic, not random</h4>
          <p>The engine runs one fight to depletion rather than rolling dice. Chance-based skills are folded in at their <b>expected value</b> &mdash; a 30% chance of +50% damage becomes a flat +15%. At the troop counts you actually field, proc variance averages out, and this beat Monte-Carlo on real battle data.</p>
          <p>The <b>Uncertainty</b> button still runs 1000 randomised fights if you want to see the spread. It is the secondary view, not the primary answer.</p>

          <h4>3 &middot; Two channels of stats</h4>
          <p>The twelve percentages on a Battle Report already include research, gear, charms, pets, hero base stats and <b>widget stat lines</b>. Hero <i>skills</i> are a separate hidden layer that never appears on the report. The engine reads the report for the first and adds only the second &mdash; adding hero stats on top would double-count them.</p>

          <h4>4 &middot; Who contributes what</h4>
          <p>The rally leader supplies every stat for the whole pooled army, plus all three heroes&rsquo; Expedition skills and their widget. Joiners contribute troop bodies and the <b>first Expedition skill of their first hero only</b> &mdash; up to four of them. Everything else a joiner owns is discarded.</p>

          <h4>5 &middot; Troops and targeting</h4>
          <p>Targeting is fixed: Infantry, then Cavalry, then Archers. Cavalry Ambusher bypasses the infantry wall part of the time. The counter triangle is a flat +10% on offense with no defensive component. TrueGold troop skills feed in at their measured rates rather than the tooltip values, where the two disagree.</p>

          <h4>6 &middot; Reading the output</h4>
          <p>Winner is the side with Residents remaining. Damage <b>injures</b> troops rather than killing them outright, and the Injured to Lightly Injured split holds at a constant 35:65. Squad total = Losses + Injured + Lightly Injured + Residents.</p>
        </div>
      </div>
    </div>

    <!-- ── ACCURACY ── -->
    <div class="bstatPane" id="bsimPane-acc">
      <div class="bstatCard">
        <div class="bstatCardT">Accuracy &amp; known limits</div>
        <div class="bstatNote" style="margin:0 0 16px;border-left-color:#c9803a"><b>This is not a finished simulator.</b> It is a rough experimental tool. Everything below is a known defect, not a rumour.</div>
        <table class="bsimTable">
          <tr><th>Measure</th><th>Current</th><th>Target</th></tr>
          <tr><td>Winner called correctly</td><td>~77% overall &mdash; best on 2&ndash;3 hero setups</td><td>&ge;90%</td></tr>
          <tr><td>Resident counts</td><td>&plusmn;50% &mdash; <b>do not trust these</b></td><td>&plusmn;20%</td></tr>
          <tr><td>Hero registry wired in</td><td>4 of 23 heroes</td><td>all 23</td></tr>
        </table>
        <div class="bsimProse" style="margin-top:18px">
          <h4>Known defects</h4>
          <ul>
            <li><b>Opportunity pools are wrong.</b> Hero skills fire once per round, twice per round, or once per squad attack depending on the skill. The engine treats them all the same. This is the largest single error, and it is backed by 52 logged battles.</li>
            <li><b>Composition is too weak.</b> Real data shows 60/40/0 beating 100/0/0 for the same hero. The engine cannot reproduce that yet.</li>
            <li><b>Registry errors.</b> Vivian&rsquo;s Focus Fire is listed as periodic but fires ~18&ndash;20 times. Marlin&rsquo;s Dynamo is listed as a 50% proc but fires deterministically. Margot&rsquo;s Subterfuge behaves as a static, not a 20% proc.</li>
            <li><b>Ambusher rate.</b> Measured at ~28%, not the listed 20% &mdash; and ~50% was needed to reconcile some real battles. Unresolved.</li>
            <li><b>Pets are not modelled.</b> No per-level curves exist yet.</li>
            <li><b>Calibration is narrow.</b> The damage scale was fitted against 31 battles versus a single fixed target at one tier. It may not generalise to other opponents.</li>
          </ul>
          <h4>Evidence grades</h4>
          <p><b>Confirmed by own battle data:</b> the 35:65 injured split, TG5 proc rates, widgets being army-wide and additive within a stat, heroes stacking multiplicatively, deterministic beating Monte-Carlo.</p>
          <p><b>Community consensus, not verified:</b> op-code IDs, per-hero skill percentages, base stat tables above T11, the counter triangle percentage.</p>
          <p><b>Folklore &mdash; deliberately not implemented:</b> the 5,000 infantry floor, any hard Defense cap, the old &ldquo;Attack counters Defense&rdquo; model.</p>
        </div>
      </div>
    </div>

  </div>
</div>

<!-- SWORDLAND ATTENDANCE PAGE -->
<div id="page-swordland" class="page">
  <div class="card" style="margin-bottom:14px">
    <div class="card-title" style="font-size:20px">⚔️ Swordland Attendance</div>
    <p style="color:var(--text2);font-size:13px;margin-bottom:14px">Track attendance for Swordland events. R4/R5 manage events and mark attendance.</p>
    <div style="display:flex;gap:8px">
      <button class="btn" id="swTab-register" onclick="attSwitchTab('sw','register')" style="background:rgba(201,165,92,.2);color:var(--accent2);border:1px solid var(--accent)">📝 Register Attendance</button>
      <button class="btn btn-ghost" id="swTab-summary" onclick="attSwitchTab('sw','summary')">📊 Overall Summary</button>
    </div>
  </div>
  <!-- Register Attendance sub-tab -->
  <div id="swPanel-register">
    <div class="card" style="margin-bottom:14px">
      <div class="card-title">📝 Register Attendance</div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Create an event, then add which members attended. R4/R5 only.</p>
      <div class="row">
        <div class="field"><label>Event name</label><input type="text" id="swEventName" placeholder="e.g. Swordland Week 3" style="width:200px"></div>
        <div class="field"><label>Date</label><input type="date" id="swEventDate" style="width:150px"></div>
        <button class="btn btn-primary" onclick="attAddEvent('sw')">+ Create Event</button>
      </div>
    </div>
    <div id="swEventList"></div>
  </div>
  <!-- Summary sub-tab -->
  <div id="swPanel-summary" style="display:none">
    <div class="card">
      <div class="card-title">📊 Overall Attendance Summary</div>
      <div id="swSummaryContent"><div style="color:var(--text3);font-size:13px">No events yet.</div></div>
    </div>
  </div>
</div>

<!-- TRI ALLIANCE ATTENDANCE PAGE -->
<div id="page-trialliance" class="page">
  <div class="card" style="margin-bottom:14px">
    <div class="card-title" style="font-size:20px">🤝 Tri Alliance Attendance</div>
    <p style="color:var(--text2);font-size:13px;margin-bottom:14px">Track attendance for Tri Alliance meetings. R4/R5 manage events and mark attendance.</p>
    <div style="display:flex;gap:8px">
      <button class="btn" id="taTab-register" onclick="attSwitchTab('ta','register')" style="background:rgba(201,165,92,.2);color:var(--accent2);border:1px solid var(--accent)">📝 Register Attendance</button>
      <button class="btn btn-ghost" id="taTab-summary" onclick="attSwitchTab('ta','summary')">📊 Overall Summary</button>
    </div>
  </div>
  <!-- Register Attendance sub-tab -->
  <div id="taPanel-register">
    <div class="card" style="margin-bottom:14px">
      <div class="card-title">📝 Register Attendance</div>
      <p style="color:var(--text2);font-size:12px;margin-bottom:14px">Create an event, then add which members attended. R4/R5 only.</p>
      <div class="row">
        <div class="field"><label>Event name</label><input type="text" id="taEventName" placeholder="e.g. Tri Alliance Meeting 5" style="width:200px"></div>
        <div class="field"><label>Date</label><input type="date" id="taEventDate" style="width:150px"></div>
        <button class="btn btn-primary" onclick="attAddEvent('ta')">+ Create Event</button>
      </div>
    </div>
    <div id="taEventList"></div>
  </div>
  <!-- Summary sub-tab -->
  <div id="taPanel-summary" style="display:none">
    <div class="card">
      <div class="card-title">📊 Overall Attendance Summary</div>
      <div id="taSummaryContent"><div style="color:var(--text3);font-size:13px">No events yet.</div></div>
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
#page-battlestats .bstatSubtab.active,#page-battlesim .bstatSubtab.active{border-bottom-color:transparent!important;}
.bs4tab.active{border-bottom-color:transparent!important;}
.mxLive{position:relative;display:inline-block;width:7px;height:7px;margin-right:8px;vertical-align:middle;}
.mxLive::before,.mxLive::after{content:"";position:absolute;inset:0;border-radius:50%;background:#3ecf82;}
.mxLive::after{animation:mxPing 1.6s ease-out infinite;}
.mxKvkRing{flex-shrink:0;}
.mxKvkRing circle.mxArc{transition:stroke-dashoffset .9s linear;}

/* page entrance */
.page.mxEnter .card,.page.mxEnter .bstatCard,.page.mxEnter .bs4card,.page.mxEnter .bs4console,.page.mxEnter .bsimTile,.page.mxEnter .ms2wrap{animation:mxRise var(--t-slow) var(--ease) both;}
.page.mxEnter .card:nth-of-type(2),.page.mxEnter .bstatCard:nth-of-type(2),.page.mxEnter .bs4card:nth-of-type(2),.page.mxEnter .bsimTile:nth-of-type(2){animation-delay:.08s;}
.page.mxEnter .card:nth-of-type(3),.page.mxEnter .bstatCard:nth-of-type(3),.page.mxEnter .bs4card:nth-of-type(3),.page.mxEnter .bsimTile:nth-of-type(3){animation-delay:.16s;}
.page.mxEnter .card:nth-of-type(n+4),.page.mxEnter .bstatCard:nth-of-type(n+4),.page.mxEnter .bs4card:nth-of-type(n+4){animation-delay:.24s;}
.bsimTile,.lgTile,#page-battlestats .bstatBig{transition:transform var(--t-fast) var(--ease),border-color var(--t-fast);}
.bsimTile:hover,#page-battlestats .bstatBig:hover{transform:translateY(-3px);border-color:rgba(217,166,72,.45);}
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

/* battle stats */
#page-battlestats .bstatBigV{font-family:var(--num);font-weight:700;font-size:44px;}
.mxScoreBar{height:4px;margin-top:5px;border-radius:999px;background:rgba(255,255,255,.06);overflow:hidden;}
.mxScoreBar i{display:block;height:100%;border-radius:999px;transform-origin:left;background:linear-gradient(90deg,#b8423a,var(--gold));animation:mxGrow .9s var(--ease) both;}
.mxScoreBar.def i{background:linear-gradient(90deg,#2e5c99,#8cc4ff);}
#bstatRankRows tr{transition:transform .7s var(--ease);}
#page-battlestats .bstatRk.top{display:inline-flex;align-items:center;justify-content:center;width:28px;height:28px;border-radius:50%;background:rgba(217,166,72,.14);}

/* battle sim clash */
.mxClash{display:flex;flex-direction:column;align-items:center;gap:14px;padding:10px 0 18px;}
.mxSwords{position:relative;width:110px;height:110px;display:flex;align-items:center;justify-content:center;}
.mxSwords svg{animation:mxSpark .35s ease-in-out infinite;}
.mxSwords.idle svg{animation:none;}
.mxSwords span{position:absolute;inset:18px;border-radius:50%;border:2px solid #f0c56b;animation:mxRing 1s ease-out infinite;}
.mxSwords span + span{animation-delay:.5s;}
.mxSwords.idle span{display:none;}
.mxTug{position:relative;width:100%;max-width:560px;height:14px;border-radius:999px;overflow:hidden;background:rgba(255,138,122,.4);}
.mxTug i{position:absolute;left:0;top:0;bottom:0;width:50%;background:linear-gradient(90deg,#2f9e66,#6fe0a5);transition:width 1.4s var(--ease);}
.mxTug::after{content:"";position:absolute;left:50%;top:-2px;bottom:-2px;width:2px;background:rgba(255,255,255,.5);}
.mxTugL{display:flex;justify-content:space-between;width:100%;max-width:560px;font-size:11px;letter-spacing:.14em;color:var(--text2);font-weight:600;}
.mxHold{opacity:0;}
.mxReveal > *{animation:mxRise .6s var(--ease) both;}
.mxReveal > *:nth-child(2){animation-delay:.1s;}.mxReveal > *:nth-child(3){animation-delay:.2s;}
.bstatBbar > div{transform-origin:left;animation:mxGrow 1s var(--ease) both;}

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
    ['#page-battlestats .bstatSubtabs', '#page-battlesim .bstatSubtabs', '#page-kingdom .bstatSubtabs', '.bs4tabs'].forEach(function(s){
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

  // ── battle stats: tween preview scores, FLIP re-sort + score bars on rankings ──
  function rankKey(tr){ var c = tr.children[1]; return c ? c.textContent : ''; }
  function rankFlip(run){
    var body = $('bstatRankRows'), before = {}, firstOpen = !(body && body._mxSeen);
    if(body) Array.prototype.forEach.call(body.children, function(tr){ before[rankKey(tr)] = tr.getBoundingClientRect().top; });
    var r = run(); body = $('bstatRankRows'); if(!body) return r;
    var mode = (typeof BSTAT !== 'undefined' && BSTAT.rankMode) || 'atk', max = 0, cells = [];
    Array.prototype.forEach.call(body.children, function(tr){
      var c = tr.querySelector('td.bstatNum.' + mode); if(!c) return;
      var p = parseNum(c.textContent); if(p){ max = Math.max(max, p.v); cells.push([c, p.v]); }
    });
    cells.forEach(function(x){
      var num = document.createElement('span'); num.textContent = x[0].textContent;
      x[0].textContent = ''; x[0].appendChild(num);
      x[0].insertAdjacentHTML('beforeend', '<div class="mxScoreBar ' + mode + '"><i style="width:' + (max ? x[1] / max * 100 : 0).toFixed(1) + '%"></i></div>');
      if(firstOpen) tween(num, 0, 1100);
    });
    if(!RM) Array.prototype.forEach.call(body.children, function(tr){
      var old = before[rankKey(tr)]; if(old == null) return;
      var dy = old - tr.getBoundingClientRect().top; if(!dy) return;
      tr.style.transition = 'none'; tr.style.transform = 'translateY(' + dy + 'px)';
      requestAnimationFrame(function(){ requestAnimationFrame(function(){ tr.style.transition = ''; tr.style.transform = ''; }); });
    });
    body._mxSeen = true;
    return r;
  }
  function previewTween(run){
    var a = $('bstatPreviewAtk'), d = $('bstatPreviewDef');
    var pa = a && parseNum(a.textContent), pd = d && parseNum(d.textContent);
    var r = run();
    tween(a, pa ? pa.v : 0, 600); tween(d, pd ? pd.v : 0, 600);
    return r;
  }

  // ── battle sim: clash animation, then reveal the real result ──
  function clash(){
    var out = $('bstatBattleResult'); if(!out || RM) return;
    var stats = out.querySelectorAll('.bstatBstat'); if(stats.length < 2) return;
    var nums = function(el){ return (el.textContent.match(/[0-9][0-9,]*/g) || []).map(function(s){ return parseFloat(s.split(',').join('')); }); };
    var a = nums(stats[0]), b = nums(stats[1]);
    var endA = a[0] || 0, endB = b[0] || 0, share = (endA + endB) ? endA / (endA + endB) * 100 : 50;
    var rm = out.textContent.match(/([0-9]+) rounds/), rounds = rm ? parseInt(rm[1], 10) : 0;
    var real = document.createElement('div'); real.className = 'mxHold';
    while(out.firstChild) real.appendChild(out.firstChild);
    out.innerHTML = '<div class="mxClash"><div class="mxSwords"><span></span><span></span>'
      + '<svg width="64" height="64" viewBox="0 0 24 24" fill="none" stroke="#f0c56b" stroke-width="1.5" role="img" aria-label="Clash"><path d="M14.5 17.5L3 6V3h3l11.5 11.5"></path><path d="M13 19l6-6M16 16l4 4M19 21l2-2"></path><path d="M9.5 17.5L21 6V3h-3L6.5 14.5"></path><path d="M11 19l-6-6M8 16l-4 4M5 21l-2-2"></path></svg></div>'
      + '<div class="mxTugL"><span>YOU</span><span data-mx="r">ROUND 0</span><span>ENEMY</span></div><div class="mxTug"><i></i></div></div>';
    out.appendChild(real);
    var bar = out.querySelector('.mxTug i'), rl = out.querySelector('[data-mx="r"]'), t0 = performance.now();
    requestAnimationFrame(function(){ requestAnimationFrame(function(){ bar.style.width = share.toFixed(1) + '%'; }); });
    (function step(t){ var k = Math.min(1, (t - t0) / 1400); if(rl) rl.textContent = 'ROUND ' + Math.max(1, Math.round(rounds * k)) + (rounds ? ' / ' + rounds : '');
      if(k < 1) requestAnimationFrame(step); else done(); })(t0);
    function done(){ var sw = out.querySelector('.mxSwords'); if(sw) sw.classList.add('idle'); real.className = 'mxReveal'; }
  }
  function reveal(){ var out = $('bstatBattleResult'); if(!out || RM) return; out.classList.remove('mxReveal'); void out.offsetWidth; out.classList.add('mxReveal'); }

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
    after('bsShowTab', function(){ setTimeout(refreshIndicators, 0); landTick(); });
    after('bstatTab', function(){ setTimeout(refreshIndicators, 0); });
    after('bsimTab', function(){ setTimeout(refreshIndicators, 0); });
    around('bstatRenderRank', rankFlip);
    around('bstatRecalcPreview', previewTween);
    after('bstatRunBattle', clash);
    after('bstatRunBattleMC', reveal);
    after('msGoStep', function(n){ if(n === 4) MSX.ripple = true; msAfterGrid(); });
    around('msTogglePick', function(run, args){ MSX.pop = args[0]; var r = run(); msAfterGrid(); return r; });
    after('msRenderSlotGrid', msAfterGrid);
    setInterval(landTick, 250);
    window.addEventListener('resize', refreshIndicators);
    setTimeout(refreshIndicators, 300);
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
const MP_PLAYER_TTL = 7200;                // player cards: 2 h, matches MightPulse's own full-profile cooldown

async function kvJson(env, k){ try { const r = await env.SVS_KV.get(k); return r ? JSON.parse(r) : null; } catch(e){ return null; } }
async function kvPutJson(env, k, v, ttl){ await env.SVS_KV.put(k, JSON.stringify(v), ttl ? { expirationTtl: ttl } : undefined); }
function mpNum(v){ const n = Number(v); return isFinite(n) ? n : 0; }

function mpTrimBoard(b){
  const isAlly = b.kind === 'alliance';
  return { key: b.key, name: b.name, kind: b.kind, at: b.captured_at || null,
    rows: (b.rows || []).map(function(r){ return isAlly
      ? { r: r.rank, n: r.name, t: r.abbr, s: mpNum(r.score), m: r.member_count || null }
      : { r: r.rank, n: r.nick_name, t: r.alliance_abbr || '', s: mpNum(r.score), g: r.governor_id || null }; }) };
}
// One call: kingdom overview + all leaderboards. Also tells the roster sync which alliances exist.
async function mpRefreshKingdom(env){
  const d = await mpGet(env, '/kingdoms/' + ROSTER_KID + '?include=boards&limit=100');
  const k = d.kingdom || {};
  const pick = ['name','player_count','active_7d','active_30d','alliance_count','age_days','opened_on','power','avg_power','power_rank','activity_rank','health',
    'power_gain_7d','tc_pushers_7d','gov_power','alliance_power','alliance_kills','kills','hero_total','troop_power','building_power','research_power',
    'hero_equip','governor_gear_power','governor_charm_power','pet_power','master_power'];
  const overview = {}; pick.forEach(function(f){ if (k[f] != null) overview[f] = k[f]; });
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
  await kvPutJson(env, MPC.events, { at: Date.now(), events: out });
}
// Nightly bundle (after the roster): kingdom + boards were fetched by the sync; add events.
async function mpRefreshExtras(env){
  const errs = [];
  try { await mpRefreshEvents(env); } catch(e){ errs.push('events: ' + e.message); }
  return errs;
}

// Full player card, on demand (rally leader+), cached 2 h.
async function mpPlayerCard(env, pid){
  const cached = await kvJson(env, MPC.player + pid);
  if (cached) return cached;
  const d = await mpGet(env, '/players/' + encodeURIComponent(pid) + '?include=base,heroes,ranks,gov_gear');
  const p = d.player || {}, al = p.alliance || {};
  const card = {
    at: Date.now(), ageS: d.age_seconds || 0,
    base: { id: String(p.governor_id || pid), name: p.nick_name, kid: p.kid, power: p.power, kills: p.kills, tc: p.town_center_level, x: p.x, y: p.y, office: p.office,
      avatar: p.avatar_url, tag: al.abbr || '', allyName: al.name || '', rank: al.rank_label || '' },
    heroes: (d.heroes || []).map(function(h){ const x = h.exclusive_gear || null; return {
      name: h.name, level: h.level, stars: h.stars, pos: h.position, skills: (h.skill_levels || []).map(function(s){ return s.level; }),
      widget: x ? { name: x.name, level: x.level, attrs: (x.slg_attr || []).map(function(a){ return { label: a.label, value: a.value }; }) } : null,
      gear: (h.gear || []).map(function(g){ return { slot: g.slot, name: g.name, enh: g.enhancement_level, refine: g.refine_level, red: !!g.red, q: g.quality_label }; }) }; }),
    ranks: ((d.ranks && d.ranks.leaderboards) || []).map(function(r){ return { name: r.name, value: r.value, label: r.value_label || null, rank: r.kingdom_rank }; }),
    gov: d.gov_gear ? { hidden: !!d.gov_gear.hidden, message: d.gov_gear.message || null,
      items: (d.gov_gear.items || []).map(function(i){ return { slot: i.slot, name: i.name, q: i.quality, tier: i.tier, star: i.star, str: i.strength_level, gems: (i.gems || []).length }; }) } : null
  };
  await kvPutJson(env, MPC.player + pid, card, MP_PLAYER_TTL);
  return card;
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

// ═══════════════ BATTLE STATS SCORING ═══════════════
// Turns a player's Battle Report stats + army + heroes into one ATTACK number and one
// DEFENSE number, used to rank rally leaders for battle assignments. The score is always
// computed HERE, on the server, from the stored row + current weights — the client's copy
// is never trusted (same rule as msSubmissions). The MODEL is well-evidenced; the exact
// COEFFICIENTS are community estimates, which is why every one of them lives in editable
// bstatWeights rather than being hard-coded. See the Weights tab.
//
// Why multiplicative, not a weighted sum: in the game's damage formula Attack and Lethality
// multiply each other, and Defense and Health multiply on the defender's side. Adding the
// four would rank a 1000/300 sheet equal to a 650/650 one, when the second is far deadlier.

// ══ AUTHORITATIVE BASE-STAT TABLES (from Troop_Base_Stats.docx) ══
// Per troop type, keyed "tier.tg" (e.g. "10.3" = T10 TrueGold 3, "11.5" = T11 TG5).
// Each value is [base_att, base_hea]. base_let and base_def are both 10 game-wide and
// cancel in the kill formula, so only these two survive. archer 11.5 is the one cell the
// document left blank — estimated from the TG4->TG5 growth the other tiers follow.
const BSTAT_BASE = {infantry:{'1.0':[63,189],'1.1':[66,197],'1.2':[69,206],'1.3':[72,217],'1.4':[76,228],'1.5':[80,239],'2.0':[94,283],'2.1':[98,294],'2.2':[103,309],'2.3':[108,324],'2.4':[113,341],'2.5':[119,358],'3.0':[132,397],'3.1':[137,413],'3.2':[144,434],'3.3':[151,455],'3.4':[159,478],'3.5':[167,502],'4.0':[172,516],'4.1':[179,537],'4.2':[188,563],'4.3':[197,592],'4.4':[207,621],'4.5':[217,652],'5.0':[206,619],'5.1':[214,644],'5.2':[225,676],'5.3':[236,710],'5.4':[248,745],'5.5':[260,782],'6.0':[243,730],'6.1':[253,759],'6.2':[265,797],'6.3':[279,837],'6.4':[293,879],'6.5':[307,923],'7.0':[287,862],'7.1':[298,896],'7.2':[313,941],'7.3':[329,988],'7.4':[346,1038],'7.5':[363,1090],'8.0':[339,1017],'8.1':[353,1058],'8.2':[370,1111],'8.3':[389,1166],'8.4':[408,1224],'8.5':[429,1286],'9.0':[400,1200],'9.1':[416,1248],'9.2':[437,1310],'9.3':[459,1376],'9.4':[482,1445],'9.5':[506,1517],'10.0':[472,1416],'10.1':[491,1473],'10.2':[515,1546],'10.3':[541,1624],'10.4':[568,1705],'10.5':[597,1790],'11.0':[566,1699],'11.1':[589,1767],'11.2':[618,1855],'11.3':[649,1948],'11.4':[681,2045],'11.5':[716,2148]},cavalry:{'1.0':[189,63],'1.1':[197,66],'1.2':[206,69],'1.3':[217,72],'1.4':[228,76],'1.5':[239,80],'2.0':[283,94],'2.1':[294,98],'2.2':[309,103],'2.3':[324,108],'2.4':[341,113],'2.5':[358,119],'3.0':[397,132],'3.1':[413,137],'3.2':[434,144],'3.3':[455,151],'3.4':[478,159],'3.5':[502,167],'4.0':[516,172],'4.1':[537,179],'4.2':[563,188],'4.3':[592,197],'4.4':[621,207],'4.5':[652,217],'5.0':[619,206],'5.1':[644,214],'5.2':[676,225],'5.3':[710,236],'5.4':[745,248],'5.5':[782,260],'6.0':[730,243],'6.1':[759,253],'6.2':[797,265],'6.3':[837,279],'6.4':[879,293],'6.5':[923,307],'7.0':[862,287],'7.1':[896,298],'7.2':[941,313],'7.3':[988,329],'7.4':[1038,346],'7.5':[1090,363],'8.0':[1017,339],'8.1':[1058,353],'8.2':[1111,370],'8.3':[1166,389],'8.4':[1224,408],'8.5':[1286,429],'9.0':[1200,400],'9.1':[1248,416],'9.2':[1310,437],'9.3':[1376,459],'9.4':[1445,482],'9.5':[1517,506],'10.0':[1416,472],'10.1':[1473,491],'10.2':[1546,515],'10.3':[1624,541],'10.4':[1705,568],'10.5':[1790,597],'11.0':[1699,566],'11.1':[1767,589],'11.2':[1855,618],'11.3':[1948,649],'11.4':[2045,681],'11.5':[2148,716]},archer:{'1.0':[252,47],'1.1':[262,49],'1.2':[275,51],'1.3':[289,54],'1.4':[303,57],'1.5':[319,59],'2.0':[378,71],'2.1':[393,74],'2.2':[413,78],'2.3':[433,81],'2.4':[455,85],'2.5':[478,90],'3.0':[529,99],'3.1':[550,103],'3.2':[578,108],'3.3':[607,114],'3.4':[637,119],'3.5':[669,125],'4.0':[688,129],'4.1':[716,134],'4.2':[751,141],'4.3':[789,148],'4.4':[828,155],'4.5':[870,163],'5.0':[825,155],'5.1':[858,161],'5.2':[901,169],'5.3':[946,178],'5.4':[993,187],'5.5':[1043,196],'6.0':[974,183],'6.1':[1013,190],'6.2':[1064,200],'6.3':[1117,210],'6.4':[1173,220],'6.5':[1231,231],'7.0':[1149,215],'7.1':[1195,224],'7.2':[1255,235],'7.3':[1317,247],'7.4':[1383,259],'7.5':[1452,272],'8.0':[1356,254],'8.1':[1410,264],'8.2':[1481,277],'8.3':[1555,291],'8.4':[1633,306],'8.5':[1714,321],'9.0':[1600,300],'9.1':[1664,312],'9.2':[1747,328],'9.3':[1835,344],'9.4':[1926,361],'9.5':[2023,379],'10.0':[1888,354],'10.1':[1964,368],'10.2':[2062,387],'10.3':[2165,406],'10.4':[2273,426],'10.5':[2387,448],'11.0':[2266,390],'11.1':[2357,406],'11.2':[2474,426],'11.3':[2598,447],'11.4':[2728,470],'11.5':[2868,494]}};

// Widget level (1-10, in-game) -> attack/defense-factor bonus %. Confirmed in-game table.
const BSTAT_WIDGET_PCT = {1:0,2:5,3:5,4:7.5,5:7.5,6:10,7:10,8:12.5,9:12.5,10:15};

// Hero -> the ONE stat its exclusive-gear (widget) expedition skill boosts, squad-wide.
// Offensive widgets boost atk/leth (help attack factor A); defensive boost def/hea (help D).
// Source: kingshotguide.com per-hero Expedition gear skill. Extend as needed.
const BSTAT_HERO_WIDGET = {
  Amadeus:{stat:'atk'}, Helga:{stat:'leth'}, Petra:{stat:'atk'}, Thrud:{stat:'leth'},
  Ava:{stat:'leth'}, Marlin:{stat:'leth'}, Rosa:{stat:'leth'}, Yang:{stat:'leth'},
  Alcar:{stat:'hea'}, Charles:{stat:'hea'}, Triton:{stat:'def'}, Hilde:{stat:'hea'},
  Margot:{stat:'leth'}, Jabel:{stat:'leth'}, Vivian:{stat:'def'}, Jaeger:{stat:'hea'}
};

// Defaults seeded on first use. Admin edits these in the Weights tab (key: bstatWeights).
const BSTAT_WEIGHTS_DEFAULT = {
  ver: 3,   // v3: real A/D-factor engine with authoritative base stats (widgets multiply factors)
  ratioAtk: { infantry: 50, cavalry: 20, archer: 30 }, // offense march mix
  ratioDef: { infantry: 60, cavalry: 40, archer: 0 },  // garrison/wall mix (no archers)
  capMedian: 1100000,   // rally size that sits at the √-capacity baseline (×1.00)
  scale: 0.0008         // headline display scale → typical leader reads ~100-200
};

// Compact hero reference: which troop type a hero leads, whether their exclusive gear is
// Offensive (rally) or Defensive (garrison), and their primary skill's op-code family with a
// magnitude in "+25% units". Op families: 101/102 = DamageUp (attack side), 111/112/113 =
// DefenseUp (defense side), 201/202 = enemy debuff (attack side). Same family adds across
// heroes; different families multiply — that is the whole point of mixing heroes. This is a
// deliberately small meta subset; unknown heroes fall back to a neutral 1.0 so the score
// degrades gracefully rather than throwing. Extend from the roster research as needed.
const BSTAT_HEROES = {
  // Infantry
  'Amadeus': { type:'infantry', gear:'o', op:101, mag:1.0 },
  'Helga':   { type:'infantry', gear:'o', op:101, mag:1.0 },
  'Alcar':   { type:'infantry', gear:'d', op:113, mag:1.0 },
  'Triton':  { type:'infantry', gear:'d', op:112, mag:1.0 },
  'Charles': { type:'infantry', gear:'d', op:113, mag:1.0 },
  'Long Fei':{ type:'infantry', gear:'d', op:111, mag:1.0 },
  'Eric':    { type:'infantry', gear:'d', op:202, mag:0.8 },
  'Zoe':     { type:'infantry', gear:'d', op:111, mag:0.5 },
  // Cavalry
  'Ava':     { type:'cavalry',  gear:'o', op:211, mag:1.0 },
  'Thrud':   { type:'cavalry',  gear:'o', op:101, mag:0.6 },
  'Petra':   { type:'cavalry',  gear:'o', op:101, mag:0.5 },
  'Margot':  { type:'cavalry',  gear:'d', op:102, mag:1.0 },
  'Sophia':  { type:'cavalry',  gear:'d', op:111, mag:0.5 },
  'Hilde':   { type:'cavalry',  gear:'d', op:112, mag:1.0 },
  'Jabel':   { type:'cavalry',  gear:'d', op:113, mag:1.0 },
  // Archer
  'Wee & Woo':{type:'archer',   gear:'d', op:101, mag:1.0 },
  'Yang':    { type:'archer',   gear:'o', op:101, mag:0.6 },
  'Vivian':  { type:'archer',   gear:'d', op:101, mag:1.0 },
  'Rosa':    { type:'archer',   gear:'o', op:101, mag:0.5 },
  'Marlin':  { type:'archer',   gear:'o', op:101, mag:0.5 },
  'Jaeger':  { type:'archer',   gear:'d', op:111, mag:0.5 },
  'Saul':    { type:'archer',   gear:'d', op:113, mag:1.0 }
};
const BSTAT_ATK_OPS = { 101:1, 102:1, 103:1, 201:1, 202:1, 211:1, 212:1 }; // families that help attack
const BSTAT_DEF_OPS = { 111:1, 112:1, 113:1 };                            // families that help defense

var BSTAT_SIDE = {
  leth:'atk', atk:'atk', dmgDealt:'atk', skillDmg:'atk', enDefDown:'atk', enDmgTakenUp:'atk',
  dmgTakenDown:'def', def:'def', hp:'def', enAtkDown:'def', enDmgDown:'def', enLethDown:'def'
};
function bstatMkStatic(name, op, vals, extra){ return Object.assign({ name:name, op:op, kind:'static', vals:vals,
  chance:null, period:null, active:null, dot:null, restrict:null, cond:null }, extra||{}); }
function bstatMkProc(name, op, vals, chance, extra){ return Object.assign(bstatMkStatic(name,op,vals,extra), { kind:'proc', chance:chance }); }

// widget helper: role 'off'|'def', stat 'atk'|'leth'|'def'|'hea'
function bstatMkWidget(role, stat){ return { role:role, stat:stat, vals:[5,7.5,10,12.5,15] }; }

var BSTAT_REGISTRY = {
  // ========================= GENERATION 7 (Mythic) =========================
  'Ava': { gen:7, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Dissolution','enDefDown',[5,10,15,20,25]),                                   // enemy total Defense down (static)
    bstatMkStatic('Chiaroscuro','enDmgTakenUp',[10,20,30,40,50],{kind:'periodic',period:4,active:2}), // enemy +dmg-taken 2 of every 4 turns
    bstatMkStatic('Light and Cold','leth',[5,10,15,20,25])
  ]},
  'Charles': { gen:7, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Intimidation','enLethDown',[4,8,12,16,20]),   // enemy Lethality down (reduces enemy damage)
    bstatMkStatic('Iron Bodies','dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Great Justice','hp',[5,10,15,20,25])
  ]},
  'Wee & Woo': { gen:7, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkStatic('Artillerymen','atk',[3,6,9,12,15],{pair:{op:'leth',vals:[2,4,6,8,10]}}),     // dual: +15 Atk & +10 Leth
    bstatMkStatic('Chain Shelling','dmgDealt',[6,12,18,24,30],{cond:'enemyType',note:'vs Archer +30 / vs Infantry +25'}),
    bstatMkProc('Boom Boom','dmgDealt',[50,50,50,50,50],0.50)
  ]},

  // ========================= GENERATION 6 (Mythic) =========================
  'Sophia': { gen:6, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkProc('Arcane Pact','dmgTakenDown',[50,50,50,50,50],0.40),  // 40% chance -50% dmg taken (chance scales 8..40; magnitude 50)
    bstatMkStatic('Terror - Deathblow','enDmgTakenUp',[40,80,120,160,200],{kind:'periodic',period:2,active:1,restrict:['cavalry'],cond:'terror'}),
    bstatMkStatic('Terror - Annihilation','dmgDealt',[15,30,45,60,75],{cond:'terror'})
  ]},
  'Triton': { gen:6, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Command of Power','def',[5,10,15,20,25]),
    bstatMkStatic('Warfare of Power','skillDmg',[6,12,18,24,30]),
    bstatMkStatic('Oath of Power','hp',[4,8,12,16,20],{note:'Inf +20 / Cav+Arc +30 — per-type'})
  ]},
  'Yang': { gen:6, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Avalanche','dmgDealt',[20,40,60,80,100],{kind:'periodic',period:4,active:1}), // extra strike every 4 turns
    bstatMkProc('Ice Zone','dmgDealt',[20,40,60,80,100],0.40,{restrict:['archer']}),
    bstatMkProc('Ambush','dmgDealt',[0,0,0,0,0],0.40,{note:'magnitude NOT on page — needs value'})
  ]},

  // ========================= GENERATION 5 (Mythic) =========================
  'Thrud': { gen:5, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkStatic('Battle Hunger','dmgDealt',[3,6,9,12,15],{restrict:['infantry','archer'],pair:{op:'dmgTakenDown',vals:[3,6,9,12,15]}}),
    bstatMkProc('Reckless Charge','dmgDealt',[20,40,60,80,100],0.20,{restrict:['cavalry']}),
    bstatMkStatic('Ancestral Guidance','dmgDealt',[5,10,15,20,25],{kind:'periodic',period:4,active:2,note:'also -25% dmg-taken'})
  ]},
  'Long Fei': { gen:5, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkProc('Mighty Paragon','dmgTakenDown',[10,20,30,40,50],0.40),
    bstatMkStatic('Celestial Sustenance','def',[5,10,15,20,25]),
    bstatMkProc('Art of War','dmgDealt',[120,140,160,180,200],0.25)
  ]},
  'Vivian': { gen:5, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Crouching Tiger','enDmgTakenUp',[5,10,15,20,25]),                             // static, global — strong
    bstatMkStatic('Focus Fire','dmgDealt',[20,40,60,80,100],{kind:'periodic',period:4,active:1,note:'+15% enemy dmg-taken next hit'}),
    bstatMkStatic('Trap of Greed','dmgDealt',[12,24,36,48,60],{kind:'periodic',period:4,active:1,restrict:['archer']})
  ]},

  // ========================= GENERATION 4 (Mythic) =========================
  'Margot': { gen:4, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkStatic('Warbringer','atk',[5,10,15,20,25]),
    bstatMkStatic('Subterfuge','dmgTakenDown',[4,8,12,16,20],{note:'dodge — MEASURED static (1,1,1), not 20% proc [HANDOVER fix]'}),
    bstatMkProc('Sleight Hand','dmgDealt',[120,140,160,180,200],0.25,{restrict:['cavalry']})
  ]},
  'Alcar': { gen:4, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Rescuing Hands','dmgTakenDown',[14,28,42,56,70],{kind:'periodic',period:5,active:2,restrict:['infantry','archer']}),
    bstatMkStatic('Praetorian Will','dmgDealt',[20,40,60,80,100],{restrict:['infantry'],note:'Cav+Arc only +10'}),
    bstatMkStatic('Capre Diem','dmgDealt',[12,24,36,48,60],{restrict:['infantry'],note:'also +25% enemy dmg-taken 1 turn'})
  ]},
  'Rosa': { gen:4, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Chaos Gambit','dmgDealt',[10,20,30,40,50],0.40),
    bstatMkStatic('Rose of War','enDmgDown',[4,8,12,16,20]),
    bstatMkStatic('Golden Rhythm','atk',[6,12,18,24,30],{restrict:['archer']})
  ]},

  // ========================= GENERATION 3 (Mythic) =========================
  'Jaeger': { gen:3, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkProc('The Tempest','dmgDealt',[8,16,24,32,40],0.20,{active:3}),
    bstatMkProc('The Resistance','enLethDown',[10,20,30,40,50],0.20,{active:2}),
    bstatMkStatic('The Celebration','hp',[5,10,15,20,25])
  ]},
  'Eric': { gen:3, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','def'), exp:[
    bstatMkStatic('Holy Warrior','enAtkDown',[4,8,12,16,20]),
    bstatMkStatic('Conviction','dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Exhortation','hp',[5,10,15,20,25])
  ]},
  'Petra': { gen:3, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('off','atk'), exp:[
    bstatMkProc('Evil Eye','enDmgTakenUp',[10,20,30,40,50],0.50),
    bstatMkProc('The Favor','atk',[10,20,30,40,50],0.50),
    bstatMkProc('The Shield','dmgTakenDown',[10,20,30,40,50],0.40,{note:'desc says 40% chance / 50% reduce'})
  ]},

  // ========================= GENERATION 2 (Mythic) =========================
  'Hilde': { gen:2, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','hea'), exp:[
    bstatMkStatic('Noble Path','atk',[3,6,9,12,15],{pair:{op:'def',vals:[2,4,6,8,10]}}),
    bstatMkProc('Elixir of Strength','dmgDealt',[120,140,160,180,200],0.25),
    bstatMkProc('Trial by Fire','dmgTakenDown',[50,50,50,50,50],0.40)
  ]},
  'Zoe': { gen:2, type:'infantry', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkProc('Sundering Wound','dmgDealt',[8,16,24,32,40],0.20,{kind:'dot',dot:3}),
    bstatMkStatic('Stoic','atk',[5,10,15,20,25]),
    bstatMkProc('Infinite Arsenal','enDmgTakenUp',[10,20,30,40,50],0.50)
  ]},
  'Marlin': { gen:2, type:'archer', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Wild Card','dmgDealt',[50,50,50,50,50],0.40),
    bstatMkProc('Rumhead','enLethDown',[10,20,30,40,50],0.20,{active:2}),
    bstatMkProc('Dynamo','dmgDealt',[10,20,30,40,50],0.50)
  ]},

  // ========================= GENERATION 1 (Mythic) =========================
  'Jabel': { gen:1, type:'cavalry', rarity:'mythic', widget:bstatMkWidget('def','leth'), exp:[
    bstatMkProc('Rally Flag','dmgTakenDown',[50,50,50,50,50],0.40),   // CORRECTED: defensive proc (doc4 was wrong)
    bstatMkProc("Hero's Domain",'dmgDealt',[10,20,30,40,50],0.50),
    bstatMkStatic('Youthful Rage','leth',[5,10,15,20,25])
  ]},
  'Amadeus': { gen:1, type:'infantry', rarity:'mythic', widget:bstatMkWidget('off','atk'), exp:[
    bstatMkStatic('Battle Ready','leth',[5,10,15,20,25]),
    bstatMkStatic('Way of the Blade','atk',[5,10,15,20,25]),
    bstatMkProc('Unrighteous Strike','dmgDealt',[50,50,50,50,50],0.40)
  ]},
  'Helga': { gen:1, type:'infantry', rarity:'mythic', widget:bstatMkWidget('off','leth'), exp:[
    bstatMkProc('Oath of Guardian','dmgTakenDown',[50,50,50,50,50],0.40),
    bstatMkStatic('Echoes of Valhalla','atk',[5,10,15,20,25]),
    bstatMkStatic("Nature's Balance",'leth',[5,10,15,20,25])
  ]},
  'Saul': { gen:1, type:'archer', rarity:'mythic', widget:bstatMkWidget('def','atk'), exp:[
    bstatMkStatic('Taskforce Training','def',[2,4,6,8,10],{pair:{op:'hp',vals:[3,6,9,12,15]}}),
    bstatMkStatic('Resourceful','noncombat',[0,0,0,0,0]),
    bstatMkStatic('Positional Batter','leth',[5,10,15,20,25])
  ]},

  // ============================ EPIC (no widget) ===========================
  'Chenko': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Stand of Arms','leth',[5,10,15,20,25]),
    bstatMkStatic('Shield Wall','dmgTakenDown',[4,8,12,16,20])
  ]},
  'Yeonwoo': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('On Guard','leth',[5,10,15,20,25]),
    bstatMkStatic('Well-Traveled','noncombat',[0,0,0,0,0])
  ]},
  'Amane': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Tri-Phalanx','atk',[5,10,15,20,25]),
    bstatMkStatic('Exorcism','noncombat',[0,0,0,0,0])
  ]},
  'Gordon': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Super Nutrients','hp',[5,10,15,20,25]),
    bstatMkStatic('Trash Talk','atk',[5,10,15,20,25])
  ]},
  'Howard': { gen:1, type:'infantry', rarity:'epic', widget:null, exp:[
    bstatMkStatic("Defenders' Edge",'dmgTakenDown',[4,8,12,16,20]),
    bstatMkStatic('Weaken','enAtkDown',[4,8,12,16,20])
  ]},
  'Quinn': { gen:1, type:'archer', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Sixth Sense','dmgTakenDown',[4,8,12,16,20]),
    bstatMkProc('Precision Shot','dmgDealt',[50,50,50,50,50],0.50)
  ]},
  'Fahd': { gen:1, type:'cavalry', rarity:'epic', widget:null, exp:[
    bstatMkStatic('Desert Eclipse','enDmgDown',[4,8,12,16,20]),
    bstatMkStatic('Pathfinder','noncombat',[0,0,0,0,0])
  ]}
};

// ---------------------------------------------------------------------------
// EV contribution of one skill (for the deterministic Ranking tab).
//   static  -> magnitude
//   proc    -> magnitude × chance
//   periodic-> magnitude × (active/period)
//   dot     -> magnitude × chance × dot   (avg per-turn × turns, rough)
// Returns { op, side, value, applies(troopType) }.
// ---------------------------------------------------------------------------
function bstatSkillEVs(skill, level){
  if(skill.op === 'noncombat') return [];
  if(skill.cond) return [];   // conditional (terror/lowHealth/enemyType): sim-only, excluded from EV
  var lv = Math.max(1, Math.min(5, level||5));
  function ev(op, vals){
    var mag = (vals && vals[lv-1]) || 0, v = mag;
    if(skill.kind === 'proc')     v = mag * (skill.chance||0);
    if(skill.kind === 'periodic') v = mag * ((skill.active||1) / (skill.period||1));
    if(skill.kind === 'dot')      v = mag * (skill.chance||1) * (skill.dot||1);
    return { op:op, side:BSTAT_SIDE[op], value:v, restrict:skill.restrict };
  }
  var out = [ ev(skill.op, skill.vals) ];
  if(skill.pair) out.push(ev(skill.pair.op, skill.pair.vals));
  return out;
}

// Resolve a LEADER's SkillMod for one troop type + side ('atk'|'def').
// Leader fires ALL expedition skills of ALL heroes in the trio (+ any 'extra' paired ops).
// Rule: sum within an op, multiply across distinct ops.
function bstatLeaderMod(heroNames, troopType, side, levels){
  var byOp = {};
  (heroNames||[]).forEach(function(name){
    var h = BSTAT_REGISTRY[name]; if(!h) return;
    (h.exp||[]).forEach(function(sk){
      bstatSkillEVs(sk, (levels && levels[name]) || 5).forEach(function(ev){
        if(ev.side !== side) return;
        if(ev.restrict && ev.restrict.indexOf(troopType) === -1) return; // restricted, wrong type
        byOp[ev.op] = (byOp[ev.op] || 0) + ev.value;
      });
    });
  });
  var mult = 1;
  Object.keys(byOp).forEach(function(op){ mult *= (1 + byOp[op] / 100); });
  return mult;
}

// Resolve JOINERS' SkillMod. Each joiner = FIRST expedition skill only.
// Proc first-skills DO NOT stack across identical copies (4 Marlin = 1 roll);
// static first-skills DO stack additively within their op.
function bstatJoinerMod(joinerNames, troopType, side){
  var byOp = {}, seenProc = {};
  (joinerNames||[]).forEach(function(name){
    var h = BSTAT_REGISTRY[name]; if(!h || !h.exp || !h.exp[0]) return;
    var sk = h.exp[0];
    if(sk.kind === 'proc' || sk.kind === 'dot'){
      var key = name + ':' + sk.name;
      if(seenProc[key]) return;            // identical proc copy -> count once
      seenProc[key] = true;
    }
    bstatSkillEVs(sk, 5).forEach(function(ev){
      if(ev.side !== side) return;
      if(ev.restrict && ev.restrict.indexOf(troopType) === -1) return;
      byOp[ev.op] = (byOp[ev.op] || 0) + ev.value;
    });
  });
  var mult = 1;
  Object.keys(byOp).forEach(function(op){ mult *= (1 + byOp[op] / 100); });
  return mult;
}

// [names] from a hero set { infantry:{hero}, cavalry:{hero}, archer:{hero} }
function bstatHeroNames(set){ return ["infantry","cavalry","archer"].map(function(t){ return set&&set[t]&&set[t].hero; }).filter(Boolean); }

function bstatNum(v){ const n = Number(v); return isFinite(n) ? n : 0; }

// Base stats [base_att, base_hea] for a troop type at a tier string ("9.0","10.3","11.5").
function bstatBase(type, tierStr){
  const tbl = BSTAT_BASE[type] || {};
  if (tbl[tierStr]) return tbl[tierStr];
  const t = String(tierStr || '10.0').split('.')[0] + '.0';
  return tbl[t] || tbl['10.0'] || [472, 1416];
}

// Squad-wide widget multiplier for ONE stat, from a hero set. Each hero's widget boosts a
// single stat (atk/leth/def/hea) across all troop types; we multiply in the ones matching.
function bstatWidgetMult(heroSet, stat){
  let mult = 1;
  ['infantry','cavalry','archer'].forEach(function(t){
    const h = heroSet && heroSet[t];
    if (!h || !h.hero) return;
    const meta = BSTAT_HERO_WIDGET[h.hero];
    if (!meta || meta.stat !== stat) return;
    const pct = BSTAT_WIDGET_PCT[Math.max(1, Math.min(10, bstatNum(h.widgetLv)))] || 0;
    mult *= (1 + pct / 100);
  });
  return mult;
}

// The real engine, from Troop_Base_Stats.docx.
//   A = (1+atk/100)(1+leth/100)   attack factor  |  D = (1+def/100)(1+hea/100)  defense factor
// Widgets multiply the relevant stat term (report is widget-free — beast attack). Per-type
// "power" weights the factor by the tier's base stat (base_att for attack, base_hea for
// defense), which is what makes the three troop types comparable. Then blend by ratio and
// apply the √-capacity term. Returns per-type detail AND blended headline numbers.
function bstatScore(row, weights){
  const w = weights || BSTAT_WEIGHTS_DEFAULT;
  const types = ['infantry','cavalry','archer'];
  const rAtk = w.ratioAtk || { infantry:50, cavalry:20, archer:30 };
  const rDef = w.ratioDef || { infantry:60, cavalry:40, archer:0 };
  const sumA = (rAtk.infantry + rAtk.cavalry + rAtk.archer) || 1;
  const sumD = (rDef.infantry + rDef.cavalry + rDef.archer) || 1;

  const wAtk  = bstatWidgetMult(row.heroesOff, 'atk');
  const wLeth = bstatWidgetMult(row.heroesOff, 'leth');
  const wDef  = bstatWidgetMult(row.heroesDef, 'def');
  const wHea  = bstatWidgetMult(row.heroesDef, 'hea');
  const offNames = bstatHeroNames(row.heroesOff), defNames = bstatHeroNames(row.heroesDef);

  const perType = {};
  let blendA = 0, blendD = 0;
  types.forEach(function(t){
    const s = (row.troops && row.troops[t]) || {};
    const base = bstatBase(t, (row.tiers && row.tiers[t]) || '10.0');
    const skA = bstatLeaderMod(offNames, t, 'atk'), skD = bstatLeaderMod(defNames, t, 'def');
    const A = (1 + bstatNum(s.atk)/100) * wAtk * (1 + bstatNum(s.leth)/100) * wLeth * skA;
    const D = (1 + bstatNum(s.def)/100) * wDef * (1 + bstatNum(s.hp)/100)  * wHea * skD;
    const atkPower = base[0] * A;   // scales with base_att
    const defPower = base[1] * D;   // scales with base_hea
    perType[t] = { A: Math.round(A*1000)/1000, D: Math.round(D*1000)/1000, skillA: Math.round(skA*1000)/1000, skillD: Math.round(skD*1000)/1000, atkPower: atkPower, defPower: defPower };
    blendA += (bstatNum(rAtk[t]) / sumA) * atkPower;
    blendD += (bstatNum(rDef[t]) / sumD) * defPower;
  });

  const cap = Math.max(1, bstatNum(row.rallyCap));
  const capTerm = Math.sqrt(cap / (w.capMedian || 1100000));
  const scale = w.scale || 0.02;
  return {
    perType: perType,
    atk: Math.round(blendA * capTerm * scale),
    def: Math.round(blendD * capTerm * scale)
  };
}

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
const MERGE_KEYS = ['rally', 'teamRally', 'msSubmissionsByPlayer', 'msAllocByBoard', 'bstatByPlayer'];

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

  // Battle Stats (bstat*) — rally leaders' own combat stats, scored for battle ranking.
  // bstatByPlayer is owner-keyed (like msSubmissionsByPlayer): the per-entry check in the
  // PUT path lets a writer touch only their OWN row. Admin-only for now; to open to rally
  // leaders later, change 'admin' to 'rallyleader' here AND in the client CLIENT_KEY_MIN_ROLE.
  // bstatWeights (scoring weights + standing march ratio) stays admin-only permanently.
  bstatByPlayer: 'admin', bstatWeights: 'admin'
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
    // Battle Stats never rides the shared snapshot. A player who turns sharing OFF must be
    // invisible to everyone — including admin — so their row cannot travel on the broadcast
    // channel that every socket receives. It is served only by GET /battle-stats, which
    // filters per caller. Stripping it here is what makes "hidden from everyone" real rather
    // than cosmetic; without this line an unshared row would land in every open browser.
    delete s.bstatByPlayer;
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
      // Seed Battle Stats weights once, in memory. Not persisted here on its own — it lands
      // on the next real write. Existing DOs pick up the defaults without a migration pass;
      // admin edits then overwrite them via the Weights tab.
      if (!this.st.bstatWeights || !this.st.bstatWeights.ver){
        this.st.bstatWeights = JSON.parse(JSON.stringify(BSTAT_WEIGHTS_DEFAULT));
      } else if (this.st.bstatWeights.ver < 2 || !this.st.bstatWeights.ratioAtk){
        // v1 → v2 migration: the old single `ratio` becomes the attack ratio; seed a default
        // defense ratio (60/40/0 wall). Preserves any custom ratio the admin had set.
        var oldR = this.st.bstatWeights.ratio || { infantry:50, cavalry:20, archer:30 };
        this.st.bstatWeights.ratioAtk = oldR;
        this.st.bstatWeights.ratioDef = this.st.bstatWeights.ratioDef || { infantry:60, cavalry:40, archer:0 };
        this.st.bstatWeights.ver = 2;
      }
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

      // ── Battle Stats belong to the player whose Battle Report they came from ──────
      // Same rule as submissions: you may only write your OWN row (bstatByPlayer[yourPid]).
      // No manager exception — R4/R5 and admin do not edit someone's combat stats for them.
      // Wiping the whole map is admin-only. While the feature is admin-only overall this is
      // belt-and-suspenders, but it is the exact hook that keeps widening access safe later.
      const bstat = patch.bstatByPlayer;
      if (bstat && typeof bstat === 'object' && !Array.isArray(bstat)) {
        const isAdmin = (role === 'admin');
        if (replaceKeys.indexOf('bstatByPlayer') >= 0 && !isAdmin) {
          return json({ ok:false, error:'admin-required' }, 403);
        }
        for (const key of Object.keys(bstat)) {
          const v = bstat[key];
          if (pid && key === pid) {
            // Your own row. Identity on the row must match the token; the client cannot
            // claim to be someone else. (null = you deleted your own row, which is fine.)
            if (v !== null && String(v.pid || '') !== pid) {
              return json({ ok:false, error:'bstat-identity-mismatch' }, 403);
            }
            continue;
          }
          // Someone else's row. Only admin may touch it (e.g. remove a stale leaver).
          if (!isAdmin) return json({ ok:false, error:'bstat-not-yours' }, 403);
        }
        // Score every incoming row HERE, from its own stats + current weights. The client
        // shows a preview, but the authoritative scoreAtk/scoreDef, the cycle, updatedAt and
        // weightsVer are all stamped on the server so a browser can't inflate its own ranking.
        // (null entries are deletions — skip them.) History is appended server-side too, so
        // the "my progress" trail is trustworthy and capped.
        const bw = (this.st.bstatWeights && this.st.bstatWeights.ver) ? this.st.bstatWeights : BSTAT_WEIGHTS_DEFAULT;
        const nowMs = Date.now();
        const cycle = currentKvKDay1Srv(nowMs, null);
        for (const key of Object.keys(bstat)) {
          const v = bstat[key];
          if (v === null) continue;
          const sc = bstatScore(v, bw);
          v.scoreAtk = sc.atk;
          v.scoreDef = sc.def;
          v.updatedAt = nowMs;
          v.cycle = cycle;
          v.weightsVer = bw.ver;
          // Append a compact snapshot to this player's own history (cap 20). Stored raw so
          // it can be re-scored under future weights for a like-for-like progress trend.
          const prev = (this.st.bstatByPlayer && this.st.bstatByPlayer[key]) ? this.st.bstatByPlayer[key] : null;
          const hist = (prev && Array.isArray(prev.history)) ? prev.history.slice() : [];
          hist.push({ savedAt: nowMs, cycle: cycle, troops: v.troops, tiers: v.tiers,
                      rallyCap: v.rallyCap, heroesOff: v.heroesOff, heroesDef: v.heroesDef, scoreAtk: sc.atk, scoreDef: sc.def, weightsVer: bw.ver });
          v.history = hist.slice(-20);
        }
      }

      // If the weights themselves change, every stored score is now stale. Re-score all rows
      // under the new weights so the ranking and everyone's "current" number stay consistent.
      if (('bstatWeights' in patch) && patch.bstatWeights && role === 'admin'){
        const nw = patch.bstatWeights;
        const map = this.st.bstatByPlayer || {};
        for (const key of Object.keys(map)){
          const row = map[key]; if (!row) continue;
          const sc = bstatScore(row, nw);
          row.scoreAtk = sc.atk; row.scoreDef = sc.def; row.weightsVer = nw.ver;
        }
        this.st.bstatByPlayer = map;
      }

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
        // Battle Stats never goes out on the broadcast. The saver already has their own
        // row locally; everyone else pulls the filtered view from GET /battle-stats, which
        // hides unshared rows. So we broadcast a copy of the patch with bstatByPlayer removed
        // rather than leaking rows to every socket. Other keys in the same patch still fan out.
        let bcast = patch;
        if ('bstatByPlayer' in patch){
          bcast = {}; for (const k of Object.keys(patch)){ if (k !== 'bstatByPlayer') bcast[k] = patch[k]; }
        }
        if (Object.keys(bcast).length){
          this.broadcast({ type:'patch', rev:this.rev, now:Date.now(), patch:bcast, replace:replaceKeys, from:from });
        }
      }

      const conflict = (baseRev !== null && baseRev !== revBefore);
      const out = { ok:true, rev:this.rev, now:Date.now(), conflict:conflict };
      // Someone else wrote while this client was editing — hand back the merged
      // truth so it re-syncs immediately rather than waiting for the next poll.
      if (conflict) out.state = this.snapshot();
      return json(out);
    }

    // ── Filtered read of Battle Stats ────────────────────────────────────────────
    // The ONLY way Battle Stats rows leave the server. They are stripped from the shared
    // snapshot, so this endpoint decides per caller who sees what:
    //   • admin           → every row (shared or not), plus the weights
    //   • rally leader/r4r5 (once access widens) → rows with shared !== false, plus own row
    //   • anyone else      → own row only
    // A player who turns sharing off is therefore invisible to everyone but themselves.
    // The Worker in front of this has already checked the token and passes role/pid in.
    if (url.pathname === '/battle-stats'){
      const role = url.searchParams.get('role') || null;
      const pid  = url.searchParams.get('pid') ? String(url.searchParams.get('pid')) : null;
      const all  = (this.st.bstatByPlayer && typeof this.st.bstatByPlayer === 'object') ? this.st.bstatByPlayer : {};
      const isAdmin   = (role === 'admin');
      const isManager = isAdmin || role === 'r4r5' || role === 'rallyleader';
      const rows = {};
      for (const k of Object.keys(all)){
        const row = all[k];
        if (!row) continue;
        const mine   = (pid && k === pid);
        const shared = (row.shared !== false);
        if (isAdmin || mine || (isManager && shared)) rows[k] = row;
      }
      const outBs = { ok:true, rev:this.rev, now:Date.now(), bstatByPlayer:rows };
      // Weights are readable by any leader (needed to render the score breakdown); only
      // admin can WRITE them (enforced by KEY_MIN_ROLE). Members never reach this endpoint.
      if (this.st.bstatWeights) outBs.weights = this.st.bstatWeights;
      return json(outBs);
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
      kills: p.kills || 0, igRank: p.igRank || '' };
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
    if (pinValid(pin) && safeEq(await pinHash(pin, a.pinSalt), a.pinHash)){ a.fails = 0; a.lockUntil = null; return ok(this); }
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
      R.roster[m.id] = Object.assign({}, cur || {}, m, { source: (cur && cur.source === 'manual') ? 'manual' : 'sync', left: false, seenAt: now, addedAt: (cur && cur.addedAt) || now, blocked: !!(cur && cur.blocked) });
    });
    for (const id of Object.keys(R.roster)){
      const p = R.roster[id];
      if (!seen[id] && !p.left && p.source !== 'manual' && p.source !== 'legacy' && tags.indexOf(p.tag) >= 0){ p.left = true; left++; }
    }
    R.meta = { syncedAt: now, alliances: b.alliances || tags, lastSync: { joined: joined, left: left, calls: b.calls || 0, members: Object.keys(seen).length, error: b.error || null } };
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
    // ENEMY SCOUT — Phase 2 backend (jeabslist proxy + KV cache + server-side AI brief)
    // NOTE: Cloudflare Worker IPs may be blocked by jeabslist the same way Century's
    // gift-code API blocks them. If every /scout/* fetch throws, that's the cause —
    // the fix is the same off-platform pattern used for gift redeeming (a runner with
    // a non-datacenter IP fetches jeabslist and pushes into KV). These endpoints try
    // the direct path first and report the real error so we know which case we're in.
    // ──────────────────────────────────────────────────────────
    // ── SCOUT RELAY (Oracle server; jeabslist blocks Worker IPs, same as gift codes) ──
    // Oracle polls /scout-queue, fetches jeabslist, POSTs results to /scout-ingest.
    if (url.pathname==='/scout-queue' && request.method==='GET') {
      const secret = request.headers.get('X-Gift-Secret');
      if (!env.GIFT_SECRET || secret !== env.GIFT_SECRET) return json({ok:false,error:'unauthorized'},401);
      const raw = await env.SVS_KV.get('scout:queue');
      return json({ ok:true, kingdoms: raw ? JSON.parse(raw) : [] });
    }
    if (url.pathname==='/scout-ingest' && request.method==='POST') {
      const secret = request.headers.get('X-Gift-Secret');
      if (!env.GIFT_SECRET || secret !== env.GIFT_SECRET) return json({ok:false,error:'unauthorized'},401);
      let b; try { b = await request.json(); } catch(e){ return json({ok:false,error:'bad body'},400); }
      const kid = String(b.kid||'').replace(/[^0-9]/g,'');
      if (!kid) return json({ok:false,error:'kid required'},400);
      const TTL = 3600;
      try {
        if (b.kingdom)  await env.SVS_KV.put('scout:kingdom:'+kid,  JSON.stringify(b.kingdom),  { expirationTtl: TTL });
        if (b.matchups) await env.SVS_KV.put('scout:matchups:'+kid, JSON.stringify(b.matchups), { expirationTtl: TTL });
        if (b.boards && typeof b.boards==='object') {
          for (const t of Object.keys(b.boards)) {
            await env.SVS_KV.put('scout:board:'+kid+':'+t, JSON.stringify(b.boards[t]), { expirationTtl: TTL });
          }
        }
        const raw = await env.SVS_KV.get('scout:queue');
        let q = raw ? JSON.parse(raw) : [];
        q = q.filter(function(x){ return x !== kid; });
        await env.SVS_KV.put('scout:queue', JSON.stringify(q), { expirationTtl: 3600 });
      } catch(e){ return json({ok:false,error:e.message},500); }
      return json({ ok:true, stored:kid });
    }

    if (url.pathname.startsWith('/scout/')) {
      // Enemy Scout is admin-only (UI tab is hidden for everyone else).
      const _role = await verifyToken(env, bearer(request));
      if (!_role) return json({ok:false,error:'unauthorized'},401);
      if (_role !== 'admin') return json({ok:false,error:'admin-required'},403);

      const QUEUE_KEY = 'scout:queue';
      // Oracle relay populates KV (jeabslist blocks Worker IPs). Serve from KV;
      // on a miss, queue the kingdom so the Oracle relay fetches it next cycle.
      async function scoutQueue(kid){
        try {
          const raw = await env.SVS_KV.get(QUEUE_KEY);
          const q = raw ? JSON.parse(raw) : [];
          if (q.indexOf(kid) === -1){ q.push(kid); await env.SVS_KV.put(QUEUE_KEY, JSON.stringify(q), { expirationTtl: 3600 }); }
        } catch(e) {}
      }
      async function scoutServe(cacheKey, kid){
        try { const c = await env.SVS_KV.get(cacheKey); if (c) return { ok:true, cached:true, data: JSON.parse(c) }; } catch(e) {}
        if (kid) await scoutQueue(kid);
        return { ok:false, queued:true, error:'queued', message:'Fetching from jeabslist via the relay — refresh in a moment.' };
      }

      if (url.pathname==='/scout/kingdom') {
        const kid = (url.searchParams.get('kid')||'').replace(/[^0-9]/g,'');
        if (!kid) return json({ok:false,error:'kid required'},400);
        const r = await scoutServe('scout:kingdom:'+kid, kid);
        return json(r, r.ok?200:(r.queued?202:502));
      }
      if (url.pathname==='/scout/board') {
        const kid = (url.searchParams.get('kid')||'').replace(/[^0-9]/g,'');
        const type = (url.searchParams.get('type')||'').replace(/[^0-9]/g,'');
        if (!kid || !type) return json({ok:false,error:'kid and type required'},400);
        const r = await scoutServe('scout:board:'+kid+':'+type, kid);
        return json(r, r.ok?200:(r.queued?202:502));
      }
      if (url.pathname==='/scout/player') {
        const fid = (url.searchParams.get('fid')||'').replace(/[^0-9]/g,'');
        if (!fid) return json({ok:false,error:'fid required'},400);
        const r = await scoutServe('scout:player:'+fid, null);
        return json(r, r.ok?200:(r.queued?202:404));
      }
      if (url.pathname==='/scout/matchups') {
        const kid = (url.searchParams.get('kid')||'').replace(/[^0-9]/g,'');
        if (!kid) return json({ok:false,error:'kid required'},400);
        const r = await scoutServe('scout:matchups:'+kid, kid);
        return json(r, r.ok?200:(r.queued?202:502));
      }

      // POST /scout/brief   { payload:{...computed analysis...} }  -> server-side Claude, key stays private
      if (url.pathname==='/scout/brief' && request.method==='POST') {
        if (_role!=='rallyleader' && _role!=='r4r5' && _role!=='admin')
          return json({ok:false,error:'brief limited to rally leaders / R4-R5 / admin'},403);
        if (!env.ANTHROPIC_API_KEY)
          return json({ok:false,error:'AI brief not configured: set the ANTHROPIC_API_KEY secret (wrangler secret put ANTHROPIC_API_KEY)'},501);
        let payload; try { payload = (await request.json()).payload; } catch(e){ return json({ok:false,error:'bad body'},400); }
        if (!payload) return json({ok:false,error:'payload required'},400);

        // cache brief by kingdom + snapshot so repeated scouts of one enemy don't re-bill
        const cacheKey = 'scout:brief:'+(payload.kingdom||'x')+':'+(payload.snapshot||'')+':'+(payload.threat||'');
        try { const c = await env.SVS_KV.get(cacheKey); if (c) return json({ok:true,cached:true,brief:c}); } catch(e){}

        const prompt = "You are a KvK intelligence officer for Kingdom 1057 in Kingshot. Write a tight, blunt tactical war brief (~200 words) for our war council based ONLY on this data. Short headers: Threat, Who carries them, Rally leaders, Farm target, KvK reputation (weigh their wins/losses by opponent grade+power — do they only beat weak kingdoms and fold vs strong ones?), then end with the single most important tactical takeaway. Data:\n"+JSON.stringify(payload,null,2);

        let res;
        try {
          res = await fetch('https://api.anthropic.com/v1/messages', {
            method:'POST',
            headers:{ 'Content-Type':'application/json', 'x-api-key':env.ANTHROPIC_API_KEY, 'anthropic-version':'2023-06-01' },
            body: JSON.stringify({ model:'claude-sonnet-4-6', max_tokens:1024, messages:[{ role:'user', content:prompt }] })
          });
        } catch(e){ return json({ok:false,error:'anthropic_fetch_failed',detail:e.message},502); }
        const abody = await res.text();
        if (!res.ok) return json({ok:false,error:'anthropic_'+res.status, body: abody.slice(0,300)}, 502);
        let ad; try { ad = JSON.parse(abody); } catch(e){ return json({ok:false,error:'anthropic_bad_json'},502); }
        const text = (ad.content||[]).map(function(b){return b.text||'';}).join('').trim();
        try { await env.SVS_KV.put(cacheKey, text, { expirationTtl: 3600 }); } catch(e){}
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

    // ── AI Vision OCR for Battle Report screenshots (Battle Stats) ──
    // Reads ONLY the 12 left-column percentages (the player's own troops). The right column
    // is the opponent and is deliberately never read. Same engine and license-agree flow as
    // /ocr-speedups. The model reports raw numbers; we validate the shape — no scoring here,
    // that happens on save. Admin-only for now (matches the rest of Battle Stats); widen the
    // gate to verifyTokenFull + role rank when the feature opens to rally leaders.
    if (url.pathname==='/ocr-battlestats' && request.method==='POST') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false, error:'unauthorized'}, 401);
      if (who.role !== 'admin') return json({ok:false, error:'admin-required'}, 403);
      try {
        if (!env.AI) return json({ok:false, error:'AI binding not configured'}, 500);

        const body = await request.json();
        const imageBase64 = body.image;
        if (!imageBase64) return json({ok:false, error:'No image provided'}, 400);

        const imageBytes = Uint8Array.from(atob(imageBase64), c => c.charCodeAt(0));
        const MODEL = '@cf/meta/llama-3.2-11b-vision-instruct';

        // Same one-time Meta license agreement as the speedups OCR.
        const agreedKey = 'llama_vision_agreed';
        const agreed = await env.SVS_KV.get(agreedKey);
        if (!agreed) {
          try {
            await env.AI.run(MODEL, { prompt: 'agree' });
            await env.SVS_KV.put(agreedKey, '1');
          } catch(e) { /* ignore - may already be agreed */ }
        }

const prompt = `You are reading a Kingshot mobile game "Battle Report" screenshot, the "Bonus Details" panel.
It lists 12 rows, each with a label in the middle and a percentage on the LEFT and a percentage on the RIGHT.
Read ONLY the LEFT percentage of each row. The LEFT column is the player. IGNORE the RIGHT column completely.
The 12 rows, in this exact order:
Infantry Attack, Infantry Defense, Infantry Lethality, Infantry Health,
Cavalry Attack, Cavalry Defense, Cavalry Lethality, Cavalry Health,
Archer Attack, Archer Defense, Archer Lethality, Archer Health.
Report each LEFT value as a number (e.g. "987.6"), dropping the leading + and the % sign. Do NOT do any math.
Reply with ONLY one line of raw JSON, no explanation, no markdown. Format exactly:
{"infantry":{"atk":0,"def":0,"leth":0,"hp":0},"cavalry":{"atk":0,"def":0,"leth":0,"hp":0},"archer":{"atk":0,"def":0,"leth":0,"hp":0}}`;

        const response = await env.AI.run(MODEL, {
          prompt,
          image: [...imageBytes],
          max_tokens: 500,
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

        const num = (v) => { const n = Number(v); return isFinite(n) ? n : 0; };
        const cleanType = (o) => {
          if (!o || typeof o !== 'object') return { atk:0, def:0, leth:0, hp:0 };
          return { atk:num(o.atk), def:num(o.def), leth:num(o.leth), hp:num(o.hp) };
        };

        let values = null;

        // 1) Preferred: parse the JSON object the model returns
        const jsonMatch = text.match(/\{[\s\S]*infantry[\s\S]*\}/i);
        if (jsonMatch) {
          try {
            let p = JSON.parse(jsonMatch[0]);
            if (p.response && typeof p.response === 'object') p = p.response;
            if (p.infantry || p.cavalry || p.archer) {
              values = {
                infantry: cleanType(p.infantry),
                cavalry:  cleanType(p.cavalry),
                archer:   cleanType(p.archer)
              };
            }
          } catch (e) { /* fall through */ }
        }

        if (!values) return json({ok:false, error:'Could not parse AI response', raw: text}, 422);

        // The scan is a first draft — the client shows every value for review and correction
        // before anything is saved. So we return whatever we read without rejecting low/zero
        // fields; a misread digit is fixed by the human, not by us guessing.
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
        if (ROLE_RANK[who.role] < ROLE_RANK.rallyleader) return json({ok:false, error:'unauthorized'}, 401);
        const id = String(url.searchParams.get('id') || '');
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

    // Battle Stats filtered read. Verified here, then the DO decides which rows this caller
    // may see (see the /battle-stats handler in the DO). Admin-only for now: to open it to
    // rally leaders later, relax this gate to `if (!who || ROLE_RANK[who.role] < 2)` and the
    // DO's per-caller filter already does the right thing (shared rows + own row).
    if (url.pathname==='/battle-stats' && request.method==='GET') {
      const who = await verifyTokenFull(env, bearer(request));
      if (!who) return json({ok:false, error:'unauthorized'}, 401);
      if (who.role !== 'admin') return json({ok:false, error:'admin-required'}, 403);
      const res = await kingdomStub(env).fetch('https://kingdom/battle-stats?role='
        + encodeURIComponent(who.role) + '&pid=' + encodeURIComponent(who.pid || ''));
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
