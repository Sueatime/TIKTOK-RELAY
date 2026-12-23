const http = require('http');
const { WebSocketServer } = require('ws');
const lib = require('tiktok-live-connector');

// Works with both the new (v2) and old (v1) versions of the library
const Connection = lib.TikTokLiveConnection || lib.WebcastPushConnection;
const CHAT_EVENT = lib.WebcastEvent ? lib.WebcastEvent.CHAT : 'chat';

const USERNAME = process.env.TIKTOK_USERNAME;
const PORT = process.env.PORT || 8080;
const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_SECRET_KEY = process.env.SUPABASE_SECRET_KEY;

const RECENT_MS = 30 * 60 * 1000; // viewer must have commented in the last 30 min
const MAX_POINTS = 1000;          // safety check only, not a scoring cap
const recentCommenters = new Map(); // viewer name -> time of last comment

// ---------- Live stream controls (read from the live_state table) ----------
const DEBUG_ROLES = process.env.DEBUG_ROLES === '1'; // set to 1 on Render to see viewer roles in the logs
const LEVEL = { all: 0, follow: 1, fan: 2, sub: 3, mod: 4 }; // who can play / vote
const ALL_GAMES = ['Color Shuffle', 'Color Spell', 'Emoji Words', 'Guess the Country', 'Guess the Picture', 'Icon Spell', 'Letter Order', 'Number Code', 'Secret Word', 'Spelling Bee', 'Spot the Difference', 'Survey Says', 'Word Between', 'Word Blur', 'Word Border', 'Word Chain', 'Word Climb', 'Word Clues', 'Word Compare', 'Word Counts', 'Word Gap', 'Word Graph', 'Word Jumble', 'Word Knockout', 'Word Overlap', 'Word Pixels', 'Word Related', 'Word Search', 'Word Shift', 'Word Stack', 'Word Symbol', 'Word Tangle', 'Word Thread', 'Word Trail', 'Word Trick'];
const SB_HEADERS = { 'Content-Type': 'application/json', apikey: SUPABASE_SECRET_KEY };

const CHECK_MS = 1000;        // how often the relay reads the state and saves the vote totals
const GRACE_MS = 1500;        // late chat messages still count for this long after the timer ends
const BACKUP_OPEN_MS = 12000; // after a win, open a due vote if the stream page has not done it

let live = { play_who: 'all', vote_who: 'all', options: [], votes: [], vote_ends_at: null, next_vote_at: null, vote_secs: 35, interval_min: 20, game: null, round: 0 };
let ballot = null; // the open vote, counted here in memory

// All work on live_state runs one step at a time, so reads and writes never overlap
let chain = Promise.resolve();
function serial(fn) {
  chain = chain.then(fn).catch((e) => console.log('Vote error:', e.message));
  return chain;
}

function eight(a) {
  return Array.from({ length: 8 }, (_, i) => Number(a && a[i]) || 0);
}

// Keep the in-memory vote in step with the database
function syncBallot() {
  if (!live.vote_ends_at) { ballot = null; return; }
  if (ballot && ballot.endsAt === live.vote_ends_at) return;
  ballot = {
    endsAt: live.vote_ends_at,
    endMs: new Date(live.vote_ends_at).getTime(),
    options: live.options || [],
    counts: eight(live.votes), // keeps the totals if the relay restarts during a vote
    voters: new Set(),
    dirty: false,
  };
}

async function refreshLive() {
  if (!SUPABASE_URL || !SUPABASE_SECRET_KEY) return;
  try {
    const r = await fetch(SUPABASE_URL + '/rest/v1/live_state?id=eq.1&select=*', { headers: SB_HEADERS, signal: AbortSignal.timeout(5000) });
    if (!r.ok) return;
    const rows = await r.json();
    if (rows && rows[0]) { live = rows[0]; syncBallot(); }
  } catch (e) { }
}

// Returns the updated rows, or null if the save failed.
// Update the same ballot, or open one only if the host hasn't switched
// games, rescheduled the vote or opened a ballot since the last read.
async function patchLive(p, onlyVote) {
  if (!SUPABASE_URL || !SUPABASE_SECRET_KEY) return null;
  p.updated_at = new Date().toISOString();
  const filter = onlyVote
    ? '&vote_ends_at=eq.' + encodeURIComponent(onlyVote)
    : '&game=eq.' + encodeURIComponent(live.game) + '&round=eq.' + encodeURIComponent(live.round)
      + '&next_vote_at=eq.' + encodeURIComponent(live.next_vote_at)
      + '&vote_ends_at=' + (live.vote_ends_at === '' ? 'eq.' : 'is.null');
  const r = await fetch(SUPABASE_URL + '/rest/v1/live_state?id=eq.1' + filter, {
    method: 'PATCH',
    headers: Object.assign({ Prefer: 'return=representation' }, SB_HEADERS),
    body: JSON.stringify(p),
    signal: AbortSignal.timeout(5000),
  });
  if (!r.ok) { console.log('Live update failed:', r.status, await r.text()); return null; }
  return r.json();
}

function voteOpen() {
  return !!ballot && Date.now() < ballot.endMs + GRACE_MS;
}

function voteIsDue() {
  return !!live.next_vote_at && new Date(live.next_vote_at).getTime() <= Date.now();
}

async function saveVotes() {
  const b = ballot;
  if (!b || !b.dirty) return;
  b.dirty = false;
  let rows = null;
  try {
    rows = await patchLive({ votes: b.counts.slice() }, b.endsAt);
  } finally {
    if (!rows) b.dirty = true; // try again on the next check
  }
}

async function closeVote() {
  const b = ballot;
  const counts = b.counts.slice(0, b.options.length);
  const max = Math.max(0, ...counts);
  const top = b.options.filter((o, i) => max > 0 && counts[i] === max);
  const winner = top[Math.floor(Math.random() * top.length)];
  const rows = await patchLive({
    game: winner || live.game,
    round: (Number(live.round) || 0) + 1,
    options: [],
    votes: eight(),
    vote_ends_at: null,
    next_vote_at: new Date(Date.now() + (Number(live.interval_min) || 20) * 60000).toISOString(),
    log: winner ? 'Vote won: ' + winner : 'No votes, same game',
  }, b.endsAt);
  if (!rows) return; // save failed: the vote stays here and is retried
  ballot = null;
  if (rows[0]) { live = rows[0]; console.log('Vote closed:', winner || 'no votes', '|', counts.join(',')); }
}

function pickVoteOptions(currentGame) {
  const names = ALL_GAMES.filter((name) => name !== currentGame);
  for (let i = names.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    const name = names[i];
    names[i] = names[j];
    names[j] = name;
  }
  return names.slice(0, 8);
}

async function openVote(game, round, expiresAt = Infinity) {
  await refreshLive();
  if (Date.now() >= expiresAt || live.game !== game || live.round !== round) return false;
  if (ballot) return true;
  if (!voteIsDue()) return false;
  const rows = await patchLive({
    options: pickVoteOptions(live.game),
    votes: eight(),
    vote_ends_at: new Date(Date.now() + (Number(live.vote_secs) || 35) * 1000).toISOString(),
    log: 'Vote opened by the relay after ' + game + ' (round ' + round + ')',
  });
  if (rows && rows[0]) { live = rows[0]; syncBallot(); return true; }
  return null;
}

// The main check: read the state, then save the totals or close the vote
async function check() {
  await refreshLive();
  if (!ballot) return;
  if (Date.now() >= ballot.endMs + GRACE_MS) await closeVote();
  else await saveVotes();
}
function loop() {
  serial(check).then(() => setTimeout(loop, CHECK_MS));
}
loop();

// Read the state right now (many calls at the same moment share one read)
let pendingRead = null;
function readNow() {
  if (!pendingRead) pendingRead = serial(refreshLive).then(() => { pendingRead = null; });
  return pendingRead;
}

// A viewer won a round. The stream page normally opens a due vote after the winner card;
// this is the backup. openVote does nothing if a vote is already open or no longer due.
let pendingVote = null;
function onRoundWin(game) {
  if (game !== live.game || ballot || !voteIsDue()) return;
  const round = live.round;
  if (pendingVote?.game === game && pendingVote.round === round) return;
  if (pendingVote) clearTimeout(pendingVote.timer);
  const timer = setTimeout(() => {
    pendingVote = null;
    serial(() => openVote(game, round));
  }, BACKUP_OPEN_MS);
  pendingVote = { game, round, timer };
}

function isEliminationGame(game) {
  return game === 'Spelling Bee' || game === 'Word Knockout';
}

function d0(v) { return v === undefined ? '-' : String(v); }
function safeJson(v) {
  try { return JSON.stringify(v, (k, x) => (typeof x === 'bigint' ? x.toString() : x)) || ''; } catch (e) { return ''; }
}

// 0 = regular viewer, 1 = follower, 2 = fan club member, 3 = subscriber, 4 = moderator
function roleLevel(d) {
  const u = d.user || d;
  const text = (safeJson(u.badges) + safeJson(u.userBadges) + safeJson(d.userBadges) + safeJson(u.badgeList)).toLowerCase();
  const isMod = !!(u.isModerator || d.isModerator || /moderator/.test(text));
  const isSub = !!(u.isSubscriber || d.isSubscriber || u.isSubscribed || /subscri/.test(text));
  const fc = u.fansClub && (u.fansClub.data || u.fansClub);
  const fanLevel = Number(fc && (fc.level || fc.clubLevel)) || 0;
  const isFan = !!(u.isFanClub || d.isFanClub || fanLevel > 0 || /fans?[_ ]?club|fansclub/.test(text));
  const fr = Number(u.followRole !== undefined ? u.followRole : d.followRole) || 0;
  const fi = Number(u.followInfo && u.followInfo.followStatus) || 0;
  const isFollower = !!(u.isFollower || d.isFollower || fr >= 1 || fi >= 1);
  return isMod ? 4 : isSub ? 3 : isFan ? 2 : isFollower ? 1 : 0;
}

// Simple page so the host (and you) can check the relay is awake
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Relay is running');
});

const wss = new WebSocketServer({ server });

function broadcast(data) {
  const msg = JSON.stringify(data);
  wss.clients.forEach((c) => {
    if (c.readyState === 1) c.send(msg);
  });
}

// Month label in Malaysia time (UTC+8), e.g. "2026-11"
function currentMonth() {
  return new Date(Date.now() + 8 * 60 * 60 * 1000).toISOString().slice(0, 7);
}

async function saveScore(user, game, points, win) {
  const res = await fetch(SUPABASE_URL + '/rest/v1/scores', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      apikey: SUPABASE_SECRET_KEY,
      Prefer: 'return=minimal',
    },
    body: JSON.stringify({
      viewer_name: user,
      game: game,
      points: points,
      is_win: win === true,
      month: currentMonth(),
    }),
  });
  if (!res.ok) {
    console.log('Save failed:', res.status, await res.text());
  }
}

// Games send: { type: "score", user: "ali123", game: "Family Feud", points: 36 }
wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m) return;
    if (m.type === 'session_end') {
      if (!isEliminationGame(m.game) || !Number.isInteger(m.liveRound)) return;
      const participants = Array.isArray(m.players) ? m.players.slice(0, 20) : [];
      const hasRecentPlayer = participants.some((name) => {
        const last = typeof name === 'string' && recentCommenters.get(name.toLowerCase().slice(0, 60));
        return last && Date.now() - last <= RECENT_MS;
      });
      // A completed session requests its vote while the game holds its final standings.
      const expiresAt = Date.now() + 10000;
      serial(async () => {
        let opened = null;
        try { if (hasRecentPlayer) opened = await openVote(m.game, m.liveRound, expiresAt); }
        finally {
          if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'session_vote', requestId: m.requestId, opened }));
        }
      });
      return;
    }
    if (m.type !== 'score') return;

    const user = String(m.user || '').toLowerCase().slice(0, 60);
    const game = String(m.game || '').slice(0, 60);
    const points = m.points;

    if (!user || !game) return;
    if (!Number.isInteger(points) || points < 0 || points > MAX_POINTS) return;
    if (points === 0 && m.win !== true) return; // 0 points is only allowed for the extra win

    const last = recentCommenters.get(user);
    if (!last || Date.now() - last > RECENT_MS) return; // not a real recent commenter

    if (!SUPABASE_URL || !SUPABASE_SECRET_KEY) return;
    // Elimination scores (including podium bonuses) never schedule votes.
    // Ordinary games still use their win as the relay's backup trigger.
    if (!isEliminationGame(game) && m.win === true && (m.liveRound == null || m.liveRound === live.round)) onRoundWin(game);
    saveScore(user, game, points, m.win === true).catch((e) => console.log('Save error:', e.message));
  });
});

function startTikTok() {
  const tiktok = new Connection(USERNAME, {});

  tiktok.connect()
    .then(() => console.log('Connected to live'))
    .catch((err) => {
      console.log('Not connected, retrying in 15s:', err && err.message ? err.message : err);
      setTimeout(startTikTok, 15000);
    });

  tiktok.on(CHAT_EVENT, (data) => {
    const u0 = data.user || data;
    const user = u0.uniqueId || u0.displayId || data.uniqueId || u0.nickname || '';
    // Newer versions of the TikTok library name the message text differently, so check each name
    const rawText = [data.comment, data.content, data.message, data.text].find((t) => typeof t === 'string' && t.length > 0);
    const comment = String(rawText || '').trim();
    if (DEBUG_ROLES && !globalThis.__keysLogged) {
      globalThis.__keysLogged = true;
      console.log('Chat event fields:', Object.keys(data).join(','));
    }
    const level = roleLevel(data);
    const name = String(user || '').toLowerCase();

    if (DEBUG_ROLES) {
      console.log('Chat from', name || '(no name)', '| level', level,
        '| event: isModerator=' + d0(data.isModerator) + ' isSubscriber=' + d0(data.isSubscriber) + ' followRole=' + d0(data.followRole) + ' topGifterRank=' + d0(data.topGifterRank),
        '| followInfo:', safeJson(u0.followInfo),
        '| fansClub:', safeJson(u0.fansClub).slice(0, 200),
        '| userAttr:', safeJson(u0.userAttr).slice(0, 120),
        '| badges:', safeJson(u0.badges || u0.userBadges || data.userBadges).slice(0, 200));
    }

    const note = (m) => { if (DEBUG_ROLES) console.log('   ->', m, '| games connected:', wss.clients.size); };
    const isNumber = /^[1-8]$/.test(comment);

    const handle = () => {
      // While a vote is open, only the numbers 1 to 8 count, and guesses are paused
      if (voteOpen()) {
        if (!isNumber) return note('dropped: a vote is open, guesses are paused');
        if (!name || level < (LEVEL[live.vote_who] || 0)) return note('vote blocked: only "' + (live.vote_who || 'all') + '" can vote');
        const idx = Number(comment) - 1;
        if (ballot.voters.has(name) || idx >= ballot.options.length) return note('vote ignored (already voted, or no such card)');
        ballot.voters.add(name);
        ballot.counts[idx] += 1;
        ballot.dirty = true;
        return note('vote counted for card ' + comment);
      }

      // Who can play
      if (level < (LEVEL[live.play_who] || 0)) {
        return note('dropped: only "' + (live.play_who || 'all') + '" can play (viewer level ' + level + ')');
      }

      if (user) recentCommenters.set(name, Date.now());
      note('sent to the games: "' + comment.slice(0, 30) + '"');
      broadcast({ user: user, comment: comment, level: level });
    };

    // A number may be a vote that was opened a moment ago, so check the state first
    if (isNumber && !ballot) readNow().then(handle);
    else handle();
  });

  tiktok.on('disconnected', () => {
    console.log('Disconnected, retrying in 15s');
    setTimeout(startTikTok, 15000);
  });
}

server.listen(PORT, () => {
  console.log('Relay on port ' + PORT);
  console.log('Saving scores to Supabase: ' + (SUPABASE_URL && SUPABASE_SECRET_KEY ? 'ON' : 'OFF (variables missing)'));
});
startTikTok();
