// Refreshes every movie's IMDb rating (and IMDb link) in index.html using
// IMDb's own free daily data files, then rewrites index.html in place. Run
// automatically by the "Update IMDb Ratings" GitHub Action; also works by
// hand with `node scripts/update-movie-ratings.js` (Node 18 or newer).
//
// Data source: https://datasets.imdbws.com (refreshed by IMDb every day,
// free for personal and non-commercial use; see
// https://developer.imdb.com/non-commercial-datasets/). Two files are used:
//   title.ratings.tsv.gz  current rating + vote count for every title
//   title.basics.tsv.gz   every title's name, year and type
// No API key and no daily request limit, and the ratings match what IMDb's
// own site shows. (The OMDB_API_KEY secret isn't needed any more; it's
// harmless to leave it in the repo.)
//
// How a movie gets matched to its IMDb page:
//   1. If it has an imdbId, that exact page is used.
//   2. If that page's year is far from the movie's year (e.g. the 1974
//      Texas Chainsaw Massacre pointing at the 2003 remake), the link is
//      treated as wrong and the movie is matched again by title + year.
//   3. Movies with no link are matched by title + year (accents, "The",
//      punctuation and spacing ignored). If several IMDb titles fit equally
//      well, the most-voted one is used and the movie is listed for you to
//      double-check.
//   4. A link pasted into the site's "IMDb Link" field is "pinned"
//      (imdbPinned: true): this script never changes it, only the rating.
//   5. If several movies share one IMDb link, the best fit keeps it and the
//      others are matched again; an IMDb page already used by another movie
//      is never picked twice.
// Anything it can't sort out is listed at the end of the run and on the
// Action's summary page, so you can paste the right IMDb link for it.

const fs = require('fs');
const zlib = require('zlib');
const readline = require('readline');
const { Readable } = require('stream');

const FILE = 'index.html';
const BASICS_URL = 'https://datasets.imdbws.com/title.basics.tsv.gz';
const RATINGS_URL = 'https://datasets.imdbws.com/title.ratings.tsv.gz';
const YEAR_TOLERANCE = 2; // festival vs. release year, typos, etc.
const TODAY = new Date().toISOString().slice(0, 10);

// IMDb title types worth matching against. tvEpisode is left out on
// purpose: there are millions of them, with generic names like "Pilot".
const MOVIE_TYPES = new Set(['movie', 'tvMovie', 'video', 'short', 'tvSpecial']);
const SHOW_TYPES = new Set(['tvSeries', 'tvMiniSeries']);

// ── Matching helpers ─────────────────────────────────────────────────────

// Loose title key: ignores case, accents, punctuation, spacing, "&" vs "and"
// and a leading "The", so "The Texas Chain Saw Massacre" and "Texas
// Chainsaw Massacre" compare equal.
function titleKey(s) {
  return String(s || '')
    .normalize('NFD').replace(/[̀-ͯ]/g, '')
    .toLowerCase()
    .replace(/&/g, 'and')
    .replace(/^the\s+/, '')
    .replace(/[^a-z0-9]/g, '');
}

// Strict title compare (keeps accents), used to tell e.g. "Dracula" and the
// Spanish-language "Drácula" apart when both claim the same IMDb page.
function exactTitle(s) {
  return String(s || '').trim().toLowerCase();
}

// How many years the movie's year is outside an IMDb title's years (shows
// run from startYear to endYear, or are still running). Unknown years count
// as 0, i.e. no evidence of a mismatch.
function yearGap(movieYear, title) {
  const want = parseInt(movieYear, 10);
  if (isNaN(want) || !title.start) return 0;
  const end = title.end || (SHOW_TYPES.has(title.type) ? Infinity : title.start);
  if (want >= title.start && want <= end) return 0;
  return want < title.start ? title.start - want : want - end;
}

function isShow(movie) {
  return /SHOW/.test(movie.achievement || '');
}

function looksLikeImdb(rating) {
  const r = String(rating || '').trim();
  return r === '' || /imdb|mdb/i.test(r) || /^[\d.,]+\s*(\/\s*10)?$/.test(r) || /^no rating$/i.test(r);
}

function label(movie) {
  return `${movie.name} (${movie.year || '?'})`;
}

function describe(t) {
  const years = t.start ? (t.end && t.end !== t.start ? `${t.start}–${t.end}` : `${t.start}`) : '?';
  return `"${t.primary}" (${years}, ${t.id})`;
}

// ── IMDb data files ──────────────────────────────────────────────────────

// Streams a gzipped IMDb .tsv file row by row (the basics file is ~1 GB
// unzipped, so it's never held in memory whole).
async function* tsvRows(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Download failed (${res.status}): ${url}`);
  const lines = readline.createInterface({
    input: Readable.fromWeb(res.body).pipe(zlib.createGunzip()),
    crlfDelay: Infinity,
  });
  let first = true;
  for await (const line of lines) {
    if (first) { first = false; continue; } // header row
    yield line.split('\t');
  }
}

const val = v => (v === '\\N' || v === undefined ? '' : v);

// Keeps only the IMDb titles that could matter: the ones movies already link
// to, plus any whose name matches one of the movies' names.
async function loadTitles(movies) {
  const wantIds = new Set(movies.map(m => m.imdbId).filter(Boolean));
  const wantKeys = new Set(movies.map(m => titleKey(m.name)).filter(Boolean));
  const byId = new Map();
  const byKey = new Map();
  for await (const [id, type, primary, original, , start, end] of tsvRows(BASICS_URL)) {
    const linked = wantIds.has(id);
    const typeOk = MOVIE_TYPES.has(type) || SHOW_TYPES.has(type);
    const keys = [...new Set([titleKey(primary), titleKey(original)])].filter(k => wantKeys.has(k));
    if (!linked && !(typeOk && keys.length)) continue;
    const t = {
      id, type,
      primary: val(primary), original: val(original),
      start: parseInt(val(start), 10) || 0, end: parseInt(val(end), 10) || 0,
      rating: null, votes: 0,
    };
    byId.set(id, t);
    if (typeOk) for (const k of keys) {
      if (!byKey.has(k)) byKey.set(k, []);
      byKey.get(k).push(t);
    }
  }
  return { byId, byKey };
}

async function loadRatings(byId) {
  for await (const [id, rating, votes] of tsvRows(RATINGS_URL)) {
    const t = byId.get(id);
    if (t) { t.rating = parseFloat(rating); t.votes = parseInt(votes, 10) || 0; }
  }
}

// ── Matching ─────────────────────────────────────────────────────────────

// Best IMDb title for a movie by name + year, skipping pages that another
// movie already uses. Returns { title, ambiguous } or null.
function matchByTitle(movie, titles, takenBy) {
  const free = t => !takenBy.has(t.id) || takenBy.get(t.id) === movie;
  const preferred = isShow(movie) ? SHOW_TYPES : MOVIE_TYPES;
  const candidates = (titles.byKey.get(titleKey(movie.name)) || [])
    .filter(t => free(t) && yearGap(movie.year, t) <= YEAR_TOLERANCE);
  if (!candidates.length) return null;
  const rank = t => [yearGap(movie.year, t), preferred.has(t.type) ? 0 : 1];
  candidates.sort((a, b) => {
    const ra = rank(a), rb = rank(b);
    return ra[0] - rb[0] || ra[1] - rb[1] || b.votes - a.votes;
  });
  const best = rank(candidates[0]);
  const tied = candidates.filter(t => { const r = rank(t); return r[0] === best[0] && r[1] === best[1]; });
  return { title: candidates[0], ambiguous: tied.length > 1 ? tied : null };
}

// When several movies share one IMDb link, keep it on the best fit (pinned
// first, then exact title, then closest year) and clear it from the rest so
// they get matched again. If the best fits can't be told apart (e.g. two
// entries both called "Alone (2020)"), the first keeps the link and the
// others try a *different* IMDb title of that name; returns a note per such
// movie so the result can be listed for checking.
function resolveSharedIds(movies, titles) {
  const tieNotes = new Map();
  const groups = new Map();
  for (const m of movies) {
    if (!m.imdbId) continue;
    if (!groups.has(m.imdbId)) groups.set(m.imdbId, []);
    groups.get(m.imdbId).push(m);
  }
  for (const [id, group] of groups) {
    const t = titles.byId.get(id);
    if (group.length < 2 || !t) continue;
    const score = m => [
      m.imdbPinned ? 0 : 1,
      [t.primary, t.original].some(x => exactTitle(x) === exactTitle(m.name)) ? 0 : 1,
      yearGap(m.year, t),
    ];
    const cmp = (a, b) => a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
    const sorted = group.slice().sort((a, b) => cmp(score(a), score(b)));
    const keeper = sorted[0];
    for (const m of sorted) {
      if (m === keeper || m.imdbPinned) continue;
      if (cmp(score(m), score(keeper)) === 0) {
        tieNotes.set(m, `shared IMDb page ${describe(t)} with ${label(keeper)}`);
      }
      console.log(`${label(m)}: shares IMDb page ${describe(t)} with ${label(keeper)}; matching it again.`);
      delete m.imdbId;
    }
  }
  return tieNotes;
}

// ── Main ─────────────────────────────────────────────────────────────────

async function main() {
  let html = fs.readFileSync(FILE, 'utf-8');
  const match = html.match(/const MOVIES = (\[[\s\S]*?\]);/);
  if (!match) {
    console.error('Could not find "const MOVIES = [...]" in index.html');
    process.exit(1);
  }
  const movies = JSON.parse(match[1]);
  const queue = movies.filter(m => m.name && looksLikeImdb(m.rating));

  console.log('Downloading IMDb title list...');
  const titles = await loadTitles(queue);
  console.log('Downloading IMDb ratings...');
  await loadRatings(titles.byId);

  const problems = [];
  const toCheck = [];
  const originalIds = new Map(movies.map(m => [m, m.imdbId || '']));
  let ratingsChanged = 0;

  const tieNotes = resolveSharedIds(queue, titles);

  // Which movie uses each IMDb link, kept up to date as links change.
  const takenBy = new Map();
  for (const m of queue) if (m.imdbId && !takenBy.has(m.imdbId)) takenBy.set(m.imdbId, m);
  const setLink = (movie, id) => {
    if (movie.imdbId && takenBy.get(movie.imdbId) === movie) takenBy.delete(movie.imdbId);
    if (id) { movie.imdbId = id; takenBy.set(id, movie); } else delete movie.imdbId;
  };

  // Movies already linked go first, so their pages are "taken" before any
  // title matching happens for the rest.
  queue.sort((a, b) => (a.imdbId ? 0 : 1) - (b.imdbId ? 0 : 1));

  for (const movie of queue) {
    let t = movie.imdbId ? titles.byId.get(movie.imdbId) : null;

    if (movie.imdbId && !movie.imdbPinned) {
      if (!t) {
        console.log(`${label(movie)}: IMDb link ${movie.imdbId} isn't in IMDb's title list; matching it again.`);
        setLink(movie, '');
      } else if (yearGap(movie.year, t) > YEAR_TOLERANCE) {
        console.log(`${label(movie)}: IMDb link points to ${describe(t)}, wrong year; matching it again.`);
        setLink(movie, '');
        t = null;
      }
    }

    if (!movie.imdbId) {
      const found = matchByTitle(movie, titles, takenBy);
      if (!found) {
        problems.push(tieNotes.has(movie)
          ? `${label(movie)}: ${tieNotes.get(movie)}, and IMDb has no other title by that name. If it's a duplicate entry, delete it; otherwise paste its IMDb link in the site's Edit form.`
          : `${label(movie)}: no matching IMDb title found${movie.rating ? ` (current rating "${movie.rating}" may be wrong)` : ''}. Paste its IMDb link in the site's Edit form.`);
        movie.ratingChecked = TODAY;
        continue;
      }
      t = found.title;
      setLink(movie, t.id);
      if (tieNotes.has(movie)) {
        toCheck.push(`${label(movie)}: ${tieNotes.get(movie)}, so it's now linked to ${describe(t)} instead. If it was really a duplicate entry, delete it.`);
      } else if (found.ambiguous) {
        toCheck.push(`${label(movie)}: picked ${describe(t)}, the most-voted of ${found.ambiguous.map(describe).join(', ')}. If that's the wrong one, paste the right IMDb link in the site's Edit form.`);
      }
    }

    if (t && t.rating != null && !isNaN(t.rating)) {
      const newValue = `${t.rating.toFixed(1)} IMDb`;
      if ((movie.rating || '').trim() !== newValue) {
        console.log(`${label(movie)}: "${movie.rating || '—'}" -> "${newValue}"`);
        movie.rating = newValue;
        ratingsChanged++;
      }
    }
    movie.ratingChecked = TODAY;
  }

  // Movies that had an IMDb link before this run and now have a different
  // one (or none, if the old one was wrong and no right one was found).
  const linksFixed = movies.filter(m => originalIds.get(m) && originalIds.get(m) !== (m.imdbId || '')).length;
  const headline = `Checked ${queue.length} title(s): ${ratingsChanged} rating(s) changed, ${linksFixed} wrong IMDb link(s) fixed or removed.`;
  console.log(`\n${headline} Skipped ${movies.length - queue.length} with non-IMDb ratings.`);
  if (problems.length) {
    console.log(`\nNeeds your help (${problems.length}):`);
    problems.forEach(p => console.log(`  - ${p}`));
  }
  if (toCheck.length) {
    console.log(`\nWorth a quick check (${toCheck.length}):`);
    toCheck.forEach(p => console.log(`  - ${p}`));
  }
  if (process.env.GITHUB_STEP_SUMMARY) {
    const summary = [
      '## IMDb ratings update',
      headline,
      '',
      ...(problems.length ? [`### Needs your help (${problems.length})`, ...problems.map(p => `- ${p}`), ''] : []),
      ...(toCheck.length ? [`### Worth a quick check (${toCheck.length})`, ...toCheck.map(p => `- ${p}`), ''] : []),
      ...(!problems.length && !toCheck.length ? ['No problems found.', ''] : []),
    ].join('\n');
    fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
  }

  // A function replacement, so a "$" inside any title can't be read as a
  // special replace() pattern.
  html = html.replace(/const MOVIES = \[[\s\S]*?\];/, () => `const MOVIES = ${JSON.stringify(movies)};`);
  fs.writeFileSync(FILE, html, 'utf-8');
  console.log('index.html updated.');
}

main().catch(e => {
  console.error(e);
  process.exit(1);
});
