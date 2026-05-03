import fs from 'node:fs';
import path from 'node:path';

const root = process.cwd();
const rawPath = path.join(root, 'gift-list-raw.txt');
const outPath = path.join(root, 'gift-coins.json');

if (!fs.existsSync(rawPath)) {
  console.error('Missing gift-list-raw.txt in repo root.');
  process.exit(1);
}

const raw = fs.readFileSync(rawPath, 'utf-8');
const lines = raw
  .split(/\r?\n/)
  .map((x) => x.trim())
  .filter(Boolean);

function isCoinLine(s) {
  return /^\d+$/.test(s);
}

function cleanName(s) {
  return s
    .replace(/\s+/g, ' ')
    .replace(/[“”]/g, '"')
    .trim();
}

const stopPhrases = new Set([
  'Live',
  'Games',
  'Gifts',
  'Kick',
  'GPT',
  'English',
  'Download',
  'TikTok gifts list by countries',
  'List of Regions',
]);

const byName = new Map();

for (let i = 0; i < lines.length; i++) {
  const line = lines[i];
  if (!line || stopPhrases.has(line)) continue;
  if (line.toLowerCase().startsWith('last update:')) continue;
  if (line.startsWith('© ')) break;

  // Pattern in source: Name, Name (duplicate), Coins
  const next = lines[i + 1];
  const next2 = lines[i + 2];
  if (next && next2 && isCoinLine(next2)) {
    const n1 = cleanName(line);
    const n2 = cleanName(next);
    const coins = Number(next2);
    if (n1 && n2 && n1.toLowerCase() === n2.toLowerCase() && Number.isFinite(coins)) {
      const key = n1.toLowerCase();
      const prev = byName.get(key);
      if (!prev || prev.coins !== coins) {
        byName.set(key, { name: n1, coins });
      }
      i += 2;
      continue;
    }
  }

  // Fallback: Name followed by coin directly
  if (next && isCoinLine(next)) {
    const n = cleanName(line);
    const coins = Number(next);
    if (n && Number.isFinite(coins)) {
      const key = n.toLowerCase();
      const prev = byName.get(key);
      if (!prev || prev.coins !== coins) {
        byName.set(key, { name: n, coins });
      }
      i += 1;
      continue;
    }
  }
}

const gifts = [...byName.values()]
  .filter((g) => g.name.length > 0 && g.coins > 0)
  .sort((a, b) => a.name.localeCompare(b.name));

const out = { gifts };
fs.writeFileSync(outPath, JSON.stringify(out, null, 2), 'utf-8');

console.log(`Parsed ${gifts.length} gifts -> ${outPath}`);
