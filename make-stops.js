import fs from 'fs';
const [head, ...rows] = fs.readFileSync(process.argv[2], 'utf8').replace(/^\uFEFF/, '').trim().split(/\r?\n/);
const split = l => {
  const o = []; let c = '', q = false;
  for (const ch of l) {
    if (ch === '"') q = !q;
    else if (ch === ',' && !q) { o.push(c); c = ''; }
    else c += ch;
  }
  o.push(c); return o;
};
const cols = split(head), ix = n => cols.indexOf(n);
const out = rows.map(split)
  .map(r => ({ id: r[ix('stop_id')], name: r[ix('stop_name')], lat: +r[ix('stop_lat')], lon: +r[ix('stop_lon')] }))
  .filter(s => s.id && !isNaN(s.lat) && !isNaN(s.lon));
fs.writeFileSync('stops.json', JSON.stringify(out));
console.log(`wrote ${out.length} stops`);
