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
  .map(r => ({ id: r[ix('stop_id')], code: r[ix('stop_code')] || '', name: r[ix('stop_name')], lat: +r[ix('stop_lat')], lon: +r[ix('stop_lon')] }))
  .filter(s => s.id && !isNaN(s.lat) && !isNaN(s.lon));
fs.writeFileSync('stops.json', JSON.stringify(out));
console.log(`wrote ${out.length} stops`);

// route_id -> public route number (e.g. 320), if routes.txt was extracted
const routes = {};
if (fs.existsSync('routes.txt')) {
  const [rh, ...rr] = fs.readFileSync('routes.txt', 'utf8').replace(/^\uFEFF/, '').trim().split(/\r?\n/);
  const rc = split(rh), ri = n => rc.indexOf(n);
  for (const r of rr.map(split)) routes[r[ri('route_id')]] = r[ri('route_short_name')];
}
fs.writeFileSync('routes.json', JSON.stringify(routes));
console.log(`wrote ${Object.keys(routes).length} routes`);
