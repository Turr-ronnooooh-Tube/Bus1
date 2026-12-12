import GtfsRT from 'gtfs-realtime-bindings';
import stops from './stops.json';
import routes from './routes.json';

// TTC real-time feeds. If these ever fail, try the alternates:
//   https://gtfsrt.ttc.ca/trips/update?format=binary
//   https://gtfsrt.ttc.ca/vehicles/position?format=binary
const TRIPS = 'https://bustime.ttc.ca/gtfsrt/trips';
const VEHICLES = 'https://bustime.ttc.ca/gtfsrt/vehicles';

const stopById = Object.fromEntries(stops.map(s => [s.id, s]));
const stopByCode = Object.fromEntries(stops.filter(s => s.code).map(s => [s.code, s]));
const routeName = id => routes[id] || id;
const text = s => new Response(s, { headers: { 'content-type': 'text/plain; charset=utf-8' } });
const num = v => (v == null ? null : typeof v === 'number' ? v : v.toNumber ? v.toNumber() : Number(v));
const rad = d => (d * Math.PI) / 180;

function dist(aLat, aLon, bLat, bLon) {
  const R = 6371000, dLat = rad(bLat - aLat), dLon = rad(bLon - aLon);
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(rad(aLat)) * Math.cos(rad(bLat)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(h));
}

function nearest(lat, lon, n = 1) {
  const best = [];
  for (const s of stops) {
    const d = dist(lat, lon, s.lat, s.lon);
    if (best.length < n || d < best[best.length - 1].d) {
      best.push({ ...s, d });
      best.sort((a, b) => a.d - b.d);
      if (best.length > n) best.pop();
    }
  }
  return best;
}

async function feed(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url} -> ${r.status}`);
  return GtfsRT.transit_realtime.FeedMessage.decode(new Uint8Array(await r.arrayBuffer()));
}

// Live arrivals at the given stops, soonest first.
async function arrivals(stopIds, route, near) {
  const [trips, veh] = await Promise.all([feed(TRIPS), feed(VEHICLES)]);
  const wantRoute = r => !route || r === route || routeName(r) === route;
  if (near) {
    // nearest stops (to the user) that this route is about to serve
    const served = new Set();
    for (const e of trips.entity) {
      const tu = e.tripUpdate;
      if (!tu || !tu.stopTimeUpdate || !wantRoute(tu.trip.routeId)) continue;
      for (const st of tu.stopTimeUpdate) served.add(st.stopId);
    }
    stopIds = [...served].map(id => stopById[id]).filter(Boolean)
      .map(s => ({ id: s.id, d: dist(near.lat, near.lon, s.lat, s.lon) }))
      .sort((a, b) => a.d - b.d).slice(0, near.n).map(s => s.id);
  }
  const pos = {};
  for (const e of veh.entity) {
    const v = e.vehicle;
    if (v && v.position) {
      if (v.vehicle && v.vehicle.id) pos['v' + v.vehicle.id] = v.position;
      if (v.trip && v.trip.tripId) pos['t' + v.trip.tripId] = v.position;
    }
  }
  const now = Date.now() / 1000, out = [], seen = new Set();
  for (const e of trips.entity) {
    const tu = e.tripUpdate;
    if (!tu || !tu.stopTimeUpdate || !wantRoute(tu.trip.routeId)) continue;
    tu.stopTimeUpdate.forEach((st, i) => {
      if (!stopIds.includes(st.stopId)) return;
      const t = num(st.arrival && st.arrival.time) ?? num(st.departure && st.departure.time);
      if (!t || t < now - 30) return;
      const key = tu.trip.tripId + '|' + st.stopId;
      if (seen.has(key)) return;
      seen.add(key);
      const stop = stopById[st.stopId];
      const p = pos['v' + (tu.vehicle && tu.vehicle.id)] || pos['t' + tu.trip.tripId];
      const mins = Math.max(0, Math.round((t - now) / 60));
      let meters = p && stop ? Math.round(dist(p.latitude, p.longitude, stop.lat, stop.lon)) : null;
      // sanity check: a bus can't be 18 km away if it arrives in 1 minute
      if (meters != null && meters > (mins + 2) * 1000) meters = null;
      out.push({
        stopId: st.stopId,
        route: routeName(tu.trip.routeId),
        mins,
        stopsAway: i, // stops this bus makes before yours (0 = your stop is its next one)
        meters,
      });
    });
  }
  out.sort((a, b) => a.mins - b.mins);
  out.stops = stopIds;
  return out;
}

const dm = m => (m == null ? '' : m >= 1000 ? ` · ${(m / 1000).toFixed(1)} km` : ` · ${m} m`);
const fmt = a => `${a.route}: ${a.mins} min${dm(a.meters)} · ${a.stopsAway === 0 ? 'next stop' : a.stopsAway + ' stops away'}`;

const push = (env, body) =>
  fetch(`https://ntfy.sh/${env.NTFY_TOPIC}`, { method: 'POST', body, headers: { Title: 'Bus alert', Priority: 'high' } });

const getW = async env => JSON.parse((await env.KV.get('watches')) || '[]');

// Runs from cron. Checks saved rules and pushes a notification when one is met.
async function check(env) {
  const all = await getW(env);
  if (!all.length) return;
  const now = Date.now();
  const ws = all.filter(w => now <= w.expires); // drop expired rules
  if (ws.length !== all.length) await env.KV.put('watches', JSON.stringify(ws));
  if (!ws.length) return;

  let arr;
  try { arr = await arrivals([...new Set(ws.map(w => w.stopId))]); }
  catch (e) { console.log('bus data error: ' + e); return; }
  const fired = [];
  for (const w of ws) {
    const hit = arr.find(a =>
      a.stopId === w.stopId && (!w.route || a.route === w.route) &&
      (w.type === 'minutes' ? a.mins <= w.value
        : w.type === 'meters' ? a.meters != null && a.meters <= w.value
        : a.stopsAway <= w.value));
    if (hit) { await push(env, `${w.name} — ${fmt(hit)}`); fired.push(w); }
  }
  if (fired.length) await env.KV.put('watches', JSON.stringify(ws.filter(w => !fired.includes(w))));
}

export default {
  async fetch(req, env) {
    const u = new URL(req.url), q = u.searchParams;
    if (q.get('token') !== env.TOKEN) return new Response('no', { status: 401 });
    const lat = parseFloat(q.get('lat')), lon = parseFloat(q.get('lon'));

    if (u.pathname === '/test') { await push(env, 'Test from your bus worker'); return text('sent'); }

    if (u.pathname === '/debug') {
      // Shows what IDs the live feed uses and what our stop list calls them.
      const want = q.get('route'), trips = await feed(TRIPS), lines = [];
      for (const e of trips.entity) {
        const tu = e.tripUpdate;
        if (!tu || !tu.stopTimeUpdate || !tu.stopTimeUpdate.length) continue;
        if (want && tu.trip.routeId !== want && routeName(tu.trip.routeId) !== want) continue;
        const st = tu.stopTimeUpdate[0], a = stopById[st.stopId], b = stopByCode[st.stopId];
        lines.push(`feed route_id=${tu.trip.routeId} (public ${routeName(tu.trip.routeId)}), next stop_id=${st.stopId}, ${tu.stopTimeUpdate.length} stops listed\n  as stop_id: ${a ? a.name : 'none'}\n  as stop_code: ${b ? b.name : 'none'}`);
        if (lines.length >= 6) break;
      }
      return text(lines.join('\n') || 'no matching trips');
    }

    if (u.pathname === '/now' && q.get('route')) {
      const route = q.get('route');
      const arr = await arrivals(null, route, { lat, lon, n: 4 });
      if (!arr.stops.length) return text(`No live ${route} buses found right now`);
      return text(arr.stops.map(id => {
        const s = stopById[id], mine = arr.filter(a => a.stopId === id).slice(0, 3);
        return `${s.name} (${Math.round(dist(lat, lon, s.lat, s.lon))} m from you)\n` +
          (mine.length ? mine.map(fmt).join('\n') : 'no live arrivals');
      }).join('\n\n'));
    }

    if (u.pathname === '/now') {
      const near = nearest(lat, lon, 3);
      const arr = await arrivals(near.map(s => s.id));
      return text(near.map(s => {
        const mine = arr.filter(a => a.stopId === s.id).slice(0, 3);
        return `${s.name} (${Math.round(s.d)} m from you)\n` + (mine.length ? mine.map(fmt).join('\n') : 'no live arrivals');
      }).join('\n\n'));
    }

    if (u.pathname === '/watch') {
      let type = q.get('type'), value = parseFloat(q.get('value')), route = q.get('route') || null;
      if (!['minutes', 'meters', 'km', 'stops'].includes(type) || !value) return text('bad request');
      const label = type === 'minutes' ? value + ' min' : type === 'meters' ? value + ' m' : type === 'km' ? value + ' km' : value + ' stops';
      if (type === 'km') { type = 'meters'; value = value * 1000; } // stored as meters
      if (isNaN(lat) || isNaN(lon)) return text('need lat and lon');
      let s = nearest(lat, lon, 1)[0];
      if (route) { // watch the nearest stop that this route actually serves
        const r = await arrivals(null, route, { lat, lon, n: 1 });
        if (r.stops[0]) s = stopById[r.stops[0]];
      }
      const w = { type, value, route, stopId: s.id, name: s.name, expires: Date.now() + 3 * 3600e3 };
      const ws = await getW(env); ws.push(w);
      await env.KV.put('watches', JSON.stringify(ws));
      return text(`OK: watching ${s.name}${route ? ' route ' + route : ''}, alert at ${label}`);
    }

    if (u.pathname === '/clear') { await env.KV.put('watches', '[]'); return text('cleared'); }
    return text('use /now, /watch, /clear, /test');
  },

  // Cron can't run more often than once a minute, so check twice per run, 30 s apart.
  async scheduled(_event, env) {
    await check(env);
    await new Promise(r => setTimeout(r, 30000));
    await check(env);
  },
};
