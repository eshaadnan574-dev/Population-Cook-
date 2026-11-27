import express from 'express';
import path from 'path';
import { Readable } from 'stream';
import { fileURLToPath } from 'url';
import { RADIO_STREAM_ALLOWLIST } from './src/data/radioStations.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const OPEN_NOTIFY_URL = 'http://api.open-notify.org/iss-now.json';
const WHERE_ISS_URL = 'https://api.wheretheiss.at/v1/satellites/25544';
const PORT = Number(process.env.PORT) || 3000;

async function fetchJsonWithTimeout<T>(url: string, timeoutMs: number): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: controller.signal });
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}`);
    }
    return (await res.json()) as T;
  } finally {
    clearTimeout(timer);
  }
}

async function startServer() {
  const app = express();

  // Real-time ISS telemetry proxy using Open Notify API (avoids HTTPS mixed-content block)
  app.get('/api/iss', async (_req, res) => {
    try {
      const [openNotifyResult, telemetryResult] = await Promise.allSettled([
        fetchJsonWithTimeout<{
          message: string;
          timestamp: number;
          iss_position: { latitude: string; longitude: string };
        }>(OPEN_NOTIFY_URL, 3500),
        fetchJsonWithTimeout<{
          latitude: number;
          longitude: number;
          altitude: number;
          velocity: number;
          visibility: string;
          timestamp: number;
        }>(WHERE_ISS_URL, 3500),
      ]);

      if (openNotifyResult.status === 'fulfilled' && openNotifyResult.value?.iss_position) {
        const pos = openNotifyResult.value.iss_position;
        const extra =
          telemetryResult.status === 'fulfilled' ? telemetryResult.value : undefined;

        res.json({
          source: 'open-notify',
          latitude: Number(pos.latitude),
          longitude: Number(pos.longitude),
          altitude: extra ? Number(extra.altitude) : 418.4,
          velocity: extra ? Number(extra.velocity) : 27598,
          visibility: extra?.visibility ?? 'orbital',
          timestamp: Number(openNotifyResult.value.timestamp || Math.floor(Date.now() / 1000)),
        });
        return;
      }

      if (telemetryResult.status === 'fulfilled' && telemetryResult.value) {
        const data = telemetryResult.value;
        res.json({
          source: 'wheretheiss',
          latitude: Number(data.latitude),
          longitude: Number(data.longitude),
          altitude: Number(data.altitude),
          velocity: Number(data.velocity),
          visibility: String(data.visibility || 'orbital'),
          timestamp: Number(data.timestamp || Math.floor(Date.now() / 1000)),
        });
        return;
      }

      res.status(502).json({ error: 'Unable to reach Open Notify or orbital telemetry APIs' });
    } catch {
      res.status(500).json({ error: 'Internal server error fetching ISS telemetry' });
    }
  });

  // Live FM Radio stream relay using a strict server-side allowlist map (prevents SSRF & mixed-content blocks)
  app.get('/api/radio/stream/:stationId', async (req, res) => {
    const stationId = String(req.params.stationId || '').trim();
    const targetUrl = RADIO_STREAM_ALLOWLIST.get(stationId);

    if (!targetUrl) {
      res.status(404).json({ error: 'Unknown radio station ID' });
      return;
    }

    const controller = new AbortController();
    const connectTimer = setTimeout(() => controller.abort(), 9000);
    let streamStarted = false;

    const cleanup = () => {
      clearTimeout(connectTimer);
      if (!controller.signal.aborted) {
        controller.abort();
      }
    };

    req.on('close', cleanup);

    try {
      const upstream = await fetch(targetUrl, {
        signal: controller.signal,
        headers: {
          'User-Agent': 'Mozilla/5.0 (compatible; PopulationClockRadio/1.0)',
          'Icy-MetaData': '0',
          Accept: 'audio/mpeg, audio/aac, audio/aacp, audio/*;q=0.9, */*;q=0.5',
        },
        redirect: 'follow',
      });

      clearTimeout(connectTimer);

      if (!upstream.ok || !upstream.body) {
        if (!res.headersSent) {
          res.status(502).json({ error: 'Radio stream temporarily unavailable' });
        }
        return;
      }

      const rawCt = upstream.headers.get('content-type') || 'audio/mpeg';
      const safeContentType = rawCt.split(';')[0].trim().toLowerCase().startsWith('audio/')
        ? rawCt
        : 'audio/mpeg';

      res.status(200);
      res.setHeader('Content-Type', safeContentType);
      res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
      res.setHeader('X-Content-Type-Options', 'nosniff');

      streamStarted = true;
      const nodeStream = Readable.fromWeb(
        upstream.body as unknown as import('stream/web').ReadableStream<Uint8Array>
      );

      nodeStream.on('error', () => {
        if (!res.writableEnded) {
          res.end();
        }
      });

      nodeStream.pipe(res);
    } catch {
      clearTimeout(connectTimer);
      if (!streamStarted && !res.headersSent) {
        res.status(502).json({ error: 'Unable to connect to live radio broadcast' });
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });

  // Live Global Top 20 Radio Ranking Analysis (15-min cache from Radio Browser API)
  let top20Cache: { fetchedAt: number; stats: Record<string, { clicks: number; votes: number }> } | null = null;
  app.get('/api/radio/top20', async (_req, res) => {
    try {
      const now = Date.now();
      if (top20Cache && now - top20Cache.fetchedAt < 15 * 60 * 1000) {
        res.json({ cached: true, updatedAt: top20Cache.fetchedAt, stats: top20Cache.stats });
        return;
      }

      const [byClicks, byVotes] = await Promise.allSettled([
        fetchJsonWithTimeout<Array<{ url_resolved?: string; url?: string; clickcount?: number; votes?: number }>>(
          'https://de1.api.radio-browser.info/json/stations/topclick/60',
          4000
        ),
        fetchJsonWithTimeout<Array<{ url_resolved?: string; url?: string; clickcount?: number; votes?: number }>>(
          'https://de1.api.radio-browser.info/json/stations/topvote/40',
          4000
        ),
      ]);

      const urlStats = new Map<string, { clicks: number; votes: number }>();
      const ingest = (arr: Array<{ url_resolved?: string; url?: string; clickcount?: number; votes?: number }>) => {
        for (const item of arr) {
          const u = String(item.url_resolved || item.url || '').trim();
          if (!u) continue;
          const prev = urlStats.get(u);
          const clicks = Number(item.clickcount || 0);
          const votes = Number(item.votes || 0);
          urlStats.set(u, {
            clicks: Math.max(prev?.clicks ?? 0, clicks),
            votes: Math.max(prev?.votes ?? 0, votes),
          });
        }
      };

      if (byClicks.status === 'fulfilled') ingest(byClicks.value);
      if (byVotes.status === 'fulfilled') ingest(byVotes.value);

      const mapped: Record<string, { clicks: number; votes: number }> = {};
      for (const [stationId, streamUrl] of RADIO_STREAM_ALLOWLIST.entries()) {
        const hit = urlStats.get(streamUrl);
        if (hit) {
          mapped[stationId] = hit;
        }
      }

      top20Cache = { fetchedAt: now, stats: mapped };
      res.json({ cached: false, updatedAt: now, stats: mapped });
    } catch {
      res.json({ cached: false, updatedAt: Date.now(), stats: {} });
    }
  });

  // Real-time Weather Service via Open-Meteo (validates lat/lon coordinates strictly)
  app.get('/api/weather', async (req, res) => {
    const lat = Number(req.query.lat);
    const lon = Number(req.query.lon);

    if (!Number.isFinite(lat) || !Number.isFinite(lon) || lat < -90 || lat > 90 || lon < -180 || lon > 180) {
      res.status(400).json({ error: 'Invalid latitude or longitude coordinates' });
      return;
    }

    try {
      const upstreamUrl = new URL('https://api.open-meteo.com/v1/forecast');
      upstreamUrl.searchParams.set('latitude', lat.toFixed(4));
      upstreamUrl.searchParams.set('longitude', lon.toFixed(4));
      upstreamUrl.searchParams.set(
        'current',
        'temperature_2m,relative_humidity_2m,apparent_temperature,is_day,precipitation,weather_code,surface_pressure,wind_speed_10m'
      );
      upstreamUrl.searchParams.set(
        'daily',
        'weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max,precipitation_sum,sunrise,sunset'
      );
      upstreamUrl.searchParams.set('forecast_days', '16');
      upstreamUrl.searchParams.set('timezone', 'auto');

      const data = await fetchJsonWithTimeout<Record<string, unknown>>(upstreamUrl.toString(), 6000);
      res.setHeader('Cache-Control', 'no-store');
      res.json({ ...data, syncedAt: Date.now() });
    } catch {
      res.status(502).json({ error: 'Unable to fetch real-time Open-Meteo forecast' });
    }
  });

  // City Geocoding lookup for Weather Service (fixed Open-Meteo geocoding host)
  app.get('/api/weather/search', async (req, res) => {
    const query = String(req.query.q || '').trim().slice(0, 64);
    if (query.length < 2) {
      res.status(400).json({ error: 'Query too short' });
      return;
    }

    try {
      const geoUrl = new URL('https://geocoding-api.open-meteo.com/v1/search');
      geoUrl.searchParams.set('name', query);
      geoUrl.searchParams.set('count', '5');
      geoUrl.searchParams.set('language', 'en');
      geoUrl.searchParams.set('format', 'json');

      const data = await fetchJsonWithTimeout<{ results?: unknown[] }>(geoUrl.toString(), 5000);
      res.json({ results: Array.isArray(data.results) ? data.results : [] });
    } catch {
      res.status(502).json({ error: 'Unable to search weather locations' });
    }
  });

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://0.0.0.0:${PORT}`);
  });
}

void startServer();
