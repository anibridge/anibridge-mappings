import { swaggerUI } from "@hono/swagger-ui";
import { OpenAPIHono, createRoute, z } from "@hono/zod-openapi";

type Bindings = { ASSETS: { fetch: (request: Request) => Promise<Response> } };

const app = new OpenAPIHono<{ Bindings: Bindings }>({ strict: false });

const PROVENANCE_URL =
  "https://github.com/anibridge/anibridge-mappings/releases/latest/download/provenance.zip";
const MAPPINGS_URL =
  "https://github.com/anibridge/anibridge-mappings/releases/latest/download/mappings.json";

type MappingsPayload = {
  [key: string]: { [key: string]: { [key: string]: string } };
};

let mappingsPromise: Promise<MappingsPayload> | null = null;
type IndexedSource = { descriptor: string; rangeCount: number };
type SourceIndex = Map<string, Map<string, Map<string, IndexedSource>>>;
let sourceIndexPromise: Promise<SourceIndex> | null = null;

const isDev = () => {
  try {
    return !!import.meta.env?.DEV;
  } catch {
    return false;
  }
};

const normalizeText = (value: string | undefined) =>
  (value ?? "").trim().toLowerCase();

const toInteger = (value: string | undefined, fallback: number) => {
  if (!value?.trim()) return fallback;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.trunc(parsed) : fallback;
};

const getMappings = async (): Promise<MappingsPayload> => {
  const EDGE_CACHE_TTL = 6 * 60 * 60;

  if (!mappingsPromise) {
    mappingsPromise = (async () => {
      const init: RequestInit & {
        cf?: { cacheTtl?: number; cacheEverything?: boolean };
      } = {
        headers: { Accept: "application/json" },
        ...(!isDev() && {
          cf: { cacheTtl: EDGE_CACHE_TTL, cacheEverything: true },
        }),
      };

      const res = await fetch(MAPPINGS_URL, init);
      if (!res.ok) {
        throw new Error(
          `Failed to fetch mappings: ${res.status} ${res.statusText}`,
        );
      }

      return (await res.json()) as MappingsPayload;
    })().catch((err) => {
      mappingsPromise = null;
      throw err;
    });
  }

  return mappingsPromise;
};

app.get("/data/provenance.zip", async (c) => {
  try {
    const upstream = await fetch(PROVENANCE_URL, {
      headers: { Accept: "application/zip" },
    });

    const headers = new Headers(upstream.headers);
    headers.set("Access-Control-Allow-Origin", "*");
    headers.set("Cache-Control", isDev() ? "no-store" : "public, max-age=3600");
    headers.set("Vary", "Origin");

    return new Response(await upstream.arrayBuffer(), {
      status: upstream.status,
      headers,
    });
  } catch (error) {
    console.error("Failed to proxy provenance.zip", error);
    return c.json({ error: "Failed to fetch provenance data." }, 502, {
      "Access-Control-Allow-Origin": "*",
    });
  }
});

const mappingsQuerySchema = z.object({
  provider: z.string().optional(),
  id: z.string().optional(),
  scope: z.string().optional(),
  limit: z.string().optional(),
  offset: z.string().optional(),
});

const mappingsResponseSchema = z.object({
  pagination: z.object({
    limit: z.number(),
    offset: z.number(),
    total: z.number(),
    returned: z.number(),
  }),
  data: z.record(
    z.string(),
    z.record(z.string(), z.record(z.string(), z.string())),
  ),
});

const mappingsRoute = createRoute({
  method: "get",
  path: "/api/v3/mappings",
  request: { query: mappingsQuerySchema },
  responses: {
    200: {
      description: "Search mappings.json entries by source",
      content: { "application/json": { schema: mappingsResponseSchema } },
    },
  },
});

const countRanges = (targets: MappingsPayload[string]) => {
  let count = 0;
  for (const [target, ranges] of Object.entries(targets)) {
    if (target.startsWith("$")) continue;
    for (const key of Object.keys(ranges)) {
      if (!key.startsWith("$")) count += 1;
    }
  }
  return count;
};

const getSourceIndex = async () => {
  if (!sourceIndexPromise) {
    sourceIndexPromise = (async () => {
      const mappings = await getMappings();
      const index: SourceIndex = new Map();

      for (const source of Object.keys(mappings)) {
        if (source.startsWith("$")) continue;
        const [provider, id, ...scopeParts] = source.split(":");
        if (!provider || !id) continue;
        const scope = scopeParts.join(":");
        const providerKey = normalizeText(provider);
        const idKey = normalizeText(id);
        const scopeKey = normalizeText(scope);

        let idMap = index.get(providerKey);
        if (!idMap) {
          idMap = new Map();
          index.set(providerKey, idMap);
        }
        let scopeMap = idMap.get(idKey);
        if (!scopeMap) {
          scopeMap = new Map();
          idMap.set(idKey, scopeMap);
        }
        if (!scopeMap.has(scopeKey)) {
          scopeMap.set(scopeKey, {
            descriptor: source,
            rangeCount: countRanges(mappings[source]),
          });
        }
      }

      return index;
    })().catch((err) => {
      sourceIndexPromise = null;
      throw err;
    });
  }

  return sourceIndexPromise;
};

app.openapi(mappingsRoute, async (c) => {
  const query = c.req.query();
  const providerQuery = normalizeText(query.provider);
  const idQuery = normalizeText(query.id);
  const scopeQuery = normalizeText(query.scope);
  const limit = Math.max(1, Math.min(toInteger(query.limit, 50), 1000));
  const offset = Math.max(0, toInteger(query.offset, 0));

  const mappings = await getMappings();
  const index = await getSourceIndex();
  const response: Record<string, Record<string, Record<string, string>>> = {};
  let total = 0;
  let added = 0;

  const appendRanges = (source: string, skip: number) => {
    for (const [target, entries] of Object.entries(mappings[source])) {
      if (target.startsWith("$")) continue;
      for (const [key, value] of Object.entries(entries)) {
        if (key.startsWith("$")) continue;
        if (skip > 0) {
          skip -= 1;
          continue;
        }

        const sourceBucket = (response[source] ??= {});
        const targetBucket = (sourceBucket[target] ??= {});
        targetBucket[key] = value;
        added += 1;
        if (added >= limit) return;
      }
    }
  };

  const idMaps = providerQuery ? [index.get(providerQuery)] : index.values();
  for (const idMap of idMaps) {
    if (!idMap) continue;
    const scopeMaps = idQuery ? [idMap.get(idQuery)] : idMap.values();
    for (const scopeMap of scopeMaps) {
      if (!scopeMap) continue;
      const sources = scopeQuery ? [scopeMap.get(scopeQuery)] : scopeMap.values();
      for (const source of sources) {
        if (!source) continue;
        const start = total;
        total += source.rangeCount;
        if (source.rangeCount > 0 && total > offset && added < limit) {
          appendRanges(source.descriptor, Math.max(0, offset - start));
        }
      }
    }
  }

  return c.json({
    pagination: { limit, offset, total, returned: added },
    data: response,
  });
});

app.doc31("/openapi.json", {
  openapi: "3.1.0",
  info: { version: "3.0.0", title: "AniBridge Mappings API" },
});

app.get(
  "/docs",
  swaggerUI({ url: "/openapi.json", title: "AniBridge Mappings API" }),
);

if (!isDev()) {
  app.get("*", (c) => c.env.ASSETS.fetch(c.req.raw));
}

export default app;
