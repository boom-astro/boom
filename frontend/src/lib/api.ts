const API_BASE = "/api/babamul";

export type TokenRecord = {
  access_token: string;
  token_type: string;
  expires_at: number; // unix ms
};

export type ApiObject = Record<string, unknown>;

export type Profile = {
  id?: string;
  username: string;
  email: string;
  created_at: number;
  name?: string;
  avatar?: string;
  /** Provider slugs the account can sign in with, e.g. ["google", "orcid"] */
  identity_providers?: string[];
  orcid_id?: string | null;
  /** Whether this account may reach the admin page. Server-enforced on every
   * admin route regardless; this only decides what the UI offers. */
  is_admin?: boolean;
  acls?: string[];
} | null;

export type OAuthProvider = { id: string; name: string; start_url: string };

export type KafkaCredential = { id: string; name: string; kafka_username: string; kafka_password: string };

export type TokenPublic = { id: string; name: string; created_at: number; expires_at: number; last_used_at: number | null };
export type TokenResponse = { id: string; name: string; access_token: string; created_at: number; expires_at: number };

export const TOKEN_KEY = "api_token";
export const USERNAME_KEY = "api_user";

/** Parse a body that has already been read, throwing if it is not JSON. */
export function parseJsonText(text: string): unknown {
  // Quote 16+ digit integers: `JSON.parse` would round them and lose candid precision.
  const safeText = text.replace(/:\s*(-?\d{16,})(?![\d]*["])/g, (_, numStr) => `:"${numStr}"`);
  return JSON.parse(safeText);
}

export async function parseResponseJson(res: Response): Promise<unknown> {
  return parseJsonText(await res.text());
}

type DataEnvelope<T> = { data?: T };

export function unwrapData<T>(body: unknown, fallback: T): T {
  if (body && typeof body === "object" && "data" in body) {
    const dataVal = (body as DataEnvelope<unknown>).data;
    if (dataVal !== undefined) return dataVal as T;
  }
  return body === null || body === undefined ? fallback : (body as T);
}

export async function ensureOk(res: Response, action: string): Promise<void> {
  if (res.ok) return;
  const text = await res.text().catch(() => "");
  let body: unknown = null;
  try {
    body = parseJsonText(text);
  } catch {
    // Not JSON.
  }
  throw new Error(messageOf(body) ?? `${action} failed: ${res.status} ${text}`);
}

async function readJson(res: Response): Promise<unknown> {
  return parseResponseJson(res).catch(() => null);
}

async function readList<T>(res: Response): Promise<T[]> {
  const result = unwrapData<unknown>(await readJson(res), []);
  return Array.isArray(result) ? (result as T[]) : [];
}

function messageOf(body: unknown): string | undefined {
  if (!body || typeof body !== "object" || !("message" in body)) return undefined;
  const message = (body as { message?: unknown }).message;
  return typeof message === "string" ? message : undefined;
}

type TokenBody = { access_token: string; token_type?: string; expires_in?: number };

function hasAccessToken(body: unknown): body is TokenBody {
  return !!body && typeof body === "object" && "access_token" in body;
}

function getSavedToken(): TokenRecord | null {
  const raw = localStorage.getItem(TOKEN_KEY);
  if (!raw) return null;
  try {
    return JSON.parse(raw) as TokenRecord;
  } catch {
    return null;
  }
}

function saveToken(body: TokenBody) {
  const expires_in = typeof body.expires_in === "number" ? body.expires_in : 3600;
  const rec: TokenRecord = {
    access_token: body.access_token,
    token_type: body.token_type || "Bearer",
    expires_at: Date.now() + expires_in * 1000,
  };
  localStorage.setItem(TOKEN_KEY, JSON.stringify(rec));
}

/**
 * An authentication failure, as opposed to a request that merely failed.
 *
 * The difference decides whether the user gets signed out, so it has to be a
 * type rather than a message a caller matches on: a transient 500 and an
 * expired token both arrive at a caller as a rejected promise, and treating
 * them the same means a blip on one request signs somebody out mid-page.
 */
export class UnauthorizedError extends Error {
  constructor(message = "Unauthorized") {
    super(message);
    this.name = "UnauthorizedError";
  }
}

/** Notified whenever the stored credential is dropped. */
let onLogout: (() => void) | null = null;

/**
 * Register what else to tear down when the token goes.
 *
 * The token is only half of a session -- the rest is the profile the store
 * keeps, which is persisted to localStorage and so outlives the token. Clearing
 * the token alone leaves a page that was gated on that profile fully rendered
 * and quietly broken, every request on it failing before it reaches the
 * network. The store registers itself here rather than being imported, because
 * it imports this module.
 */
export function setLogoutHandler(handler: (() => void) | null) {
  onLogout = handler;
}

export function logout() {
  localStorage.removeItem(TOKEN_KEY);
  localStorage.removeItem(USERNAME_KEY);
  onLogout?.();
}

export function getTokenRecord(): TokenRecord | null {
  const t = getSavedToken();
  if (!t) return null;
  if (t.expires_at <= Date.now()) {
    localStorage.removeItem(TOKEN_KEY);
    return null;
  }
  return t;
}

export async function login(email: string, password: string): Promise<TokenRecord | null> {
  const res = await fetch(`${API_BASE}/auth`, {
    method: "POST",
    // Form-encoded for compatibility with the OAuth2 password grant.
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ email, password }).toString(),
  });
  await ensureOk(res, "Login");
  const body = await parseResponseJson(res);
  if (!hasAccessToken(body)) throw new Error("Auth response missing access_token");
  saveToken(body);
  localStorage.setItem(USERNAME_KEY, email);
  return getTokenRecord();
}

/**
 * The providers could not be asked for, as distinct from there being none.
 *
 * Only this is worth retrying. A usable answer is final, including an empty
 * one: that is a deployment that configured no provider.
 */
export class OAuthProvidersUnavailable extends Error {}

export async function fetchOAuthProviders(): Promise<OAuthProvider[]> {
  let res: Response;
  try {
    res = await fetch(`${API_BASE}/oauth/providers`);
  } catch {
    throw new OAuthProvidersUnavailable("the API could not be reached");
  }
  if (!res.ok) {
    throw new OAuthProvidersUnavailable(`the API answered ${res.status}`);
  }
  let text: string;
  try {
    text = await res.text();
  } catch {
    // The headers arrived and the body did not. A connection dropped
    // mid-response is the same transport failure as never reaching the API,
    // so it must not read as "this deployment has no providers".
    throw new OAuthProvidersUnavailable("the response body could not be read");
  }
  let body: unknown;
  try {
    body = parseJsonText(text);
  } catch {
    // Read in full and not JSON: the API disagreeing with us rather than a
    // blip, which retrying cannot fix. Same for a readable non-list below.
    return [];
  }
  const data = unwrapData<unknown>(body, []);
  return Array.isArray(data) ? (data as OAuthProvider[]) : [];
}

export function startOAuthLogin(provider: OAuthProvider, redirectTo?: string) {
  const query = redirectTo ? `?${new URLSearchParams({ redirect_to: redirectTo })}` : "";
  // `start_url` is API-relative; API_BASE already carries the /api prefix.
  const path = provider.start_url.replace(/^\/babamul/, "");
  window.location.assign(`${API_BASE}${path}${query}`);
}

export function saveOAuthToken(params: TokenBody) {
  saveToken(params);
  return getTokenRecord();
}

/** No account exists until `verifyOAuthEmail` confirms the code this mails out. */
export async function completeOAuthEmail(ticket: string, email: string): Promise<void> {
  const res = await fetch(`${API_BASE}/oauth/complete`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ticket, email }),
  });
  if (res.ok) return;
  throw new Error(messageOf(await readJson(res)) ?? `Request failed: ${res.status}`);
}

export async function verifyOAuthEmail(ticket: string, code: string): Promise<{ next?: string }> {
  const res = await fetch(`${API_BASE}/oauth/verify`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ticket, code }),
  });
  const body = await readJson(res);
  if (!res.ok) throw new Error(messageOf(body) ?? `Confirmation failed: ${res.status}`);
  if (!hasAccessToken(body)) throw new Error("Confirmation response missing access_token");
  saveToken(body);
  const next = (body as { next?: unknown }).next;
  return { next: typeof next === "string" ? next : undefined };
}

export async function forgotPassword(email: string): Promise<void> {
  const res = await fetch(`${API_BASE}/forgot-password`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email }),
  });
  await ensureOk(res, "Request");
}

export async function resetPassword(email: string, token: string, new_password: string): Promise<void> {
  const res = await fetch(`${API_BASE}/reset-password`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, token, new_password }),
  });
  await ensureOk(res, "Password reset");
}

const authorization = (token: TokenRecord) => `${token.token_type} ${token.access_token}`;

// Exported for the admin client, which shares this request path rather than
// carrying a second copy of the auth handling.
export async function fetchWithAuth(input: RequestInfo, init: RequestInit = {}) {
  const token = getTokenRecord();
  if (!token) {
    // Through `logout` rather than straight to the throw: the usual way to get
    // here is `getTokenRecord` finding an expired record and dropping it, which
    // is a session ending and has to tear down the rest of one. Only
    // `ensureProfileLoaded` used to notice, so a page polling directly -- the
    // admin page does, on two timers -- kept its persisted profile and stayed
    // rendered over a session that had already gone.
    logout();
    throw new UnauthorizedError("Not authenticated");
  }
  const headers = new Headers(init.headers || {});
  headers.set("Authorization", authorization(token));
  const res = await fetch(input, { ...init, headers });
  if (res.status === 401) {
    logout();
    throw new UnauthorizedError();
  }
  return res;
}

export async function fetchObject(survey: string, objectId: string): Promise<ApiObject> {
  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/objects/${encodeURIComponent(objectId)}`;
  const res = await fetchWithAuth(url);
  await ensureOk(res, "Fetch object");
  return unwrapData<ApiObject>(await readJson(res), {});
}

type ProfileWire = (NonNullable<Profile> & { _id?: string }) | null;

function normalizeProfile(wire: ProfileWire): Profile {
  if (!wire || typeof wire.username !== "string" || typeof wire.email !== "string") return null;
  const { id, _id, ...rest } = wire;
  return { ...rest, id: id || _id || undefined };
}

export async function fetchProfile(): Promise<Profile> {
  const res = await fetchWithAuth(`${API_BASE}/profile`);
  await ensureOk(res, "Fetch profile");
  return normalizeProfile(unwrapData<ProfileWire>(await readJson(res), null));
}

/** Pass an empty string to clear the name: having none is a normal state. */
export async function updateProfileName(name: string): Promise<Profile> {
  const res = await fetchWithAuth(`${API_BASE}/profile`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  const body = await readJson(res);
  if (!res.ok) throw new Error(messageOf(body) ?? `Update profile failed: ${res.status}`);
  return normalizeProfile(unwrapData<ProfileWire>(body, null));
}

export async function fetchKafkaCredentials(): Promise<KafkaCredential[]> {
  const res = await fetchWithAuth(`${API_BASE}/kafka-credentials`);
  await ensureOk(res, "Fetch kafka credentials");
  return readList<KafkaCredential>(res);
}

export async function createKafkaCredential(name: string): Promise<KafkaCredential> {
  const res = await fetchWithAuth(`${API_BASE}/kafka-credentials`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  await ensureOk(res, "Create kafka credential");
  const body = await readJson(res);
  if (body && typeof body === "object" && "credential" in body) {
    return (body as { credential: KafkaCredential }).credential;
  }
  return unwrapData<KafkaCredential>(body, {} as KafkaCredential);
}

export async function deleteKafkaCredential(credentials_id: string): Promise<void> {
  const url = `${API_BASE}/kafka-credentials/${encodeURIComponent(credentials_id)}`;
  await ensureOk(await fetchWithAuth(url, { method: "DELETE" }), "Delete kafka credential");
}

export async function fetchTokens(): Promise<TokenPublic[]> {
  const res = await fetchWithAuth(`${API_BASE}/tokens`);
  await ensureOk(res, "Fetch tokens");
  return readList<TokenPublic>(res);
}

export async function createToken(name: string, expires_in_days?: number): Promise<TokenResponse> {
  const res = await fetchWithAuth(`${API_BASE}/tokens`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name, expires_in_days }),
  });
  await ensureOk(res, "Create token");
  return unwrapData<TokenResponse>(await readJson(res), {} as TokenResponse);
}

export async function deleteToken(tokenId: string): Promise<void> {
  const url = `${API_BASE}/tokens/${encodeURIComponent(tokenId)}`;
  await ensureOk(await fetchWithAuth(url, { method: "DELETE" }), "Delete token");
}

export type AlertSearchParams = {
  object_id?: string;
  ra?: number;
  dec?: number;
  radius_arcsec?: number;
  start_jd?: number;
  end_jd?: number;
  min_magpsf?: number;
  max_magpsf?: number;
  min_drb?: number;
  max_drb?: number;
  is_rock?: boolean;
  is_star?: boolean;
  is_near_brightstar?: boolean;
  is_stationary?: boolean;
  is_positive?: boolean;
  max_host_dist_mpc?: number;
  limit?: number;
  skip?: number;
};

export type Cutouts = {
  cutoutScience?: string;
  cutoutDifference?: string;
  cutoutTemplate?: string;
};

export type HostSummary = {
  name?: string | null;
  catalog?: string | null;
  ra?: number;
  dec?: number;
  z?: number | null;
  z_err?: number | null;
  z_type?: 'photometric' | 'spectroscopic' | null;
  dist_mpc?: number | null;
  dist_mpc_method?: string | null;
  sep_arcsec: number;
  sep_kpc?: number | null;
  d_dlr: number;
};

export type Alert = {
  objectId?: string;
  candid: string;
  jd: number;
  candidate: {
    jd: number;
    magpsf?: number;
    fid?: number;
    drb?: number;
    reliability?: number;
    [key: string]: unknown;
  };
  properties?: {
    best_host?: HostSummary | null;
    [key: string]: unknown;
  } | null;
  [key: string]: unknown;
};

export async function fetchAlerts(survey: string, params: AlertSearchParams): Promise<Alert[]> {
  const searchParams = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null) searchParams.append(key, String(value));
  });

  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/alerts?${searchParams}`;
  const res = await fetchWithAuth(url);
  await ensureOk(res, "Fetch alerts");
  return readList<Alert>(res);
}

async function fetchCutouts(survey: string, query: string): Promise<Cutouts> {
  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/cutouts?${query}`;
  const res = await fetchWithAuth(url);
  await ensureOk(res, "Fetch cutouts");
  const result = unwrapData<unknown>(await readJson(res), {});
  return typeof result === "object" && result ? (result as Cutouts) : {};
}

export function fetchAlertCutouts(survey: string, candid: string): Promise<Cutouts> {
  return fetchCutouts(survey, `candid=${encodeURIComponent(candid)}`);
}

export function fetchObjCutouts(survey: string, objectId: string): Promise<Cutouts> {
  return fetchCutouts(survey, `objectId=${encodeURIComponent(objectId)}`);
}

export type VillarFit = {
  candid: string | number;
  reduced_chi2: number | null;
  peak_mag: number | null;
  t_peak: number | null;
  params: Record<string, number | null>;
};

export async function fetchVillarFit(survey: string, objectId: string): Promise<VillarFit | null> {
  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/villar-fit?objectId=${encodeURIComponent(objectId)}`;
  const res = await fetchWithAuth(url);
  if (res.status === 404) return null;
  await ensureOk(res, "Fetch Villar fit");
  return unwrapData<VillarFit | null>(await readJson(res), null);
}

/** A Hyrax model that can be run on demand against objects of a survey. */
export type ClassificationModel = {
  id: string;
  name: string;
  description: string;
};

/** Result of running a Hyrax model on a single object, on demand. */
export type HyraxClassification = {
  model?: string;
  /** Class name -> probability. The model names its own classes. */
  classes?: Record<string, number>;
  /** Highest-probability class. */
  pred_class?: string;
  /** Evidential uncertainty, 0 (well-evidenced) to 1. */
  vacuity?: number;
  /** Entropy of the predicted class distribution. */
  predictive_entropy?: number;
  /** How many photometry points the model actually used. */
  n_events_used?: number;
};

export async function fetchClassificationModels(survey: string): Promise<ClassificationModel[]> {
  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/classification-models`;
  const res = await fetchWithAuth(url);
  await ensureOk(res, "Fetching classification models");
  return readList<ClassificationModel>(res);
}

export async function classifyObject(
  survey: string,
  objectId: string,
  model: string,
): Promise<HyraxClassification> {
  const url = `${API_BASE}/surveys/${encodeURIComponent(survey)}/objects/${encodeURIComponent(objectId)}/classify`;
  const res = await fetchWithAuth(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model }),
  });
  await ensureOk(res, `Running ${model}`);
  return unwrapData<HyraxClassification>(await parseResponseJson(res), {});
}

export type NightlyStat = {
  date: string;
  ztf?: number;
  ztf_private?: number;
  lsst?: number;
  decam?: number;
  winter?: number;
  askap?: number;
  argus?: number;
  roman?: number;
  desi?: number;
  sdss?: number;
  lamost?: number;
  fourmost?: number;
  windows?: Record<string, { start: string; end: string }>;
};

function optionalAuthHeaders(): HeadersInit {
  const token = getTokenRecord();
  return token ? { Authorization: authorization(token) } : {};
}

export async function fetchStats(startDate: string, endDate: string, survey?: string): Promise<NightlyStat[]> {
  const params = new URLSearchParams({ start_date: startDate, end_date: endDate });
  if (survey) params.set("survey", survey);
  const res = await fetch(`${API_BASE}/stats/nightly?${params}`, { headers: optionalAuthHeaders() });
  await ensureOk(res, "Fetch stats");
  return readList<NightlyStat>(res);
}

export async function refreshStats(startDate: string, endDate: string, survey?: string): Promise<void> {
  const params = new URLSearchParams({ start_date: startDate, end_date: endDate });
  if (survey) params.set("survey", survey);
  const res = await fetchWithAuth(`${API_BASE}/stats/refresh?${params}`, { method: "POST" });
  if (res.ok) return;
  throw new Error(messageOf(await readJson(res)) ?? `Refresh stats failed: ${res.status}`);
}

export type TopicInfo = {
  name: string;
  n_alerts: number;
  retention_days: number;
};

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AvroSchema = Record<string, any>;

export async function fetchSchema(survey: string): Promise<AvroSchema> {
  const res = await fetch(`${API_BASE}/surveys/${encodeURIComponent(survey)}/schemas`);
  await ensureOk(res, "Fetch schema");
  return ((await readJson(res)) ?? {}) as AvroSchema;
}

export async function fetchTopics(): Promise<TopicInfo[]> {
  const res = await fetch(`${API_BASE}/stats/kafka`);
  await ensureOk(res, "Fetch topics");
  return readList<TopicInfo>(res);
}

export type CollectionEntry = {
  name: string;
  count?: number;
  size_bytes?: number;
};

export type CollectionStats = {
  n_collections: number;
  collections: CollectionEntry[];
};

export async function fetchCollectionStats(): Promise<CollectionStats> {
  const res = await fetch(`${API_BASE}/stats/collections?count=true&size=true`, { headers: optionalAuthHeaders() });
  await ensureOk(res, "Fetch collection stats");
  return unwrapData<CollectionStats>(await readJson(res), { n_collections: 0, collections: [] });
}

export function surveysWithAlerts(collections: CollectionEntry[]): Set<string> | null {
  if (!collections.length) return null;
  return new Set(
    collections
      .filter((c) => c.name.endsWith("_alerts") && (c.count ?? 0) > 0)
      .map((c) => c.name.slice(0, -"_alerts".length).toLowerCase()),
  );
}

export type LiveBin = {
  start: string;
  received: number;
  processed: number;
  latency_s: number | null;
  latency_max_s: number | null;
};

export type LiveSurvey = {
  survey: string;
  start: string;
  end: string;
  received: number;
  processed: number;
  last_received_at: string | null;
  bins: LiveBin[];
};

export type LiveIngest = {
  date: string;
  bin_minutes: number;
  updated_at: string;
  surveys: LiveSurvey[];
};

export type LiveNight = "current" | "previous";

export async function fetchLiveIngest(night: LiveNight = "current"): Promise<LiveIngest> {
  const res = await fetch(`${API_BASE}/stats/live?night=${night}`, { headers: optionalAuthHeaders() });
  await ensureOk(res, "Fetch live ingest");
  return unwrapData<LiveIngest>(await readJson(res), { date: "", bin_minutes: 10, updated_at: "", surveys: [] });
}

export type SearchResult = {
  objectId: string;
  ra: number;
  dec: number;
  survey: string;
};

export type SearchObjectsResponse = {
  results: SearchResult[];
  message?: string;
};

export async function searchObjects(value: string, limit: number = 10): Promise<SearchObjectsResponse> {
  const params = new URLSearchParams({ object_id: value, limit: String(limit) });
  const res = await fetchWithAuth(`${API_BASE}/objects?${params}`);
  if (res.status === 400) {
    const message = messageOf(await readJson(res));
    if (message) return { results: [], message };
    throw new Error(`Search objects failed: ${res.status}`);
  }
  await ensureOk(res, "Search objects");
  const body = await readJson(res);
  const result = unwrapData<unknown>(body, []);
  return {
    results: Array.isArray(result) ? (result as SearchResult[]) : [],
    message: messageOf(body),
  };
}

/** AppleCiDEr's classification, as stored in `classifications.applecider_fusion`. */
export type AppleCiderFusion = {
  /** Absent, like level and probability, when every level abstained. */
  decision_label?: string;
  /** "class", "family" or "domain": the deepest level that survived its gate. */
  decision_level?: string;
  decision_probability?: number;
  abstain_completely: boolean;
  /** Calibrated leaf probabilities, keyed by class name ("AGN-like", ...). */
  class_probabilities: Record<string, number>;
};

export type SimilarObject = {
  object_id: string;
  /** COSINE similarity, so higher is closer. */
  score: number;
  /** Null when that alert has no classification or it could not be looked up. */
  applecider_fusion?: AppleCiderFusion | null;
};

/** The seed of a similarity search, with its own AppleCiDEr classification. */
export type QueryObject = Omit<SimilarObject, "score">;

/**
 * The searched object with its AppleCiDEr classification, and the objects whose
 * fusion embedding is closest to its own. A 404 means no embedding is stored
 * (only ZTF alerts that pass the AppleCiDEr gate get one), so it returns no
 * query and an empty list, with the server's explanation, rather than throwing.
 */
export async function fetchSimilarObjects(
  objectId: string,
  topK: number = 10
): Promise<{ query?: QueryObject; results: SimilarObject[]; message?: string }> {
  const url = `${API_BASE}/similarity/objects`;
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ object_id: objectId, top_k: topK }),
  });
  const body = await parseResponseJson(res).catch(() => null);
  const message =
    body && typeof body === "object" && "message" in body
      ? String((body as { message?: unknown }).message)
      : undefined;

  if (res.status === 404) {
    return { results: [], message: message ?? `No embedding stored for ${objectId}` };
  }
  if (!res.ok) {
    throw new Error(message ?? `Similarity search failed: ${res.status}`);
  }

  const data = unwrapData<{ query?: QueryObject; neighbors?: unknown }>(body, {});
  return {
    query: data.query,
    results: Array.isArray(data.neighbors) ? (data.neighbors as SimilarObject[]) : [],
  };
}

export class EmbeddingsDisabled extends Error {}

export async function fetchEmbeddingsCount(): Promise<number> {
  const url = `${API_BASE}/embeddings/count`;
  const res = await fetch(url);
  if (!res.ok) {
    const txt = await res.text().catch(() => "");
    const message = `Fetch embedding count failed: ${res.status} ${txt}`;
    throw res.status === 501 ? new EmbeddingsDisabled(message) : new Error(message);
  }
  const body = await parseResponseJson(res).catch(() => ({}));
  const data = unwrapData<{ count?: number }>(body, {});
  return typeof data.count === "number" ? data.count : 0;
}

export default {
  login,
  logout,
  setLogoutHandler,
  getTokenRecord,
  fetchOAuthProviders,
  startOAuthLogin,
  saveOAuthToken,
  completeOAuthEmail,
  verifyOAuthEmail,
  forgotPassword,
  resetPassword,
  fetchObject,
  fetchProfile,
  updateProfileName,
  classifyObject,
  fetchClassificationModels,
  fetchAlerts,
  fetchAlertCutouts,
  fetchObjCutouts,
  fetchStats,
  refreshStats,
  fetchCollectionStats,
  fetchLiveIngest,
};
