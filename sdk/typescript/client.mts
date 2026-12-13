/** A world-local route selector, not an authenticated actor.
 * 世界内的路由选择参数，不是已认证主体。 */
export interface ChannelRoute {
  readonly tenantId: string;
  readonly worldId: string;
  readonly channelId: string;
}

/** Each value represents only the named delivery evidence.
 * 每个值仅代表对应事件的投递凭证。 */
export type DeliveryMilestone =
  | "DELIVERY_MILESTONE_ACCEPTED"
  | "DELIVERY_MILESTONE_PERSISTED"
  | "DELIVERY_MILESTONE_PUBLISHED"
  | "DELIVERY_MILESTONE_DELIVERED"
  | "DELIVERY_MILESTONE_READ";

/** An acceptance receipt, not a delivery guarantee.
 * 接收回执，不保证送达。 */
export interface SendReceipt {
  readonly messageId: string;
  readonly milestones: readonly DeliveryMilestone[];
}

/** A visible history record, without recipient receipt information.
 * 可见的历史消息不含收件人回执。 */
export interface HistoryMessage {
  readonly messageId: string;
  readonly body: string;
  readonly acceptedAt: string;
}

/** A native World message with a reply hint, not an authorization to see the original.
 * 带回复提示的原生世界消息，不代表已有访问原消息的权限。 */
export interface WorldPublication extends HistoryMessage {
  readonly reply: boolean;
}

/** One authorized page and its opaque continuation, if any.
 * 一页获准访问的消息及其可选的后续不透明游标。 */
export interface HistoryPage {
  readonly messages: readonly HistoryMessage[];
  readonly nextPageToken: string;
}

/** Client inputs and injectable browser-compatible dependencies.
 * 客户端参数以及可注入的浏览器兼容依赖。 */
export interface ClientOptions {
  readonly origin: string;
  readonly bearerToken: (signal?: AbortSignal) => string | Promise<string>;
  readonly fetch?: typeof globalThis.fetch;
  readonly privateBearerToken?: (signal?: AbortSignal) => string | Promise<string>;
  readonly operatorBearerToken?: (signal?: AbortSignal) => string | Promise<string>;
}

export type ReportReason = "spam" | "harassment" | "threat" | "other";
export type ReportDisposition = "insufficient_evidence" | "policy_violation";

/** Body-free metadata available only from the operator queue or decision.
 * 仅限审核队列或处置返回的不含正文元数据。 */
export interface WorldReportCase {
  readonly caseId: string;
  readonly reason: ReportReason;
  readonly revision: 1 | 2;
  readonly openedAt: string;
  readonly expiresAt: string;
  readonly disposition?: ReportDisposition;
  readonly resolvedAt?: string;
}

export interface WorldReportPage {
  readonly cases: readonly WorldReportCase[];
  readonly next?: string;
}

/** Per-call controls for reading a history page.
 * 查询消息历史的一次性控制参数。 */
export interface HistoryOptions {
  readonly pageSize?: number;
  readonly pageToken?: string;
  readonly signal?: AbortSignal;
}

/** One live chat connection; not a GameLift login or durable device record.
 * 一条实时聊天连接，不是 GameLift 登录或持久设备记录。 */
export interface SelfConnection {
  readonly reference: string;
  readonly connectedAt: string;
}

/** Current observed coverage; partial never means the player is offline.
 * 当前观测覆盖范围，部分结果绝不代表玩家离线。 */
export interface SelfConnectionPage {
  readonly connections: readonly SelfConnection[];
  readonly scope: "observed-chat-nodes";
  readonly next: string;
  readonly partial: boolean;
}

/** Controls for one bounded self-connection query.
 * 一次有界自有连接查询的控制项。 */
export interface SelfConnectionOptions {
  readonly pageSize?: number;
  readonly after?: string;
  readonly signal?: AbortSignal;
}

/** Current authorized conversation row; unread is a flag, not a count.
 * 当前授权的会话条目；未读为标记，不代表数量。 */
export interface PrivateConversation {
  readonly conversationId: string;
  readonly activity: string;
  readonly preview: string;
  readonly unread: boolean;
}

export interface PrivateConversationPage {
  readonly conversations: readonly PrivateConversation[];
  readonly indexedSince: string;
  readonly next?: string;
}

export interface PrivateMessage {
  readonly messageId: string;
  readonly body: string;
  readonly ordinal: string;
}

/** An authorized event and its exact native subscription topic.
 * 已授权活动及其确切原生订阅主题。 */
export interface TimedEvent {
  readonly eventId: string;
  readonly label: string;
  readonly topic: string;
  readonly opensAt: string;
  readonly expiresAt: string;
}

/** A bounded view; partial never means the player has no other events.
 * 有界结果；部分结果不表示玩家没有其他活动。 */
export interface TimedEventWindow {
  readonly events: readonly TimedEvent[];
  readonly partial: boolean;
}

/** A current roster-scoped chat observation, not a game login or definitive offline status.
 * 当前活动名册范围内的聊天观测，不代表游戏登录或确定离线。 */
export interface EventRosterMemberStatus {
  readonly account: string;
  readonly connection: "connected" | "not_observed" | "unknown";
  readonly activity: "recent" | "not_observed" | "unknown";
}

function instantOrder(v: string): string {
  return v.slice(0, 19) + (v[19] === "." ? v.slice(20, -1) : "").padEnd(9, "0");
}

function timedEvent(value: unknown): TimedEvent {
  if (!isObject(value) || !exactShape(value, ["eventId", "label", "topic", "opensAt", "expiresAt"]) ||
      !isID(value.eventId) || typeof value.label !== "string" || value.label.length === 0 ||
      encoder.encode(value.label).byteLength > 128 || typeof value.topic !== "string" ||
      !isUTCInstant(value.opensAt) || !isUTCInstant(value.expiresAt) || instantOrder(value.opensAt) >= instantOrder(value.expiresAt)) {
    throw new ProtocolError();
  }
  const slices = value.topic.split(":");
  if (slices.length !== 5 || slices[0] !== "timed-event" || slices[1] !== "v1" ||
      !isID(slices[2]) || !isID(slices[3]) || slices[4] !== value.eventId) throw new ProtocolError();
  return {eventId: value.eventId, label: value.label, topic: value.topic, opensAt: value.opensAt, expiresAt: value.expiresAt};
}

function isPrivateCursor(value: unknown): value is string {
  return typeof value === "string" && value.length <= 384 && !/[^A-Za-z0-9_-]/.test(value);
}

function isPrivateOrdinal(value: unknown): value is string {
  return typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value) &&
    !/[^0-9]/.test(value) && BigInt(value) <= 18446744073709551615n;
}

function isUTCInstant(value: unknown): value is string {
  return typeof value === "string" && value.endsWith("Z") &&
    /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(value) && Number.isFinite(Date.parse(value));
}

const statuses = {
  400: ["invalid_request", "no_retry"],
  401: ["unauthenticated", "no_retry"],
  403: ["permission_denied", "no_retry"],
  404: ["not_found", "no_retry"],
  409: ["conflict", "no_retry"],
  429: ["resource_exhausted", "retry_with_hint"],
  500: ["internal", "no_retry"],
  503: ["unavailable", "retry_with_backoff"],
} as const;

const ephemeralUnconfirmed = ["publication_unconfirmed", "no_retry"] as const;
type CanonicalFailure = (typeof statuses)[keyof typeof statuses] | typeof ephemeralUnconfirmed;

/** A recognized, sanitized server failure. A 404 never distinguishes absence from concealment.
 * 已识别且不含内部细节的服务端错误；404 不区分资源不存在和被隐藏。 */
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly reason: CanonicalFailure[0],
    readonly retry: CanonicalFailure[1],
  ) {
    super(reason);
    this.name = "ApiError";
  }
}

/** The response did not match the public REST contract.
 * 响应不符合公开 REST 契约。 */
export class ProtocolError extends Error {
  constructor() {
    super("Unexpected NexVox response.");
    this.name = "ProtocolError";
  }
}

const milestones = [
  "DELIVERY_MILESTONE_ACCEPTED",
  "DELIVERY_MILESTONE_PERSISTED",
  "DELIVERY_MILESTONE_PUBLISHED",
  "DELIVERY_MILESTONE_DELIVERED",
  "DELIVERY_MILESTONE_READ",
] as const;
const allowedMilestones = new Set<unknown>(milestones);
const encoder = new TextEncoder();
const maxRequestBytes = 16 * 1024;
const maxEncodedBodyBytes = maxRequestBytes - 256;
const maxCursorBytes = 2048;
const maxFailureBytes = 64 * 1024;
const maxHistoryBytes = 16 * 1024 * 1024;

function isID(value: unknown): value is string {
  return typeof value === "string" && value.length >= 1 && value.length <= 128 && !/[^A-Za-z0-9_-]/.test(value);
}

function isCursor(value: unknown): value is string {
  return typeof value === "string" && value.length <= maxCursorBytes && !/[^A-Za-z0-9._~-]/.test(value);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function exactShape(o: Record<string, unknown>, required: readonly string[], optional: readonly string[] = []): boolean {
  return required.every((key) => Object.hasOwn(o, key)) &&
    Object.keys(o).every((key) => required.includes(key) || optional.includes(key));
}

function originURL(origin: string): string {
  const parsed = new URL(origin);
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(parsed.hostname);
  if ((parsed.protocol !== "https:" && !(parsed.protocol === "http:" && loopback)) ||
      parsed.pathname !== "/" || parsed.username || parsed.password || parsed.href !== `${parsed.origin}/`) {
    throw new TypeError("Use an HTTPS origin, or HTTP on loopback for local tests.");
  }
  return parsed.origin;
}

function channelPath(route: ChannelRoute): string {
  const {tenantId, worldId, channelId} = route;
  if (!isID(tenantId) || !isID(worldId) || !isID(channelId)) {
    throw new TypeError("Invalid world-local channel ID.");
  }
  return `/v1/tenants/${tenantId}/worlds/${worldId}/channels/${channelId}/messages`;
}

function encodeBody(body: string, replyTo?: string): string {
  if (typeof body !== "string" || /[\uD800-\uDFFF]/u.test(body)) {
    throw new TypeError("Invalid message text.");
  }
  // Match the server's conservative escaped-size calculation before sending.
  // 发送前按服务端保守的转义后字节数计算大小。
  const encoded = JSON.stringify(body).replace(/[<>&\u2028\u2029]/gu, "\\u0000");
  const request = JSON.stringify(replyTo === undefined ? {body} : {body, replyTo});
  if (encoder.encode(encoded).length > maxEncodedBodyBytes || encoder.encode(request).length > maxRequestBytes) {
    throw new TypeError("Message exceeds the REST send budget.");
  }
  return request;
}

function isBearer(token: string): boolean {
  return typeof token === "string" && token.length > 0 && token.length <= maxRequestBytes &&
    !/[^A-Za-z0-9._~+/=-]/.test(token) && /^[A-Za-z0-9._~+/-]+=*$/.test(token);
}

function accepted(value: unknown): SendReceipt {
  if (!isObject(value) || !exactShape(value, ["messageId", "milestones"]) ||
      !isID(value.messageId) || !Array.isArray(value.milestones) ||
      !value.milestones.every((m) => allowedMilestones.has(m)) ||
      new Set(value.milestones).size !== value.milestones.length ||
      !value.milestones.includes("DELIVERY_MILESTONE_ACCEPTED")) {
    throw new ProtocolError();
  }
  return {messageId: value.messageId, milestones: value.milestones as DeliveryMilestone[]};
}

function history(value: unknown): HistoryPage {
  if (!isObject(value) || !exactShape(value, ["messages"], ["nextPageToken"]) || !Array.isArray(value.messages) ||
      (Object.hasOwn(value, "nextPageToken") && !isCursor(value.nextPageToken))) {
    throw new ProtocolError();
  }
  const messages = value.messages.map(historyMessage);
  return {messages, nextPageToken: typeof value.nextPageToken === "string" ? value.nextPageToken : ""};
}

function messageFields(id: unknown, body: unknown, time: unknown): HistoryMessage {
  if (!isID(id) || typeof body !== "string" || !isISOUTC(time)) throw new ProtocolError();
  return {messageId: id, body, acceptedAt: time};
}

function isISOUTC(time: unknown): time is string {
  return typeof time === "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(time) &&
    !/[\r\n]/.test(time) && Number.isFinite(Date.parse(time));
}

function isReportReason(value: unknown): value is ReportReason {
  return value === "spam" || value === "harassment" || value === "threat" || value === "other";
}

function isReportDisposition(value: unknown): value is ReportDisposition {
  return value === "insufficient_evidence" || value === "policy_violation";
}

function reportCursor(value: unknown): value is string {
  return typeof value === "string" && value.length <= 300 && !/[^A-Za-z0-9_-]/.test(value);
}

function worldReportCase(value: unknown): WorldReportCase {
  if (!isObject(value) || !exactShape(value, ["caseId", "reason", "revision", "openedAt", "expiresAt"], ["disposition", "resolvedAt"]) ||
      !isID(value.caseId) || !isReportReason(value.reason) || !isISOUTC(value.openedAt) || !isISOUTC(value.expiresAt) ||
      Date.parse(value.expiresAt) <= Date.parse(value.openedAt) || (value.revision !== 1 && value.revision !== 2)) throw new ProtocolError();
  const base: WorldReportCase = {caseId: value.caseId, reason: value.reason, revision: value.revision, openedAt: value.openedAt, expiresAt: value.expiresAt};
  if (value.revision === 1) {
    if (Object.hasOwn(value, "disposition") || Object.hasOwn(value, "resolvedAt")) throw new ProtocolError();
    return base;
  }
  if (!isReportDisposition(value.disposition) || !isISOUTC(value.resolvedAt) ||
      Date.parse(value.resolvedAt) < Date.parse(value.openedAt) || Date.parse(value.resolvedAt) >= Date.parse(value.expiresAt)) throw new ProtocolError();
  return {...base, disposition: value.disposition, resolvedAt: value.resolvedAt};
}

function historyMessage(value: unknown): HistoryMessage {
  if (!isObject(value) || !exactShape(value, ["messageId", "body", "acceptedAt"])) throw new ProtocolError();
  return messageFields(value.messageId, value.body, value.acceptedAt);
}

/** Decode Centrifuge application data, without allowing target metadata in the public frame.
 * 解码 Centrifuge 应用数据，不允许公共帧携带原消息元数据。 */
export function decodeWorldPublication(value: unknown): WorldPublication {
  if (!isObject(value) || !exactShape(value, ["message_id", "body", "accepted_at"], ["reply"]) ||
      (Object.hasOwn(value, "reply") && value.reply !== true)) throw new ProtocolError();
  return {...messageFields(value.message_id, value.body, value.accepted_at), reply: value.reply === true};
}

function validConnectionRef(value: unknown): value is string {
  return typeof value === "string" && value.length === 43 && /^[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]$/.test(value);
}

/** Read the optional reference from decoded native connect reply data.
 * 从已解码的原生连接回包数据中读取可选的连接引用。 */
export function selfReferenceFromConnectData(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (!isObject(value) || !Object.hasOwn(value, "selfConnectionRef")) return undefined;
  if (!validConnectionRef(value.selfConnectionRef)) throw new ProtocolError();
  return value.selfConnectionRef;
}

function selfInventory(value: unknown, requested: number, after: string): SelfConnectionPage {
  if (!isObject(value) || !exactShape(value, ["connections", "next", "partial", "scope"]) ||
      !Array.isArray(value.connections) || value.connections.length > requested ||
      typeof value.partial !== "boolean" || value.scope !== "observed-chat-nodes" ||
      (value.next !== "" && (value.partial || !validConnectionRef(value.next)))) {
    throw new ProtocolError();
  }
  let previous = after;
  const connections = value.connections.map((item: unknown): SelfConnection => {
    if (!isObject(item) || !exactShape(item, ["reference", "connectedAt"]) ||
        !validConnectionRef(item.reference) || item.reference <= previous ||
        typeof item.connectedAt !== "string" ||
        !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(item.connectedAt) ||
        /[\r\n]/.test(item.connectedAt) || !Number.isFinite(Date.parse(item.connectedAt))) {
      throw new ProtocolError();
    }
    previous = item.reference;
    return {reference: item.reference, connectedAt: item.connectedAt};
  });
  if (value.next !== "" && (connections.length !== requested || value.next !== previous)) throw new ProtocolError();
  return {connections, scope: value.scope, next: value.next, partial: value.partial};
}

const maxJSONDepth = 32;

// JSON.parse enforces grammar, but discards duplicate object members. Walk the
// bounded text first to preserve that evidence and reject excessive nesting
// before constructing the full JSON object. Decode only disjoint key tokens.
// JSON.parse 校验语法但会丢弃重复成员。先扫描有界文本，在构造对象前拒绝重复键和过深嵌套；
// 仅解码互不重叠的键标记。
function parseUniqueJSON(text: string): unknown {
  const stack: (Set<string> | null)[] = [];
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (c === "{" || c === "[") {
      if (stack.length >= maxJSONDepth) throw new ProtocolError();
      stack.push(c === "{" ? new Set<string>() : null);
    } else if (c === "}" || c === "]") {
      stack.pop();
    } else if (c === '"') {
      const start = i;
      while (++i < text.length && text[i] !== '"') {
        if (text[i] === "\\") i++;
      }
      if (i >= text.length) throw new ProtocolError();
      const keys = stack.at(-1);
      if (keys === undefined || keys === null) continue;
      let separator = i + 1;
      while (text[separator] === " " || text[separator] === "\t" ||
             text[separator] === "\n" || text[separator] === "\r") separator++;
      if (text[separator] !== ":") continue;
      const key = JSON.parse(text.slice(start, i + 1)) as string;
      if (keys.has(key)) throw new ProtocolError();
      keys.add(key);
    }
  }
  return JSON.parse(text) as unknown;
}

async function jsonResponse(response: Response, maxBytes: number): Promise<unknown> {
  if (response.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase() !== "application/json" ||
      response.body === null) {
    void response.body?.cancel().catch(() => {});
    throw new ProtocolError();
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", {fatal: true});
  let text = "";
  let bytes = 0;
  try {
    for (;;) {
      const {done, value} = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > maxBytes) throw new ProtocolError();
      text += decoder.decode(value, {stream: true});
    }
    return parseUniqueJSON(text + decoder.decode());
  } catch {
    void reader.cancel().catch(() => {});
    throw new ProtocolError();
  } finally {
    reader.releaseLock();
  }
}

/** Browser-compatible REST v1 client with no automatic application retries.
 * 兼容浏览器的 REST v1 客户端，不进行应用层自动重试。 */
export class NexVoxRestClient {
  readonly #origin: string;
  readonly #token: ClientOptions["bearerToken"];
  readonly #privateToken: ClientOptions["privateBearerToken"];
  readonly #operatorToken: ClientOptions["operatorBearerToken"];
  readonly #fetch: typeof globalThis.fetch;

  constructor(options: ClientOptions) {
    this.#origin = originURL(options.origin);
    this.#token = options.bearerToken;
    this.#privateToken = options.privateBearerToken;
    this.#operatorToken = options.operatorBearerToken;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  /** Submit once. On an explicit replay, reuse the key only with the same canonical request.
   * 只提交一次。显式重放时，原键仅可用于同一个规范化请求。 */
  async sendMessage(route: ChannelRoute, body: string, idempotencyKey: string, signal?: AbortSignal): Promise<SendReceipt> {
    return this.#sendWorld(route, body, idempotencyKey, undefined, signal);
  }

  /** Submit a reply in a supported protected World; reuse the key only for identical text and target.
   * 在支持的受保护世界中提交回复；仅相同正文和原消息可复用幂等键。 */
  async sendWorldReply(route: ChannelRoute, body: string, replyTo: string, idempotencyKey: string, signal?: AbortSignal): Promise<SendReceipt> {
    if (!isID(replyTo)) throw new TypeError("Invalid original message ID.");
    return this.#sendWorld(route, body, idempotencyKey, replyTo, signal);
  }

  async #sendWorld(route: ChannelRoute, body: string, idempotencyKey: string, replyTo?: string, signal?: AbortSignal): Promise<SendReceipt> {
    if (!isID(idempotencyKey)) throw new TypeError("Invalid idempotency key.");
    const url = this.#origin + channelPath(route);
    const requestBody = encodeBody(body, replyTo);
    const result = await this.#request(url, {
      method: "POST",
      headers: {"Content-Type": "application/json", "Idempotency-Key": idempotencyKey},
      body: requestBody,
    }, 202, maxFailureBytes, signal);
    return accepted(result);
  }

  /** Resolve the original from a visible reply ID under current history authorization.
   * 使用可见回复标识按当前历史访问授权解析原消息。 */
  async getWorldReplyContext(replyId: string, signal?: AbortSignal): Promise<HistoryMessage> {
    if (!isID(replyId)) throw new TypeError("Invalid reply message ID.");
    const value = await this.#request(this.#origin + "/v1/chat/world/replies/context", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({replyId}),
    }, 200, maxFailureBytes, signal);
    const original = historyMessage(value);
    if (original.messageId === replyId) throw new ProtocolError();
    return original;
  }

  /** Submit one visible message only after the player consents to scoped review.
   * 仅在玩家同意限域审核后，提交一条可见消息。 */
  async submitWorldReport(messageId: string, reason: ReportReason, consent: true, key: string, signal?: AbortSignal): Promise<string> {
    if (!isID(messageId) || !isReportReason(reason) || consent !== true || !isID(key)) throw new TypeError("Invalid World report.");
    const value = await this.#request(this.#origin + "/v1/chat/world/reports", {
      method: "POST", headers: {"Content-Type": "application/json", "Idempotency-Key": key}, body: JSON.stringify({messageId, reason, consent}),
    }, 202, 512, signal);
    if (!isObject(value) || !exactShape(value, ["reportId"]) || !isID(value.reportId)) throw new ProtocolError();
    return value.reportId;
  }

  /** Read one operator-scoped case page. It never includes source evidence.
   * 读取一页审核员限域案件，不包含原始证据。 */
  async listWorldReports(after = "", signal?: AbortSignal): Promise<WorldReportPage> {
    if (!reportCursor(after)) throw new TypeError("Invalid case continuation.");
    const value = await this.#postReportOperator("/list", {after}, undefined, signal);
    if (!isObject(value) || !exactShape(value, ["cases"], ["next"]) || !Array.isArray(value.cases) || value.cases.length > 8 ||
        (Object.hasOwn(value, "next") && (!reportCursor(value.next) || !value.next || value.next === after))) throw new ProtocolError();
    const cases = value.cases.map(worldReportCase);
    if (new Set(cases.map((item) => item.caseId)).size !== cases.length) throw new ProtocolError();
    return typeof value.next === "string" ? {cases, next: value.next} : {cases};
  }

  /** Open one original only after server-side evidence access is audited.
   * 仅在服务端提交证据访问审计后打开一条原消息。 */
  async getWorldReportEvidence(caseId: string, signal?: AbortSignal): Promise<HistoryMessage> {
    if (!isID(caseId)) throw new TypeError("Invalid case ID.");
    return historyMessage(await this.#postReportOperator("/evidence", {caseId}, undefined, signal));
  }

  /** Record one case decision, not an applied restriction. Retry only unchanged input.
   * 记录一项案件结论，不代表已处罚。重试时须保持原输入。 */
  async resolveWorldReport(caseId: string, expectedRevision: number, disposition: ReportDisposition,
      key: string, signal?: AbortSignal): Promise<WorldReportCase> {
    if (!isID(caseId) || !isID(key) || (expectedRevision !== 1 && expectedRevision !== 2) || !isReportDisposition(disposition)) {
      throw new TypeError("Invalid case decision.");
    }
    const value = worldReportCase(await this.#postReportOperator("/resolve", {caseId, expectedRevision, disposition}, key, signal));
    if (value.caseId !== caseId || value.revision !== 2 || value.disposition !== disposition) throw new ProtocolError();
    return value;
  }

  #postReportOperator(path: string, body: object, key?: string, signal?: AbortSignal): Promise<unknown> {
    if (!this.#operatorToken) throw new TypeError("A separate operator token callback is required.");
    const headers = new Headers({"Content-Type": "application/json"});
    if (key) headers.set("Idempotency-Key", key);
    return this.#request(this.#origin + "/v1/control/world/reports" + path, {
      method: "POST", headers, body: JSON.stringify(body),
    }, 200, maxFailureBytes, signal, this.#operatorToken);
  }

  /** Fetch one page. This method does not follow cursors automatically.
   * 查询一页，不自动追踪后续游标。 */
  async listMessages(route: ChannelRoute, options: HistoryOptions = {}): Promise<HistoryPage> {
    const url = new URL(this.#origin + channelPath(route));
    if (options.pageSize !== undefined) {
      if (!Number.isInteger(options.pageSize) || options.pageSize < 0 || options.pageSize > 0xffffffff) {
        throw new TypeError("Invalid page size.");
      }
      url.searchParams.set("pageSize", String(options.pageSize));
    }
    if (options.pageToken !== undefined) {
      if (!isCursor(options.pageToken)) throw new TypeError("Invalid page token.");
      if (options.pageToken !== "") url.searchParams.set("pageToken", options.pageToken);
    }
    const result = history(await this.#request(url.toString(), {method: "GET"}, 200, maxHistoryBytes, options.signal));
    if ((options.pageSize && result.messages.length > options.pageSize) ||
        (result.nextPageToken !== "" && result.nextPageToken === options.pageToken)) {
      throw new ProtocolError();
    }
    return result;
  }

  /** List only the current account and character binding's observed chat connections.
   * 只列出当前账号及角色绑定的已观测聊天连接。 */
  async listSelfConnections(options: SelfConnectionOptions = {}): Promise<SelfConnectionPage> {
    const url = new URL(this.#origin + "/v1/chat/me/connections");
    const size = options.pageSize ?? 16;
    if (!Number.isInteger(size) || size < 1 || size > 16) throw new TypeError("Invalid connection page size.");
    if (options.pageSize !== undefined) url.searchParams.set("pageSize", String(size));
    const after = options.after ?? "";
    if (after !== "") {
      if (!validConnectionRef(after)) throw new TypeError("Invalid connection cursor.");
      url.searchParams.set("after", after);
    }
    return selfInventory(await this.#request(url.toString(), {method: "GET"}, 200, 4096, options.signal), size, after);
  }

  /** Request closure of one chat connection. A return is acceptance, not a physical close receipt.
   * 请求关闭一条聊天连接。返回只表示已受理，并非物理关闭凭证。 */
  async disconnectSelfConnection(reference: string, signal?: AbortSignal): Promise<void> {
    if (!validConnectionRef(reference)) throw new TypeError("Invalid connection reference.");
    const result = await this.#request(this.#origin + "/v1/chat/me/connections/" + reference + "/disconnect",
      {method: "POST"}, 202, 256, signal);
    if (!isObject(result) || !exactShape(result, ["accepted"]) || result.accepted !== true) throw new ProtocolError();
  }

  /** Exchange a Cognito access token for a separate, anchored private session.
   * 将 Cognito 访问令牌交换为单独的带锚点私信会话。 */
  async exchangePrivateSession(characterId: string, cognito: ClientOptions["bearerToken"], signal?: AbortSignal):
      Promise<{readonly sessionToken: string; readonly expiresAt: string}> {
    if (!isID(characterId)) throw new TypeError("Invalid character ID.");
    const value = await this.#postPrivate("/session/exchange", {characterId}, 201, 4096, signal, cognito);
    if (!isObject(value) || !exactShape(value, ["sessionToken", "expiresAt"]) ||
        typeof value.sessionToken !== "string" || !isBearer(value.sessionToken) || !isUTCInstant(value.expiresAt)) throw new ProtocolError();
    return {sessionToken: value.sessionToken, expiresAt: value.expiresAt};
  }

  /** Send a durable private message using the selected peer reference.
   * 使用所选对端引用发送持久私信。 */
  async sendPrivateMessage(peer: string, retryKey: string, body: string, signal?: AbortSignal): Promise<string> {
    if (!isID(peer) || !isID(retryKey) || !body || encoder.encode(body).byteLength > 4096) throw new TypeError("Invalid private message.");
    const value = await this.#postPrivate("/send", {peer, retryKey, body}, 200, 256, signal);
    if (!isObject(value) || !exactShape(value, ["messageId"]) || !isID(value.messageId)) throw new ProtocolError();
    return value.messageId;
  }

  /** Read one eventually indexed page; no cursor implies only the end of the observed index.
   * 读取一页最终一致索引；无后续游标只表示已到所观测索引末尾。 */
  async listPrivateConversations(limit = 6, after = "", signal?: AbortSignal): Promise<PrivateConversationPage> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 6 || !isPrivateCursor(after)) throw new TypeError("Invalid private inbox query.");
    const page = await this.#postPrivate("/conversations", {limit, after}, 200, 16_384, signal);
    if (!isObject(page) || !exactShape(page, ["conversations", "indexedSince"], ["next"]) || !isUTCInstant(page.indexedSince) ||
        !Array.isArray(page.conversations) || page.conversations.length > limit ||
        (page.next !== undefined && (!isPrivateCursor(page.next) || page.next === "" || page.next === after))) throw new ProtocolError();
    const seen = new Set<string>();
    const conversations = page.conversations.map((item: unknown): PrivateConversation => {
      if (!isObject(item) || !exactShape(item, ["conversationId", "activity", "preview", "unread"]) ||
          !isID(item.conversationId) || seen.has(item.conversationId) || !isUTCInstant(item.activity) ||
          typeof item.preview !== "string" || !item.preview || encoder.encode(item.preview).byteLength > 256 ||
          typeof item.unread !== "boolean") throw new ProtocolError();
      seen.add(item.conversationId);
      return {conversationId: item.conversationId, activity: item.activity, preview: item.preview, unread: item.unread};
    });
    const result = {conversations, indexedSince: page.indexedSince};
    return page.next === undefined ? result : {...result, next: page.next};
  }

  /** Resolve one opaque conversation locator; keep ordinals as decimal strings.
   * 使用不透明会话定位引用查询；序号保持十进制字符串。 */
  async readPrivateHistory(conversationId: string, limit = 8, signal?: AbortSignal): Promise<readonly PrivateMessage[]> {
    if (!isID(conversationId) || !Number.isInteger(limit) || limit < 1 || limit > 8) throw new TypeError("Invalid private history query.");
    const value = await this.#postPrivate("/history", {conversationId, limit}, 200, 200_000, signal);
    if (!isObject(value) || !exactShape(value, ["messages"]) || !Array.isArray(value.messages) ||
        value.messages.length === 0 || value.messages.length > limit) throw new ProtocolError();
    let previous: bigint | undefined;
    return value.messages.map((row: unknown): PrivateMessage => {
      if (!isObject(row) || !exactShape(row, ["messageId", "body", "ordinal"]) || !isID(row.messageId) ||
          typeof row.body !== "string" || !row.body || encoder.encode(row.body).byteLength > 4096 ||
          !isPrivateOrdinal(row.ordinal) || (previous !== undefined && BigInt(row.ordinal) !== previous - 1n)) throw new ProtocolError();
      previous = BigInt(row.ordinal);
      return {messageId: row.messageId, body: row.body, ordinal: row.ordinal};
    });
  }

  /** Advance only this account's read state for an observed message.
   * 仅推进此账户对已观测消息的阅读状态。 */
  async acknowledgePrivateMessage(conversationId: string, messageId: string, ordinal: string, signal?: AbortSignal): Promise<void> {
    if (!isID(conversationId) || !isID(messageId) || !isPrivateOrdinal(ordinal)) throw new TypeError("Invalid private read marker.");
    const value = await this.#postPrivate("/read", {conversationId, messageId, ordinal}, 200, 256, signal);
    if (!isObject(value) || !exactShape(value, ["marked"]) || value.marked !== true) throw new ProtocolError();
  }

  /** Discover the bounded active-event window using the current World session.
   * 使用当前世界会话发现有界活动窗口。 */
  async listTimedEvents(signal?: AbortSignal): Promise<TimedEventWindow> {
    const value = await this.#request(this.#origin + "/v1/chat/events", {method: "GET"}, 200, 8192, signal);
    if (!isObject(value) || !exactShape(value, ["events", "partial"]) || !Array.isArray(value.events) ||
        value.events.length > 6 || typeof value.partial !== "boolean") throw new ProtocolError();
    const events = value.events.map(timedEvent);
    if (new Set(events.map((event) => event.eventId)).size !== events.length) throw new ProtocolError();
    return {events, partial: value.partial};
  }

  /** Resolve an exact event while the caller can still subscribe to it.
   * 在调用者仍有订阅权限时定位确切活动。 */
  async getTimedEvent(eventId: string, signal?: AbortSignal): Promise<TimedEvent> {
    if (!isID(eventId)) throw new TypeError("Invalid timed event ID.");
    const event = timedEvent(await this.#request(this.#origin + "/v1/chat/events/" + eventId,
      {method: "GET"}, 200, 4096, signal));
    if (event.eventId !== eventId) throw new ProtocolError();
    return event;
  }

  /** Submit once; a missing broker confirmation is not safe to retry automatically.
   * 仅提交一次；中间件未确认时不可自动重试。 */
  async sendTimedEventMessage(eventId: string, body: string, signal?: AbortSignal): Promise<string> {
    if (!isID(eventId) || !body) throw new TypeError("Invalid timed event message.");
    const result = await this.#request(this.#origin + "/v1/chat/events/" + eventId + "/messages", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: encodeBody(body),
    }, 200, 256, signal, this.#token, true);
    if (!isObject(result) || !exactShape(result, ["messageId", "delivery"]) ||
        !isID(result.messageId) || result.delivery !== "ephemeral") throw new ProtocolError();
    return result.messageId;
  }

  /** Observe up to eight game-authorized targets. An omitted target is not evidence that it is offline.
   * 最多观测八个获游戏授权的对象；未返回对象不代表其离线。 */
  async listTimedEventMemberStatuses(eventId: string, accounts: readonly string[], signal?: AbortSignal):
      Promise<readonly EventRosterMemberStatus[]> {
    if (!isID(eventId) || !Array.isArray(accounts) || accounts.length === 0 || accounts.length > 8 ||
        accounts.some((account) => !isID(account)) || new Set(accounts).size !== accounts.length) {
      throw new TypeError("Invalid event roster query.");
    }
    const requested = new Set(accounts);
    const value = await this.#request(this.#origin + "/v1/chat/events/" + eventId + "/member-statuses", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({accounts}),
    }, 200, 4096, signal);
    if (!isObject(value) || !exactShape(value, ["members"]) || !Array.isArray(value.members) ||
        value.members.length > accounts.length) throw new ProtocolError();
    return value.members.map((item: unknown): EventRosterMemberStatus => {
      if (!isObject(item) || !exactShape(item, ["account", "connection", "activity"]) ||
          !isID(item.account) || !requested.delete(item.account) ||
          (item.connection !== "connected" && item.connection !== "not_observed" && item.connection !== "unknown") ||
          (item.activity !== "recent" && item.activity !== "not_observed" && item.activity !== "unknown")) throw new ProtocolError();
      return {account: item.account, connection: item.connection, activity: item.activity};
    });
  }

  #postPrivate(path: string, body: object, status: number, limit: number, signal?: AbortSignal,
      token: ClientOptions["privateBearerToken"] = this.#privateToken): Promise<unknown> {
    if (token === undefined) throw new TypeError("A separate private session provider is required.");
    return this.#request(this.#origin + "/v1/chat/private" + path, {
      method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body),
    }, status, limit, signal, token);
  }

  async #request(url: string, init: RequestInit, expected: number, limit: number, signal?: AbortSignal, provider = this.#token, ephemeral = false): Promise<unknown> {
    signal?.throwIfAborted();
    const token = await provider(signal);
    signal?.throwIfAborted();
    if (!isBearer(token)) throw new TypeError("Invalid bearer credential.");
    const headers = new Headers(init.headers);
    headers.set("Accept", "application/json");
    headers.set("Authorization", `Bearer ${token}`);
    const response = await this.#fetch(url, {...init, headers, cache: "no-store", credentials: "omit", redirect: "error", signal: signal ?? null});
    signal?.throwIfAborted();
    let value: unknown;
    try {
      value = await jsonResponse(response, response.status === expected ? limit : maxFailureBytes);
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    }
    signal?.throwIfAborted();
    if (response.status === expected) return value;
    const failure = ephemeral && response.status === 503 && isObject(value) && value.reason === ephemeralUnconfirmed[0]
      ? ephemeralUnconfirmed : statuses[response.status as keyof typeof statuses];
    if (!failure || (init.method === "GET" && response.status === 409) ||
        !isObject(value) || !exactShape(value, ["reason", "retry"]) ||
        value.reason !== failure[0] || value.retry !== failure[1]) {
      throw new ProtocolError();
    }
    throw new ApiError(response.status, failure[0], failure[1]);
  }
}
