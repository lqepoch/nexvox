using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace NexVox.Rest;

// Route selectors confer no identity or access.
// 路由参数不代表主体身份或访问权限。
public sealed record ChannelRoute(string TenantId, string WorldId, string ChannelId);

// Each milestone represents only its own observed delivery evidence.
// 每个事件只代表其自身已有凭证的投递阶段。
public enum DeliveryMilestone { Accepted, Persisted, Published, Delivered, Read }

// Receipt of acceptance, not a delivery guarantee.
// 接收回执，不保证送达。
public sealed record SendReceipt(string MessageId, IReadOnlyList<DeliveryMilestone> Milestones);

// A visible history record without recipient receipts; keep the timestamp's wire precision.
// 可见的历史消息不含收件人回执；保留时间戳的传输精度。
public sealed record HistoryMessage(string MessageId, string Body, string AcceptedAt);

// One authorized history page and its optional opaque continuation.
// 一页获准访问的历史记录及其可选的后续不透明游标。
public sealed record HistoryPage(IReadOnlyList<HistoryMessage> Messages, string NextPageToken);

// A canonical public API error without diagnostics or resource-existence details.
// 规范的公开 API 错误，不含诊断或资源存在性细节。
public sealed class NexVoxApiException(HttpStatusCode status, string reason, string retry) : Exception(reason)
{
    public HttpStatusCode Status { get; } = status;
    public string Reason { get; } = reason;
    public string Retry { get; } = retry;
}

// The peer did not return a valid v1 response.
// 对端未返回有效的 v1 响应。
public sealed class NexVoxProtocolException() : Exception("Unexpected NexVox response.") { }

// Dependency-free REST v1 client. This client does not automatically retry or follow redirects.
// 无额外依赖的 REST v1 客户端，不自动重试或跟随重定向。
public sealed partial class RestClient : IDisposable
{
    private const int MaxRequestBytes = 16 * 1024;
    private const int MaxEncodedBodyBytes = MaxRequestBytes - 256;
    private const int MaxSmallResponseBytes = 64 * 1024;
    private const int MaxHistoryResponseBytes = 16 * 1024 * 1024;

    private static readonly JsonSerializerOptions PayloadJson = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    private static readonly Regex UtcTimestamp = new(@"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z\z", RegexOptions.CultureInvariant | RegexOptions.NonBacktracking);
    private readonly Uri origin;
    private readonly Func<CancellationToken, ValueTask<string>> credential;
    private readonly HttpClient http;

    // Use an HTTPS origin (HTTP only on loopback). A custom handler must disable redirects and ambient credentials.
    // 使用 HTTPS 源站（仅回环允许 HTTP）；自定义处理器必须禁用重定向和环境凭据。
    public RestClient(Uri origin, Func<CancellationToken, ValueTask<string>> credential, HttpMessageHandler? handler = null)
    {
        ArgumentNullException.ThrowIfNull(origin);
        ArgumentNullException.ThrowIfNull(credential);
        if (!origin.IsAbsoluteUri || (origin.Scheme != "https" && !(origin.Scheme == "http" && origin.IsLoopback)) ||
            origin.AbsolutePath != "/" || origin.Query != "" || origin.Fragment != "" || origin.UserInfo != "")
            throw new ArgumentException("Expected an HTTPS origin, or HTTP on loopback.", nameof(origin));

        this.origin = origin;
        this.credential = credential;
        http = handler is null
            ? new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false, UseProxy = false })
            : new HttpClient(handler, disposeHandler: false);
    }

    // Submit once. An explicit replay must keep the same key and canonical request.
    // 只提交一次；显式重放必须使用原有幂等键及相同规范化请求。
    public async Task<SendReceipt> SendMessageAsync(ChannelRoute route, string body, string idempotencyKey, CancellationToken cancellationToken = default)
    {
        if (!IsId(idempotencyKey))
            throw new ArgumentException("Invalid idempotency key.", nameof(idempotencyKey));
        using var request = new HttpRequestMessage(HttpMethod.Post, Address(route));
        request.Headers.Add("Idempotency-Key", idempotencyKey);
        request.Content = JsonContent(body);
        using var response = await RequestJsonAsync(request, HttpStatusCode.Accepted, MaxSmallResponseBytes, cancellationToken).ConfigureAwait(false);
        return ParseReceipt(response.RootElement);
    }

    // Fetch one history page. Retain the original request's page size when continuing.
    // 查询一页历史；继续遍历时保留原请求的分页大小。
    public async Task<HistoryPage> ListMessagesAsync(ChannelRoute route, uint? pageSize = null, string? pageToken = null, CancellationToken cancellationToken = default)
    {
        if (pageToken is not null && !IsCursor(pageToken))
            throw new ArgumentException("Invalid page token.", nameof(pageToken));
        var address = new UriBuilder(Address(route));
        List<string> query = [];
        if (pageSize.HasValue)
            query.Add("pageSize=" + pageSize.Value.ToString(CultureInfo.InvariantCulture));
        if (!string.IsNullOrEmpty(pageToken))
            query.Add("pageToken=" + Uri.EscapeDataString(pageToken));
        address.Query = string.Join('&', query);
        using var request = new HttpRequestMessage(HttpMethod.Get, address.Uri);
        using var response = await RequestJsonAsync(request, HttpStatusCode.OK, MaxHistoryResponseBytes, cancellationToken).ConfigureAwait(false);
        return ParseHistory(response.RootElement, pageSize, pageToken);
    }

    // Release the client connection pool, leaving a caller-supplied handler under caller ownership.
    // 释放客户端连接池；调用者提供的处理器仍由调用者管理。
    public void Dispose() => http.Dispose();

    private Uri Address(ChannelRoute route)
    {
        ArgumentNullException.ThrowIfNull(route);
        if (!IsId(route.TenantId) || !IsId(route.WorldId) || !IsId(route.ChannelId))
            throw new ArgumentException("Invalid world-local channel ID.", nameof(route));
        return new Uri(origin, $"/v1/tenants/{route.TenantId}/worlds/{route.WorldId}/channels/{route.ChannelId}/messages");
    }

    private static bool IsAlphaNum(char c) => c is >= 'a' and <= 'z' or >= 'A' and <= 'Z' or >= '0' and <= '9';
    private static bool IsId(string? value) => value is { Length: >= 1 and <= 128 } && value.All(c => IsAlphaNum(c) || c is '-' or '_');
    private static bool IsCursor(string value) => value.Length <= 2048 && value.All(c => IsAlphaNum(c) || c is '-' or '_' or '.' or '~');

    private static bool IsBearer(string? value)
    {
        if (value is not { Length: >= 1 and <= MaxRequestBytes })
            return false;
        var content = value.TrimEnd('=');
        return content.Length != 0 && content.All(c => IsAlphaNum(c) || c is '-' or '.' or '_' or '~' or '+' or '/');
    }

    private static HttpContent JsonContent(string body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var remaining = body.AsSpan();
        var bytes = 2;
        while (!remaining.IsEmpty)
        {
            if (Rune.DecodeFromUtf16(remaining, out var scalar, out var consumed) != OperationStatus.Done)
                throw new ArgumentException("Invalid message text.", nameof(body));
            remaining = remaining[consumed..];
            // Reserve conservatively for escaping in the receiving Go transport.
            // 按接收方 Go 传输层的转义规则保守预留字节。
            bytes += scalar.Value switch
            {
                '\b' or '\t' or '\n' or '\f' or '\r' or '\\' or '"' => 2,
                < 0x20 or '<' or '>' or '&' or 0x2028 or 0x2029 => 6,
                _ => scalar.Utf8SequenceLength,
            };
            if (bytes > MaxEncodedBodyBytes)
                throw new ArgumentException("Message exceeds the REST send budget.", nameof(body));
        }

        var encoded = JsonSerializer.SerializeToUtf8Bytes(new { body }, PayloadJson);
        if (encoded.Length > MaxRequestBytes)
            throw new ArgumentException("Message exceeds the REST send budget.", nameof(body));
        var content = new ByteArrayContent(encoded);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json") { CharSet = "utf-8" };
        return content;
    }

    private async Task<JsonDocument> RequestJsonAsync(HttpRequestMessage request, HttpStatusCode expected, int maxBytes, CancellationToken ct, bool correctionPut = false)
    {
        ct.ThrowIfCancellationRequested();
        var token = await credential(ct).ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();
        if (!IsBearer(token))
            throw new ArgumentException("Invalid bearer credential.", nameof(credential));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        request.Headers.CacheControl = new CacheControlHeaderValue { NoStore = true };
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();
        var result = await ParseJsonAsync(response, response.StatusCode == expected ? maxBytes : MaxSmallResponseBytes, ct).ConfigureAwait(false);
        if (response.StatusCode == expected)
            return result;
        using (result)
        {
            var failure = response.StatusCode switch
            {
                HttpStatusCode.BadRequest => ("invalid_request", "no_retry"),
                HttpStatusCode.Unauthorized => ("unauthenticated", "no_retry"),
                HttpStatusCode.Forbidden => ("permission_denied", "no_retry"),
                HttpStatusCode.NotFound => ("not_found", "no_retry"),
                HttpStatusCode.Conflict when request.Method == HttpMethod.Post || (correctionPut && request.Method == HttpMethod.Put) => ("conflict", "no_retry"),
                HttpStatusCode.TooManyRequests => ("resource_exhausted", "retry_with_hint"),
                HttpStatusCode.InternalServerError => ("internal", "no_retry"),
                HttpStatusCode.ServiceUnavailable => ("unavailable", "retry_with_backoff"),
                _ => throw new NexVoxProtocolException(),
            };
            var root = result.RootElement;
            RequireShape(root, ["reason", "retry"]);
            if (StringProperty(root, "reason") != failure.Item1 || StringProperty(root, "retry") != failure.Item2)
                throw new NexVoxProtocolException();
            throw new NexVoxApiException(response.StatusCode, failure.Item1, failure.Item2);
        }
    }

    private static async Task<JsonDocument> ParseJsonAsync(HttpResponseMessage response, int limit, CancellationToken ct)
    {
        if (!string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase) ||
            response.Content.Headers.ContentLength is long length && length > limit)
            throw new NexVoxProtocolException();

        await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using var contents = new MemoryStream();
        var readBuffer = ArrayPool<byte>.Shared.Rent(4096);
        try
        {
            for (;;)
            {
                var size = await stream.ReadAsync(readBuffer.AsMemory(0, 4096), ct).ConfigureAwait(false);
                if (size == 0)
                    break;
                if (contents.Length + size > limit)
                    throw new NexVoxProtocolException();
                contents.Write(readBuffer.AsSpan(0, size));
            }
            ct.ThrowIfCancellationRequested();
            return JsonDocument.Parse(contents.ToArray(), new JsonDocumentOptions { MaxDepth = 32 });
        }
        catch (JsonException)
        {
            throw new NexVoxProtocolException();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(readBuffer, clearArray: true);
        }
    }

    private static string StringProperty(JsonElement o, string name)
    {
        if (!o.TryGetProperty(name, out var property) || property.ValueKind != JsonValueKind.String)
            throw new NexVoxProtocolException();
        try { return property.GetString() ?? throw new NexVoxProtocolException(); }
        catch (InvalidOperationException) { throw new NexVoxProtocolException(); }
    }

    private static void RequireShape(JsonElement o, string[] mandatory, string[]? optional = null)
    {
        if (o.ValueKind != JsonValueKind.Object)
            throw new NexVoxProtocolException();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var p in o.EnumerateObject())
        {
            if (!seen.Add(p.Name) || !mandatory.Contains(p.Name) && (optional is null || !optional.Contains(p.Name)))
                throw new NexVoxProtocolException();
        }
        if (!mandatory.All(seen.Contains))
            throw new NexVoxProtocolException();
    }

    private static SendReceipt ParseReceipt(JsonElement o)
    {
        RequireShape(o, ["messageId", "milestones"]);
        var id = StringProperty(o, "messageId");
        var evidence = o.GetProperty("milestones");
        if (!IsId(id) || evidence.ValueKind != JsonValueKind.Array)
            throw new NexVoxProtocolException();
        var seen = new HashSet<DeliveryMilestone>();
        var values = new List<DeliveryMilestone>();
        foreach (var e in evidence.EnumerateArray())
        {
            var m = (e.ValueKind == JsonValueKind.String ? e.GetString() : null) switch
            {
                "DELIVERY_MILESTONE_ACCEPTED" => DeliveryMilestone.Accepted,
                "DELIVERY_MILESTONE_PERSISTED" => DeliveryMilestone.Persisted,
                "DELIVERY_MILESTONE_PUBLISHED" => DeliveryMilestone.Published,
                "DELIVERY_MILESTONE_DELIVERED" => DeliveryMilestone.Delivered,
                "DELIVERY_MILESTONE_READ" => DeliveryMilestone.Read,
                _ => throw new NexVoxProtocolException(),
            };
            if (!seen.Add(m))
                throw new NexVoxProtocolException();
            values.Add(m);
        }
        if (!seen.Contains(DeliveryMilestone.Accepted))
            throw new NexVoxProtocolException();
        return new SendReceipt(id, values.AsReadOnly());
    }

    private static HistoryPage ParseHistory(JsonElement o, uint? pageSize, string? prior)
    {
        RequireShape(o, ["messages"], ["nextPageToken"]);
        var messages = o.GetProperty("messages");
        var next = o.TryGetProperty("nextPageToken", out _) ? StringProperty(o, "nextPageToken") : "";
        if (messages.ValueKind != JsonValueKind.Array || !IsCursor(next) || next != "" && next == prior ||
            pageSize is > 0 && messages.GetArrayLength() > pageSize.Value)
            throw new NexVoxProtocolException();
        var records = new List<HistoryMessage>();
        foreach (var m in messages.EnumerateArray())
        {
            RequireShape(m, ["messageId", "body", "acceptedAt"]);
            var id = StringProperty(m, "messageId");
            var at = StringProperty(m, "acceptedAt");
            if (!IsId(id) || !UtcTimestamp.IsMatch(at) || !DateTimeOffset.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.None, out _))
                throw new NexVoxProtocolException();
            records.Add(new HistoryMessage(id, StringProperty(m, "body"), at));
        }
        return new HistoryPage(records.AsReadOnly(), next);
    }
}
