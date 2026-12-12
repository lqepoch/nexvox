using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;

namespace NexVox.Rest;

// A volatile, private position, not a read or delivery receipt.
// 易失私有位置，不是已读或送达回执。
public sealed record LocalWorldBookmark(string MessageId, string AcceptedAt);

// Counts accepted records after the saved position, not unread messages.
// 统计保存位置之后已接收的记录，不代表未读消息。
public sealed record LocalWorldBookmarkSummary(uint NewAcceptedSinceBookmark, bool HasMore);

// A volatile versioned correction; not an edit to the original accepted message.
// 易失的版本化更正，不修改原始已接收消息。
public sealed record LocalWorldHistoryCorrection(uint Revision, string? Body)
{
    public override string ToString() => "LocalWorldHistoryCorrection";
}

// Explicit literal-loopback access to opted-in local World history tools.
// 仅通过确切回环地址访问明确启用的本地世界历史工具。
public sealed class LocalWorldHistoryTools : IDisposable
{
    private readonly RestClient client;

    public LocalWorldHistoryTools(string literalOrigin, Func<CancellationToken, ValueTask<string>> credential)
    {
        ArgumentNullException.ThrowIfNull(literalOrigin);
        var origin = ParseOrigin(literalOrigin);
        client = new RestClient(origin, credential);
    }

    // These operations never retry, discover other routes, or manage credentials.
    // 以下操作不会自动重试、探测其他路由或管理凭据。
    public Task<LocalWorldBookmark?> GetBookmarkAsync(ChannelRoute route, CancellationToken cancellationToken = default)
        => client.LocalBookmarkAsync(route, null, cancellationToken);

    public Task<LocalWorldBookmark?> AdvanceBookmarkAsync(ChannelRoute route, string messageId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        return client.LocalBookmarkAsync(route, messageId, cancellationToken);
    }

    public Task<LocalWorldBookmarkSummary> GetSummaryAsync(ChannelRoute route, CancellationToken cancellationToken = default)
        => client.LocalBookmarkSummaryAsync(route, cancellationToken);

    // Requires the server's dedicated history-viewer credential for this instance.
    // 此实例须使用服务端为历史读取者单独配置的凭据。
    public Task<LocalWorldHistoryCorrection> GetCorrectionAsync(ChannelRoute route, string messageId,
        CancellationToken cancellationToken = default) => client.LocalGetCorrectionAsync(route, messageId, cancellationToken);

    // Requires the server's author credential; an ambiguous result is never retried by the SDK.
    // 必须使用服务端作者凭据；SDK 不会自动重试结果不确定的请求。
    public Task<uint> ReplaceCorrectionAsync(ChannelRoute route, string messageId, uint expectedRevision, string body,
        CancellationToken cancellationToken = default) => client.LocalReplaceCorrectionAsync(route, messageId, expectedRevision, body, cancellationToken);

    public void Dispose() => client.Dispose();

    private static Uri ParseOrigin(string input)
    {
        string[] prefixes = ["http://127.0.0.1:", "https://127.0.0.1:", "http://[::1]:", "https://[::1]:"];
        foreach (var prefix in prefixes)
        {
            if (!input.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            var port = input.AsSpan(prefix.Length);
            if (port.EndsWith("/", StringComparison.Ordinal))
                port = port[..^1];
            if (port.Length is < 1 or > 5 || port[0] == '0')
                break;
            foreach (var digit in port)
                if (digit is < '0' or > '9')
                    throw new ArgumentException("Expected a literal local origin and explicit port.", nameof(input));
            if (ushort.TryParse(port, NumberStyles.None, CultureInfo.InvariantCulture, out _) &&
                Uri.TryCreate(input, UriKind.Absolute, out var origin))
                return origin;
            break;
        }
        throw new ArgumentException("Expected a literal local origin and explicit port.", nameof(input));
    }
}

public sealed partial class RestClient
{
    private const int LocalWorldResponseBytes = 4096;

    internal async Task<LocalWorldBookmark?> LocalBookmarkAsync(ChannelRoute route, string? id, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (id is not null && !IsId(id))
            throw new ArgumentException("Invalid message ID.", nameof(id));
        using var request = new HttpRequestMessage(id is null ? HttpMethod.Get : HttpMethod.Put, LocalWorldAddress(route, false));
        if (id is not null)
            request.Content = new StringContent(JsonSerializer.Serialize(new { messageId = id }), Encoding.UTF8, "application/json");
        using var document = await RequestJsonAsync(request, HttpStatusCode.OK, LocalWorldResponseBytes, ct).ConfigureAwait(false);
        var root = document.RootElement;
        RequireShape(root, ["bookmark"]);
        var bookmark = root.GetProperty("bookmark");
        if (bookmark.ValueKind == JsonValueKind.Null)
            return null;
        RequireShape(bookmark, ["messageId", "acceptedAt"]);
        var messageId = StringProperty(bookmark, "messageId");
        var at = StringProperty(bookmark, "acceptedAt");
        if (!IsId(messageId) || !UtcTimestamp.IsMatch(at) ||
            !DateTimeOffset.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.None, out _))
            throw new NexVoxProtocolException();
        return new LocalWorldBookmark(messageId, at);
    }

    internal async Task<LocalWorldBookmarkSummary> LocalBookmarkSummaryAsync(ChannelRoute route, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var request = new HttpRequestMessage(HttpMethod.Get, LocalWorldAddress(route, true));
        using var document = await RequestJsonAsync(request, HttpStatusCode.OK, LocalWorldResponseBytes, ct).ConfigureAwait(false);
        var root = document.RootElement;
        RequireShape(root, ["newAcceptedSinceBookmark", "hasMore"]);
        var rawCount = root.GetProperty("newAcceptedSinceBookmark");
        var more = root.GetProperty("hasMore");
        if (rawCount.ValueKind != JsonValueKind.Number || !rawCount.TryGetUInt32(out var count) || count > 32 ||
            more.ValueKind is not (JsonValueKind.True or JsonValueKind.False) ||
            (more.GetBoolean() && count != 32))
            throw new NexVoxProtocolException();
        return new LocalWorldBookmarkSummary(count, more.GetBoolean());
    }

    private Uri LocalWorldAddress(ChannelRoute route, bool summary)
    {
        var address = Address(route);
        return new Uri(address.AbsoluteUri + (summary ? "/bookmark/summary" : "/bookmark"), UriKind.Absolute);
    }
}
