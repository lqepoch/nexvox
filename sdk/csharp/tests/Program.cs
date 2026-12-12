using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Text.Json;
using NexVox.Rest;

const string bearer = "synthetic.test.token";
const string path = "/v1/tenants/tenant-a/worlds/world-a/channels/general/messages";
const string timestamp = "2026-12-11T12:00:00.000000007Z";
var route = new ChannelRoute("tenant-a", "world-a", "general");
var requests = new ConcurrentQueue<Seen>();
var missing = "Bearer " + bearer;

var host = WebApplication.CreateSlimBuilder(args);
host.Logging.ClearProviders();
host.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
await using var app = host.Build();

app.MapPost(path, async (HttpRequest request) =>
{
    using var document = await JsonDocument.ParseAsync(request.Body, cancellationToken: request.HttpContext.RequestAborted);
    requests.Enqueue(new Seen(request.Method, request.Path + request.QueryString, request.Headers.Authorization,
        request.Headers["Idempotency-Key"], document.RootElement.GetProperty("body").GetString()));
    return Results.Json(new { messageId = "message-1", milestones = new[] { "DELIVERY_MILESTONE_ACCEPTED" } }, statusCode: 202);
});
app.MapGet(path, (HttpRequest request) =>
{
    var cursor = request.Query["pageToken"].ToString();
    requests.Enqueue(new Seen(request.Method, request.Path + request.QueryString, request.Headers.Authorization,
        request.Headers["Idempotency-Key"].ToString(), null));
    return cursor.Length == 0
        ? Results.Json(new
        {
            messages = new[] { new { messageId = "message-1", body = "原文😀", acceptedAt = timestamp } },
            nextPageToken = "opaque.page_2",
        })
        : Results.Json(new { messages = Array.Empty<object>() });
});
app.MapGet("/v1/tenants/tenant-a/worlds/world-a/channels/redirect/messages", () => Results.Redirect(path));
var bookmarkCalls = 0;
const string bookPattern = "/v1/tenants/tenant-a/worlds/world-a/channels/{localChannel}/messages/bookmark";
app.MapMethods(bookPattern, ["GET", "PUT"], async (string localChannel, HttpRequest request) =>
{
    Interlocked.Increment(ref bookmarkCalls);
    Check(request.Headers.Authorization.ToString() == missing &&
        !request.Headers.ContainsKey("Idempotency-Key") && !request.Headers.ContainsKey("Cookie"), "unexpected local credentials or key");
    if (request.Method == "PUT")
    {
        using var document = await JsonDocument.ParseAsync(request.Body);
        var properties = document.RootElement.EnumerateObject().ToArray();
        Check(properties.Length == 1 && properties[0].Name == "messageId" &&
            properties[0].Value.GetString() == "message-1", "wrong bounded bookmark write");
        return Results.Json(new { bookmark = new { messageId = "message-1", acceptedAt = timestamp } });
    }
    return localChannel switch
    {
        "general" => Results.Json(new { bookmark = (object?)null }),
        "redirect-local" => Results.Redirect(path + "/bookmark"),
        "duplicate" => Results.Text("""{"bookmark":null,"bookmark":null}""", "application/json"),
        "extra" => Results.Text("""{"bookmark":null,"body":"not here"}""", "application/json"),
        "bad-time" => Results.Text("""{"bookmark":{"messageId":"x","acceptedAt":"2026-10-20T01:02:03+00:00"}}""", "application/json"),
        _ => Results.Text(new string(' ', 4097), "application/json"),
    };
});
app.MapGet(bookPattern + "/summary", (string localChannel) =>
{
    Interlocked.Increment(ref bookmarkCalls);
    return localChannel switch
    {
        "general" => Results.Json(new { newAcceptedSinceBookmark = 32, hasMore = true }),
        "over-cap" => Results.Json(new { newAcceptedSinceBookmark = 33, hasMore = true }),
        _ => Results.Json(new { newAcceptedSinceBookmark = 1, hasMore = true }),
    };
});
var correctionCalls = 0;
const string correctionPath = "/v1/tenants/tenant-a/worlds/world-a/channels/{localChannel}/messages/history-edit";
app.MapMethods(correctionPath, ["GET", "PUT"], async (string localChannel, HttpRequest request) =>
{
    Interlocked.Increment(ref correctionCalls);
    Check(request.Headers.Authorization.ToString() == missing &&
        !request.Headers.ContainsKey("Idempotency-Key") && !request.Headers.ContainsKey("Cookie"), "unexpected correction auth or key");
    if (request.Method == "PUT")
    {
        Check(!request.QueryString.HasValue, "unexpected correction write query");
        using var doc = await JsonDocument.ParseAsync(request.Body);
        var root = doc.RootElement;
        Check(root.EnumerateObject().Count() == 3 && root.GetProperty("messageId").GetString() == "message-1" &&
            root.GetProperty("expectedRevision").GetUInt32() == 0 && root.GetProperty("body").GetString() == "测试", "wrong correction wire");
        return localChannel == "conflict-edit"
            ? Results.Json(new { reason = "conflict", retry = "no_retry" }, statusCode: 409)
            : Results.Json(new { revision = localChannel == "wrong-rev" ? 2 : 1 });
    }
    Check(request.QueryString.Value == "?messageId=message-1", "wrong correction lookup query");
    return localChannel switch
    {
        "general" => Results.Json(new { revision = 0, body = (string?)null }),
        "latest" => Results.Json(new { revision = 256, body = "测试" }),
        "redirect-edit" => Results.Redirect(path + "/history-edit?messageId=message-1"),
        "duplicate-edit" => Results.Text("""{"revision":1,"revision":1,"body":"x"}""", "application/json"),
        "extra-edit" => Results.Text("""{"revision":1,"body":"x","extra":1}""", "application/json"),
        "zero-text" => Results.Json(new { revision = 0, body = "unexpected" }),
        "positive-null" => Results.Json(new { revision = 1, body = (string?)null }),
        "large-body" => Results.Json(new { revision = 1, body = new string('x', 4097) }),
        "large-wire" => Results.Text(new string(' ', 32769), "application/json"),
        "bad-surrogate" => Results.Text("""{"revision":1,"body":"\uD800"}""", "application/json"),
        _ => Results.Json(new { revision = 257, body = "invalid revision" }),
    };
});
await app.StartAsync();
try
{
    using var client = new RestClient(new Uri(app.Urls.Single()), _ => ValueTask.FromResult(bearer));
    var sent = await client.SendMessageAsync(route, "原文😀", "same-key");
    Check(sent.MessageId == "message-1" && sent.Milestones.SequenceEqual(new[] { DeliveryMilestone.Accepted }), "acceptance evidence changed");
    var first = await client.ListMessagesAsync(route, 20);
    Check(first.Messages.Single() == new HistoryMessage("message-1", "原文😀", timestamp) &&
        first.NextPageToken == "opaque.page_2", "first page lost wire precision or cursor");
    var last = await client.ListMessagesAsync(route, 20, first.NextPageToken);
    Check(last.Messages.Count == 0 && last.NextPageToken == "", "empty history page not decoded");
    Check(requests.ToArray().SequenceEqual(new[]
    {
        new Seen("POST", path, missing, "same-key", "原文😀"),
        new Seen("GET", path + "?pageSize=20", missing, "", null),
        new Seen("GET", path + "?pageSize=20&pageToken=opaque.page_2", missing, "", null),
    }), "wrong HTTP route, header, body, or unexpected requests");

    await Throws<NexVoxProtocolException>(() => client.ListMessagesAsync(route with { ChannelId = "redirect" }));
    Check(requests.Count == 3, "client followed redirect");
    using var local = new LocalWorldHistoryTools(app.Urls.Single(), _ => ValueTask.FromResult(bearer));
    Check(await local.GetBookmarkAsync(route) is null, "nullable bookmark lost");
    Check(await local.AdvanceBookmarkAsync(route, "message-1") == new LocalWorldBookmark("message-1", timestamp), "bookmark lost timestamp precision");
    Check(await local.GetSummaryAsync(route) == new LocalWorldBookmarkSummary(32, true), "bounded summary lost");
    foreach (var bad in new[] { "duplicate", "extra", "bad-time", "oversize", "redirect-local" })
        await Throws<NexVoxProtocolException>(() => local.GetBookmarkAsync(route with { ChannelId = bad }));
    foreach (var bad in new[] { "over-cap", "wrong-more" })
        await Throws<NexVoxProtocolException>(() => local.GetSummaryAsync(route with { ChannelId = bad }));
    Check(bookmarkCalls == 10, "local redirect followed or hidden retry");
    Check(await local.GetCorrectionAsync(route, "message-1") == new LocalWorldHistoryCorrection(0, null), "missing correction projection");
    Check(await local.GetCorrectionAsync(route with { ChannelId = "latest" }, "message-1") ==
        new LocalWorldHistoryCorrection(256, "测试"), "valid bounded correction not decoded");
    Check(await local.ReplaceCorrectionAsync(route, "message-1", 0, "测试") == 1, "write revision lost");
    var correctionConflict = await Throws<NexVoxApiException>(() => local.ReplaceCorrectionAsync(
        route with { ChannelId = "conflict-edit" }, "message-1", 0, "测试"));
    Check(correctionConflict.Status == HttpStatusCode.Conflict && correctionConflict.Retry == "no_retry", "correction conflict changed");
    await Throws<NexVoxProtocolException>(() => local.ReplaceCorrectionAsync(route with { ChannelId = "wrong-rev" }, "message-1", 0, "测试"));
    foreach (var invalid in new[] { "redirect-edit", "duplicate-edit", "extra-edit", "zero-text", "positive-null", "large-body",
        "large-wire", "bad-surrogate", "over-rev" })
        await Throws<NexVoxProtocolException>(() => local.GetCorrectionAsync(route with { ChannelId = invalid }, "message-1"));
    Check(correctionCalls == 14, "correction redirect or hidden retry");
    var credentials = 0;
    using var preflight = new LocalWorldHistoryTools(app.Urls.Single(), _ =>
    {
        credentials++;
        return ValueTask.FromResult(bearer);
    });
    await Throws<ArgumentException>(() => preflight.ReplaceCorrectionAsync(route, "message-1", 0, "\uD800"));
    await Throws<ArgumentException>(() => preflight.ReplaceCorrectionAsync(route, "message-1", 0, new string('\0', 4095) + "x"));
    await Throws<ArgumentException>(() => preflight.GetCorrectionAsync(route, "not/an/id"));
    await Throws<ArgumentOutOfRangeException>(() => preflight.ReplaceCorrectionAsync(route, "message-1", 256, "valid"));
    using var canceled = new CancellationTokenSource();
    canceled.Cancel();
    await Throws<OperationCanceledException>(() => preflight.ReplaceCorrectionAsync(route, "message-1", 0, "valid", canceled.Token));
    Check(credentials == 0 && correctionCalls == 14, "invalid or canceled correction fetched a credential");

    foreach (var bad in new[] { "http://localhost:1", "http://127.1:1", "http://127.0.0.01:1", "http://127.0.0.2:1",
        "https://example.invalid:1", "https://127.0.0.1", "http://127.0.0.1:65536", "http://127.0.0.1:01", "http://[::ffff:127.0.0.1]:1",
        "http://127.0.0.1:1/path", "http://127.0.0.1:1/?x", "http://127.0.0.1:1/#a", "http://user@127.0.0.1:1" })
    {
        await Throws<ArgumentException>(() =>
        {
            using var _ = new LocalWorldHistoryTools(bad, _ => ValueTask.FromResult(bearer));
            return Task.CompletedTask;
        });
    }

}
finally
{
    await app.StopAsync();
}

int attempts = 0;
using var refusing = new DelegateHandler((_, _) =>
{
    Interlocked.Increment(ref attempts);
    return Task.FromResult(Json(HttpStatusCode.ServiceUnavailable, """{"reason":"unavailable","retry":"retry_with_backoff"}"""));
});
using var unavailable = new RestClient(new Uri("https://api.example.invalid"), _ => ValueTask.FromResult(bearer), refusing);
var error = await Throws<NexVoxApiException>(() => unavailable.SendMessageAsync(route, "body", "same-key"));
Check(error.Status == HttpStatusCode.ServiceUnavailable && error.Reason == "unavailable" && error.Retry == "retry_with_backoff" && attempts == 1,
    "mutation retried or lost canonical status");

foreach (var invalid in new[] { "", "a/b", "a%2Fb", "a\n", "a.b", new string('a', 129) })
{
    await Throws<ArgumentException>(() => unavailable.SendMessageAsync(route, "body", invalid));
    await Throws<ArgumentException>(() => unavailable.SendMessageAsync(route with { TenantId = invalid }, "body", "same-key"));
}
await Throws<ArgumentException>(() => unavailable.SendMessageAsync(route, new string('<', 3000), "same-key"));
await Throws<ArgumentException>(() => unavailable.SendMessageAsync(route, "\uD800", "same-key"));
await Throws<ArgumentException>(() => unavailable.ListMessagesAsync(route, pageToken: "a/b"));
Check(attempts == 1, "invalid requests reached transport");

using var cancellation = new CancellationTokenSource();
using var canceledClient = new RestClient(new Uri("https://api.example.invalid"), ct =>
{
    Check(ct == cancellation.Token, "credential callback did not receive caller cancellation");
    cancellation.Cancel();
    return ValueTask.FromResult(bearer);
}, refusing);
await Throws<OperationCanceledException>(() => canceledClient.SendMessageAsync(route, "body", "same-key", cancellation.Token));
Check(attempts == 1, "canceled lookup reached transport");

foreach (var status in new[] { HttpStatusCode.BadRequest, HttpStatusCode.Unauthorized, HttpStatusCode.Forbidden, HttpStatusCode.NotFound,
    HttpStatusCode.Conflict, HttpStatusCode.TooManyRequests, HttpStatusCode.InternalServerError })
{
    var reason = status switch
    {
        HttpStatusCode.BadRequest => "invalid_request",
        HttpStatusCode.Unauthorized => "unauthenticated",
        HttpStatusCode.Forbidden => "permission_denied",
        HttpStatusCode.NotFound => "not_found",
        HttpStatusCode.Conflict => "conflict",
        HttpStatusCode.TooManyRequests => "resource_exhausted",
        _ => "internal",
    };
    var retry = status == HttpStatusCode.TooManyRequests ? "retry_with_hint" : "no_retry";
    var fixture = JsonSerializer.Serialize(new { reason, retry });
    using var handler = new DelegateHandler((_, _) => Task.FromResult(Json(status, fixture)));
    using var client = new RestClient(new Uri("https://api.example.invalid"), _ => ValueTask.FromResult(bearer), handler);
    var statusError = await Throws<NexVoxApiException>(() => client.SendMessageAsync(route, "body", "same-key"));
    Check(statusError.Status == status && statusError.Reason == reason && statusError.Retry == retry,
        "public status contract mismatch");
}

foreach (var fixture in new[]
{
    """{"messageId":"a","milestones":["DELIVERY_MILESTONE_READ"]}""",
    """{"messageId":"a","milestones":["DELIVERY_MILESTONE_ACCEPTED","DELIVERY_MILESTONE_ACCEPTED"]}""",
    """{"messageId":"a","messageId":"b","milestones":["DELIVERY_MILESTONE_ACCEPTED"]}""",
    new string(' ', 65537),
})
{
    using var handler = new DelegateHandler((_, _) => Task.FromResult(Json(HttpStatusCode.Accepted, fixture)));
    using var client = new RestClient(new Uri("https://api.example.invalid"), _ => ValueTask.FromResult(bearer), handler);
    await Throws<NexVoxProtocolException>(() => client.SendMessageAsync(route, "body", "same-key"));
}
using var hidden = new DelegateHandler((_, _) => Task.FromResult(Json(HttpStatusCode.NotFound,
    """{"reason":"not_found","retry":"no_retry","private":"do not expose"}""")));
using var hiddenClient = new RestClient(new Uri("https://api.example.invalid"), _ => ValueTask.FromResult(bearer), hidden);
var protocol = await Throws<NexVoxProtocolException>(() => hiddenClient.ListMessagesAsync(route));
Check(!protocol.Message.Contains("do not expose", StringComparison.Ordinal), "private response echoed");
Console.WriteLine("NexVox C# REST loopback, status, validation, bounds, and cancellation checks passed.");

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}

static async Task<T> Throws<T>(Func<Task> action) where T : Exception
{
    try { await action(); }
    catch (T error) { return error; }
    throw new InvalidOperationException($"Expected {typeof(T).Name}.");
}

static HttpResponseMessage Json(HttpStatusCode code, string content) => new(code)
{
    Content = new StringContent(content, Encoding.UTF8, "application/json"),
};

internal sealed record Seen(string Method, string Path, string? Auth, string? Key, string? Body);
internal sealed class DelegateHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send) : HttpMessageHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
        send(request, cancellationToken);
}
