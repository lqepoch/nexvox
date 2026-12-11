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
