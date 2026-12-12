using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Centrifugal.Centrifuge;

using var input = JsonDocument.Parse(await Console.In.ReadToEndAsync());
string Get(string key) => input.RootElement.GetProperty(key).GetString()
    ?? throw new InvalidOperationException("Invalid controlled fixture");
var owned = new Uri(Get("origin"));
if (owned.Scheme != "http" || owned.Host != "127.0.0.1" || owned.Port <= 0 ||
    owned.UserInfo.Length != 0 || owned.PathAndQuery != "/" || owned.Fragment.Length != 0)
    throw new InvalidOperationException("Expected literal owned loopback");
const string trade = "/v1/tenants/probe-tenant/worlds/probe-world/trade-channels/probe-room";
const string topic = "v1:tr:probe-tenant:probe-world:probe-room";
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(11));
using var client = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
    { BaseAddress = owned, Timeout = TimeSpan.FromSeconds(3) };
async Task<JsonElement> Post(string route, string token, object value, HttpStatusCode status)
{
    using var request = new HttpRequestMessage(HttpMethod.Post, route) { Content = JsonContent.Create(value) };
    request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
    using var result = await client.SendAsync(request, deadline.Token);
    if (result.StatusCode != status)
        throw new InvalidOperationException($"Unexpected HTTP status {(int)result.StatusCode} (expected {(int)status})");
    using var body = await JsonDocument.ParseAsync(await result.Content.ReadAsStreamAsync(deadline.Token),
        cancellationToken: deadline.Token);
    return body.RootElement.Clone();
}

var manager = Get("manager");
var player = Get("player");
await Post(trade + "/create", player, new { expectedRevision = 0 }, HttpStatusCode.Unauthorized);
var created = await Post(trade + "/create", manager, new { expectedRevision = 0 }, HttpStatusCode.Created);
if (created.GetProperty("revision").GetInt64() != 1 || created.GetProperty("state").GetString() != "active")
    throw new InvalidOperationException("Trade activation receipt did not match");
await Post(trade + "/broadcasts", manager, new { body = "manager must not publish" }, HttpStatusCode.Unauthorized);

var endpoint = new UriBuilder(owned) { Scheme = "ws", Path = "/connection/websocket" }.Uri;
await using var realtime = new CentrifugeClient(endpoint.AbsoluteUri, new CentrifugeClientOptions
{
    Token = player, Timeout = TimeSpan.FromSeconds(3),
    MinReconnectDelay = TimeSpan.FromSeconds(20), MaxReconnectDelay = TimeSpan.FromSeconds(20)
});
var connectAttempts = 0;
realtime.Connecting += (_, _) => Interlocked.Increment(ref connectAttempts);
var subscriber = realtime.NewSubscription(topic);
var publication = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
subscriber.Publication += (_, e) => publication.TrySetResult(e.Data.ToArray());
realtime.Connect();
await realtime.ReadyAsync(TimeSpan.FromSeconds(3), deadline.Token);
subscriber.Subscribe();
await subscriber.ReadyAsync(TimeSpan.FromSeconds(3), deadline.Token);
try
{
    await subscriber.PublishAsync("{}"u8.ToArray(), deadline.Token);
    throw new InvalidOperationException("Ordinary player bypassed the REST route");
}
catch (CentrifugeException e) when (e.Code == 103) { }

var marker = "owned local C# Trade " + Guid.NewGuid().ToString("N");
var published = await Post(trade + "/broadcasts", player, new { body = marker }, HttpStatusCode.OK);
var id = published.GetProperty("message_id").GetString();
if (published.GetProperty("status").GetString() != "published" || string.IsNullOrWhiteSpace(id))
    throw new InvalidOperationException("Unexpected confirmed publication receipt");
using var data = JsonDocument.Parse(await publication.Task.WaitAsync(deadline.Token));
if (data.RootElement.GetProperty("message_id").GetString() != id ||
    data.RootElement.GetProperty("body").GetString() != marker ||
    Volatile.Read(ref connectAttempts) != 1)
    throw new InvalidOperationException("Publication or single-attempt connection witness did not match");
Console.WriteLine("Official C# native Protobuf WebSocket received the exact owned Trade publication; REST and socket roles enforced.");
