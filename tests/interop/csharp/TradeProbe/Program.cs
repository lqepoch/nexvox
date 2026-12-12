using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Centrifugal.Centrifuge;

using var input = JsonDocument.Parse(await Console.In.ReadToEndAsync());
string Get(string key) => input.RootElement.GetProperty(key).GetString()
    ?? throw new InvalidOperationException("Invalid controlled fixture");
var hasMode = input.RootElement.TryGetProperty("tlsMode", out _);
var mode = hasMode ? Get("tlsMode") : "";
if (hasMode && mode is not ("trusted" or "untrusted"))
    throw new InvalidOperationException("Unknown controlled transport mode");
var secure = mode != "";
var origin = Get("origin");
var owned = new Uri(origin);
var expectedScheme = secure ? "https" : "http";
if (owned.Scheme != expectedScheme || owned.Host != "127.0.0.1" || owned.Port <= 0 ||
    owned.UserInfo.Length != 0 || owned.PathAndQuery != "/" || owned.Fragment.Length != 0 ||
    origin != $"{expectedScheme}://127.0.0.1:{owned.Port}")
    throw new InvalidOperationException("Expected literal owned loopback");
var endpoint = new UriBuilder(owned) { Scheme = secure ? "wss" : "ws", Path = "/connection/websocket" }.Uri;
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(11));
if (secure)
    AssertIsolatedTrust(Get("caPath"));
if (mode == "untrusted")
{
    await RejectUntrusted(endpoint, deadline.Token);
    return;
}
const string trade = "/v1/tenants/probe-tenant/worlds/probe-world/trade-channels/probe-room";
const string topic = "v1:tr:probe-tenant:probe-world:probe-room";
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
Console.WriteLine(secure
    ? "Official C# native Protobuf WSS received the exact owned HTTPS Trade publication; REST and socket roles enforced."
    : "Official C# native Protobuf WebSocket received the exact owned Trade publication; REST and socket roles enforced.");

static void AssertIsolatedTrust(string caPath)
{
    if (!OperatingSystem.IsLinux() || !Path.IsPathFullyQualified(caPath) || Path.GetFullPath(caPath) != caPath ||
        Environment.GetEnvironmentVariable("SSL_CERT_FILE") != caPath)
        throw new InvalidOperationException("Expected exact isolated Linux certificate bundle");
    var empty = Environment.GetEnvironmentVariable("SSL_CERT_DIR");
    if (empty is null || !Path.IsPathFullyQualified(empty) || Path.GetFullPath(empty) != empty)
        throw new InvalidOperationException("Expected a private certificate directory");
    var dir = new DirectoryInfo(empty);
    var ca = new FileInfo(caPath);
    const UnixFileMode others = UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
        UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;
    if (!dir.Exists || dir.LinkTarget is not null || (File.GetUnixFileMode(empty) & others) != 0 ||
        dir.EnumerateFileSystemInfos().Any() || !ca.Exists || ca.LinkTarget is not null ||
        (File.GetUnixFileMode(caPath) & others) != 0 || ca.Length is <= 0 or > 16384)
        throw new InvalidOperationException("Invalid private certificate paths");
    foreach (var name in new[] { "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy" })
        if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable(name)))
            throw new InvalidOperationException("Ambient proxies are forbidden in the native TLS probe");

    using var expected = X509Certificate2.CreateFromPem(File.ReadAllText(caPath));
    using var machine = new X509Store(StoreName.Root, StoreLocation.LocalMachine);
    using var user = new X509Store(StoreName.Root, StoreLocation.CurrentUser);
    machine.Open(OpenFlags.ReadOnly);
    user.Open(OpenFlags.ReadOnly);
    var machineRoots = machine.Certificates;
    var userRoots = user.Certificates;
    try
    {
        if (machineRoots.Count != 1 || !machineRoots[0].RawData.AsSpan().SequenceEqual(expected.RawData) ||
            userRoots.Count != 0)
            throw new InvalidOperationException("Managed TLS trust is not isolated to the one approved certificate");
    }
    finally
    {
        foreach (var certificate in machineRoots)
            certificate.Dispose();
        foreach (var certificate in userRoots)
            certificate.Dispose();
    }
}

static async Task RejectUntrusted(Uri endpoint, CancellationToken cancellation)
{
    var attempts = 0;
    var connected = 0;
    var observed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using (var sdk = new CentrifugeClient(endpoint.AbsoluteUri, new CentrifugeClientOptions
    {
        Timeout = TimeSpan.FromSeconds(3),
        MinReconnectDelay = TimeSpan.FromSeconds(20), MaxReconnectDelay = TimeSpan.FromSeconds(20)
    }))
    {
        sdk.Connecting += (_, _) => Interlocked.Increment(ref attempts);
        sdk.Connected += (_, _) =>
        {
            Interlocked.Increment(ref connected);
            observed.TrySetResult(false);
        };
        sdk.Error += (_, e) => observed.TrySetResult(HasTLSAuthenticationCause(e.Exception));
        sdk.Connect();
        if (!await observed.Task.WaitAsync(TimeSpan.FromSeconds(4), cancellation))
            throw new InvalidOperationException("Expected a typed certificate authentication failure from stock C# WSS");
        sdk.Disconnect();
    }
    if (Volatile.Read(ref attempts) != 1 || Volatile.Read(ref connected) != 0)
        throw new InvalidOperationException("Expected a single failed WSS attempt and no application admission");

    Console.WriteLine("Official C# native Protobuf WSS rejected the wrong isolated trust root before application admission.");
}

static bool HasTLSAuthenticationCause(Exception? cause)
{
    for (var depth = 0; depth < 8 && cause is not null; depth++, cause = cause.InnerException)
        if (cause is AuthenticationException)
            return true;
    return false;
}
