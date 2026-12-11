using System.Net;
using NexVox.Rest;

var fixture = await File.ReadAllLinesAsync(args.Single());
if (fixture.Length != 3) throw new InvalidOperationException("Invalid fixture inputs.");
var route = new ChannelRoute("tenant-a", "world-a", "chat");
const string body = "interop 原文 😀";
const string key = "shared-replay-key";
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
using var client = new RestClient(new Uri(fixture[0]), _ => ValueTask.FromResult(fixture[1]));
using var denied = new RestClient(new Uri(fixture[0]), _ => ValueTask.FromResult(fixture[2]));
var first = await client.SendMessageAsync(route, body, key, deadline.Token);
var replay = await client.SendMessageAsync(route, body, key, deadline.Token);
if (first.MessageId != replay.MessageId || !first.Milestones.SequenceEqual(new[] { DeliveryMilestone.Accepted }) ||
    !first.Milestones.SequenceEqual(replay.Milestones))
    throw new InvalidOperationException("Replay changed receipt or lifecycle.");
await Expect(() => client.SendMessageAsync(route, body + " mutated", key, deadline.Token), HttpStatusCode.Conflict, "conflict");
await Expect(() => denied.SendMessageAsync(route, body, key, deadline.Token), HttpStatusCode.Forbidden, "permission_denied");
await Expect(() => client.SendMessageAsync(route with { TenantId = "absent-tenant" }, body, key, deadline.Token), HttpStatusCode.NotFound, "not_found");
var page = await client.ListMessagesAsync(route, 1, cancellationToken: deadline.Token);
if (page.Messages.Single() != new HistoryMessage("history-newer", "newer 😀", "2026-12-11T12:00:01.000000007Z") ||
    string.IsNullOrEmpty(page.NextPageToken))
    throw new InvalidOperationException("Missing exact first history page.");
var last = await client.ListMessagesAsync(route, 1, page.NextPageToken, deadline.Token);
if (last.Messages.Single() != new HistoryMessage("history-older", "older 原文", "2026-12-11T12:00:00.000000007Z") ||
    !string.IsNullOrEmpty(last.NextPageToken))
    throw new InvalidOperationException("Missing exact terminal history page.");
await Expect(() => denied.ListMessagesAsync(route, 1, page.NextPageToken, deadline.Token), HttpStatusCode.Forbidden, "permission_denied");
await Expect(() => client.ListMessagesAsync(route with { ChannelId = "history-unavailable-cs" }, 1, cancellationToken: deadline.Token),
    HttpStatusCode.ServiceUnavailable, "unavailable", "retry_with_backoff");
Console.WriteLine(first.MessageId);

static async Task Expect(Func<Task> action, HttpStatusCode code, string reason, string retry = "no_retry")
{
    try { await action(); }
    catch (NexVoxApiException error) when (error.Status == code && error.Reason == reason && error.Retry == retry &&
        !error.Message.Contains("synthetic private history authority diagnostic", StringComparison.Ordinal))
    {
        return;
    }
    throw new InvalidOperationException("Fixture did not return the expected public error.");
}
