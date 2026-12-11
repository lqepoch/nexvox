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
Console.WriteLine(first.MessageId);

static async Task Expect(Func<Task> action, HttpStatusCode code, string reason)
{
    try { await action(); }
    catch (NexVoxApiException error) when (error.Status == code && error.Reason == reason && error.Retry == "no_retry")
    {
        return;
    }
    throw new InvalidOperationException("Fixture did not return the expected public error.");
}
