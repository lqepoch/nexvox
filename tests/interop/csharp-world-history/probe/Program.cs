using System.Net;
using System.Text.Json;
using NexVox.Rest;

// The isolated Go driver owns the endpoint and supplies synthetic credentials through stdin.
// 隔离的 Go 驱动持有端点，并通过标准输入传入模拟凭据。
try
{
    using var input = JsonDocument.Parse(await Console.In.ReadToEndAsync());
    var root = input.RootElement;
    string Read(string name) => root.GetProperty(name).GetString() ?? throw new InvalidOperationException();
    var origin = Read("origin");
    var publisherToken = Read("publisher");
    var viewerToken = Read("viewer");
    var route = new ChannelRoute("owned", "world", "channel");
    using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(8));
    var ct = deadline.Token;
    var viewerRequests = 0;
    using var reader = new LocalWorldHistoryTools(origin, _ =>
    {
        viewerRequests++;
        return ValueTask.FromResult(viewerToken);
    });
    var authorRequests = 0;
    using var author = new LocalWorldHistoryTools(origin, _ =>
    {
        authorRequests++;
        return ValueTask.FromResult(publisherToken);
    });
    using var send = new RestClient(new Uri(origin), _ => ValueTask.FromResult(publisherToken));
    using var history = new RestClient(new Uri(origin), _ => ValueTask.FromResult(viewerToken));
    await Denied(() => author.GetBookmarkAsync(route, ct), HttpStatusCode.Unauthorized);
    await Denied(() => history.SendMessageAsync(route, "not admitted", "reader-must-not-send", ct), HttpStatusCode.Unauthorized);
    await Denied(() => reader.GetSummaryAsync(route with { WorldId = "other" }, ct), HttpStatusCode.NotFound);

    Check(await reader.GetBookmarkAsync(route, ct) is null);
    Check(await reader.GetSummaryAsync(route, ct) == new LocalWorldBookmarkSummary(0, false));
    var older = await send.SendMessageAsync(route, "publisher marker a", "managed-a", ct);
    var newer = await send.SendMessageAsync(route, "publisher marker b", "managed-b", ct);
    Check(older.MessageId != newer.MessageId);
    var page = await history.ListMessagesAsync(route, 2, cancellationToken: ct);
    Check(page.Messages.Count == 2 && page.Messages[0].MessageId == newer.MessageId &&
        page.Messages[0].Body == "publisher marker b" && page.Messages[1].MessageId == older.MessageId);
    Check(await reader.GetSummaryAsync(route, ct) == new LocalWorldBookmarkSummary(2, false));
    Check(await reader.AdvanceBookmarkAsync(route, older.MessageId, ct) == new LocalWorldBookmark(older.MessageId, page.Messages[1].AcceptedAt));
    Check(await reader.GetSummaryAsync(route, ct) == new LocalWorldBookmarkSummary(1, false));

    using var alreadyCanceled = new CancellationTokenSource();
    alreadyCanceled.Cancel();
    var before = viewerRequests;
    try
    {
        await reader.AdvanceBookmarkAsync(route, newer.MessageId, alreadyCanceled.Token);
        throw new InvalidOperationException();
    }
    catch (OperationCanceledException) { }
    Check(viewerRequests == before);
    Check(await reader.GetBookmarkAsync(route, ct) == new LocalWorldBookmark(older.MessageId, page.Messages[1].AcceptedAt));
    var last = await reader.AdvanceBookmarkAsync(route, newer.MessageId, ct);
    Check(last == new LocalWorldBookmark(newer.MessageId, page.Messages[0].AcceptedAt));
    Check(await reader.AdvanceBookmarkAsync(route, older.MessageId, ct) == last);
    Check(await reader.GetSummaryAsync(route, ct) == new LocalWorldBookmarkSummary(0, false));
    await Denied(() => author.GetCorrectionAsync(route, newer.MessageId, ct), HttpStatusCode.Unauthorized);
    await Denied(() => reader.ReplaceCorrectionAsync(route, newer.MessageId, 0, "not an author", ct), HttpStatusCode.Unauthorized);
    await Denied(() => reader.GetCorrectionAsync(route with { WorldId = "other" }, newer.MessageId, ct), HttpStatusCode.NotFound);

    using var settling = CancellationTokenSource.CreateLinkedTokenSource(ct);
    settling.CancelAfter(TimeSpan.FromSeconds(3));
    while (true)
    {
        try
        {
            Check(await reader.GetCorrectionAsync(route, newer.MessageId, settling.Token) == new LocalWorldHistoryCorrection(0, null));
            break;
        }
        catch (NexVoxApiException error) when (error.Status == HttpStatusCode.NotFound)
        {
            // This fixture waits only for the initial broker acknowledgement, not a mutation retry.
            // 此夹具仅等待初始代理确认，不重试变更操作。
            await Task.Delay(10, settling.Token);
        }
    }

    var observedAuthorCalls = authorRequests;
    try
    {
        await author.ReplaceCorrectionAsync(route, newer.MessageId, 0, "not written", alreadyCanceled.Token);
        throw new InvalidOperationException();
    }
    catch (OperationCanceledException) { }
    Check(authorRequests == observedAuthorCalls);

    var fullUtf8Body = new string('界', 1365) + "x";
    Check(await author.ReplaceCorrectionAsync(route, newer.MessageId, 0, fullUtf8Body, ct) == 1);
    Check(await author.ReplaceCorrectionAsync(route, newer.MessageId, 0, fullUtf8Body, ct) == 1);
    Check(await reader.GetCorrectionAsync(route, newer.MessageId, ct) == new LocalWorldHistoryCorrection(1, fullUtf8Body));
    await Denied(() => author.ReplaceCorrectionAsync(route, newer.MessageId, 0, "changed command", ct), HttpStatusCode.Conflict);
    Check(authorRequests == observedAuthorCalls + 3);
    var original = await history.ListMessagesAsync(route, 2, cancellationToken: ct);
    Check(original.Messages[0].MessageId == newer.MessageId && original.Messages[0].Body == "publisher marker b");
    Console.WriteLine("Pinned .NET local World bookmark, summary, and correction match the actual isolated roles.");
}
catch
{
    // Keep all exception and fixture details local; emit one fixed failure.
    // 不输出异常和夹具细节；仅发出固定失败标记。
    Console.Error.WriteLine("Local .NET World interop verification failed.");
    Environment.ExitCode = 1;
}

static void Check(bool condition)
{
    if (!condition)
        throw new InvalidOperationException();
}

static async Task Denied(Func<Task> call, HttpStatusCode expected)
{
    try { await call(); }
    catch (NexVoxApiException error) when (error.Status == expected) { return; }
    throw new InvalidOperationException();
}
