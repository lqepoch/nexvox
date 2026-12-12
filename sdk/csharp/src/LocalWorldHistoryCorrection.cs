using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

namespace NexVox.Rest;

public sealed partial class RestClient
{
    private const uint LocalCorrectionMaxRevision = 256;
    private const int LocalCorrectionBodyBytes = 4096;
    private const int LocalCorrectionResponseBytes = 32 * 1024;
    private static readonly UTF8Encoding StrictCorrectionUtf8 = new(false, true);

    internal async Task<LocalWorldHistoryCorrection> LocalGetCorrectionAsync(ChannelRoute route, string id, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var request = new HttpRequestMessage(HttpMethod.Get, CorrectionAddress(route, id, true));
        using var document = await RequestJsonAsync(request, HttpStatusCode.OK, LocalCorrectionResponseBytes, ct).ConfigureAwait(false);
        var root = document.RootElement;
        RequireShape(root, ["revision", "body"]);
        var revision = ParseCorrectionRevision(root);
        var property = root.GetProperty("body");
        if (revision == 0 && property.ValueKind == JsonValueKind.Null)
            return new LocalWorldHistoryCorrection(0, null);
        if (revision == 0 || property.ValueKind != JsonValueKind.String)
            throw new NexVoxProtocolException();
        var body = StringProperty(root, "body");
        if (!ValidCorrectionText(body))
            throw new NexVoxProtocolException();
        return new LocalWorldHistoryCorrection(revision, body);
    }

    internal async Task<uint> LocalReplaceCorrectionAsync(ChannelRoute route, string id, uint expectedRevision, string body,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (expectedRevision >= LocalCorrectionMaxRevision)
            throw new ArgumentOutOfRangeException(nameof(expectedRevision), "Invalid expected correction revision.");
        if (!ValidCorrectionText(body))
            throw new ArgumentException("Invalid correction body.", nameof(body));
        var url = CorrectionAddress(route, id, false);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(new { messageId = id, expectedRevision, body }, PayloadJson);
        if (bytes.Length > MaxRequestBytes)
            throw new ArgumentException("Correction JSON exceeds its byte limit.", nameof(body));
        using var request = new HttpRequestMessage(HttpMethod.Put, url);
        request.Content = new ByteArrayContent(bytes);
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var document = await RequestJsonAsync(request, HttpStatusCode.OK, LocalWorldResponseBytes, ct, correctionPut: true).ConfigureAwait(false);
        var root = document.RootElement;
        RequireShape(root, ["revision"]);
        var revision = ParseCorrectionRevision(root);
        if (revision != expectedRevision + 1)
            throw new NexVoxProtocolException();
        return revision;
    }

    private Uri CorrectionAddress(ChannelRoute route, string id, bool read)
    {
        if (!IsId(id))
            throw new ArgumentException("Invalid message ID.", nameof(id));
        return new Uri(Address(route).AbsoluteUri + "/history-edit" + (read ? "?messageId=" + id : ""), UriKind.Absolute);
    }

    private static uint ParseCorrectionRevision(JsonElement root)
    {
        var raw = root.GetProperty("revision");
        if (raw.ValueKind != JsonValueKind.Number || !raw.TryGetUInt32(out var revision) || revision > LocalCorrectionMaxRevision)
            throw new NexVoxProtocolException();
        return revision;
    }

    private static bool ValidCorrectionText(string? body)
    {
        if (body is null || body.Length == 0 || body.Length > LocalCorrectionBodyBytes || string.IsNullOrWhiteSpace(body))
            return false;
        try
        {
            return StrictCorrectionUtf8.GetByteCount(body) <= LocalCorrectionBodyBytes;
        }
        catch (EncoderFallbackException)
        {
            return false;
        }
    }
}
