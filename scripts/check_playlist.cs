#:property TargetFramework=net10.0
#:property Nullable=enable
#:property ImplicitUsings=enable

using System.Collections.Concurrent;
using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using System.Xml;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var options = CliOptions.Parse(args);
if (options is null)
{
    CliOptions.PrintUsage();
    return 1;
}

if (options.ShowHelp)
{
    CliOptions.PrintUsage();
    return 0;
}

using var handler = new HttpClientHandler
{
    AllowAutoRedirect = true,
    MaxAutomaticRedirections = 10,
    AutomaticDecompression = DecompressionMethods.GZip | DecompressionMethods.Deflate | DecompressionMethods.Brotli
};

using var http = new HttpClient(handler)
{
    Timeout = TimeSpan.FromSeconds(options.TimeoutSeconds)
};

if (!string.IsNullOrWhiteSpace(options.ProbeUrlsPath))
{
    return await RunProbeUrlsModeAsync(http, options, cts.Token);
}

return await RunPlaylistCheckAsync(http, options, cts.Token);

static async Task<int> RunProbeUrlsModeAsync(HttpClient http, CliOptions options, CancellationToken ct)
{
    if (!File.Exists(options.ProbeUrlsPath))
    {
        Console.Error.WriteLine($"Probe file not found: {options.ProbeUrlsPath}");
        return 1;
    }

    var lines = await File.ReadAllLinesAsync(options.ProbeUrlsPath, ct);
    var targets = new List<(string Name, string Url)>();
    foreach (var raw in lines)
    {
        var line = raw.Trim();
        if (string.IsNullOrEmpty(line) || line.StartsWith('#'))
        {
            continue;
        }

        var parts = line.Contains('|')
            ? line.Split('|', 2, StringSplitOptions.TrimEntries)
            : line.Split('\t', 2, StringSplitOptions.TrimEntries);

        if (parts.Length == 2 && !string.IsNullOrWhiteSpace(parts[1]))
        {
            targets.Add((parts[0], parts[1]));
        }
    }

    Console.WriteLine($"Probing {targets.Count} candidate streams (concurrency={options.Concurrency}, timeout={options.TimeoutSeconds}s)...");
    var results = new StreamProbeResult[targets.Count];

    await Parallel.ForEachAsync(
        Enumerable.Range(0, targets.Count),
        new ParallelOptions { MaxDegreeOfParallelism = options.Concurrency, CancellationToken = ct },
        async (i, token) =>
        {
            var (name, url) = targets[i];
            results[i] = await ProbeStreamAsync(http, url, token);
        });

    Console.WriteLine();
    Console.WriteLine($"{"STATUS",-13} {"HTTP",4} {"RES",-12} {"BW(kbps)",9} {"NAME",-34} FINAL_OR_NOTE");
    Console.WriteLine(new string('-', 110));
    for (var i = 0; i < targets.Count; i++)
    {
        var (name, _) = targets[i];
        var r = results[i];
        var bwStr = r.MaxBandwidthBps is > 0 ? (r.MaxBandwidthBps.Value / 1000).ToString(CultureInfo.InvariantCulture) : "-";
        var statusStr = r.HttpStatus?.ToString(CultureInfo.InvariantCulture) ?? "-";
        var detail = r.Error ?? r.Note ?? r.FinalUrl ?? "";
        Console.WriteLine($"{r.Classification,-13} {statusStr,4} {r.MaxResolution ?? "-",-12} {bwStr,9} {Truncate(name, 34),-34} {detail}");
    }

    if (!string.IsNullOrWhiteSpace(options.JsonPath))
    {
        var payload = targets.Select((t, i) => new ProbeCandidateReport(t.Name, t.Url, results[i])).ToArray();
        await WriteJsonAsync(options.JsonPath, payload, AppJsonContext.Default.ProbeCandidateReportArray, ct);
    }

    return 0;
}

static async Task<int> RunPlaylistCheckAsync(HttpClient http, CliOptions options, CancellationToken ct)
{
    if (!File.Exists(options.PlaylistPath))
    {
        Console.Error.WriteLine($"Playlist not found: {options.PlaylistPath}");
        return 1;
    }

    var playlist = await ParsePlaylistAsync(options.PlaylistPath, ct);
    Console.WriteLine($"Playlist: {options.PlaylistPath} ({playlist.Channels.Count} channels)");
    Console.WriteLine($"EPG URL : {playlist.EpgUrl ?? "(none)"}");

    var staticIssues = ValidateStatic(playlist.Channels);

    // Probe streams concurrently
    Console.WriteLine($"Probing {playlist.Channels.Count} streams (concurrency={options.Concurrency}, timeout={options.TimeoutSeconds}s)...");
    var streamResults = new StreamProbeResult[playlist.Channels.Count];
    await Parallel.ForEachAsync(
        Enumerable.Range(0, playlist.Channels.Count),
        new ParallelOptions { MaxDegreeOfParallelism = options.Concurrency, CancellationToken = ct },
        async (i, token) =>
        {
            streamResults[i] = await ProbeStreamAsync(http, playlist.Channels[i].Url, token);
        });

    // Probe unique logos concurrently
    var logoResults = new ConcurrentDictionary<string, LogoProbeResult>(StringComparer.OrdinalIgnoreCase);
    if (!options.SkipLogos)
    {
        var uniqueLogos = playlist.Channels
            .Select(c => c.TvgLogo)
            .OfType<string>()
            .Where(u => !string.IsNullOrWhiteSpace(u))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();

        Console.WriteLine($"Probing {uniqueLogos.Length} unique logos...");
        await Parallel.ForEachAsync(
            uniqueLogos,
            new ParallelOptions { MaxDegreeOfParallelism = options.Concurrency, CancellationToken = ct },
            async (logoUrl, token) =>
            {
                logoResults[logoUrl] = await ProbeLogoAsync(http, logoUrl, token);
            });
    }

    // Fetch & check EPG
    HashSet<string>? epgIds = null;
    string? epgError = null;
    if (!options.SkipEpg && !string.IsNullOrWhiteSpace(playlist.EpgUrl))
    {
        Console.WriteLine($"Fetching EPG: {playlist.EpgUrl}...");
        (epgIds, epgError) = await FetchEpgIdsAsync(http, playlist.EpgUrl, ct);
        if (epgIds is not null)
        {
            Console.WriteLine($"EPG loaded: {epgIds.Count} channel IDs.");
            if (!string.IsNullOrWhiteSpace(options.DumpEpgPath))
            {
                var dir = Path.GetDirectoryName(options.DumpEpgPath);
                if (!string.IsNullOrEmpty(dir))
                {
                    Directory.CreateDirectory(dir);
                }

                await File.WriteAllLinesAsync(options.DumpEpgPath, epgIds.Order(StringComparer.OrdinalIgnoreCase), ct);
                Console.WriteLine($"EPG IDs dumped to: {options.DumpEpgPath}");
            }
        }
        else
        {
            Console.Error.WriteLine($"EPG fetch failed: {epgError}");
        }
    }

    // Build EPG matches
    var epgMismatches = new List<EpgMismatch>();
    var missingTvgIdCount = 0;
    if (epgIds is not null)
    {
        var normalizedIndex = BuildNormalizedEpgIndex(epgIds);
        foreach (var ch in playlist.Channels)
        {
            if (string.IsNullOrWhiteSpace(ch.TvgId))
            {
                missingTvgIdCount++;
                continue;
            }

            if (!epgIds.Contains(ch.TvgId))
            {
                var suggestions = FindEpgSuggestions(ch.TvgId, ch.DisplayName, normalizedIndex);
                epgMismatches.Add(new EpgMismatch(ch.Chno, ch.DisplayName, ch.TvgId, suggestions));
            }
        }
    }

    // Summarize stream results
    var counts = streamResults
        .GroupBy(r => r.Classification)
        .ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);

    Console.WriteLine();
    Console.WriteLine("=== STREAM SUMMARY ===");
    foreach (var key in new[] { "OK", "OK_DASH", "GEO_BLOCK", "HTTP_403", "SEG_403", "VARIANT_DEAD", "DEAD", "INVALID" })
    {
        if (counts.TryGetValue(key, out var c))
        {
            Console.WriteLine($"  {key,-14}: {c}");
        }
    }

    Console.WriteLine();
    Console.WriteLine("=== RESOLUTIONS & BITRATES ===");
    Console.WriteLine($"{"LCN",4} {"STATUS",-12} {"RES",-12} {"BW(kbps)",9} {"NAME",-32} {"GROUP",-22} NOTE");
    Console.WriteLine(new string('-', 115));
    for (var i = 0; i < playlist.Channels.Count; i++)
    {
        var ch = playlist.Channels[i];
        var r = streamResults[i];
        var bwStr = r.MaxBandwidthBps is > 0 ? (r.MaxBandwidthBps.Value / 1000).ToString(CultureInfo.InvariantCulture) : "-";
        var note = r.Error ?? r.Note ?? "";
        Console.WriteLine($"{ch.TvgChno ?? "-",4} {r.Classification,-12} {r.MaxResolution ?? "-",-12} {bwStr,9} {Truncate(ch.DisplayName, 32),-32} {Truncate(ch.GroupTitle ?? "-", 22),-22} {Truncate(note, 40)}");
    }

    var brokenStreams = playlist.Channels
        .Select((ch, i) => (Channel: ch, Result: streamResults[i]))
        .Where(x => x.Result.Classification is "DEAD" or "VARIANT_DEAD" or "INVALID" or "HTTP_403" or "SEG_403" or "GEO_BLOCK")
        .ToList();

    if (brokenStreams.Count > 0)
    {
        Console.WriteLine();
        Console.WriteLine($"=== NON-OK STREAMS ({brokenStreams.Count}) ===");
        foreach (var (ch, r) in brokenStreams)
        {
            Console.WriteLine($"  L{ch.UrlLine} [{ch.TvgChno ?? "?"}] {ch.DisplayName} -> {r.Classification} ({r.HttpStatus?.ToString(CultureInfo.InvariantCulture) ?? "-"}) {r.Error ?? r.Note ?? ""}");
        }
    }

    if (staticIssues.Count > 0)
    {
        Console.WriteLine();
        Console.WriteLine($"=== STATIC / LCN ISSUES ({staticIssues.Count}) ===");
        foreach (var issue in staticIssues)
        {
            Console.WriteLine($"  [{issue.Severity}] {issue.Message}");
        }
    }

    var brokenLogos = logoResults.Values.Where(l => !l.IsOk).OrderBy(l => l.Url, StringComparer.Ordinal).ToList();
    if (!options.SkipLogos)
    {
        Console.WriteLine();
        Console.WriteLine($"=== LOGOS ({logoResults.Count} unique, {brokenLogos.Count} broken) ===");
        foreach (var l in brokenLogos)
        {
            Console.WriteLine($"  {l.Url} -> {l.HttpStatus?.ToString(CultureInfo.InvariantCulture) ?? "-"} {l.Error ?? l.ContentType ?? ""}");
        }
    }

    if (epgIds is not null)
    {
        Console.WriteLine();
        Console.WriteLine($"=== EPG MATCHES (missing tvg-id attr: {missingTvgIdCount}, unmatched tvg-id: {epgMismatches.Count}) ===");
        foreach (var m in epgMismatches)
        {
            var sug = m.Suggestions.Count > 0 ? $" -> suggestions: {string.Join(", ", m.Suggestions)}" : "";
            Console.WriteLine($"  [{m.Chno?.ToString(CultureInfo.InvariantCulture) ?? "?"}] {m.Name}: '{m.TvgId}'{sug}");
        }
    }

    if (!string.IsNullOrWhiteSpace(options.JsonPath))
    {
        var report = new PlaylistReport(
            playlist.PlaylistPath,
            playlist.EpgUrl,
            DateTimeOffset.UtcNow,
            counts,
            staticIssues,
            playlist.Channels.Select((ch, i) => new ChannelReport(ch, streamResults[i])).ToList(),
            brokenLogos,
            epgMismatches,
            epgError);
        await WriteJsonAsync(options.JsonPath, report, AppJsonContext.Default.PlaylistReport, ct);
        Console.WriteLine($"JSON report written to: {options.JsonPath}");
    }

    var hasDeadStreams = streamResults.Any(r => r.Classification is "DEAD" or "VARIANT_DEAD" or "INVALID");
    var hasStaticErrors = staticIssues.Any(s => s.Severity == "ERROR");
    var hasStrictWarnings = brokenLogos.Count > 0 || epgMismatches.Count > 0 || epgError is not null || staticIssues.Any(s => s.Severity == "WARN");

    if (hasDeadStreams || hasStaticErrors)
    {
        return 1;
    }

    if (options.Strict && hasStrictWarnings)
    {
        return 1;
    }

    return 0;
}

static async Task<PlaylistData> ParsePlaylistAsync(string path, CancellationToken ct)
{
    var lines = await File.ReadAllLinesAsync(path, ct);
    string? epgUrl = null;
    var channels = new List<ChannelEntry>();

    for (var i = 0; i < lines.Length; i++)
    {
        var line = lines[i].Trim();
        if (line.StartsWith("#EXTM3U", StringComparison.OrdinalIgnoreCase))
        {
            var attrs = ParseAttributes(line);
            if (attrs.TryGetValue("x-tvg-url", out var tvgUrl))
            {
                epgUrl = tvgUrl;
            }
            continue;
        }

        if (line.StartsWith("#EXTINF", StringComparison.OrdinalIgnoreCase))
        {
            var attrs = ParseAttributes(line);
            var commaIdx = line.IndexOf(',');
            var displayName = commaIdx >= 0 ? line[(commaIdx + 1)..].Trim() : string.Empty;

            var j = i + 1;
            while (j < lines.Length && (string.IsNullOrWhiteSpace(lines[j]) || lines[j].TrimStart().StartsWith('#')))
            {
                j++;
            }

            var url = j < lines.Length ? lines[j].Trim() : string.Empty;
            attrs.TryGetValue("tvg-id", out var tvgId);
            attrs.TryGetValue("tvg-name", out var tvgName);
            attrs.TryGetValue("tvg-logo", out var tvgLogo);
            attrs.TryGetValue("tvg-chno", out var tvgChno);
            attrs.TryGetValue("group-title", out var groupTitle);

            int? chno = int.TryParse(tvgChno, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : null;

            channels.Add(new ChannelEntry(
                i + 1,
                j + 1,
                displayName,
                tvgId,
                tvgName,
                tvgLogo,
                tvgChno,
                chno,
                groupTitle,
                url));

            i = j;
        }
    }

    return new PlaylistData(path, epgUrl, channels);
}

static Dictionary<string, string> ParseAttributes(string line)
{
    var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
    foreach (Match m in PlaylistRegex.Attribute().Matches(line))
    {
        dict[m.Groups[1].Value] = m.Groups[2].Value;
    }

    return dict;
}

static List<StaticIssue> ValidateStatic(IReadOnlyList<ChannelEntry> channels)
{
    var issues = new List<StaticIssue>();
    var chnoMap = new Dictionary<int, List<ChannelEntry>>();
    var urlMap = new Dictionary<string, List<ChannelEntry>>(StringComparer.Ordinal);
    int? prevChno = null;

    foreach (var ch in channels)
    {
        if (ch.Chno is null)
        {
            issues.Add(new StaticIssue("ERROR", $"L{ch.ExtinfLine} '{ch.DisplayName}': missing or invalid tvg-chno '{ch.TvgChno ?? ""}'."));
        }
        else
        {
            if (!chnoMap.TryGetValue(ch.Chno.Value, out var list))
            {
                list = [];
                chnoMap[ch.Chno.Value] = list;
            }
            list.Add(ch);

            if (prevChno is not null && ch.Chno.Value < prevChno.Value)
            {
                issues.Add(new StaticIssue("ERROR", $"L{ch.ExtinfLine} '{ch.DisplayName}': tvg-chno {ch.Chno.Value} is out of order (follows {prevChno.Value})."));
            }
            prevChno = ch.Chno.Value;
        }

        if (string.IsNullOrWhiteSpace(ch.Url))
        {
            issues.Add(new StaticIssue("ERROR", $"L{ch.ExtinfLine} '{ch.DisplayName}': missing stream URL."));
        }
        else
        {
            if (!urlMap.TryGetValue(ch.Url, out var uList))
            {
                uList = [];
                urlMap[ch.Url] = uList;
            }
            uList.Add(ch);

            if (ch.Url.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                issues.Add(new StaticIssue("WARN", $"L{ch.UrlLine} [{ch.TvgChno ?? "?"}] '{ch.DisplayName}': stream uses insecure http://."));
            }

            if (ch.Url.EndsWith(".m3u", StringComparison.OrdinalIgnoreCase))
            {
                issues.Add(new StaticIssue("INFO", $"L{ch.UrlLine} [{ch.TvgChno ?? "?"}] '{ch.DisplayName}': stream ends with .m3u instead of .m3u8."));
            }

            var expMatch = PlaylistRegex.AkamaiExp().Match(ch.Url);
            if (expMatch.Success && long.TryParse(expMatch.Groups[1].Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var expUnix))
            {
                var expDate = DateTimeOffset.FromUnixTimeSeconds(expUnix);
                var remaining = expDate - DateTimeOffset.UtcNow;
                if (remaining <= TimeSpan.Zero)
                {
                    issues.Add(new StaticIssue("ERROR", $"L{ch.UrlLine} [{ch.TvgChno ?? "?"}] '{ch.DisplayName}': token expired at {expDate:u}."));
                }
                else if (remaining.TotalDays < 30)
                {
                    issues.Add(new StaticIssue("WARN", $"L{ch.UrlLine} [{ch.TvgChno ?? "?"}] '{ch.DisplayName}': token expires soon ({expDate:u}, {remaining.TotalDays:F0}d left)."));
                }
            }
        }
    }

    foreach (var (chno, list) in chnoMap.Where(kv => kv.Value.Count > 1).OrderBy(kv => kv.Key))
    {
        var names = string.Join(", ", list.Select(c => $"'{c.DisplayName}' (L{c.ExtinfLine})"));
        issues.Add(new StaticIssue("ERROR", $"Duplicate tvg-chno={chno}: {names}"));
    }

    foreach (var (url, list) in urlMap.Where(kv => kv.Value.Count > 1))
    {
        var names = string.Join(", ", list.Select(c => $"[{c.TvgChno ?? "?"}] '{c.DisplayName}'"));
        issues.Add(new StaticIssue("WARN", $"Duplicate stream URL ({url}): {names}"));
    }

    return issues;
}

static async Task<StreamProbeResult> ProbeStreamAsync(HttpClient http, string url, CancellationToken ct)
{
    if (string.IsNullOrWhiteSpace(url))
    {
        return new StreamProbeResult("DEAD", null, null, null, null, "Empty URL", null);
    }

    var userAgent = ResolveUserAgent(url);
    try
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, url);
        req.Headers.TryAddWithoutValidation("User-Agent", userAgent);

        using var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        var status = (int)resp.StatusCode;
        var finalUrl = resp.RequestMessage?.RequestUri?.ToString() ?? url;
        var contentType = resp.Content.Headers.ContentType?.MediaType ?? string.Empty;

        if (status == 403)
        {
            return new StreamProbeResult("HTTP_403", status, finalUrl, null, null, null, "HTTP 403 Forbidden");
        }

        if (status >= 400)
        {
            return new StreamProbeResult("DEAD", status, finalUrl, null, null, $"HTTP {status}", null);
        }

        if (contentType.Contains("video/mp4", StringComparison.OrdinalIgnoreCase)
            || finalUrl.Contains("video_no_available", StringComparison.OrdinalIgnoreCase))
        {
            return new StreamProbeResult("GEO_BLOCK", status, finalUrl, null, null, null, "Rai geo-block placeholder (video/mp4)");
        }

        var body = await ReadBoundedTextAsync(resp.Content, 262_144, ct);

        if (body.Contains("<MPD", StringComparison.OrdinalIgnoreCase))
        {
            var heights = PlaylistRegex.DashHeight().Matches(body)
                .Select(m => int.TryParse(m.Groups[1].Value, out var h) ? h : 0)
                .Where(h => h > 0)
                .ToList();
            var bws = PlaylistRegex.DashBandwidth().Matches(body)
                .Select(m => long.TryParse(m.Groups[1].Value, out var b) ? b : 0)
                .Where(b => b > 0)
                .ToList();
            var maxRes = heights.Count > 0 ? $"{heights.Max()}p" : "MPD";
            long? maxBw = bws.Count > 0 ? bws.Max() : null;
            return new StreamProbeResult("OK_DASH", status, finalUrl, maxRes, maxBw, null, "MPEG-DASH manifest");
        }

        if (!body.Contains("#EXTM3U", StringComparison.OrdinalIgnoreCase))
        {
            return new StreamProbeResult("INVALID", status, finalUrl, null, null, $"Not M3U8/MPD (Content-Type: {contentType})", null);
        }

        if (body.Contains("#EXT-X-STREAM-INF", StringComparison.OrdinalIgnoreCase))
        {
            var variants = ParseMasterVariants(body, finalUrl);
            if (variants.Count == 0)
            {
                return new StreamProbeResult("INVALID", status, finalUrl, null, null, "Master playlist had no variant URIs", null);
            }

            var best = variants
                .OrderByDescending(v => v.Height ?? 0)
                .ThenByDescending(v => v.Bandwidth ?? 0)
                .First();

            var variantProbe = await ProbeMediaPlaylistAsync(http, best.Uri, userAgent, ct);
            return variantProbe with
            {
                MaxResolution = best.Resolution ?? variantProbe.MaxResolution,
                MaxBandwidthBps = best.Bandwidth ?? variantProbe.MaxBandwidthBps
            };
        }

        // Single-variant media playlist
        var singleProbe = await ProbeMediaPlaylistBodyAsync(http, body, finalUrl, userAgent, status, ct);
        return singleProbe with { MaxResolution = singleProbe.MaxResolution ?? "single" };
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return new StreamProbeResult("DEAD", null, null, null, null, SummarizeException(ex), null);
    }
}

static async Task<StreamProbeResult> ProbeMediaPlaylistAsync(HttpClient http, string variantUrl, string userAgent, CancellationToken ct)
{
    try
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, variantUrl);
        req.Headers.TryAddWithoutValidation("User-Agent", userAgent);
        using var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        var status = (int)resp.StatusCode;
        var finalUrl = resp.RequestMessage?.RequestUri?.ToString() ?? variantUrl;

        if (status == 403)
        {
            return new StreamProbeResult("SEG_403", status, finalUrl, null, null, null, "Variant playlist 403");
        }

        if (status >= 400)
        {
            return new StreamProbeResult("VARIANT_DEAD", status, finalUrl, null, null, $"Variant HTTP {status}", null);
        }

        var body = await ReadBoundedTextAsync(resp.Content, 262_144, ct);
        return await ProbeMediaPlaylistBodyAsync(http, body, finalUrl, userAgent, status, ct);
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return new StreamProbeResult("VARIANT_DEAD", null, variantUrl, null, null, SummarizeException(ex), null);
    }
}

static async Task<StreamProbeResult> ProbeMediaPlaylistBodyAsync(
    HttpClient http,
    string body,
    string playlistUrl,
    string userAgent,
    int playlistStatus,
    CancellationToken ct)
{
    var firstSeg = ExtractFirstSegmentUri(body, playlistUrl);
    if (firstSeg is null)
    {
        return body.Contains("#EXT-X-TARGETDURATION", StringComparison.OrdinalIgnoreCase)
            ? new StreamProbeResult("VARIANT_DEAD", playlistStatus, playlistUrl, null, null, "Media playlist has no segments yet", null)
            : new StreamProbeResult("INVALID", playlistStatus, playlistUrl, null, null, "Variant response is not a media playlist", null);
    }

    try
    {
        using var segReq = new HttpRequestMessage(HttpMethod.Get, firstSeg);
        segReq.Headers.TryAddWithoutValidation("User-Agent", userAgent);
        segReq.Headers.Range = new RangeHeaderValue(0, 1023);

        using var segResp = await http.SendAsync(segReq, HttpCompletionOption.ResponseHeadersRead, ct);
        var segStatus = (int)segResp.StatusCode;

        if (segStatus is 403 or 400 or 416)
        {
            using var retryReq = new HttpRequestMessage(HttpMethod.Get, firstSeg);
            retryReq.Headers.TryAddWithoutValidation("User-Agent", userAgent);
            using var retryResp = await http.SendAsync(retryReq, HttpCompletionOption.ResponseHeadersRead, ct);
            segStatus = (int)retryResp.StatusCode;
        }

        if (segStatus is 200 or 206)
        {
            return new StreamProbeResult("OK", playlistStatus, playlistUrl, null, null, null, $"seg HTTP {segStatus}");
        }

        if (segStatus == 403)
        {
            return new StreamProbeResult("SEG_403", playlistStatus, playlistUrl, null, null, null, "First segment HTTP 403");
        }

        return new StreamProbeResult("VARIANT_DEAD", segStatus, playlistUrl, null, null, $"First segment HTTP {segStatus}", null);
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return new StreamProbeResult("VARIANT_DEAD", null, playlistUrl, null, null, $"First segment error: {SummarizeException(ex)}", null);
    }
}

static List<HlsVariant> ParseMasterVariants(string body, string baseUrl)
{
    var variants = new List<HlsVariant>();
    var lines = body.Split('\n');
    for (var i = 0; i < lines.Length; i++)
    {
        var line = lines[i].Trim();
        if (!line.StartsWith("#EXT-X-STREAM-INF:", StringComparison.OrdinalIgnoreCase))
        {
            continue;
        }

        string? resolution = null;
        int? height = null;
        var resMatch = PlaylistRegex.HlsResolution().Match(line);
        if (resMatch.Success && int.TryParse(resMatch.Groups[2].Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var h))
        {
            resolution = $"{resMatch.Groups[1].Value}x{resMatch.Groups[2].Value}";
            height = h;
        }

        long? bandwidth = null;
        var bwMatch = PlaylistRegex.HlsBandwidth().Match(line);
        if (bwMatch.Success && long.TryParse(bwMatch.Groups[1].Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var bw))
        {
            bandwidth = bw;
        }

        var j = i + 1;
        while (j < lines.Length && (string.IsNullOrWhiteSpace(lines[j]) || lines[j].TrimStart().StartsWith('#')))
        {
            j++;
        }

        if (j < lines.Length && TryResolveUri(baseUrl, lines[j].Trim(), out var resolved))
        {
            variants.Add(new HlsVariant(resolved, resolution, height, bandwidth));
        }

        i = j;
    }

    return variants;
}

static string? ExtractFirstSegmentUri(string body, string baseUrl)
{
    foreach (var raw in body.Split('\n'))
    {
        var line = raw.Trim();
        if (string.IsNullOrEmpty(line) || line.StartsWith('#'))
        {
            continue;
        }

        if (TryResolveUri(baseUrl, line, out var resolved))
        {
            return resolved;
        }
    }

    return null;
}

static bool TryResolveUri(string baseUrl, string relativeOrAbsolute, out string resolved)
{
    if (Uri.TryCreate(relativeOrAbsolute, UriKind.Absolute, out var abs) && (abs.Scheme == Uri.UriSchemeHttp || abs.Scheme == Uri.UriSchemeHttps))
    {
        resolved = abs.ToString();
        return true;
    }

    if (Uri.TryCreate(baseUrl, UriKind.Absolute, out var baseUri) && Uri.TryCreate(baseUri, relativeOrAbsolute, out var combined))
    {
        resolved = combined.ToString();
        return true;
    }

    resolved = string.Empty;
    return false;
}

static string ResolveUserAgent(string url)
{
    var m = PlaylistRegex.ForceUserAgent().Match(url);
    return m.Success
        ? Uri.UnescapeDataString(m.Groups[1].Value)
        : "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
}

static async Task<string> ReadBoundedTextAsync(HttpContent content, int maxBytes, CancellationToken ct)
{
    await using var stream = await content.ReadAsStreamAsync(ct);
    var buffer = new byte[8192];
    using var ms = new MemoryStream();
    while (ms.Length < maxBytes)
    {
        var toRead = (int)Math.Min(buffer.Length, maxBytes - ms.Length);
        var read = await stream.ReadAsync(buffer.AsMemory(0, toRead), ct);
        if (read == 0)
        {
            break;
        }

        ms.Write(buffer, 0, read);
    }

    return Encoding.UTF8.GetString(ms.ToArray());
}

static async Task<LogoProbeResult> ProbeLogoAsync(HttpClient http, string url, CancellationToken ct)
{
    try
    {
        using var headReq = new HttpRequestMessage(HttpMethod.Head, url);
        headReq.Headers.TryAddWithoutValidation("User-Agent", "Mozilla/5.0");
        using var headResp = await http.SendAsync(headReq, HttpCompletionOption.ResponseHeadersRead, ct);

        if ((int)headResp.StatusCode == 405)
        {
            using var getReq = new HttpRequestMessage(HttpMethod.Get, url);
            getReq.Headers.TryAddWithoutValidation("User-Agent", "Mozilla/5.0");
            using var getResp = await http.SendAsync(getReq, HttpCompletionOption.ResponseHeadersRead, ct);
            var ctHeader = getResp.Content.Headers.ContentType?.MediaType;
            var ok = (int)getResp.StatusCode == 200 && (ctHeader?.StartsWith("image/", StringComparison.OrdinalIgnoreCase) ?? false);
            return new LogoProbeResult(url, (int)getResp.StatusCode, ctHeader, ok, ok ? null : $"Status {(int)getResp.StatusCode}, Content-Type={ctHeader ?? "-"}");
        }
        else
        {
            var ctHeader = headResp.Content.Headers.ContentType?.MediaType;
            var ok = (int)headResp.StatusCode == 200 && (ctHeader?.StartsWith("image/", StringComparison.OrdinalIgnoreCase) ?? false);
            return new LogoProbeResult(url, (int)headResp.StatusCode, ctHeader, ok, ok ? null : $"Status {(int)headResp.StatusCode}, Content-Type={ctHeader ?? "-"}");
        }
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return new LogoProbeResult(url, null, null, false, SummarizeException(ex));
    }
}

static async Task<(HashSet<string>? Ids, string? Error)> FetchEpgIdsAsync(HttpClient http, string epgUrl, CancellationToken ct)
{
    try
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, epgUrl);
        req.Headers.TryAddWithoutValidation("User-Agent", "Mozilla/5.0");
        using var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        if (!resp.IsSuccessStatusCode)
        {
            return (null, $"HTTP {(int)resp.StatusCode}");
        }

        await using var rawStream = await resp.Content.ReadAsStreamAsync(ct);
        await using Stream xmlStream = epgUrl.EndsWith(".gz", StringComparison.OrdinalIgnoreCase)
            ? new GZipStream(rawStream, CompressionMode.Decompress)
            : rawStream;

        var ids = new HashSet<string>(StringComparer.Ordinal);
        var settings = new XmlReaderSettings
        {
            Async = true,
            IgnoreWhitespace = true,
            IgnoreComments = true,
            DtdProcessing = DtdProcessing.Ignore
        };

        using var reader = XmlReader.Create(xmlStream, settings);
        while (await reader.ReadAsync())
        {
            if (reader.NodeType == XmlNodeType.Element && reader.Name == "channel")
            {
                var id = reader.GetAttribute("id");
                if (!string.IsNullOrWhiteSpace(id))
                {
                    ids.Add(id);
                }
            }
        }

        return (ids, null);
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (Exception ex)
    {
        return (null, SummarizeException(ex));
    }
}

static Dictionary<string, List<string>> BuildNormalizedEpgIndex(IEnumerable<string> epgIds)
{
    var map = new Dictionary<string, List<string>>(StringComparer.Ordinal);
    foreach (var id in epgIds)
    {
        var norm = NormalizeKey(id);
        if (!map.TryGetValue(norm, out var list))
        {
            list = [];
            map[norm] = list;
        }
        list.Add(id);
    }
    return map;
}

static List<string> FindEpgSuggestions(string tvgId, string displayName, Dictionary<string, List<string>> index)
{
    var suggestions = new HashSet<string>(StringComparer.Ordinal);
    foreach (var candidate in new[] { NormalizeKey(tvgId), NormalizeKey(displayName) })
    {
        if (string.IsNullOrEmpty(candidate))
        {
            continue;
        }

        if (index.TryGetValue(candidate, out var exact))
        {
            foreach (var s in exact) suggestions.Add(s);
        }

        foreach (var (k, vals) in index)
        {
            if (k.Contains(candidate, StringComparison.Ordinal) || candidate.Contains(k, StringComparison.Ordinal))
            {
                foreach (var v in vals.Take(3)) suggestions.Add(v);
            }
        }
    }

    return suggestions.Take(5).ToList();
}

static string NormalizeKey(string value)
{
    var stripped = Regex.Replace(value, @"\.(it|va|hd|tv)$", "", RegexOptions.IgnoreCase);
    var sb = new StringBuilder(stripped.Length);
    foreach (var ch in stripped)
    {
        if (char.IsLetterOrDigit(ch))
        {
            sb.Append(char.ToLowerInvariant(ch));
        }
    }
    return sb.ToString();
}

static async Task WriteJsonAsync<T>(string path, T payload, System.Text.Json.Serialization.Metadata.JsonTypeInfo<T> typeInfo, CancellationToken ct)
{
    var dir = Path.GetDirectoryName(path);
    if (!string.IsNullOrEmpty(dir))
    {
        Directory.CreateDirectory(dir);
    }

    await File.WriteAllTextAsync(path, JsonSerializer.Serialize(payload, typeInfo), ct);
}

static string SummarizeException(Exception ex) =>
    ex.InnerException is not null ? $"{ex.GetType().Name}: {ex.Message} ({ex.InnerException.Message})" : $"{ex.GetType().Name}: {ex.Message}";

static string Truncate(string s, int max) =>
    s.Length <= max ? s : $"{s[..(max - 1)]}…";

sealed record CliOptions(
    string PlaylistPath,
    string? ProbeUrlsPath,
    string? DumpEpgPath,
    string? JsonPath,
    int Concurrency,
    int TimeoutSeconds,
    bool SkipLogos,
    bool SkipEpg,
    bool Strict,
    bool ShowHelp)
{
    public static CliOptions? Parse(string[] args)
    {
        var playlist = "italy_sicily_lcn.m3u";
        string? probeUrls = null;
        string? dumpEpg = null;
        string? json = null;
        var concurrency = 12;
        var timeout = 10;
        var skipLogos = false;
        var skipEpg = false;
        var strict = false;
        var showHelp = false;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--help" or "-h":
                    showHelp = true;
                    break;
                case "--playlist" when i + 1 < args.Length:
                    playlist = args[++i];
                    break;
                case "--probe-urls" when i + 1 < args.Length:
                    probeUrls = args[++i];
                    break;
                case "--dump-epg" when i + 1 < args.Length:
                    dumpEpg = args[++i];
                    break;
                case "--json" when i + 1 < args.Length:
                    json = args[++i];
                    break;
                case "--concurrency" when i + 1 < args.Length && int.TryParse(args[++i], out var c) && c > 0:
                    concurrency = c;
                    break;
                case "--timeout" when i + 1 < args.Length && int.TryParse(args[++i], out var t) && t > 0:
                    timeout = t;
                    break;
                case "--skip-logos":
                    skipLogos = true;
                    break;
                case "--skip-epg":
                    skipEpg = true;
                    break;
                case "--strict":
                    strict = true;
                    break;
                default:
                    Console.Error.WriteLine($"Unknown or incomplete argument: {args[i]}");
                    return null;
            }
        }

        return new CliOptions(playlist, probeUrls, dumpEpg, json, concurrency, timeout, skipLogos, skipEpg, strict, showHelp);
    }

    public static void PrintUsage()
    {
        Console.WriteLine("""
        Usage: dotnet run --file scripts/check_playlist.cs -- [options]

        Options:
          --playlist <path>     M3U file to check (default: italy_sicily_lcn.m3u)
          --probe-urls <path>   Batch-probe a Name|URL text file instead of checking an M3U
          --dump-epg <path>     Write sorted EPG channel IDs to a text file
          --json <path>         Write structured JSON report
          --concurrency <int>   Parallel requests (default: 12)
          --timeout <int>       HTTP timeout in seconds (default: 10)
          --skip-logos          Skip tvg-logo HTTP checks
          --skip-epg            Skip EPG XML.gz download and tvg-id matching
          --strict              Exit non-zero on logo/EPG/static warnings too
          -h, --help            Show help
        """);
    }
}

sealed record PlaylistData(string PlaylistPath, string? EpgUrl, List<ChannelEntry> Channels);

sealed record ChannelEntry(
    int ExtinfLine,
    int UrlLine,
    string DisplayName,
    string? TvgId,
    string? TvgName,
    string? TvgLogo,
    string? TvgChno,
    int? Chno,
    string? GroupTitle,
    string Url);

sealed record StaticIssue(string Severity, string Message);

sealed record HlsVariant(string Uri, string? Resolution, int? Height, long? Bandwidth);

sealed record StreamProbeResult(
    string Classification,
    int? HttpStatus,
    string? FinalUrl,
    string? MaxResolution,
    long? MaxBandwidthBps,
    string? Error,
    string? Note);

sealed record LogoProbeResult(string Url, int? HttpStatus, string? ContentType, bool IsOk, string? Error);

sealed record EpgMismatch(int? Chno, string Name, string TvgId, List<string> Suggestions);

sealed record ChannelReport(ChannelEntry Channel, StreamProbeResult Stream);

sealed record PlaylistReport(
    string PlaylistPath,
    string? EpgUrl,
    DateTimeOffset GeneratedAtUtc,
    Dictionary<string, int> Counts,
    List<StaticIssue> StaticIssues,
    List<ChannelReport> Channels,
    List<LogoProbeResult> BrokenLogos,
    List<EpgMismatch> EpgMismatches,
    string? EpgError);

sealed record ProbeCandidateReport(string Name, string Url, StreamProbeResult Result);

[JsonSourceGenerationOptions(WriteIndented = true, DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(PlaylistReport))]
[JsonSerializable(typeof(ProbeCandidateReport[]))]
internal partial class AppJsonContext : JsonSerializerContext;

static partial class PlaylistRegex
{
    [GeneratedRegex(@"([\w-]+)=""([^""]*)""")]
    public static partial Regex Attribute();

    [GeneratedRegex(@"forceUserAgent=([^&]+)")]
    public static partial Regex ForceUserAgent();

    [GeneratedRegex(@"exp=(\d+)")]
    public static partial Regex AkamaiExp();

    [GeneratedRegex(@"RESOLUTION=(\d+)x(\d+)")]
    public static partial Regex HlsResolution();

    [GeneratedRegex(@"(?:^|,)BANDWIDTH=(\d+)")]
    public static partial Regex HlsBandwidth();

    [GeneratedRegex(@"height=""(\d+)""")]
    public static partial Regex DashHeight();

    [GeneratedRegex(@"bandwidth=""(\d+)""")]
    public static partial Regex DashBandwidth();
}
