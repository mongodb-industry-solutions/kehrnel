using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Net.Http;
// .NET 8 example. Keep one instance per tenant, query and HTTP client.
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

public sealed class PreparedAqlClient
{
    private readonly HttpClient http;
    private readonly string aql;
    private readonly IReadOnlyDictionary<string, string> parameterTypes;
    private readonly SemaphoreSlim preparation = new(1, 1);
    private string? queryId;

    // BaseAddress must end with /api/domains/openehr/ (or your mounted domain URL).
    // Configure authentication and x-active-env on the HttpClient once, before use.
    public PreparedAqlClient(HttpClient http, string aql,
        IReadOnlyDictionary<string, string> parameterTypes)
    {
        this.http = http;
        this.aql = aql;
        this.parameterTypes = new Dictionary<string, string>(parameterTypes);
    }

    private async Task<string> PrepareAsync(string? expired, CancellationToken cancellation)
    {
        await preparation.WaitAsync(cancellation);
        try
        {
            if (queryId is not null && queryId != expired) return queryId;
            using var response = await http.PostAsJsonAsync("query/aql/prepare",
                new { aql, parameterTypes }, cancellation);
            response.EnsureSuccessStatusCode();
            using var json = await JsonDocument.ParseAsync(
                await response.Content.ReadAsStreamAsync(cancellation), cancellationToken: cancellation);
            queryId = json.RootElement.GetProperty("preparedQueryId").GetString()
                ?? throw new InvalidOperationException("Preparation returned no query identifier");
            return queryId;
        }
        finally { preparation.Release(); }
    }

    public async Task<JsonElement> ExecuteAsync(
        IReadOnlyDictionary<string, object?> parameters, CancellationToken cancellation = default)
    {
        var id = await PrepareAsync(null, cancellation);
        for (var attempt = 0; ; attempt++)
        {
            using var response = await http.PostAsJsonAsync(
                $"query/prepared/{Uri.EscapeDataString(id)}/execute", new { parameters }, cancellation);
            if (attempt == 0 && (response.StatusCode == HttpStatusCode.NotFound ||
                                response.StatusCode == HttpStatusCode.Conflict))
            {
                // Handles expire or become stale. Reprepare once; never loop indefinitely.
                id = await PrepareAsync(id, cancellation);
                continue;
            }
            response.EnsureSuccessStatusCode();
            using var json = await JsonDocument.ParseAsync(
                await response.Content.ReadAsStreamAsync(cancellation), cancellationToken: cancellation);
            return json.RootElement.Clone();
        }
    }
}
