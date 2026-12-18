using System.Net;
using System.Text;
using System.Text.Json;

var backend = new FakeBackend();
using var http = new HttpClient(backend) { BaseAddress = new Uri("https://example.invalid/api/domains/openehr/") };
http.DefaultRequestHeaders.Add("x-active-env", "synthetic-tenant");
var client = new PreparedAqlClient(http,
    "SELECT c/uid/value FROM EHR e CONTAINS COMPOSITION c WHERE e/ehr_id/value = $ehr LIMIT 10",
    new Dictionary<string, string> { ["ehr"] = "identifier" });

var results = await Task.WhenAll(Enumerable.Range(0, 20).Select(i =>
    client.ExecuteAsync(new Dictionary<string, object?> { ["ehr"] = $"synthetic-{i}" })));
if (backend.Preparations != 1) throw new Exception("Concurrent calls did not share preparation");
for (var i = 0; i < results.Length; i++)
    if (results[i].GetProperty("rows")[0].GetProperty("ehr").GetString() != $"synthetic-{i}")
        throw new Exception("Concurrent calls mixed parameter values");

backend.ExpireOnce = true;
await client.ExecuteAsync(new Dictionary<string, object?> { ["ehr"] = "after-expiry" });
if (backend.Preparations != 2) throw new Exception("Expired handle was not reprepared exactly once");

backend.AlwaysMissing = true;
var executions = backend.Executions;
try
{
    await client.ExecuteAsync(new Dictionary<string, object?> { ["ehr"] = "misrouted" });
    throw new Exception("Repeatedly missing handle should fail");
}
catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.NotFound) { }
if (backend.Executions != executions + 2 || backend.Preparations != 3)
    throw new Exception("Client retried beyond its single-reprepare limit");
Console.WriteLine("C# prepared-client smoke checks passed: concurrency, parameter isolation, expiry, bounded retries.");

sealed class FakeBackend : HttpMessageHandler
{
    public int Preparations;
    public int Executions;
    public bool ExpireOnce;
    public bool AlwaysMissing;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellation)
    {
        if (!request.Headers.TryGetValues("x-active-env", out var tenants) || tenants.Single() != "synthetic-tenant")
            throw new Exception("Tenant header missing");
        using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(cancellation));
        if (request.RequestUri!.AbsolutePath.EndsWith("/query/aql/prepare"))
        {
            var number = Interlocked.Increment(ref Preparations);
            return Json(HttpStatusCode.OK, new { preparedQueryId = number.ToString("x32") });
        }
        Interlocked.Increment(ref Executions);
        if (AlwaysMissing) return Json(HttpStatusCode.NotFound, new { detail = "missing" });
        if (ExpireOnce)
        {
            ExpireOnce = false;
            return Json(HttpStatusCode.Conflict, new { detail = "stale" });
        }
        var ehr = body.RootElement.GetProperty("parameters").GetProperty("ehr").GetString();
        return Json(HttpStatusCode.OK, new { rows = new[] { new { ehr } } });
    }

    private static HttpResponseMessage Json(HttpStatusCode status, object body) => new(status)
    {
        Content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json")
    };
}
