using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using IngestionApi.Models;

namespace IngestionApi.Services;

public interface IJobStore
{
    Task UpsertJobAsync(JobRecord job, CancellationToken cancellationToken = default);
    Task<JobRecord?> GetJobAsync(string jobId, CancellationToken cancellationToken = default);
}

public sealed class InMemoryJobStore : IJobStore
{
    private readonly ConcurrentDictionary<string, JobRecord> _jobs = new(StringComparer.Ordinal);

    public Task UpsertJobAsync(JobRecord job, CancellationToken cancellationToken = default)
    {
        _jobs[job.JobId] = job;
        return Task.CompletedTask;
    }

    public Task<JobRecord?> GetJobAsync(string jobId, CancellationToken cancellationToken = default)
    {
        _jobs.TryGetValue(jobId, out var job);
        return Task.FromResult(job);
    }
}

/// <summary>
/// Lightweight Firestore REST API job store for GCP mode (zero extra SDK overhead).
/// Collection: triage_jobs/{job_id}
/// </summary>
public sealed class FirestoreJobStore : IJobStore
{
    private readonly HttpClient _httpClient;
    private readonly string _projectId;
    private readonly string _collection;

    public FirestoreJobStore(HttpClient httpClient, IngestionOptions options, string collection = "triage_jobs")
    {
        _httpClient = httpClient;
        _projectId = options.ProjectId;
        _collection = collection;
    }

    public async Task UpsertJobAsync(JobRecord job, CancellationToken cancellationToken = default)
    {
        var token = await FetchAccessTokenAsync(cancellationToken);
        var url =
            $"https://firestore.googleapis.com/v1/projects/{_projectId}/databases/(default)/documents/{_collection}/{Uri.EscapeDataString(job.JobId)}";

        var payload = new
        {
            fields = new Dictionary<string, object>
            {
                ["job_id"] = new { stringValue = job.JobId },
                ["asset_id"] = new { stringValue = job.AssetId },
                ["bucket"] = new { stringValue = job.Bucket },
                ["object_name"] = new { stringValue = job.ObjectName },
                ["content_type"] = new { stringValue = job.ContentType },
                ["status"] = new { stringValue = job.Status },
                ["processing_path"] = job.ProcessingPath is null
                    ? new { nullValue = (string?)null }
                    : new { stringValue = job.ProcessingPath },
                ["traceparent"] = new { stringValue = job.Traceparent },
                ["ot_write_policy"] = new { stringValue = job.OtWritePolicy },
                ["finops"] = new
                {
                    mapValue = new
                    {
                        fields = new Dictionary<string, object>
                        {
                            ["model"] = job.FinOps.Model is null
                                ? new { nullValue = (string?)null }
                                : new { stringValue = job.FinOps.Model },
                            ["input_tokens"] = new { integerValue = job.FinOps.InputTokens.ToString() },
                            ["output_tokens"] = new { integerValue = job.FinOps.OutputTokens.ToString() },
                            ["total_tokens"] = new { integerValue = job.FinOps.TotalTokens.ToString() },
                            ["finops_cost_usd"] = new { doubleValue = job.FinOps.FinopsCostUsd },
                            ["latency_ms"] = new { doubleValue = job.FinOps.LatencyMs },
                        },
                    },
                },
                ["created_at_utc"] = new { stringValue = job.CreatedAtUtc.ToString("O") },
                ["updated_at_utc"] = new { stringValue = job.UpdatedAtUtc.ToString("O") },
            },
        };

        using var request = new HttpRequestMessage(HttpMethod.Patch, url);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        request.Content = new StringContent(JsonSerializer.Serialize(payload), Encoding.UTF8, "application/json");

        using var response = await _httpClient.SendAsync(request, cancellationToken);
        response.EnsureSuccessStatusCode();
    }

    public async Task<JobRecord?> GetJobAsync(string jobId, CancellationToken cancellationToken = default)
    {
        var token = await FetchAccessTokenAsync(cancellationToken);
        var url =
            $"https://firestore.googleapis.com/v1/projects/{_projectId}/databases/(default)/documents/{_collection}/{Uri.EscapeDataString(jobId)}";

        using var request = new HttpRequestMessage(HttpMethod.Get, url);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);

        using var response = await _httpClient.SendAsync(request, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));
        var fields = doc.RootElement.GetProperty("fields");

        string GetString(JsonElement parent, string key, string fallback = "") =>
            parent.TryGetProperty(key, out var prop) && prop.TryGetProperty("stringValue", out var sv)
                ? sv.GetString() ?? fallback
                : fallback;

        string? GetNullableString(JsonElement parent, string key) =>
            parent.TryGetProperty(key, out var prop) && prop.TryGetProperty("stringValue", out var sv)
                ? sv.GetString()
                : null;

        int GetInt(JsonElement parent, string key) =>
            parent.TryGetProperty(key, out var prop)
            && prop.TryGetProperty("integerValue", out var iv)
            && int.TryParse(iv.GetString(), out var parsed)
                ? parsed
                : 0;

        double GetDouble(JsonElement parent, string key)
        {
            if (!parent.TryGetProperty(key, out var prop))
            {
                return 0.0;
            }
            if (prop.TryGetProperty("doubleValue", out var dv))
            {
                return dv.GetDouble();
            }
            if (prop.TryGetProperty("integerValue", out var iv) && double.TryParse(iv.GetString(), out var parsed))
            {
                return parsed;
            }
            return 0.0;
        }

        var finops = new FinOpsMetadata();
        if (fields.TryGetProperty("finops", out var finopsProp)
            && finopsProp.TryGetProperty("mapValue", out var mapVal)
            && mapVal.TryGetProperty("fields", out var fFields))
        {
            finops = new FinOpsMetadata
            {
                Model = GetNullableString(fFields, "model"),
                InputTokens = GetInt(fFields, "input_tokens"),
                OutputTokens = GetInt(fFields, "output_tokens"),
                TotalTokens = GetInt(fFields, "total_tokens"),
                FinopsCostUsd = GetDouble(fFields, "finops_cost_usd"),
                LatencyMs = GetDouble(fFields, "latency_ms"),
            };
        }

        return new JobRecord
        {
            JobId = GetString(fields, "job_id", jobId),
            AssetId = GetString(fields, "asset_id"),
            Bucket = GetString(fields, "bucket"),
            ObjectName = GetString(fields, "object_name"),
            ContentType = GetString(fields, "content_type"),
            Status = GetString(fields, "status", "UNKNOWN"),
            ProcessingPath = GetNullableString(fields, "processing_path"),
            Traceparent = GetString(fields, "traceparent"),
            OtWritePolicy = GetString(fields, "ot_write_policy", "read_only"),
            FinOps = finops,
            ErrorMessage = GetNullableString(fields, "error_message"),
            CreatedAtUtc = DateTimeOffset.TryParse(GetString(fields, "created_at_utc"), out var created)
                ? created
                : DateTimeOffset.UtcNow,
            UpdatedAtUtc = DateTimeOffset.TryParse(GetString(fields, "updated_at_utc"), out var updated)
                ? updated
                : DateTimeOffset.UtcNow,
        };
    }

    private async Task<string> FetchAccessTokenAsync(CancellationToken cancellationToken)
    {
        var envToken = Environment.GetEnvironmentVariable("GCP_ACCESS_TOKEN");
        if (!string.IsNullOrWhiteSpace(envToken))
        {
            return envToken;
        }

        using var request = new HttpRequestMessage(
            HttpMethod.Get,
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token");
        request.Headers.Add("Metadata-Flavor", "Google");

        using var response = await _httpClient.SendAsync(request, cancellationToken);
        response.EnsureSuccessStatusCode();

        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));
        return doc.RootElement.GetProperty("access_token").GetString()
            ?? throw new InvalidOperationException("Metadata server response missing access_token.");
    }
}
