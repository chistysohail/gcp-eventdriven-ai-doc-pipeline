using System.Security.Cryptography;
using System.Text.RegularExpressions;
using IngestionApi.Models;
using IngestionApi.Services;

var builder = WebApplication.CreateBuilder(args);

var options = new IngestionOptions
{
    ProjectId = Environment.GetEnvironmentVariable("GCP_PROJECT_ID")
        ?? "project-05778878-b8ca-4804-b1f",
    BucketName = Environment.GetEnvironmentVariable("ARTIFACTS_BUCKET")
        ?? "project-05778878-b8ca-4804-b1f-scada-artifacts",
    SignerMode = (Environment.GetEnvironmentVariable("SIGNER_MODE") ?? "mock").Trim().ToLowerInvariant(),
    JobStoreMode = (Environment.GetEnvironmentVariable("JOB_STORE_MODE") ?? "mock").Trim().ToLowerInvariant(),
    SignerServiceAccount = Environment.GetEnvironmentVariable("SIGNER_SERVICE_ACCOUNT")
        ?? "sa-dotnet-ingestion@project-05778878-b8ca-4804-b1f.iam.gserviceaccount.com",
    MaxUploadBytes = long.TryParse(Environment.GetEnvironmentVariable("MAX_UPLOAD_BYTES"), out var maxBytes) && maxBytes > 0
        ? maxBytes
        : 10 * 1024 * 1024,
    SignedUrlTtlSeconds = 300,
};

builder.Services.AddSingleton(options);
builder.Services.AddHttpClient();

if (options.SignerMode == "gcp")
{
    builder.Services.AddSingleton<IGcsUrlSigner>(sp =>
        new IamSignBlobGcsV4UrlSigner(sp.GetRequiredService<HttpClient>(), sp.GetRequiredService<IngestionOptions>()));
}
else
{
    builder.Services.AddSingleton<IGcsUrlSigner, MockGcsV4UrlSigner>();
}

if (options.JobStoreMode == "firestore")
{
    builder.Services.AddSingleton<IJobStore>(sp =>
        new FirestoreJobStore(sp.GetRequiredService<HttpClient>(), sp.GetRequiredService<IngestionOptions>()));
}
else
{
    builder.Services.AddSingleton<IJobStore, InMemoryJobStore>();
}

var app = builder.Build();

var allowedContentTypes = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
{
    "image/png",
    "image/jpeg",
    "application/pdf",
    "application/json",
};

var assetIdRegex = new Regex("^[A-Za-z0-9][A-Za-z0-9_-]{1,63}$", RegexOptions.Compiled);
var filenameRegex = new Regex("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", RegexOptions.Compiled);
var w3cTraceparentRegex = new Regex("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$", RegexOptions.Compiled);

static string ResolveOrGenerateTraceparent(HttpRequest httpRequest, Regex w3cRegex)
{
    var candidate = httpRequest.Headers["traceparent"].FirstOrDefault()
        ?? httpRequest.Headers["x-goog-meta-traceparent"].FirstOrDefault();

    if (!string.IsNullOrWhiteSpace(candidate))
    {
        var normalized = candidate.Trim().ToLowerInvariant();
        if (w3cRegex.IsMatch(normalized)
            && !normalized.StartsWith("00-00000000000000000000000000000000-", StringComparison.Ordinal)
            && !normalized.Contains("-0000000000000000-", StringComparison.Ordinal))
        {
            return normalized;
        }
    }

    var traceId = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16));
    var spanId = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(8));
    return $"00-{traceId}-{spanId}-01";
}

app.MapGet("/health", (IngestionOptions cfg) =>
{
    return Results.Ok(new HealthResponse
    {
        Status = "ok",
        Service = "dotnet-ingestion-api",
        Runtime = ".NET 10",
        Mode = cfg.SignerMode,
        OtWritePolicy = "read_only",
        TimestampUtc = DateTimeOffset.UtcNow,
    });
});

app.MapPost("/api/v1/uploads/sign", async (
    SignUploadRequest request,
    HttpRequest httpRequest,
    IngestionOptions cfg,
    IGcsUrlSigner signer,
    IJobStore jobStore,
    CancellationToken ct) =>
{
    var errors = new Dictionary<string, string[]>();

    var assetId = request.AssetId?.Trim() ?? string.Empty;
    if (string.IsNullOrWhiteSpace(assetId) || !assetIdRegex.IsMatch(assetId))
    {
        errors["asset_id"] =
        [
            "asset_id is required and must match ^[A-Za-z0-9][A-Za-z0-9_-]{1,63}$ (no path traversal).",
        ];
    }

    var filename = request.Filename?.Trim() ?? string.Empty;
    if (string.IsNullOrWhiteSpace(filename)
        || filename.Contains("..", StringComparison.Ordinal)
        || filename.Contains('/')
        || filename.Contains('\\')
        || !filenameRegex.IsMatch(filename))
    {
        errors["filename"] =
        [
            "filename is required, must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$, and must not contain path separators or '..'.",
        ];
    }

    var contentType = request.ContentType?.Trim().ToLowerInvariant() ?? string.Empty;
    if (!allowedContentTypes.Contains(contentType))
    {
        errors["content_type"] =
        [
            "content_type must be one of: image/png, image/jpeg, application/pdf, application/json.",
        ];
    }

    if (request.SizeBytes <= 0 || request.SizeBytes > cfg.MaxUploadBytes)
    {
        errors["size_bytes"] =
        [
            $"size_bytes must be between 1 and {cfg.MaxUploadBytes} bytes.",
        ];
    }

    if (errors.Count > 0)
    {
        return Results.ValidationProblem(errors, title: "Upload validation failed");
    }

    var jobId = $"job-{Guid.NewGuid():N}";
    var objectName = $"incoming/{assetId}/{filename}";
    var traceparent = ResolveOrGenerateTraceparent(httpRequest, w3cTraceparentRegex);

    var signed = await signer.SignPutUrlAsync(
        bucket: cfg.BucketName,
        objectName: objectName,
        contentType: contentType,
        maxContentLengthBytes: request.SizeBytes,
        jobId: jobId,
        traceparent: traceparent,
        expiresInSeconds: cfg.SignedUrlTtlSeconds,
        cancellationToken: ct);

    var now = DateTimeOffset.UtcNow;
    await jobStore.UpsertJobAsync(new JobRecord
    {
        JobId = jobId,
        AssetId = assetId,
        Bucket = cfg.BucketName,
        ObjectName = objectName,
        ContentType = contentType,
        Status = "AWAITING_UPLOAD",
        ProcessingPath = null,
        Traceparent = traceparent,
        OtWritePolicy = "read_only",
        FinOps = new FinOpsMetadata
        {
            Model = null,
            InputTokens = 0,
            OutputTokens = 0,
            TotalTokens = 0,
            FinopsCostUsd = 0.0,
            LatencyMs = 0.0,
        },
        CreatedAtUtc = now,
        UpdatedAtUtc = now,
    }, ct);

    return Results.Ok(new SignUploadResponse
    {
        JobId = jobId,
        AssetId = assetId,
        Bucket = cfg.BucketName,
        ObjectName = objectName,
        UploadUrl = signed.SignedUrl,
        Method = "PUT",
        ExpiresInSeconds = cfg.SignedUrlTtlSeconds,
        ExpiresAtUtc = signed.ExpiresAtUtc,
        Traceparent = traceparent,
        RequiredHeaders = signed.RequiredHeaders,
        OtWritePolicy = "read_only",
    });
});

app.MapGet("/api/v1/jobs/{jobId}", async (string jobId, IJobStore jobStore, CancellationToken ct) =>
{
    var job = await jobStore.GetJobAsync(jobId, ct);
    if (job is null)
    {
        return Results.NotFound(new
        {
            error = "job_not_found",
            job_id = jobId,
            ot_write_policy = "read_only",
        });
    }

    return Results.Ok(job);
});

app.Run();

public partial class Program;
