using System.Text.Json.Serialization;

namespace IngestionApi.Models;

public sealed record SignUploadRequest
{
    [JsonPropertyName("asset_id")]
    public string AssetId { get; init; } = string.Empty;

    [JsonPropertyName("filename")]
    public string Filename { get; init; } = string.Empty;

    [JsonPropertyName("content_type")]
    public string ContentType { get; init; } = string.Empty;

    [JsonPropertyName("size_bytes")]
    public long SizeBytes { get; init; }
}

public sealed record SignUploadResponse
{
    [JsonPropertyName("job_id")]
    public required string JobId { get; init; }

    [JsonPropertyName("asset_id")]
    public required string AssetId { get; init; }

    [JsonPropertyName("bucket")]
    public required string Bucket { get; init; }

    [JsonPropertyName("object_name")]
    public required string ObjectName { get; init; }

    [JsonPropertyName("upload_url")]
    public required string UploadUrl { get; init; }

    [JsonPropertyName("method")]
    public string Method { get; init; } = "PUT";

    [JsonPropertyName("expires_in_seconds")]
    public int ExpiresInSeconds { get; init; } = 300;

    [JsonPropertyName("expires_at_utc")]
    public DateTimeOffset ExpiresAtUtc { get; init; }

    [JsonPropertyName("traceparent")]
    public required string Traceparent { get; init; }

    [JsonPropertyName("required_headers")]
    public required Dictionary<string, string> RequiredHeaders { get; init; }

    [JsonPropertyName("ot_write_policy")]
    public string OtWritePolicy { get; init; } = "read_only";
}

public sealed record FinOpsMetadata
{
    [JsonPropertyName("model")]
    public string? Model { get; init; }

    [JsonPropertyName("input_tokens")]
    public int InputTokens { get; init; }

    [JsonPropertyName("output_tokens")]
    public int OutputTokens { get; init; }

    [JsonPropertyName("total_tokens")]
    public int TotalTokens { get; init; }

    [JsonPropertyName("finops_cost_usd")]
    public double FinopsCostUsd { get; init; }

    [JsonPropertyName("latency_ms")]
    public double LatencyMs { get; init; }
}

public sealed record JobRecord
{
    [JsonPropertyName("job_id")]
    public required string JobId { get; init; }

    [JsonPropertyName("asset_id")]
    public required string AssetId { get; init; }

    [JsonPropertyName("bucket")]
    public required string Bucket { get; init; }

    [JsonPropertyName("object_name")]
    public required string ObjectName { get; init; }

    [JsonPropertyName("content_type")]
    public required string ContentType { get; init; }

    [JsonPropertyName("status")]
    public required string Status { get; init; }

    [JsonPropertyName("processing_path")]
    public string? ProcessingPath { get; init; }

    [JsonPropertyName("traceparent")]
    public required string Traceparent { get; init; }

    [JsonPropertyName("ot_write_policy")]
    public string OtWritePolicy { get; init; } = "read_only";

    [JsonPropertyName("finops")]
    public FinOpsMetadata FinOps { get; init; } = new();

    [JsonPropertyName("error_message")]
    public string? ErrorMessage { get; init; }

    [JsonPropertyName("created_at_utc")]
    public DateTimeOffset CreatedAtUtc { get; init; }

    [JsonPropertyName("updated_at_utc")]
    public DateTimeOffset UpdatedAtUtc { get; init; }
}

public sealed record HealthResponse
{
    [JsonPropertyName("status")]
    public string Status { get; init; } = "ok";

    [JsonPropertyName("service")]
    public string Service { get; init; } = "dotnet-ingestion-api";

    [JsonPropertyName("runtime")]
    public string Runtime { get; init; } = ".NET 10";

    [JsonPropertyName("mode")]
    public required string Mode { get; init; }

    [JsonPropertyName("ot_write_policy")]
    public string OtWritePolicy { get; init; } = "read_only";

    [JsonPropertyName("timestamp_utc")]
    public DateTimeOffset TimestampUtc { get; init; }
}

public sealed record IngestionOptions
{
    public string ProjectId { get; init; } = "project-05778878-b8ca-4804-b1f";
    public string BucketName { get; init; } = "project-05778878-b8ca-4804-b1f-scada-artifacts";
    public string SignerMode { get; init; } = "mock";
    public string JobStoreMode { get; init; } = "mock";
    public string SignerServiceAccount { get; init; } =
        "sa-dotnet-ingestion@project-05778878-b8ca-4804-b1f.iam.gserviceaccount.com";
    public long MaxUploadBytes { get; init; } = 10 * 1024 * 1024; // 10 MB
    public int SignedUrlTtlSeconds { get; init; } = 300; // 5 minutes
}
