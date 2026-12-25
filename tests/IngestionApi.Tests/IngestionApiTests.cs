using System.Net;
using System.Net.Http.Json;
using System.Text.RegularExpressions;
using System.Web;
using IngestionApi.Models;
using IngestionApi.Services;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace IngestionApi.Tests;

public sealed class IngestionApiTests : IClassFixture<WebApplicationFactory<Program>>
{
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;

    public IngestionApiTests(WebApplicationFactory<Program> factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    [Fact]
    public async Task HealthEndpoint_ReturnsDotNet10AndReadOnlyOtPolicy()
    {
        var response = await _client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var payload = await response.Content.ReadFromJsonAsync<HealthResponse>();
        Assert.NotNull(payload);
        Assert.Equal("ok", payload.Status);
        Assert.Equal(".NET 10", payload.Runtime);
        Assert.Equal("mock", payload.Mode);
        Assert.Equal("read_only", payload.OtWritePolicy);
    }

    [Theory]
    [InlineData("image/png", "bearing-photo.png")]
    [InlineData("image/jpeg", "thermal-cam.jpg")]
    [InlineData("application/pdf", "inspection-report.pdf")]
    [InlineData("application/json", "scada-telemetry.json")]
    public async Task SignUpload_ValidAllowedMime_ReturnsV4SignedUrlWithConstraints(
        string contentType,
        string filename)
    {
        var request = new SignUploadRequest
        {
            AssetId = "PUMP-042",
            Filename = filename,
            ContentType = contentType,
            SizeBytes = 2048,
        };

        var response = await _client.PostAsJsonAsync("/api/v1/uploads/sign", request);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var body = await response.Content.ReadFromJsonAsync<SignUploadResponse>();
        Assert.NotNull(body);
        Assert.Equal("PUMP-042", body.AssetId);
        Assert.Equal($"incoming/PUMP-042/{filename}", body.ObjectName);
        Assert.Equal("PUT", body.Method);
        Assert.Equal(300, body.ExpiresInSeconds);
        Assert.Equal("read_only", body.OtWritePolicy);

        var uri = new Uri(body.UploadUrl);
        Assert.Equal("storage.googleapis.com", uri.Host);
        Assert.EndsWith($"/incoming/PUMP-042/{filename}", uri.AbsolutePath, StringComparison.Ordinal);

        var query = HttpUtility.ParseQueryString(uri.Query);
        Assert.Equal("GOOG4-RSA-SHA256", query["X-Goog-Algorithm"]);
        Assert.Equal("300", query["X-Goog-Expires"]);
        Assert.Contains("auto/storage/goog4_request", query["X-Goog-Credential"] ?? string.Empty);

        var signedHeaders = query["X-Goog-SignedHeaders"] ?? string.Empty;
        Assert.Contains("content-type", signedHeaders);
        Assert.Contains("host", signedHeaders);
        Assert.Contains("x-goog-content-length-range", signedHeaders);
        Assert.Contains("x-goog-meta-job-id", signedHeaders);
        Assert.Contains("x-goog-meta-traceparent", signedHeaders);

        var signature = query["X-Goog-Signature"] ?? string.Empty;
        Assert.True(signature.Length >= 128, "Expected RSA-2048 hex signature");
        Assert.Matches("^[0-9a-f]+$", signature);

        Assert.Equal(contentType, body.RequiredHeaders["Content-Type"]);
        Assert.Equal("1,2048", body.RequiredHeaders["x-goog-content-length-range"]);
        Assert.Equal(body.JobId, body.RequiredHeaders["x-goog-meta-job-id"]);
        Assert.Equal(body.Traceparent, body.RequiredHeaders["x-goog-meta-traceparent"]);
    }

    [Fact]
    public async Task SignUpload_StampsIncomingW3CTraceparentIntoSignedHeaders()
    {
        const string incomingTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        using var message = new HttpRequestMessage(HttpMethod.Post, "/api/v1/uploads/sign")
        {
            Content = JsonContent.Create(new SignUploadRequest
            {
                AssetId = "COMP-101",
                Filename = "vibration.json",
                ContentType = "application/json",
                SizeBytes = 512,
            }),
        };
        message.Headers.Add("traceparent", incomingTraceparent);

        var response = await _client.SendAsync(message);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var body = await response.Content.ReadFromJsonAsync<SignUploadResponse>();
        Assert.NotNull(body);
        Assert.Equal(incomingTraceparent, body.Traceparent);
        Assert.Equal(incomingTraceparent, body.RequiredHeaders["x-goog-meta-traceparent"]);
    }

    [Fact]
    public async Task SignUpload_GeneratesValidW3CTraceparentWhenHeaderMissing()
    {
        var response = await _client.PostAsJsonAsync("/api/v1/uploads/sign", new SignUploadRequest
        {
            AssetId = "TURB-007",
            Filename = "thermal.png",
            ContentType = "image/png",
            SizeBytes = 4096,
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<SignUploadResponse>();
        Assert.NotNull(body);
        Assert.Matches(new Regex("^00-[0-9a-f]{32}-[0-9a-f]{16}-01$"), body.Traceparent);
        Assert.Equal(body.Traceparent, body.RequiredHeaders["x-goog-meta-traceparent"]);
    }

    [Theory]
    [InlineData("application/x-msdownload")]
    [InlineData("text/html")]
    [InlineData("image/svg+xml")]
    [InlineData("application/octet-stream")]
    public async Task SignUpload_DisallowedMimeType_ReturnsBadRequest(string badMime)
    {
        var response = await _client.PostAsJsonAsync("/api/v1/uploads/sign", new SignUploadRequest
        {
            AssetId = "PUMP-042",
            Filename = "payload.bin",
            ContentType = badMime,
            SizeBytes = 1024,
        });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-50)]
    [InlineData(10 * 1024 * 1024 + 1)]
    public async Task SignUpload_InvalidOrOversizedPayload_ReturnsBadRequest(long invalidSize)
    {
        var response = await _client.PostAsJsonAsync("/api/v1/uploads/sign", new SignUploadRequest
        {
            AssetId = "PUMP-042",
            Filename = "report.pdf",
            ContentType = "application/pdf",
            SizeBytes = invalidSize,
        });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Theory]
    [InlineData("../etc", "passwd")]
    [InlineData("PUMP-01", "../../secret.json")]
    [InlineData("PUMP/01", "file.json")]
    public async Task SignUpload_PathTraversalInputs_ReturnsBadRequest(string assetId, string filename)
    {
        var response = await _client.PostAsJsonAsync("/api/v1/uploads/sign", new SignUploadRequest
        {
            AssetId = assetId,
            Filename = filename,
            ContentType = "application/json",
            SizeBytes = 256,
        });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task GetJob_ReturnsProcessingPathAndFinOpsMetadata()
    {
        var signResp = await _client.PostAsJsonAsync("/api/v1/uploads/sign", new SignUploadRequest
        {
            AssetId = "PUMP-099",
            Filename = "bearing-check.png",
            ContentType = "image/png",
            SizeBytes = 8192,
        });
        var signed = await signResp.Content.ReadFromJsonAsync<SignUploadResponse>();
        Assert.NotNull(signed);

        // Simulate worker completing job in shared job store
        var store = _factory.Services.GetRequiredService<IJobStore>();
        var existing = await store.GetJobAsync(signed.JobId);
        Assert.NotNull(existing);

        await store.UpsertJobAsync(existing with
        {
            Status = "COMPLETED",
            ProcessingPath = "multimodal_ai",
            FinOps = new FinOpsMetadata
            {
                Model = "gemini-3.5-flash-lite",
                InputTokens = 1200,
                OutputTokens = 250,
                TotalTokens = 1450,
                FinopsCostUsd = 0.000165,
                LatencyMs = 412.5,
            },
            UpdatedAtUtc = DateTimeOffset.UtcNow,
        });

        var jobResp = await _client.GetAsync($"/api/v1/jobs/{signed.JobId}");
        Assert.Equal(HttpStatusCode.OK, jobResp.StatusCode);

        var job = await jobResp.Content.ReadFromJsonAsync<JobRecord>();
        Assert.NotNull(job);
        Assert.Equal("COMPLETED", job.Status);
        Assert.Equal("multimodal_ai", job.ProcessingPath);
        Assert.Equal("read_only", job.OtWritePolicy);
        Assert.Equal(1450, job.FinOps.TotalTokens);
        Assert.Equal(0.000165, job.FinOps.FinopsCostUsd, precision: 6);
    }

    [Fact]
    public async Task GetJob_UnknownId_ReturnsNotFound()
    {
        var resp = await _client.GetAsync("/api/v1/jobs/job-does-not-exist");
        Assert.Equal(HttpStatusCode.NotFound, resp.StatusCode);
    }
}
