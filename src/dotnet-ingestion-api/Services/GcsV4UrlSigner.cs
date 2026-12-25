using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Net.Http.Headers;
using IngestionApi.Models;

namespace IngestionApi.Services;

public sealed record SignedPutUrlResult(
    string SignedUrl,
    DateTimeOffset ExpiresAtUtc,
    Dictionary<string, string> RequiredHeaders);

public interface IGcsUrlSigner
{
    Task<SignedPutUrlResult> SignPutUrlAsync(
        string bucket,
        string objectName,
        string contentType,
        long maxContentLengthBytes,
        string jobId,
        string traceparent,
        int expiresInSeconds,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Builds canonical Google Cloud Storage V4 Signed PUT URLs.
/// Supports keyless IAM signBlob in GCP mode and ephemeral RSA-2048 signing in offline mock mode.
/// </summary>
public abstract class GcsV4UrlSignerBase : IGcsUrlSigner
{
    private readonly string _serviceAccountEmail;

    protected GcsV4UrlSignerBase(string serviceAccountEmail)
    {
        _serviceAccountEmail = serviceAccountEmail;
    }

    public async Task<SignedPutUrlResult> SignPutUrlAsync(
        string bucket,
        string objectName,
        string contentType,
        long maxContentLengthBytes,
        string jobId,
        string traceparent,
        int expiresInSeconds,
        CancellationToken cancellationToken = default)
    {
        var now = DateTimeOffset.UtcNow;
        var expiresAt = now.AddSeconds(expiresInSeconds);
        var datestamp = now.ToString("yyyyMMdd");
        var requestTimestamp = now.ToString("yyyyMMdd'T'HHmmss'Z'");
        var credentialScope = $"{datestamp}/auto/storage/goog4_request";
        var credential = $"{_serviceAccountEmail}/{credentialScope}";

        var contentLengthRange = $"1,{maxContentLengthBytes}";

        // Canonical headers sorted lexicographically by lowercase header name.
        var canonicalHeaderPairs = new SortedDictionary<string, string>(StringComparer.Ordinal)
        {
            ["content-type"] = contentType,
            ["host"] = "storage.googleapis.com",
            ["x-goog-content-length-range"] = contentLengthRange,
            ["x-goog-meta-job-id"] = jobId,
            ["x-goog-meta-traceparent"] = traceparent,
        };

        var signedHeaders = string.Join(";", canonicalHeaderPairs.Keys);
        var canonicalHeaders = string.Concat(
            canonicalHeaderPairs.Select(kvp => $"{kvp.Key}:{kvp.Value.Trim()}\n"));

        var escapedObjectPath = string.Join(
            "/",
            objectName.Split('/').Select(Uri.EscapeDataString));
        var canonicalUri = $"/{Uri.EscapeDataString(bucket)}/{escapedObjectPath}";

        var queryParams = new SortedDictionary<string, string>(StringComparer.Ordinal)
        {
            ["X-Goog-Algorithm"] = "GOOG4-RSA-SHA256",
            ["X-Goog-Credential"] = credential,
            ["X-Goog-Date"] = requestTimestamp,
            ["X-Goog-Expires"] = expiresInSeconds.ToString(),
            ["X-Goog-SignedHeaders"] = signedHeaders,
        };

        var canonicalQueryString = string.Join(
            "&",
            queryParams.Select(kvp => $"{Uri.EscapeDataString(kvp.Key)}={Uri.EscapeDataString(kvp.Value)}"));

        var canonicalRequest = string.Join(
            "\n",
            "PUT",
            canonicalUri,
            canonicalQueryString,
            canonicalHeaders,
            signedHeaders,
            "UNSIGNED-PAYLOAD");

        var hashedCanonicalRequest = Convert.ToHexStringLower(
            SHA256.HashData(Encoding.UTF8.GetBytes(canonicalRequest)));

        var stringToSign = string.Join(
            "\n",
            "GOOG4-RSA-SHA256",
            requestTimestamp,
            credentialScope,
            hashedCanonicalRequest);

        var signatureBytes = await SignPayloadAsync(
            Encoding.UTF8.GetBytes(stringToSign),
            cancellationToken);
        var signatureHex = Convert.ToHexStringLower(signatureBytes);

        var signedUrl =
            $"https://storage.googleapis.com{canonicalUri}?{canonicalQueryString}&X-Goog-Signature={signatureHex}";

        var requiredHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["Content-Type"] = contentType,
            ["x-goog-content-length-range"] = contentLengthRange,
            ["x-goog-meta-job-id"] = jobId,
            ["x-goog-meta-traceparent"] = traceparent,
        };

        return new SignedPutUrlResult(signedUrl, expiresAt, requiredHeaders);
    }

    protected abstract Task<byte[]> SignPayloadAsync(byte[] payload, CancellationToken cancellationToken);
}

/// <summary>
/// Offline mock signer generating genuine RSA-2048 SHA256 signatures in memory without GCP credentials.
/// </summary>
public sealed class MockGcsV4UrlSigner : GcsV4UrlSignerBase, IDisposable
{
    private readonly RSA _ephemeralRsa = RSA.Create(2048);

    public MockGcsV4UrlSigner(IngestionOptions options)
        : base(options.SignerServiceAccount)
    {
    }

    protected override Task<byte[]> SignPayloadAsync(byte[] payload, CancellationToken cancellationToken)
    {
        var signature = _ephemeralRsa.SignData(payload, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return Task.FromResult(signature);
    }

    public void Dispose() => _ephemeralRsa.Dispose();
}

/// <summary>
/// Production GCP signer using IAM Credentials signBlob API (keyless workload identity / Cloud Run SA).
/// Service A requires only roles/iam.serviceAccountTokenCreator on itself and NEVER touches Secret Manager.
/// </summary>
public sealed class IamSignBlobGcsV4UrlSigner : GcsV4UrlSignerBase
{
    private readonly HttpClient _httpClient;
    private readonly string _serviceAccountEmail;

    public IamSignBlobGcsV4UrlSigner(HttpClient httpClient, IngestionOptions options)
        : base(options.SignerServiceAccount)
    {
        _httpClient = httpClient;
        _serviceAccountEmail = options.SignerServiceAccount;
    }

    protected override async Task<byte[]> SignPayloadAsync(byte[] payload, CancellationToken cancellationToken)
    {
        var accessToken = await FetchMetadataAccessTokenAsync(cancellationToken);
        var endpoint =
            $"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{Uri.EscapeDataString(_serviceAccountEmail)}:signBlob";

        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", accessToken);
        request.Content = new StringContent(
            JsonSerializer.Serialize(new { payload = Convert.ToBase64String(payload) }),
            Encoding.UTF8,
            "application/json");

        using var response = await _httpClient.SendAsync(request, cancellationToken);
        response.EnsureSuccessStatusCode();

        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));
        var signedBlobBase64 = doc.RootElement.GetProperty("signedBlob").GetString()
            ?? throw new InvalidOperationException("IAM signBlob response missing signedBlob.");

        return Convert.FromBase64String(signedBlobBase64);
    }

    private async Task<string> FetchMetadataAccessTokenAsync(CancellationToken cancellationToken)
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
