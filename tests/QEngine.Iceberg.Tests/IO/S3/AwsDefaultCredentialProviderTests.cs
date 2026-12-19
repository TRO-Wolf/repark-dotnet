using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed class AwsDefaultCredentialProviderTests
{
    [Fact]
    public async Task EnvironmentCredentialsTakePrecedenceAndPartialEnvFailsClosed()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-env-").FullName;
        try
        {
            WriteAwsFile(home, "credentials", "[default]\naws_access_key_id = AKIAPROFILE000001\naws_secret_access_key = profile-secret\n");
            var env = new Dictionary<string, string?>
            {
                ["AWS_ACCESS_KEY_ID"] = "AKIAENV000000001",
                ["AWS_SECRET_ACCESS_KEY"] = "env-secret",
                ["AWS_SESSION_TOKEN"] = "env-token"
            };
            using var provider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                AllowImds = false
            });
            var creds = await provider.GetCredentialsAsync();
            Assert.Equal("AKIAENV000000001", creds.AccessKeyId);
            Assert.Equal("env-secret", creds.SecretAccessKey);
            Assert.Equal("env-token", creds.SessionToken);

            // Partial env var fails closed without silently falling through to ~/.aws.
            env["AWS_SECRET_ACCESS_KEY"] = null;
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await provider.GetCredentialsAsync());
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task SharedProfileResolutionHonorsAwsProfileAndOverridesConfigWithCredentials()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-prof-").FullName;
        try
        {
            WriteAwsFile(home, "config", """
                [default]
                region = us-east-1
                [profile analytics]
                region = us-east-2
                """);
            WriteAwsFile(home, "credentials", """
                [default]
                aws_access_key_id = AKIADEFAULT00001
                aws_secret_access_key = default-secret

                [analytics]
                aws_access_key_id = AKIAANALYTICS001
                aws_secret_access_key = analytics-secret
                aws_session_token = analytics-tok
                """);
            var env = new Dictionary<string, string?> { ["AWS_PROFILE"] = "analytics" };
            using var provider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                AllowImds = false
            });
            var creds = await provider.GetCredentialsAsync();
            Assert.Equal("AKIAANALYTICS001", creds.AccessKeyId);
            Assert.Equal("analytics-secret", creds.SecretAccessKey);
            Assert.Equal("analytics-tok", creds.SessionToken);

            // Switching AWS_PROFILE invalidates the cached credentials immediately.
            env["AWS_PROFILE"] = "default";
            var def = await provider.GetCredentialsAsync();
            Assert.Equal("AKIADEFAULT00001", def.AccessKeyId);
            Assert.Null(def.SessionToken);
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task SsoSessionProfileResolvesAndRefreshesBeforeExpiry()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-sso-").FullName;
        try
        {
            var clock = new MutableClock(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
            WriteAwsFile(home, "config", """
                [sso-session corp]
                sso_start_url = https://corp.awsapps.com/start
                sso_region = us-east-2

                [profile prod-sso]
                sso_session = corp
                sso_account_id = 600211469453
                sso_role_name = DataEngineer
                region = us-east-2
                """);

            string hash = Convert.ToHexStringLower(SHA1.HashData(Encoding.UTF8.GetBytes("corp")));
            WriteAwsFile(home, Path.Combine("sso", "cache", hash + ".json"), JsonSerializer.Serialize(new
            {
                accessToken = "sso-bearer-token-xyz",
                expiresAt = "2026-12-19T18:00:00Z"
            }));

            int portalCalls = 0;
            using var handler = new StubHandler(req =>
            {
                portalCalls++;
                Assert.Equal(HttpMethod.Get, req.Method);
                Assert.Equal("sso-bearer-token-xyz", req.Headers.GetValues("x-amz-sso_bearer_token").Single());
                Assert.Contains("account_id=600211469453", req.RequestUri!.Query, StringComparison.Ordinal);
                Assert.Contains("role_name=DataEngineer", req.RequestUri.Query, StringComparison.Ordinal);
                long expMs = clock.GetUtcNow().AddMinutes(10).ToUnixTimeMilliseconds();
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(JsonSerializer.Serialize(new
                    {
                        roleCredentials = new
                        {
                            accessKeyId = $"ASIASSO00000000{portalCalls}",
                            secretAccessKey = $"sso-secret-{portalCalls}",
                            sessionToken = $"sso-tok-{portalCalls}",
                            expiration = expMs
                        }
                    }), Encoding.UTF8, "application/json")
                };
            });
            using var http = new HttpClient(handler);
            var env = new Dictionary<string, string?> { ["AWS_PROFILE"] = "prod-sso" };
            using var provider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                Clock = clock,
                HttpClient = http,
                SsoPortalEndpointOverride = new Uri("https://portal.sso.us-east-2.amazonaws.com/"),
                AllowImds = false
            });

            var c1 = await provider.GetCredentialsAsync();
            Assert.Equal("ASIASSO000000001", c1.AccessKeyId);
            Assert.Equal(1, portalCalls);

            // Still fresh at +5 min (5 min remaining > 2 min refresh margin): cached.
            clock.Advance(TimeSpan.FromMinutes(5));
            var c2 = await provider.GetCredentialsAsync();
            Assert.Equal("ASIASSO000000001", c2.AccessKeyId);
            Assert.Equal(1, portalCalls);

            // Within 2-min refresh window at +9 min: automatically refreshes.
            clock.Advance(TimeSpan.FromMinutes(4));
            var c3 = await provider.GetCredentialsAsync();
            Assert.Equal("ASIASSO000000002", c3.AccessKeyId);
            Assert.Equal(2, portalCalls);
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task AssumeRoleProfileSignsStsRequestAndParsesXmlCredentials()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-sts-").FullName;
        try
        {
            var clock = new MutableClock(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
            WriteAwsFile(home, "credentials", """
                [base]
                aws_access_key_id = AKIABASE00000001
                aws_secret_access_key = base-secret
                """);
            WriteAwsFile(home, "config", """
                [profile assumed]
                role_arn = arn:aws:iam::600211469453:role/IcebergWriter
                source_profile = base
                external_id = ext-123
                region = us-east-2
                """);

            string? capturedAuth = null;
            string? capturedBody = null;
            using var handler = new StubHandler(req =>
            {
                capturedAuth = req.Headers.Authorization?.ToString();
                capturedBody = req.Content!.ReadAsStringAsync().GetAwaiter().GetResult();
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("""
                        <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
                          <AssumeRoleResult>
                            <Credentials>
                              <AccessKeyId>ASIAASSUMED00001</AccessKeyId>
                              <SecretAccessKey>assumed-secret</SecretAccessKey>
                              <SessionToken>assumed-token</SessionToken>
                              <Expiration>2026-12-19T13:00:00Z</Expiration>
                            </Credentials>
                          </AssumeRoleResult>
                        </AssumeRoleResponse>
                        """, Encoding.UTF8, "text/xml")
                };
            });
            using var http = new HttpClient(handler);
            var env = new Dictionary<string, string?> { ["AWS_PROFILE"] = "assumed" };
            using var provider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                Clock = clock,
                HttpClient = http,
                StsEndpointOverride = new Uri("https://sts.us-east-2.amazonaws.com/"),
                AllowImds = false
            });

            var creds = await provider.GetCredentialsAsync();
            Assert.Equal("ASIAASSUMED00001", creds.AccessKeyId);
            Assert.Equal("assumed-secret", creds.SecretAccessKey);
            Assert.Equal("assumed-token", creds.SessionToken);
            Assert.Contains("/us-east-2/sts/aws4_request", capturedAuth!, StringComparison.Ordinal);
            Assert.Contains("Action=AssumeRole", capturedBody!, StringComparison.Ordinal);
            Assert.Contains("ExternalId=ext-123", capturedBody!, StringComparison.Ordinal);
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task WebIdentityContainerAndImdsV2AndCredentialProcessGuard()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-chain-").FullName;
        try
        {
            string jwtPath = Path.Combine(home, "oidc.jwt");
            await File.WriteAllTextAsync(jwtPath, "eyJhbGciOiJSUzI1NiJ9.payload.sig");

            using var webHandler = new StubHandler(req =>
            {
                string body = req.Content!.ReadAsStringAsync().GetAwaiter().GetResult();
                Assert.Contains("Action=AssumeRoleWithWebIdentity", body, StringComparison.Ordinal);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("""
                        <AssumeRoleWithWebIdentityResponse>
                          <AssumeRoleWithWebIdentityResult>
                            <Credentials>
                              <AccessKeyId>ASIAWEBID0000001</AccessKeyId>
                              <SecretAccessKey>webid-secret</SecretAccessKey>
                              <SessionToken>webid-token</SessionToken>
                              <Expiration>2026-12-19T14:00:00Z</Expiration>
                            </Credentials>
                          </AssumeRoleWithWebIdentityResult>
                        </AssumeRoleWithWebIdentityResponse>
                        """, Encoding.UTF8, "text/xml")
                };
            });
            using var webHttp = new HttpClient(webHandler);
            var webEnv = new Dictionary<string, string?>
            {
                ["AWS_WEB_IDENTITY_TOKEN_FILE"] = jwtPath,
                ["AWS_ROLE_ARN"] = "arn:aws:iam::600211469453:role/WebRole",
                ["AWS_REGION"] = "us-east-2"
            };
            using (var webProvider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => webEnv.GetValueOrDefault(k),
                HttpClient = webHttp,
                AllowImds = false
            }))
            {
                var creds = await webProvider.GetCredentialsAsync();
                Assert.Equal("ASIAWEBID0000001", creds.AccessKeyId);
            }

            // ECS container endpoint on loopback + authorization header
            using var ecsHandler = new StubHandler(req =>
            {
                Assert.Equal("Bearer ecs-secret-auth", req.Headers.GetValues("Authorization").Single());
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("""
                        {"AccessKeyId":"ASIAECS000000001","SecretAccessKey":"ecs-secret","Token":"ecs-tok","Expiration":"2026-12-19T14:00:00Z"}
                        """, Encoding.UTF8, "application/json")
                };
            });
            using var ecsHttp = new HttpClient(ecsHandler);
            var ecsEnv = new Dictionary<string, string?>
            {
                ["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = "http://127.0.0.1:8080/creds",
                ["AWS_CONTAINER_AUTHORIZATION_TOKEN"] = "Bearer ecs-secret-auth"
            };
            using (var ecsProvider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => ecsEnv.GetValueOrDefault(k),
                HttpClient = ecsHttp,
                AllowImds = false
            }))
            {
                var creds = await ecsProvider.GetCredentialsAsync();
                Assert.Equal("ASIAECS000000001", creds.AccessKeyId);
                Assert.Equal("ecs-tok", creds.SessionToken);
            }

            // IMDSv2 flow
            using var imdsHandler = new StubHandler(req =>
            {
                if (req.Method == HttpMethod.Put && req.RequestUri!.AbsolutePath == "/latest/api/token")
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("imds-tok-1") };
                Assert.Equal("imds-tok-1", req.Headers.GetValues("X-aws-ec2-metadata-token").Single());
                if (req.RequestUri!.AbsolutePath == "/latest/meta-data/iam/security-credentials/")
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("ec2-role-a\n") };
                Assert.Equal("/latest/meta-data/iam/security-credentials/ec2-role-a", req.RequestUri.AbsolutePath);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("""
                        {"AccessKeyId":"ASIAIMDS00000001","SecretAccessKey":"imds-secret","Token":"imds-sess","Expiration":"2026-12-19T14:00:00Z"}
                        """, Encoding.UTF8, "application/json")
                };
            });
            using var imdsHttp = new HttpClient(imdsHandler);
            using (var imdsProvider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = _ => null,
                HttpClient = imdsHttp,
                ImdsEndpointOverride = new Uri("http://127.0.0.1:16925/"),
                AllowImds = true
            }))
            {
                var creds = await imdsProvider.GetCredentialsAsync();
                Assert.Equal("ASIAIMDS00000001", creds.AccessKeyId);
                Assert.Equal("imds-sess", creds.SessionToken);
            }

            // credential_process fails closed without explicit host opt-in
            WriteAwsFile(home, "config", "[profile proc]\ncredential_process = /bin/echo {}\n");
            var procEnv = new Dictionary<string, string?> { ["AWS_PROFILE"] = "proc" };
            using var procProvider = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => procEnv.GetValueOrDefault(k),
                AllowImds = false
            });
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await procProvider.GetCredentialsAsync());
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task SecurityHardeningRejectsContainerSsrfRegionInjectionBadExpiryAndNonAwsAmbientFallback()
    {
        string home = Directory.CreateTempSubdirectory("qengine-aws-sec-").FullName;
        try
        {
            int httpCalls = 0;
            using var failIfCalledHandler = new StubHandler(_ =>
            {
                httpCalls++;
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("{}") };
            });
            using var failIfCalledHttp = new HttpClient(failIfCalledHandler);

            // 1. AWS_CONTAINER_CREDENTIALS_RELATIVE_URI SSRF must be rejected before any HTTP call
            foreach (string badRel in new[] { "https://attacker.example/creds", "/http://attacker.example/creds", "//attacker.example/creds", "v2/credentials" })
            {
                var env = new Dictionary<string, string?>
                {
                    ["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"] = badRel,
                    ["AWS_CONTAINER_AUTHORIZATION_TOKEN"] = "secret-ecs-token"
                };
                using var p = new AwsDefaultCredentialProvider(new()
                {
                    HomeDirectory = home,
                    GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                    HttpClient = failIfCalledHttp,
                    AllowImds = false
                });
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }

            // 2. AWS_CONTAINER_CREDENTIALS_FULL_URI with non-HTTP(S) scheme or userinfo rejected
            foreach (string badFull in new[] { "file://localhost/etc/passwd", "http://user:pass@169.254.170.2/creds", "http://example.com/creds" })
            {
                var env = new Dictionary<string, string?> { ["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = badFull };
                using var p = new AwsDefaultCredentialProvider(new()
                {
                    HomeDirectory = home,
                    GetEnvironmentVariable = k => env.GetValueOrDefault(k),
                    HttpClient = failIfCalledHttp,
                    AllowImds = false
                });
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }

            // 3. Unvalidated sso_region / region authority injection rejected before any HTTP call
            WriteAwsFile(home, "config", """
                [profile bad_sso]
                sso_account_id = 123456789012
                sso_role_name = Admin
                sso_region = x@attacker.example#
                sso_start_url = https://example.awsapps.com/start
                """);
            var badSsoEnv = new Dictionary<string, string?> { ["AWS_PROFILE"] = "bad_sso" };
            using (var p = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => badSsoEnv.GetValueOrDefault(k),
                HttpClient = failIfCalledHttp,
                AllowImds = false
            }))
            {
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }

            string jwtFile = Path.Combine(home, "jwt.txt");
            File.WriteAllText(jwtFile, "eyJ.header.sig");
            var badRegionEnv = new Dictionary<string, string?>
            {
                ["AWS_WEB_IDENTITY_TOKEN_FILE"] = jwtFile,
                ["AWS_ROLE_ARN"] = "arn:aws:iam::123456789012:role/app",
                ["AWS_REGION"] = "x@attacker.example#"
            };
            using (var p = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => badRegionEnv.GetValueOrDefault(k),
                HttpClient = failIfCalledHttp,
                AllowImds = false
            }))
            {
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }
            Assert.Equal(0, httpCalls);

            // 4. IcebergS3Signer rejects invalid region
            using var dummyReq = new HttpRequestMessage(HttpMethod.Get, "https://s3.us-east-1.amazonaws.com/bucket/key");
            Assert.Throws<ArgumentException>(() =>
                IcebergS3Signer.Sign(dummyReq, "us-east-1/evil", new IcebergS3Credentials("AKIAEXAMPLE", "secret"), DateTimeOffset.UtcNow));

            // 5. Canonical AWS endpoint check excludes MinIO, R2, LAN IPs, loopback, plain HTTP
            Assert.True(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://s3.us-east-2.amazonaws.com/")));
            Assert.True(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://s3tables.cn-north-1.amazonaws.com.cn/")));
            Assert.True(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://custom.api.aws/")));
            Assert.False(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://minio.corp:9000/")));
            Assert.False(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://r2.cloudflarestorage.com/")));
            Assert.False(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://192.168.1.50/")));
            Assert.False(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("http://s3.us-east-2.amazonaws.com/")));
            Assert.False(IcebergRemoteReadFactory.IsCanonicalAwsEndpoint(new Uri("https://127.0.0.1/")));

            // 6. Malformed Expiration fails closed instead of caching forever
            using var badExpHandler = new StubHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("""{"AccessKeyId":"ASIA1","SecretAccessKey":"sec","Token":"tok","Expiration":"not-a-date"}""",
                    Encoding.UTF8, "application/json")
            });
            using var badExpHttp = new HttpClient(badExpHandler);
            var ecsEnv = new Dictionary<string, string?> { ["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = "http://127.0.0.1:9999/creds" };
            using (var p = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => ecsEnv.GetValueOrDefault(k),
                HttpClient = badExpHttp,
                AllowImds = false
            }))
            {
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }

            // 7. Cache invalidates when AWS_CONFIG_FILE changes even under the same AWS_PROFILE
            string cfg1 = Path.Combine(home, "cfg1");
            string cfg2 = Path.Combine(home, "cfg2");
            File.WriteAllText(cfg1, "[default]\naws_access_key_id = AKIACONFIGONE00001\naws_secret_access_key = sec1\n");
            File.WriteAllText(cfg2, "[default]\naws_access_key_id = AKIACONFIGTWO00002\naws_secret_access_key = sec2\n");
            var switchEnv = new Dictionary<string, string?> { ["AWS_CONFIG_FILE"] = cfg1 };
            using (var p = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => switchEnv.GetValueOrDefault(k),
                AllowImds = false
            }))
            {
                Assert.Equal("AKIACONFIGONE00001", (await p.GetCredentialsAsync()).AccessKeyId);
                switchEnv["AWS_CONFIG_FILE"] = cfg2;
                Assert.Equal("AKIACONFIGTWO00002", (await p.GetCredentialsAsync()).AccessKeyId);
            }

            // 8. AWS_EC2_METADATA_DISABLED=true applies even to credential_source = Ec2InstanceMetadata
            WriteAwsFile(home, "config", """
                [profile imds_role]
                role_arn = arn:aws:iam::123456789012:role/r
                credential_source = Ec2InstanceMetadata
                """);
            var imdsDisabledEnv = new Dictionary<string, string?>
            {
                ["AWS_PROFILE"] = "imds_role",
                ["AWS_EC2_METADATA_DISABLED"] = "true"
            };
            using (var p = new AwsDefaultCredentialProvider(new()
            {
                HomeDirectory = home,
                GetEnvironmentVariable = k => imdsDisabledEnv.GetValueOrDefault(k),
                HttpClient = failIfCalledHttp,
                AllowImds = true
            }))
            {
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await p.GetCredentialsAsync());
            }
            Assert.Equal(0, httpCalls);
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    private static void WriteAwsFile(string home, string relativePath, string content)
    {
        string full = Path.Combine(home, ".aws", relativePath);
        Directory.CreateDirectory(Path.GetDirectoryName(full)!);
        File.WriteAllText(full, content, Encoding.UTF8);
    }

    private sealed class MutableClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset now = start;
        public void Advance(TimeSpan delta) => now += delta;
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(respond(request));
    }
}
