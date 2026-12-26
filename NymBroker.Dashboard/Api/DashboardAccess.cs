using System.Net;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace NymBroker.Dashboard.Api;

/// <summary>
/// Runs before every dashboard request: without an authorization policy (or
/// <see cref="NymBrokerDashboardOptions.AllowAnonymousRemoteAccess"/>) it refuses everyone outside Development, and remote
/// callers in Development. Adds the security headers.
/// </summary>
internal static class DashboardAccess
{
    /// <summary>
    /// Everything comes from the dashboard's own origin, so the policy can forbid all else: no inline script or style,
    /// no framing, no form posts.
    /// </summary>
    internal const string ContentSecurityPolicy =
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; " +
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

    private static int _warnedAboutMissingPolicy;

    public static async ValueTask<object?> FilterAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        var options = http.RequestServices.GetRequiredService<NymBrokerDashboardOptions>();
        if (!IsAllowed(http, options))
            return Results.Text("The NymBroker dashboard has no authorization policy. Without one it answers only in the Development " +
                "environment, and only local requests, sent to localhost or a loopback address and not through a proxy. " +
                "Add .RequireAuthorization(...) to MapNymBrokerDashboard.", statusCode: StatusCodes.Status403Forbidden);

        AddSecurityHeaders(http.Response);
        return await next(context);
    }

    /// <summary>
    /// Outside Development a policy is required, also for local callers: <see cref="IsLocal"/> can't recognize every proxy
    /// on this machine, and production is where there is one.
    /// </summary>
    internal static bool IsAllowed(HttpContext http, NymBrokerDashboardOptions options)
    {
        if (HasAuthorizationPolicy(http) || options.AllowAnonymousRemoteAccess) return true;
        WarnOnce(http);
        return http.RequestServices.GetRequiredService<IHostEnvironment>().IsDevelopment()
            && IsLocal(http.Request, http.Connection.RemoteIpAddress);
    }

    private static bool HasAuthorizationPolicy(HttpContext http)
        => http.GetEndpoint()?.Metadata.GetMetadata<IAuthorizeData>() is not null;

    /// <summary>
    /// A loopback caller, or none (an in-process test server), that asked for a local host name and didn't come through a
    /// proxy. A proxy on this machine that adds no header and rewrites <c>Host</c> to a local name can't be told from a
    /// local caller: only an authorization policy helps there.
    /// </summary>
    internal static bool IsLocal(HttpRequest request, IPAddress? remote)
        => (remote is null || IsLoopback(remote)) && IsLocalHost(request.Host.Host) && !CameThroughProxy(request);

    /// <summary>
    /// Any other name may be one that an attacker's DNS server points at 127.0.0.1 (DNS rebinding), so that a page in the
    /// browser of someone on this machine can read the dashboard. Names under <c>.localhost</c> are reserved (RFC 6761), so
    /// nobody can register one; the .NET templates use them.
    /// </summary>
    private static bool IsLocalHost(string host)
        => host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
            || host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)
            || (IPAddress.TryParse(host, out var address) && IsLoopback(address));

    /// <summary>Browsers and current tools don't send HTTP/1.0, but nginx 1.28 and older do by default, without any header that shows a proxy.</summary>
    private static bool CameThroughProxy(HttpRequest request)
    {
        if (HttpProtocol.IsHttp10(request.Protocol)) return true;
        foreach (var name in request.Headers.Keys)
        {
            if (name.StartsWith("X-Forwarded-", StringComparison.OrdinalIgnoreCase)
                || name.Equals("Forwarded", StringComparison.OrdinalIgnoreCase)
                || name.Equals("X-Real-IP", StringComparison.OrdinalIgnoreCase)
                || name.Equals("Via", StringComparison.OrdinalIgnoreCase))
                return true;
        }
        return false;
    }

    private static bool IsLoopback(IPAddress address)
        => IPAddress.IsLoopback(address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address);

    private static void WarnOnce(HttpContext http)
    {
        if (Interlocked.Exchange(ref _warnedAboutMissingPolicy, 1) == 1) return;
        http.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(DashboardAccess).FullName!)
            .LogWarning("The NymBroker dashboard has no authorization policy, so it answers only in the Development environment, and only " +
                "requests from this machine. Add .RequireAuthorization(...) to MapNymBrokerDashboard to open it to others.");
    }

    private static void AddSecurityHeaders(HttpResponse response)
    {
        var headers = response.Headers;
        headers.ContentSecurityPolicy = ContentSecurityPolicy;
        headers.XContentTypeOptions = "nosniff";
        headers.XFrameOptions = "DENY";
        headers["Referrer-Policy"] = "no-referrer";
        headers["Cross-Origin-Opener-Policy"] = "same-origin";
    }
}
