using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;

namespace NymBroker.Endpoint.Http;

public static class NymBrokerBuilderHttpExtensions
{
    extension(NymBrokerBuilder builder)
    {
        /// <summary>
        /// Registers a send-only HTTP endpoint and a named <c>HttpClient</c> (<c>"NymBroker.Http." + name</c>) for it with
        /// <c>IHttpClientFactory</c>, with <see cref="HttpSettings.Timeout"/> as its timeout. Use
        /// <paramref name="configureClient"/> to add your own handlers, e.g. authentication or a proxy.
        /// </summary>
        public NymBrokerBuilder AddHttpEndPoint(string name, HttpSettings settings, Action<IHttpClientBuilder>? configureClient = null)
        {
            var snapshot = settings.Snapshot();
            snapshot.Validate(name);   // fail at registration, not at first resolve
            var clientName = HttpClientName(name);
            var client = builder.Services.AddHttpClient(clientName, c => c.Timeout = snapshot.Timeout)
                // The handler never follows redirects: it would re-send a POST redirected with 301/302 as a GET without its body.
                // HttpEndPoint follows them itself, keeping the method and body, when MaxRedirects > 0.
                .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler { AllowAutoRedirect = false });
            configureClient?.Invoke(client);

            builder.Services.AddKeyedSingleton<IEndPoint>(name, (sp, _) =>
            {
                var factory = sp.GetRequiredService<IHttpClientFactory>();
                return new HttpEndPoint(name, snapshot, () => factory.CreateClient(clientName),
                    sp.GetRequiredService<ILogger<HttpEndPoint>>(), TimeProvider.System);
            });
            builder.RegisterEndpoint(name);
            return builder;
        }

        /// <summary>
        /// Processes any <c>"Type": "Http"</c> endpoints from a previously loaded configuration file.
        /// Call after <c>LoadConfiguration()</c> or <c>ApplyConfiguration()</c>.
        /// </summary>
        public NymBrokerBuilder WithHttp()
            => builder.AddConfiguredEndPoints(HttpEndPointType.Http,
                ep => builder.AddHttpEndPoint(ep.Name, ep.GetSettings(HttpJsonContext.Default.HttpSettings)));
    }

    internal static string HttpClientName(string endpointName) => $"NymBroker.Http.{endpointName}";
}
