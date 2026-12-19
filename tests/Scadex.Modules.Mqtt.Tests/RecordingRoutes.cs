using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Scadex.Sdk.AspNetCore.Modules;

namespace Scadex.Modules.Mqtt.Tests;

/// <summary>
/// An <see cref="IModuleEndpointRouteBuilder"/> that remembers what was mapped, so a module's routes can be listed and called without
/// a gateway. (The gateway's own collector also checks the patterns and applies the policy; its tests live in the gateway's repository.)
/// </summary>
internal sealed class RecordingRoutes : IModuleEndpointRouteBuilder
{
    public sealed record Route(string Method, string Pattern);

    private readonly List<Route> _routes = [];
    private readonly Dictionary<Route, Delegate> _handlers = [];

    public IReadOnlyList<Route> Routes => _routes;

    public bool Has(string method, string pattern) => _routes.Contains(new Route(method, pattern));

    public IModuleEndpointConventionBuilder MapGet(string pattern, Delegate handler) => Add("GET", pattern, handler);
    public IModuleEndpointConventionBuilder MapPost(string pattern, Delegate handler) => Add("POST", pattern, handler);
    public IModuleEndpointConventionBuilder MapPut(string pattern, Delegate handler) => Add("PUT", pattern, handler);
    public IModuleEndpointConventionBuilder MapPatch(string pattern, Delegate handler) => Add("PATCH", pattern, handler);
    public IModuleEndpointConventionBuilder MapDelete(string pattern, Delegate handler) => Add("DELETE", pattern, handler);

    private Convention Add(string method, string pattern, Delegate handler)
    {
        var route = new Route(method, pattern);
        _routes.Add(route);
        _handlers[route] = handler;
        return new Convention();
    }

    /// <summary>
    /// Calls a mapped handler the way the gateway would, minus the policy: a parameter named like a route value gets that value, a
    /// cancellation token gets none, and any other parameter is read from <paramref name="body"/> as JSON.
    /// </summary>
    public async Task<RouteResponse> CallAsync(string method, string pattern, object? body = null, params (string Name, string Value)[] routeValues)
    {
        var handler = _handlers[new Route(method, pattern)];
        var arguments = handler.Method.GetParameters().Select(parameter =>
        {
            if (parameter.ParameterType == typeof(CancellationToken)) return (object?)CancellationToken.None;
            if (routeValues.FirstOrDefault(value => value.Name == parameter.Name) is { Name: not null } match) return match.Value;
            return body is null ? null : JsonSerializer.Deserialize(JsonSerializer.Serialize(body), parameter.ParameterType, JsonSerializerOptions.Web);
        }).ToArray();

        var result = handler.DynamicInvoke(arguments);
        if (result is Task task)
        {
            await task;
            result = task.GetType().GetProperty("Result")?.GetValue(task);
        }

        if (result is not IResult executable) return new RouteResponse(200, result is null ? default : JsonSerializer.SerializeToElement(result, JsonSerializerOptions.Web));
        var context = new DefaultHttpContext { RequestServices = new ServiceCollection().AddLogging().BuildServiceProvider() };
        var buffer = new MemoryStream();
        context.Response.Body = buffer;
        await executable.ExecuteAsync(context);
        var text = System.Text.Encoding.UTF8.GetString(buffer.ToArray());
        return new RouteResponse(context.Response.StatusCode, text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone());
    }

    private sealed class Convention : IModuleEndpointConventionBuilder
    {
        public IModuleEndpointConventionBuilder WithName(string name) => this;
        public IModuleEndpointConventionBuilder WithSummary(string summary) => this;
        public IModuleEndpointConventionBuilder WithDescription(string description) => this;
        public IModuleEndpointConventionBuilder Produces(int statusCode, string? contentType = null) => this;
        public IModuleEndpointConventionBuilder WritesTagValues() => this;
        public IModuleEndpointConventionBuilder Public(PublicRoute limits) => this;
    }
}

/// <summary>What a handler answered: the status code and the JSON body, if it had one.</summary>
internal sealed record RouteResponse(int Status, JsonElement Body);
