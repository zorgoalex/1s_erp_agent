using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace ErpOnecAgent.Application.Commands;

/// <summary>
/// The extension's <c>error.details</c> of a business refusal, passed to ERP as is (user decision
/// 2026-11-05, agent 1.3.16): the existing <c>ref</c> of a duplicate, the УНФ posting messages, the
/// field in error. Only a JSON object is passed, at most <see cref="MaxBytes"/> UTF-8 bytes; a larger
/// one becomes <c>{"truncated":true}</c>. <c>outcomeUnknown</c> is the agent's own marker and is
/// removed, so it keeps its meaning.
/// </summary>
public static class BusinessErrorDetails
{
    public const int MaxBytes = 16 * 1024;
    private const string OutcomeUnknown = "outcomeUnknown";

    public static JsonObject FromExtension(JsonElement? details)
    {
        if (details is not { ValueKind: JsonValueKind.Object } value) return [];
        var node = JsonNode.Parse(value.GetRawText())!.AsObject();
        node.Remove(OutcomeUnknown);
        return Encoding.UTF8.GetByteCount(node.ToJsonString()) <= MaxBytes ? node : new JsonObject { ["truncated"] = true };
    }
}
