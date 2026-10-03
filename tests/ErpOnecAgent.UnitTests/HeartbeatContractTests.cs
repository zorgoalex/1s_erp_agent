using System.Text.Json;
using ErpOnecAgent.Contracts.Erp;
using Xunit;

namespace ErpOnecAgent.UnitTests;

/// <summary>The heartbeat's 1C block is named as in erp-agent-api.openapi.yaml (ERP to-onec/0120).</summary>
public sealed class HeartbeatContractTests
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    [Fact]
    public void The_onec_block_uses_the_contract_field_names()
    {
        var json = JsonSerializer.Serialize(new OnecHeartbeat(true, false, null, null), Web);

        using var document = JsonDocument.Parse(json);
        Assert.True(document.RootElement.GetProperty("odataAvailable").GetBoolean());
        Assert.False(document.RootElement.GetProperty("commandApiAvailable").GetBoolean());
        Assert.False(document.RootElement.TryGetProperty("oDataAvailable", out _));
    }
}
