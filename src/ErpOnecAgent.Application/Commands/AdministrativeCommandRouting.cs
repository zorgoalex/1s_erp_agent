namespace ErpOnecAgent.Application.Commands;

public static class AdministrativeCommandRouting
{
    public static bool IsAdministrativeCommandType(string? commandType) => commandType is
        "start_full_sync" or
        "reload_entity" or
        "reconcile_keys" or
        "reconcile_totals" or
        "pause_etl" or
        "resume_etl" or
        "collect_diagnostics" or
        "rotate_certificate_hint" or
        "run_connectivity_test" or
        // 1.3.17 (user decision 2026-11-18, ERP to-onec/0192): reset stuck ETL runs remotely.
        "etl_reset";
}
