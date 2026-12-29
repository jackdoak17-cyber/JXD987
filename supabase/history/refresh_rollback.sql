-- Revert consumers first. Keep private observations for recovery.
drop function operations.history_refresh_status();
drop view operations.history_rotation;
alter table operations.history_refresh rename to history_refresh_before_rollback;
alter table operations.history_season_probe rename to history_season_probe_before_rollback;
alter table operations.history_rotation_runs rename to history_rotation_runs_before_rollback;
