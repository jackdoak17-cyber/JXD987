-- A candidate's first small batch temporarily becomes the performance view's
-- target workload. Never pin it against a larger established baseline until
-- the view has observed that same workload and 20 comparable runs.
create or replace function leaderboard_shadow_v1.rebaseline_importer_only_v3(
  p_disk_available_bytes bigint,
  p_disk_observed_at timestamptz
)
returns void
language plpgsql
set search_path = ''
as $function$
declare
  state leaderboard_shadow_v1.pipeline_state%rowtype;
  performance record;
begin
  select * into strict state from leaderboard_shadow_v1.pipeline_state
  where singleton for update;
  if state.worker_enabled or state.backfill_enabled or not state.resource_paused then
    raise exception 'source rebaseline requires paused, disabled processing'
      using errcode='55000';
  end if;
  select * into strict performance
  from operations.pipeline_stats_reconciliation_performance_v1;
  if p_disk_available_bytes < state.min_disk_available_bytes
     or p_disk_observed_at is null
     or p_disk_observed_at > clock_timestamp()+interval '30 seconds'
     or p_disk_observed_at < clock_timestamp()-interval '5 minutes'
     or performance.latest_status is distinct from 'success'
     or performance.latest_release_id is distinct from performance.release_id
     or performance.latest_release_id is not distinct from state.source_ingestion_release_id
     or performance.latest_observed_at is null
     or performance.latest_observed_at > clock_timestamp()+interval '30 seconds'
     or performance.latest_observed_at < clock_timestamp()-interval '15 minutes'
     or performance.latest_work_units is null
     or performance.latest_work_units < greatest(1,ceil(performance.work_units*0.5)::integer)
     or performance.latest_work_units > performance.work_units
     or performance.sample_count < 20
     or nullif(btrim(performance.release_id),'') is null
     or performance.work_units is null or performance.work_units <= 0
     or performance.work_units is distinct from state.source_ingestion_work_units
     or performance.observed_at is null
     or performance.observed_at > clock_timestamp()+interval '30 seconds'
     or performance.observed_at < clock_timestamp()-interval '15 minutes'
     or performance.total_p95_ms is null or performance.total_p95_ms <= 0
     or performance.execution_p95_ms is null or performance.execution_p95_ms <= 0
     or performance.queue_wait_p95_ms is null
     or performance.provider_p95_ms is null
     or performance.processing_p95_ms is null or performance.processing_p95_ms <= 0 then
    raise exception 'new importer baseline lacks a fresh comparable sample'
      using errcode='55000';
  end if;
  update leaderboard_shadow_v1.pipeline_state
  set disk_available_bytes=p_disk_available_bytes,
      disk_observed_at=p_disk_observed_at,
      source_ingestion_baseline_p95_ms=performance.total_p95_ms,
      source_ingestion_current_p95_ms=performance.total_p95_ms,
      source_ingestion_baseline_execution_p95_ms=performance.execution_p95_ms,
      source_ingestion_current_execution_p95_ms=performance.execution_p95_ms,
      source_ingestion_current_queue_wait_p95_ms=performance.queue_wait_p95_ms,
      source_ingestion_current_provider_p95_ms=performance.provider_p95_ms,
      source_ingestion_baseline_processing_p95_ms=performance.processing_p95_ms,
      source_ingestion_current_processing_p95_ms=performance.processing_p95_ms,
      source_ingestion_sample_count=performance.sample_count,
      source_ingestion_work_units=performance.work_units,
      source_ingestion_release_id=performance.release_id,
      source_ingestion_idle=false,
      source_ingestion_observed_at=performance.observed_at,
      updated_at=clock_timestamp()
  where singleton;
end;
$function$;
