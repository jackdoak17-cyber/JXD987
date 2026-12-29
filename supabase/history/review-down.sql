do $rollback$
declare r record;
begin
  if (select count(*) from operations.history_rollback_definitions)<>2
     or exists(select from operations.history_rollback_definitions where installed is distinct from pg_get_functiondef(proc)) then
    raise exception 'review rollback target changed';
  end if;
  for r in select * from operations.history_rollback_definitions loop
    execute r.original;
  end loop;
  drop function operations.audit_historical_player_facts_next_v2();
  drop function operations.player_history_key(bigint);
  drop table operations.player_history_review, operations.history_rollback_definitions;
end $rollback$;
