-- A fetch can fail with no HTTP response at all (a timeout, a refused connection). Those
-- checks belong in the history too: the stale rule treats them as "no information", and
-- a run of them is worth seeing. So the status becomes optional, and `error` says what
-- happened instead.
alter table harvest.raw_fetch alter column http_status drop not null;
alter table harvest.raw_fetch add column error text;  -- e.g. "ReadTimeout"; null when there was a response
