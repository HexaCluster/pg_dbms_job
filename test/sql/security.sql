-- Objects used to verify the identity used to execute the code of the jobs
SET ROLE regress_dbms_job_user;
CREATE TABLE public.sec_log (id serial, src text, usr name DEFAULT current_user, path text DEFAULT current_setting('search_path'));

-- Function used as job interval
CREATE FUNCTION public.sec_interval() RETURNS timestamptz LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO public.sec_log (src) VALUES ('interval');
	RETURN clock_timestamp() + '1 hour'::interval;
END; $$;

-- Function used by triggers
CREATE FUNCTION public.sec_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO public.sec_log (src) VALUES (TG_ARGV[0]);
	RETURN NULL;
END; $$;
CREATE TABLE public.sec_deferred (id int);
CREATE CONSTRAINT TRIGGER sec_deferred_trg AFTER INSERT ON public.sec_deferred
	DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.sec_trigger('deferred');
RESET ROLE;

-- Ordinary trigger on a table modified by the scheduler
CREATE TRIGGER sec_history_trg AFTER INSERT ON dbms_job.all_scheduler_job_run_details
	FOR EACH ROW EXECUTE FUNCTION public.sec_trigger('history');
