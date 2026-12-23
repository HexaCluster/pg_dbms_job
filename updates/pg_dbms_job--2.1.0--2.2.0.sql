-- A user must only see his own jobs in the view.
-- The tables are read with the privileges of the owner of the view, so their
-- policies are not applied to the caller and the filter must be done here.
CREATE OR REPLACE VIEW dbms_job.all_jobs WITH (security_barrier) AS
    SELECT * FROM dbms_job.all_scheduled_jobs
     WHERE log_user = current_user OR NOT row_security_active('dbms_job.all_scheduled_jobs')
    UNION
    SELECT job, log_user, NULL priv_user, schema_user, NULL last_date, NULL last_sec,
           NULL this_date, NULL this_sec, create_date next_date, NULL next_sec, NULL total_time,
	   'f' broken, NULL "interval", NULL failures, what, NULL nls_env, NULL misc_env,
	   0 instance FROM dbms_job.all_async_jobs
     WHERE log_user = current_user OR NOT row_security_active('dbms_job.all_async_jobs');

-- Report the roles having privileges on the pg_dbms_job tables that are not
-- necessary to submit jobs, and the triggers that are not part of the extension.
-- The privileges are not revoked here: a REVOKE executed in an extension script
-- records the resulting privileges as the initial ones and pg_dump would no
-- more dump the GRANTs of the users.
DO $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END AS grantee,
               string_agg(DISTINCT a.privilege_type, ', ') AS privs
          FROM pg_catalog.pg_class c
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace,
               LATERAL aclexplode(c.relacl) a
         WHERE n.nspname = 'dbms_job'
           AND c.relkind IN ('r', 'v')
           AND a.grantee <> c.relowner
           AND a.privilege_type IN ('TRIGGER', 'TRUNCATE', 'REFERENCES')
         GROUP BY 1
    LOOP
        RAISE WARNING 'role % has unnecessary privileges on the pg_dbms_job tables: %', r.grantee, r.privs
            USING HINT = format('REVOKE TRIGGER, TRUNCATE, REFERENCES ON ALL TABLES IN SCHEMA dbms_job FROM %s CASCADE;', r.grantee);
    END LOOP;

    FOR r IN
        SELECT t.tgname, t.tgrelid::regclass AS tbl, t.tgfoid::regprocedure AS func
          FROM pg_catalog.pg_trigger t
          JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'dbms_job'
           AND NOT t.tgisinternal
           AND t.tgname NOT IN ('dbms_job_scheduled_notify_trg', 'dbms_job_async_notify_trg')
    LOOP
        RAISE WARNING 'trigger % on table % calling % is not part of pg_dbms_job, verify that it is legitimate', r.tgname, r.tbl, r.func;
    END LOOP;
END;
$$;
