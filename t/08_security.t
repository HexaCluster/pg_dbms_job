use FindBin;
require "$FindBin::Bin/worker_count.pl";
use Test::Simple tests => 30;

# Test that the code provided by the users is always executed with the
# identity of the job owner

my $user = 'regress_dbms_job_user';
my $history = 'dbms_job.all_scheduler_job_run_details';

# Execute queries as the test superuser and return the output
sub query
{
	my $sql = shift;
	open(my $fh, '-|', 'psql', '-X', '-q', '-At', '-v', 'ON_ERROR_STOP=1', '-d', 'regress_dbms_job', '-c', $sql) or die "cannot start psql: $!";
	my $ret = join('', <$fh>);
	close($fh);
	chomp($ret);
	return $ret;
}

# Submit a job as the test user and return its id
sub submit
{
	my $args = shift;
	return query("SET ROLE $user; SELECT dbms_job.submit($args)");
}

# Wait for the end of a job and return its status and error code
sub wait_job
{
	my $job = shift;
	for (1 .. 30)
	{
		my $ret = query("SELECT status || '|' || coalesce(trim(error), '') FROM $history WHERE job_name = '$job'");
		return $ret if ($ret ne '');
		sleep(1);
	}
	return 'timeout';
}

my $success = 'Query returning no data success|';

ok( worker_count() eq "1", "Background worker pg_dbms_job is running");
query("TRUNCATE $history, dbms_job.all_scheduled_jobs, dbms_job.all_async_jobs");
ok( $? == 0, "truncate history and job tables");
`psql -X -v ON_ERROR_STOP=1 -d regress_dbms_job -f test/sql/security.sql > /dev/null 2>&1`;
ok( $? == 0, "Create test objects");

# The job is executed as its owner
my $job = submit(q{'INSERT INTO public.sec_log (src) VALUES (''job'');'});
ok( wait_job($job) eq $success, "Job $job executed");
ok( query("SELECT usr FROM public.sec_log WHERE src='job'") eq $user, "Job executed as $user");

# The identity can not be changed by the job
foreach my $cmd ('RESET ROLE', 'SET ROLE NONE', 'RESET SESSION AUTHORIZATION')
{
	$job = submit("'$cmd; INSERT INTO public.sec_log (src) VALUES (''switch'');'");
	my $ret = wait_job($job);
	ok( $ret eq 'The query failed|42501', "$cmd refused in a job: $ret");
}
ok( query("SELECT count(*) FROM public.sec_log WHERE src='switch'") eq '0', "Nothing executed after a change of role");

# Deferred triggers are executed as the job owner
$job = submit(q{'INSERT INTO public.sec_deferred VALUES (1);'});
ok( wait_job($job) eq $success, "Job $job with deferred trigger executed");
ok( query("SELECT usr FROM public.sec_log WHERE src='deferred'") eq $user, "Deferred trigger executed as $user");

# The interval is evaluated as the job owner
query("TRUNCATE public.sec_log");
$job = submit(q{'NULL;', now() + '2 seconds'::interval, 'public.sec_interval()'});
ok( wait_job($job) eq $success, "Scheduled job $job executed");
ok( query("SELECT count(*) || '|' || count(*) FILTER (WHERE usr='$user') FROM public.sec_log WHERE src='interval'") eq '1|1', "Interval evaluated once, as $user");
ok( query("SELECT next_date > now() + '50 minutes'::interval AND this_date IS NULL FROM dbms_job.all_scheduled_jobs WHERE job=$job") eq 't', "next_date is updated");

# An interval that can not be evaluated breaks the job but not the scheduler
my $pid = query("SELECT pid FROM pg_stat_activity WHERE application_name='pg_dbms_job:main'");
$job = query("SET ROLE $user; INSERT INTO dbms_job.all_scheduled_jobs (what, next_date, interval) VALUES ('NULL;', now(), '1/0') RETURNING job");
$ret = wait_job($job);
ok( $ret eq 'The query failed|22012' , "Invalid interval reported: $ret");
ok( query("SELECT broken AND this_date IS NULL FROM dbms_job.all_scheduled_jobs WHERE job=$job") eq 't', "Job marked as broken");
sleep(6);
ok( $pid ne '' && $pid eq query("SELECT pid FROM pg_stat_activity WHERE application_name='pg_dbms_job:main'"), "Scheduler not restarted");

# search_path is a list of schemas and nothing else
query(qq{CREATE SCHEMA "Sec Schema" AUTHORIZATION $user});
$job = query(qq{SET ROLE $user; SET search_path TO "Sec Schema", public; SELECT dbms_job.submit('INSERT INTO sec_log (src) VALUES (''path'');')});
ok( wait_job($job) eq $success, "Job $job with several schemas executed");
ok( query("SELECT path FROM public.sec_log WHERE src='path'") eq '"Sec Schema", public', "search_path of the submission is used");
$job = query(qq{SET ROLE $user; INSERT INTO dbms_job.all_async_jobs (what, schema_user) VALUES ('INSERT INTO public.sec_log (src) VALUES (''badpath'');', 'public; SELECT 1') RETURNING job});
$ret = wait_job($job);
ok( $ret eq 'The query failed|22023', "Invalid search_path refused: $ret");

# Settings changed by a job have no effect on the queries of the scheduler
$job = submit(q{'SET search_path TO public; SET default_transaction_read_only TO on;'});
ok( wait_job($job) eq $success, "Job $job changing settings is recorded");
ok( query("SELECT count(*) FROM dbms_job.all_async_jobs") eq '0', "The queue is empty");

# Ordinary triggers are not fired by the scheduler
ok( query("SELECT count(*) FROM public.sec_log WHERE src='history'") eq '0', "Trigger on history table not fired by the scheduler");

# Privileges recommended by the documentation
ok( query("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace, unnest(ARRAY['TRIGGER','TRUNCATE','REFERENCES']) p WHERE nspname='dbms_job' AND relkind='r' AND has_table_privilege('$user', c.oid, p)") eq '0', "No unnecessary privileges on the tables");

# View all_jobs only shows the jobs of the current user
my $other = 'regress_dbms_job_user2';
query("CREATE ROLE $other; GRANT USAGE ON SCHEMA dbms_job TO $other; GRANT SELECT ON ALL TABLES IN SCHEMA dbms_job TO $other; TRUNCATE dbms_job.all_scheduled_jobs");
$job = submit(q{'NULL;', now() + '1 day'::interval});
ok( query("SET ROLE $user; SELECT job FROM dbms_job.all_jobs") eq $job, "Owner of job $job can see it in all_jobs");
ok( query("SET ROLE $other; SELECT count(*) FROM dbms_job.all_jobs") eq '0', "Other user can not see it in all_jobs");
ok( query("SELECT job FROM dbms_job.all_jobs") eq $job, "Superuser can see it in all_jobs");
# same check with a job in the asynchronous queue, not committed to not be executed
my $async = "BEGIN; SET LOCAL ROLE $user; DO \$\$ BEGIN PERFORM dbms_job.submit('NULL;'); END \$\$; SET LOCAL ROLE";
ok( query("$async $other; SELECT count(*) FROM dbms_job.all_jobs") eq '0', "Other user can not see asynchronous jobs in all_jobs");
ok( query("$async $user; SELECT count(*) FROM dbms_job.all_jobs") eq '2', "Owner can see asynchronous jobs in all_jobs");
ok( query("SELECT 'security_barrier=true' = ANY(reloptions) FROM pg_class WHERE oid='dbms_job.all_jobs'::regclass") eq 't', "all_jobs is a security barrier view");
query("DROP OWNED BY $other; DROP ROLE $other");

query(qq{DROP TRIGGER sec_history_trg ON $history; DROP SCHEMA "Sec Schema"; DROP TABLE public.sec_log, public.sec_deferred; DROP FUNCTION public.sec_interval(), public.sec_trigger(); TRUNCATE dbms_job.all_scheduled_jobs, $history});
