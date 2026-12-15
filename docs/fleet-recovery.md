# Comparing verifier outcomes across a fleet

Each participating Order Up instance needs its own developer ID and Litestream replica of `runs.sqlite3` in the local or S3 store watched by `order-up-fleet`. Keep that store and the working snapshots restricted to trusted operators. Replication copies database pages. The analytics projection omits event summaries, stage names, tool arguments and transcripts.

Check `fleet_digest` for replica health and lag before comparing models. A missing instance, an older schema without verifier events, or a repository outside the caller’s grants contributes no observations. A stale replica may still contribute its last published snapshot. The optional developer directory supplies team metadata and does not enroll a replica.

Call `company_usage` with `{"window":"7d","repository":"org/project"}` or request `GET /api/v1/fleet/analytics?window=7d&repo=org/project`. Omit the repository for all authorized projects. Filter by developer with `developer` in MCP or `dev` in HTTP. Optional exact `provider` and `model` filters narrow the model and recovery rows after matching attempts. Other sections keep their original scope.

## Reading the recovery rows

Each row covers one coding provider and model with verifier events inside the window. Missing session metadata appears as `unknown`. The same run can involve multiple models, so summing rows can count the same run twice.

- `first_attempts` counts distinct runs with attempt-one evidence. `first_attempt_successes` counts those with a fresh pass whose current run is still on attempt one, uncancelled and at PR open, merged or done. In-flight work can change this ratio.
- `retries` counts distinct later attempts. Stage failure and pass counts are individual observations. Replays count separately.
- Repeated failures of the same phase and stage within a run form one episode until a fresh pass. The passing model earns one recovery. A still-failing stage counts once against the last failing model. An episode crossing the window boundary may be incomplete.
- `median_seconds_to_green` measures elapsed time from first failure to fresh pass. `timed_recoveries` excludes reversed timestamps. Missing duration data yields a null median.

Use these counts to investigate changes in workload and model behavior. They do not control verification, release or merge decisions.
