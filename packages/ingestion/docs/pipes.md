# A client's own pipes

A client may keep pipes of its own for tools the toolkit doesn't cover
([ADR 0049](../../../docs/adrs/0049-run-a-clients-own-pipes-from-its-repository.md)).
Each is dlt's REST API settings in `pipes/<name>.yaml` in the client
repository, with the hosts it may reach; its key is in `<name>.json` in the
settings folder. The client owns the pipe: this repository never holds it.

```yaml
hosts: [api.example.com]
client:
  base_url: https://api.example.com/v1/
  auth: {type: bearer, token: {setting: api_token}}
  paginator: {type: json_link, next_url_path: next}
resource_defaults: {primary_key: id}
resources:
  - name: tickets
    endpoint: {path: tickets, data_selector: data}
```

- **Secrets by name only.** The sign-in (`bearer`, `api_key` or `http_basic`)
  names each secret as `{setting: <name>}` from the settings file; a written
  secret, a sign-in header, or a setting anywhere else is refused.
- **Hosts.** `base_url` uses HTTPS and one of `hosts`, no other value may hold
  an address, and every request, redirect or next page to another host or
  over plain HTTP is refused before it is sent. With encrypted settings the
  exact set of hosts must also match the approval inside the key, including
  when checking an earlier commit. [Confirm existing pipe hosts](../../../docs/encrypted-source-settings.md#confirm-custom-pipe-hosts)
  on the first migration. A host change requires a new key approval.
- **Checking a draft.** With `ANALYTICS_CLIENT_REPO` set, the startable job
  `source_check` takes a commit or branch (`ref`) and the pipe's `name`, and
  loads at most 1,000 rows per resource within 10 minutes into
  `check_<name>`, replacing an earlier check. Its run metadata holds the
  commit, hosts and each table's rows, columns and types and up to 5 sample
  rows. The report masks pipe credentials in sample values and errors,
  including the encoded username and password sent together for HTTP Basic.
  Samples may still hold personal data. Protect access to both the report
  and the warehouse. Masking a preview does not change the source data
  loaded into the scratch or raw dataset.
  The startable job `source_check_drop` takes the pipe's `name` and drops
  `check_<name>` and everything in it, refusing while a `source_check` of that
  name is queued or running
  ([ADR 0061](../../../docs/adrs/0061-delete-data-through-named-jobs.md)).
  Run again, it finds nothing and says so.
- **Deleting a pipe's data.** Once a pipe is off, removed from `client.yaml`
  and from the repository, `source_drop` with the pipe's name deletes
  `raw_<name>`, `check_<name>`, its state and its assets' materializations.
  The repository's history is how it knows the name; the client's own models
  of the pipe are dropped with `dbt_model_drop`.
- **Python where the settings fall short.** A resource may name a function
  in `pipes/<name>.py` instead of an endpoint
  ([ADR 0051](../../../docs/adrs/0051-run-a-pipes-python-in-a-process-of-its-own.md)):

  ```yaml
  python: {settings: [client_secret]}
  resources:
    - name: tickets
      python: tickets
      primary_key: id
      write_disposition: merge
      incremental: {cursor_path: updated_at, initial_value: "2024-01-01"}
  ```

  ```python
  def tickets(http, since=None):
      secret = http.setting("client_secret")
      token = http.post("token", json={"secret": secret}).json()["token"]
      page = http.get(
          "tickets", params={"since": since}, headers={"Authorization": "Bearer " + token}
      )
      yield page.json()["data"]
  ```

  The function is a plain generator that yields rows as dicts or lists of
  dicts; `since` is the cursor's last value. It runs in a process of its own
  with an empty environment and never in Dagster's. It holds no key: `http`
  asks the toolkit for each request, which sends it through the same
  host-bound session with the pipe's sign-in, fills in `http.setting(<name>)`
  for the settings `python.settings` lists, and replaces the pipe's secrets
  in every response, binary ones too. `http.get` and `http.post` take
  `params`, `headers`, `json`, `data` and `binary=True`, and return
  `status`, `ok`, `headers`, `text`, `content` and `json()`. A refused
  request raises `HttpError`. The
  code may import only the modules `contract.json` lists under
  `client_pipes.python.imports` (`code_rules.ALLOWED_IMPORTS`), and code that
  reads Python's internals is refused before it runs. One function may run
  for 10 minutes and make 5,000 requests.
- **Loading a published pipe.** A pipe is published once its file is in the
  client repository's latest commit. Listing it under `pipes` in
  `client.yaml` gives it the startable job `pipe_<name>_load`, and with
  `schedule.refresh` the schedule `pipe_<name>_refresh_schedule`, stopped at
  first, at `hourly`, `daily` or `weekly`
  ([ADR 0050](../../../docs/adrs/0050-load-a-clients-published-pipes-on-a-schedule.md)).
  Each run reads the file again from the latest commit, never a draft's
  branch, and loads every resource into `raw_<name>` under the same rules as a
  check, keeping its dlt state so incremental cursors resume. Its run
  metadata holds the commit, dataset, hosts, tables and row count. A pipe
  that is missing or breaks a rule fails only its own run. Listing a pipe
  needs `ANALYTICS_CLIENT_REPO`; without it definitions stop loading. A
  pipe's name may not be a toolkit source's or connector's, such as
  `shopify`, or start like a connection's, such as `bigquery_goodday`, and a
  check refuses such a name too. Pipes publish no coverage.
- **Why a pipe's run failed.** A failed check or load says the step and
  resource, and for a refused request its method, address, HTTP status and
  the start of the response, in the failure's message and as its metadata
  (`step`, `resource`, `status`, `url`, `response`, `error`), with every
  secret replaced before shortening the text, including JSON strings and
  URL or form encodings
  ([ADR 0056](../../../docs/adrs/0056-say-why-a-pipes-run-failed.md)).
