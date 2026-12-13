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
- **First load after switching JSON readers.** A cursor can hold hashes of
  the rows at its last value. The JSON spelling of a number can change
  those hashes. The first load checks the saved cursor before appending.
  New pipes and existing ones with the same text, integer or boolean primary
  key can continue. For an older incremental append without a stable key,
  follow [the cursor upgrade steps](#upgrade-an-incremental-pipe).
- **Why a pipe's run failed.** A failed check or load says the step and
  resource, and for a refused request its method, address, HTTP status and
  the start of the response, in the failure's message and as its metadata
  (`step`, `resource`, `status`, `url`, `response`, `error`), with every
  secret replaced before shortening the text, including JSON strings and
  URL or form encodings
  ([ADR 0056](../../../docs/adrs/0056-say-why-a-pipes-run-failed.md)).

## Upgrade an incremental pipe

Before changing images, pause scheduled loads for the affected pipe. Keep
a protected backup of the warehouse and the pipe's state together. Rehearse
on an isolated copy, including a repeated page at the last cursor value.

Keep the pipe definition and key types unchanged during that rehearsal.
Compare the exact `primary_key` with the last published definition that
loaded successfully. A stored schema identifies key columns but cannot
show whether `id` was written as `[id]` or how a composite key was
ordered. Either change can repeat a row, even on the old image.

If you cannot verify the original key, need to change it, or used entire
rows or floating-point keys, choose a stable identifier that is unique
for each record, including across pages. Set both
`primary_key` and `write_disposition: merge` on the resource. For example,
use `primary_key: id` when the API's ID uniquely identifies a ticket. Adding
a key while still appending can repeat records already loaded.

The first load refuses a missing key, a different set of key columns or an
unsupported key type on a legacy append with saved hashes. If
there is no reliable key, keep that pipe paused and plan a verified rebuild
from its history. Do not discard the cursor or switch to replace to clear
the error. A draft check uses fresh state and cannot verify the old cursor.

Verify row counts, uniqueness and the next cursor on the copy, including
a late record at the boundary. After the upgrade repeat the checks before
resuming the schedule. To roll back, restore the matching state and data
together with the old image.

## Check Python pipe isolation

Use the pinned Linux ingestion image for both checks and loads. Before
upgrading, run a representative Python pipe check in an isolated copy on
the target host. The child preloads the allowed modules and installs a
[system call filter](../../../docs/adrs/0092-restrict-system-calls-in-python-pipe-processes.md)
before it accepts code. Direct file reads, new processes and direct
network connections are unavailable. Use the pipe's `http` argument for
requests. Test custom file formats and encodings with the release image.

If a worker reports that Python pipe isolation is unavailable, keep the
pipe paused. Check that the image includes `libseccomp.so.2` and that the
Linux host and container policy permit loading a more restrictive filter.
Keep the container's existing security policy enabled. A declarative
resource without Python needs no child process.
