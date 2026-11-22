# 0056: Say why a pipe's run failed

Date: 2026-11-22

## Status

Accepted. The owner asked on 2026-11-22 that failed runs keep the real error.

## Context

A client's published pipe failed every hour because its API answered HTTP
500. The run's failure was dlt's own text: a first line naming the step and
the load package, then the wrapped exceptions, ending with "500 Server Error
... for url". A tool that shows one line, as Dipper did, showed only the
first, and a person reading Dagster had to find the last. Neither saw what
the API said, because dlt's exception doesn't hold the response
([0049](0049-run-a-clients-own-pipes-from-its-repository.md),
[0050](0050-load-a-clients-published-pipes-on-a-schedule.md)).

The first question about a failed load is whose fault it is: the API, the
sign-in, the pipe's settings, or the warehouse. The answer is in the step,
the resource, and the HTTP status and response.

## Decision

A check and a load of a client's pipe report a failure as facts, not as dlt's
text alone (`client_pipes.failure`).

- **The message is one line that opens with the cause:** the step and
  resource, then for a refused request its method, address, HTTP status and
  the start of the response, such as "The extract step failed on resource
  pets. GET https://… answered HTTP 500 Internal Server Error. The response
  said: …". For anything else it is the innermost exception's type and text.
- **The same facts are the failure's metadata,** which Dagster's API returns
  with the step's failure: `step`, `resource`, `status`, `url`, `response`
  and `error`, dlt's whole text. Each is left out when unknown. The names are
  in `contract.json` under `client_pipes`.
- **The response is cut at 500 characters** and the address at 300. It is
  what the API sent to explain an error, not rows.
- **Every secret value is replaced** in the message and in each entry, as
  before, including a key an API echoes in its answer or that sits in the
  address.
- A pipe file that breaks a rule, or is missing, fails as before with the
  rule's own message and no metadata.

## Consequences

- A person reading Dagster, and a tool reading its API, both see why a pipe
  failed without opening the run's container output.
- An error response reaches whoever can read Dagster's API. An API that
  answers an error with personal data would show it there, cut at 500
  characters.
- Toolkit sources raise their own errors and are unchanged; several already
  name the HTTP status.
