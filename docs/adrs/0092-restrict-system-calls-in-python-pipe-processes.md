# 0092: Restrict system calls in Python pipe processes

Date: 2026-12-13

## Status

Accepted. Extends [0051](0051-run-a-pipes-python-in-a-process-of-its-own.md)
and [0091](0091-encrypt-source-settings-for-ingestion.md).

## Context

The ingestion worker needs to read source credentials. A client pipe's
Python only needs rows and the HTTP service the worker provides. Its
separate interpreter has the same Linux user as the worker. An empty
working directory and a reduced set of builtins cannot enforce that
distinction. Some container runtimes also deny new network namespaces.

## Decision

Install a Linux [seccomp filter](https://docs.kernel.org/userspace-api/seccomp_filter.html)
in the interpreter before the worker sends it client code. The worker
passes the fixed list of standard library imports at startup. The child
loads those modules, sets resource limits and uses the image's
[libseccomp](https://man7.org/linux/man-pages/man3/seccomp_load.3.html)
to install an allowlist for computation, time, randomness, exit and I/O
on inherited descriptors. New files, processes and sockets are outside
the list. Keep the parent in charge of authentication, host checks,
request limits and redaction. Refuse the run if the child cannot install
the filter. Never retry the program in the worker.

This keeps the existing process protocol and avoids giving the
ingestion worker control of a container daemon.

## Consequences

Check the standard library and syscall needs when upgrading Python or
adding an allowed import. The operating system only sees the permitted
system calls. A pipe cannot depend on opening additional files, including
lazily loaded library files. Rehearse Python resources in the release
image on the target kernel.

The filter reduces the child's authority. It does not isolate the worker
from its own code, remove the need to review requests to approved hosts,
protect against kernel failures or replace separate worker containers
and dedicated credentials. The worker remains trusted with the key.
