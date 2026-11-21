# No client repository

The local stack mounts this folder at `/opt/client/repo` when
`CLIENT_REPO_HOST_DIR` is unset. `ANALYTICS_CLIENT_REPO` is then empty, so
dbt jobs read the client project in the transformations image (see
[the client repository](../README.md#the-client-repository-for-dbt-runs)).
