# Proxy mode: a replica as the source

A proxy sender with `spec.proxy.sourceInstance: replica` stops one replica of a `PostgresCluster` of Crunchy PGO and copies its volumes, while the primary continues to run.
This page will give the procedure, the two approvals and what such a copy does not contain.
For the fields, see [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).
