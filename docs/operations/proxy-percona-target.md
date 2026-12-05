# Proxy mode: a Percona cluster as the target

A proxy receiver with `spec.proxy.platform: percona-pg` stops a `PerconaPGCluster`, empties the volumes of each instance, writes the copy, and starts the cluster again.
This page will give the procedure, the two approvals and the wait reasons of that receiver.
For the fields, see [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).
