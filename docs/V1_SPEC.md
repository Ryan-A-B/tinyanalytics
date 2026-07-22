# TinyAnalytics V1

The previous aggregate-and-database draft was superseded by the append-only session ingress described in [DESIGN.md](DESIGN.md).

V1 reporting and projection formats will be designed around completed binary session blocks discovered from the date-partitioned directory tree. They are intentionally outside the ingress process and its 32 MiB memory budget.
