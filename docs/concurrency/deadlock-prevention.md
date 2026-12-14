# Deadlock prevention policies

DieselDB can handle write conflicts either by **detection** (the legacy SSI victim
policy) or by **prevention** (abort before a cycle can form). The choice is made
with `lock.prevention.policy` in `config.properties`:

```properties
lock.prevention.policy = detection   # wait_die | wound_wait | no_wait | detection
```

A system property wins over the file and can be changed per process:

```bash
java -Dlock.prevention.policy=no_wait ...
```

Unknown or misspelled values fall back to `detection`, so a typo never disables
deadlock handling. The default is `detection`, which keeps the behaviour of
earlier releases byte-for-byte.

## Policies

Lower transaction IDs are **older** (IDs come from `TxStatusTracker`).

| Policy | Rule | Engine behaviour |
|---|---|---|
| `detection` | No prevention policy; existing SSI detection | Conflict throws `SerializationFailureException`; committing writer is the victim |
| `wait_die` | Older requester waits, younger requester dies | A younger requester on a conflicting row gets `TransactionAbortedException`; older requester keeps the detection path |
| `wound_wait` | Older requester wounds younger holder, younger requester waits | A younger holder is rolled back (marked `ABORTED`) so the older requester proceeds; a younger requester keeps the detection path |
| `no_wait` | Abort on the first conflicting holder | Immediate `TransactionAbortedException`, no waiter registered; the single WARN after >50% conflicts is emitted by `NoWaitPolicy` |

The SQL engine's row locks are short-lived JDK locks and it has no blocking
wait-for graph, so a `WAIT` decision means "keep the detection-based victim
policy" rather than parking the requester. The standalone
`diesel.concurrency.LockManager` does implement real waiters; use
`LockManager.fromConfig()` to get one configured from this switch. Aborted
clients can retry with `diesel.concurrency.TransactionRetry`.

## When to use which

| Workload | Recommended | Why |
|---|---|---|
| General OLTP, unknown mix | `detection` | No speculative aborts; existing serializable guarantees |
| Read-mostly, <1% conflicting writes | `no_wait` | Lowest conflict latency, no blocked requester; retries are rare |
| Mixed contention (~25%), long transactions | `wait_die` | Younger transactions abort; older, long-running work makes progress |
| Mixed contention, young transactions hold hot rows | `wound_wait` | Older work preempts younger holders instead of waiting |
| High contention (>50%) with no client retry | `detection` | Prevention would abort most transactions; retry storms are worse than detection |

Measure your own mix: `benchmarks/lock_policy_comparison.md` (mirrored in
`docs/benchmarks/lock-policy-comparison.md`) records latency, abort rate and
throughput for low, medium and high contention.
