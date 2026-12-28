# Changes in 0.5.0

* `taskKeyHash` lets a task reuse the identifier of its input. The default
  hashes the complete key as before. List keys now use the ordered child
  identifiers, so a stored list may be computed again on upgrade.
* `handleReservationReply` replaces `acceptReservation` and handles both
  successful reservations and refusals.

# Changes in 0.4.0

* Each completed task has a required `taskWait` field in `TaskRecord` and its JSON.
  It records when enqueueing began, when a node took the task, and the first
  refusal for each of `Cpus`, `Memory` and `LocalStorage`. Initial assignments
  have zero wait. A refusal does not measure lost CPU time.
  Older task records lack this field. Read them with the earlier version.
  The separate statistics files used for scheduling are unchanged.
* The fit check passed to `takeTask` runs in the caller's monad under the
  queue lock. Wrap a pure predicate with `pure` after applying it.
* Concurrent local failures can no longer interrupt the forwarding of
  the first error to the parent process.
