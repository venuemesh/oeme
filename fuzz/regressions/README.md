# Fuzz regressions

Inputs a fuzz target once failed on, kept so that ctest replays them in every configuration
(`fuzz/CMakeLists.txt` passes each file here to its target's driver).

- One folder a target, named as the target without `_fuzz`: `snapshot_read/` for
  `snapshot_read_fuzz`, `gateway_session/` for `gateway_session_fuzz`.
- Only findings: an input that made the target abort, minimised (`-minimize_crash=1`) and named
  for what it found, e.g. `stop-released-twice`. Not a campaign's corpus, which stays in
  `fuzz/corpus/`, out of the repository.
- Kept in the same change as the fix.

Kept so far:

- `snapshot_read/users-adjustments-written-in-hash-order`: a users table whose adjustments, read
  back, were written in another order.
- `gateway_session/move-numbered-zero`: a command numbered 0, which the gateway answers with a
  numbered refusal that the target once failed to count as an answer.
