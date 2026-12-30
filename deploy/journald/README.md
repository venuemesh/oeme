# The audit log off the host

A node's lifecycle log goes to journald under the unit (deploy/node). It holds every admin request
as an `admin` line with its action, its fields, its result and its operator, beside every start,
promotion, halt and stop. On the node's host anyone with root can edit it. Two things make it
evidence: a copy on a collector that the node's operators cannot write to, and a seal on both
journals that shows any later change.

| File | Host | Installed as |
|---|---|---|
| [journald-audit.conf](journald-audit.conf) | each node's host, and the collector | `/etc/systemd/journald.conf.d/oeme-audit.conf` |
| [journal-upload.conf](journal-upload.conf) | each node's host | `/etc/systemd/journal-upload.conf.d/oeme.conf` |
| [journal-remote.conf](journal-remote.conf) | the collector | `/etc/systemd/journal-remote.conf.d/oeme.conf` |

`systemd-journal-upload` and `systemd-journal-remote` are Debian's `systemd-journal-remote`
package. The transport is HTTPS with a certificate at each end, from an authority of the venue's
own. The collector is run by other people than the nodes.

## Sealing keys

Forward Secure Sealing signs the journal at each interval with a key that is replaced by the next
and then forgotten. Whoever takes the host later holds only the current key, and cannot re-sign
what was sealed before. Make the key once on each host whose journal is sealed (each node's host
and the collector), as root:

    journalctl --setup-keys --interval=15min

This writes the sealing key into `/var/log/journal/<machine-id>/fss` and prints the **verification
key**, a string like `xxxxxx-xxxxxx-xxxxxx-xxxxxx/yyyyyyy-zzzzzz`, with a QR code.

- **Keep the verification key off the host**, in the venue's secret store or on paper in a safe,
  labelled with the host's machine id (`cat /etc/machine-id`) and the date. It is the only thing
  that can tell a sealed journal from an altered one, and it cannot be made again for the entries
  already sealed. A verification key on the host it verifies proves nothing.
- Restart journald (`systemctl restart systemd-journald`). The first sealed file begins then; what
  was written before the key is not sealed.
- **A new key** (a rebuilt host, a key thought exposed) is the same command with `--force`. Entries
  sealed under the old key are verified with the old verification key: keep both, each with the
  dates it covers.
- The interval (15 minutes here) bounds what an intruder can alter undetected: the entries since
  the last seal. Shorter is safer and writes more seals.

## Verifying

On the collector, for each host's file, or on a node's host:

    journalctl --verify --verify-key=VERIFICATION_KEY --file=/var/log/journal/remote/remote-HOST.journal
    journalctl --verify --verify-key=VERIFICATION_KEY            # this host's own journal

`PASS` for each file, with the time range each seal covers, means nothing in that range changed
after it was sealed. A `FAIL` names the file and the offset: keep that file aside as it is, compare
it with the other copy (the node's host against the collector), and treat the host as compromised
until it is explained. The entries after the last seal are not covered yet: verify again after the
next interval. Verify on a schedule (a daily timer that alerts on anything but PASS), and before a
journal is used as evidence.

## Reading the audit lines

    journalctl -u oeme-node -o cat | grep '"event":"admin"'          # on a node's host
    journalctl --file=/var/log/journal/remote/remote-HOST.journal -u oeme-node -o cat

The `OemeAdminMoneyAction` alert (deploy/observability) fires on every admin request that
moved money; when it fires, the request's `admin` line here names its operator, gives the
request's own fields and says its result.
