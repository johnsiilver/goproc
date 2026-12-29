# Linux jail configuration

These settings do not infer intent from a field's presence in a configuration
file. Validate them before passing a policy to `goproc.WithJails` if your
application requires network isolation or a separate worker identity.

## Filesystem restrictions and kernel support

Filesystem policies require Landlock ABI 8 or later on cgo-linked binaries.
Pure-Go binaries can also use ABI 6 or 7. There, each thread of a worker is
restricted on its own, into a Landlock domain of its own, so signals are not
scoped: a thread could otherwise not signal a process that another thread
started, such as when `os/exec` stops a command whose Context ended. Signals
are scoped on ABI 8 or later, where one domain restricts every thread.
Restricting pathname Unix sockets requires ABI 9 or later.

## Host requirements are checked by `goproc.New`

goproc detects what the host supports the first time `goproc.New` checks a
policy that is not zero, so that a program that uses no jail does not probe
anything. A seccomp filter of the host, such as systemd's `SystemCallFilter=`
or a container's profile, may end a process that makes a call it denies. So
the calls that jails make in the program's own process are first made in a
process of the program of their own: those of detecting and checking
(`capget`, `getxattr`, `faccessat2`), Landlock and `openat2` for `Filesystem`,
seccomp, `clone3` for `Resources`, `setns`, `ioctl` and
`clone(CLONE_NEWNET)` for `Network`, and `unshare` for egress rules. Like a worker, that process initializes
the program's packages first, within the start timeout of the Runtime
(`WithStartTimeout`). Opening `/dev/net/tun` and mounting for egress rules,
`clone3`, and the network namespace calls are probed the first time
`goproc.New` needs them. Once they do not end the process, the program's own
process, which has the capabilities for them, also starts a process of the
program in a network namespace and brings up its loopback interface, as for a
worker, to find a filter that denies those calls with `EPERM`, as systemd's
`RestrictNamespaces=` does. Probes are tried again until they find
out, as one may time out.

`goproc.New` rejects any policy that the host cannot run for what it checks,
listing everything that is missing. Calls that a process the program starts
makes before exec share the program's memory until then: before Linux 5.16, a
filter that ends that process for one ends the program too. So these are probed
as well, from a process of their own: `setsid` for every jailed worker, and
`setgroups`, `setgid`, `setuid` and `chdir` for an `Identity` (the program then
starts such a process itself too, to find a filter that denies one with
`EPERM`), and `unshare` and `mount` for the `slirp4netns` of egress rules. The
calls that starting any process of the program makes, jailed or not, such as
`clone`, `setpgid`, `prctl` and `execve`, are not probed, as probes are started
with them too: a filter that ends a process for one is not supported. The
other calls that a worker makes to apply its policy, after exec (such as
`capset`, `prctl`, `landlock_restrict_self` and `seccomp`), are not probed. If a
filter of the host denies one, the worker fails to start: calls into it fail
with an error of type `errors.TypeSpawn`, which names a seccomp filter when one
ended the worker.

| Policy setting | Requires |
|---|---|
| Any policy | seccomp filters (`SECCOMP_RET_KILL_PROCESS`), on amd64 or arm64 |
| `Filesystem` | Landlock, as above |
| A worker that runs as root (no `Identity` in a root parent) | `CAP_SETPCAP` |
| `Identity` | `CAP_SETUID` and `CAP_SETGID`, and `CAP_KILL` for another user; its UID and GID mapped in the user namespace of the program, if it runs in one, which must allow `setgroups` (`/proc/self/setgroups` not `deny`), to drop the program's supplementary groups; permission for it to execute the program's file (the directories above it need not be searchable) |
| `Network` | `CAP_SYS_ADMIN` and `CAP_NET_ADMIN` (to bring up the worker's loopback interface), and `CAP_SYS_PTRACE` for an `Identity` of another user or group (to open the worker's network namespace); as root, a non-root `Identity`; `setns`, `ioctl` and `clone(CLONE_NEWNET)`, which a seccomp profile may deny |
| `Network.Egress` with rules | root with `CAP_SYS_ADMIN`, `CAP_NET_ADMIN`, `CAP_SYS_PTRACE` (to open the worker's network namespace across users), and `CAP_SETPCAP` and `CAP_NET_BIND_SERVICE` (for the sandbox of `slirp4netns`); permission to mount, which an AppArmor profile such as Docker's default denies; `/dev/net/tun`; `slirp4netns`, `nsenter` and `nft` in `$PATH`, and `ip` for IPv6 rules. `goproc.New` also sets up a network namespace as for a worker, the first time, which finds a `slirp4netns` too old for its options or whose sandbox lacks directories it needs, a kernel without `nf_tables`, or IPv6 being disabled for IPv6 rules; `unshare` (to probe them, and for the mount namespace of `slirp4netns`), which a seccomp profile may deny |
| `Resources` | `Parent` on cgroup v2, a domain (`cgroup.type`, not part of a threaded subtree), writable, with the needed controllers in `cgroup.subtree_control`, and with `cgroup.kill` (Linux 5.14); writable `cgroup.procs` in the nearest cgroup above both `Parent` and the program's own; `Parent` in the program's cgroup namespace if the hierarchy is mounted with `nsdelegate`; `clone3` with `CLONE_INTO_CGROUP` (Linux 5.7), which a container's seccomp profile may deny |

The path of each `Filesystem` rule is opened once by `goproc.New`, and must
exist then. Workers get the opened files rather than the paths, so a worker
that can write where a path leads cannot redirect the rules of later workers,
for example by replacing a directory with a symlink. A rule stays with what it
opened for the life of the `Runtime`: if a file is replaced, such as by an
atomic rename when a configuration file is updated, workers keep access to the
old file, not the new one. Make rules for the directories that hold files that
are replaced; a rule for a directory covers what is in it.

A rule's path must not contain a symbolic link, in any of its parts:
`goproc.New` fails for one. Whoever can write where a link is, such as a
worker, could otherwise point it elsewhere, such as at `/`, for the next
`Runtime`. Use the path that the link leads to, for example `/usr/lib` rather
than `/lib` on systems where `/lib` is a link.

Capabilities are the effective ones, also for root: root in a container often
lacks `CAP_SYS_ADMIN`. A jailed worker drops all its capabilities, on every
thread, before it accepts work, including ambient ones that a non-root parent
would otherwise pass on. A jailed worker that is root first sets the
securebits that keep the kernel from giving root's capabilities back to it or to
programs it starts (`SECBIT_NOROOT` and friends, locked). A cgo build drops them before
the Go runtime starts, a pure-Go build on all threads at once; either way the
worker checks every thread and refuses work if any capability is left. Tools
are looked up in the `$PATH` of the process the first time `goproc.New`
checks a policy, and those are used from then on.

## What every jailed worker is denied

Besides what its policy says, every jailed worker gets a seccomp filter that
denies, with `EPERM`:

- changing the limits or scheduling of another process or thread, which a
  worker that runs as the parent's user could otherwise do to the parent, such
  as lowering its CPU limit to end it: `prlimit64`, `sched_setaffinity`,
  `sched_setscheduler`, `sched_setparam` and `sched_setattr` only for itself
  (pid 0), and `setpriority` and `ioprio_set` only for its own process;
- `setsid` and `setpgid`, so that what it starts stays in its process group,
  which is how the parent kills all of it. Starting a process with
  `SysProcAttr.Setsid` or `Setpgid` fails in a jailed worker. As a signal to
  its process group, such as coreutils `timeout` sends, would reach the worker
  and all that it runs, `kill` fails with `EPERM` for pid `0` and `-1`, and
  for minus the worker's pid unless the signal is `SIGKILL`, with which a
  worker ends its group when its parent is gone. GNU `timeout`, and uutils
  `timeout` from 0.6, still signal the command that they run; older uutils
  releases only signal their group, so use `timeout --foreground` with them;
- `clone` with `CLONE_PARENT`, which would make what it starts a child of the
  parent, which does not reap it. `clone3`, whose flags seccomp cannot see,
  fails with `ENOSYS`, so that C libraries use `clone`; Go only uses `clone3`
  for `SysProcAttr.UseCgroupFD` and time namespaces, which then fail;
- reaching into another process: `ptrace`, `process_vm_readv`,
  `process_vm_writev` and `pidfd_getfd`;
- the kernel keyrings: `keyctl`, `add_key` and `request_key`. A worker
  inherits the session keyring of the parent, also with an `Identity`, and
  shares the user keyring of its user;
- with `Filesystem` rules, changing the mode, owner, attributes or extended
  attributes of a file by its path (`chmod`, `fchmodat`, `chown`,
  `file_setattr`, `setxattr` and the like), or its times with `utimensat` and a
  path, which Landlock does not check: `os.Chmod`, `os.Chown` and `os.Chtimes`
  fail. `File.Chmod`, `futimens` and the other calls on a descriptor that the
  rules let it open work;
- with `Filesystem` rules or `Network`, `io_uring`, whose operations seccomp
  cannot see.

Other architectures than amd64 and arm64 cannot run jailed workers:
`goproc.New` fails for any policy there.

A jailed worker closes the descriptors it inherited without being given them,
such as ones that a C library of the parent opened without `O_CLOEXEC`, before
it accepts work. Its stdout and stderr are pipes that the parent copies to its
own, so that it cannot change those, such as by making them non-blocking.

## A worker that runs as the parent's user

Without an `Identity`, a jailed worker runs as the user of the parent. The
filter above keeps it from tracing the parent or changing its limits, and with
`Filesystem` rules on Landlock ABI 8 or later, Landlock keeps it from signalling
processes outside its own domain. But the kernel only checks the user for some
things, so give a policy a separate `Identity` when its workers must not be able
to reach the parent:

- Without `Filesystem` rules, or with them on Landlock ABI 6 or 7, it can
  signal, and so kill, the parent and any other process of that user.
- Without `Filesystem` rules, it can read what `/proc` shows of those processes, such as
  `/proc/<pid>/environ`. Unless Yama's `kernel.yama.ptrace_scope` is 1 or
  more, it can also write the memory of the parent through `/proc/<pid>/mem`,
  which the seccomp filter does not stop, as it is a file.
- With `Resources` but without `Filesystem` rules that exclude
  `/sys/fs/cgroup`, it may be able to raise the limits of its own cgroup, if
  that is owned by its user.
- System V IPC (shared memory, semaphores and message queues) is not isolated:
  a worker can use that of its user, which is the parent's user without an
  `Identity`. Workers of every policy that share a user share it too, so use a
  separate user for each policy whose workers must not reach each other's.

## The workers of a policy trust each other

The workers of a policy can call and start each other. What they send each
other, such as which function to run and of what type, is not checked against
the executable beyond what the executable says: a worker that is not running
the code it should can make another worker of its policy that it leased run a
function with the wrong types, and so run code of its choosing there. Workers
of one policy are therefore one trust domain. In particular, with
`WithShared()` a worker can serve calls of the parent and of the other workers
of its policy, and so see their inputs. Use another policy for work that the
workers of a policy must not see.

## Resource limits are per worker

`Resources` limits each worker, in a cgroup of its own. It does not limit the
policy as a whole: every worker, also one that a jailed worker starts with a
nested call or actor, gets a new cgroup with the same limits. To bound all the
workers of a policy together, make `Parent` a cgroup with limits of its own;
the cgroups of the workers are created in it.

Without `Processes`, nothing limits how many processes and threads a worker
starts, so one that starts too many, such as in a loop, can use up the process
IDs of its user or of the host, which the parent then needs to start workers
and threads of its own. Set `Processes`, with the `pids` controller enabled in
`Parent`, to bound them; a Go worker needs a few dozen threads of its own.

## Limits on what a jailed worker can make the parent keep

The parent keeps a registration for each actor, in memory that the limits of a
jail do not cover. So that a jailed worker cannot exhaust it, a jailed process
can have at most 16384 actors registered or starting, all the processes of a
policy together at most 65536, and a policy at most
16384 actors that own others (`WithOwner`), live or ended: one that ended is
kept until the actors it owns end. Each worker
also costs the parent descriptors, memory and a thread, so the workers of a
policy can have workers started, for calls or actors, only while the policy has
fewer than 1024 processes, and all policies together fewer than 4096; a
prewarmed process that a jailed worker takes counts as one started. Past any of these limits, starting an actor or a call
fails with `errors.TypeSpawn`; it can succeed once others end. The limits on
actors count the actors that the original process starts in the policy too, as
the worker registers each that it runs, so workers that fill them make those
fail as well. The other limits do not count calls and actors started by the
original process. Names are limited to 1024 bytes, and so are the names of the
function of an actor and of its message type; longer ones fail with
`errors.TypeBadArgs`.

Data that a worker sends on streams it opened, and that the parent has not
read yet, is held in the parent's memory: up to 256 KiB a stream, for up to
4096 streams a worker, and 16384 for all the workers of a policy together, about
4 GiB, or up to about twice that with pooled buffers. A stream that the parent
relays between two workers is buffered at both of its ends, so relays can make
the parent hold up to twice as much again. More streams are reset.
The workers of a policy share that budget, so one hostile worker can make the
streams of the others in its policy fail, but not those of other policies or of
the original process.

## Workers can outlive a dead parent

Workers stop themselves when the original process dies, as nothing is left to
end them. A hostile jailed worker can keep running instead, with what its
policy allows, and its `Resources` cgroup is then not removed either. To make
sure that every worker ends with the original process, run it in a cgroup that
is ended as a whole, such as a systemd service with the default
`KillMode=control-group`, or a container.

## A parent that is PID 1 needs an init

The parent waits for its workers, not for what they start. What a worker
starts and leaves running when it exits is given to the process that reaps
orphans, which is the parent if it is PID 1, such as the entry point of a
container, or a subreaper. goproc does not reap those, as that would take exits
that the rest of the program waits for, so they stay zombies, which hold
process IDs. Run such a program under an init that reaps them, such as
`tini` or `docker run --init`.

## IP egress: omitted is not deny-all

`jail.Network{}` and `jail.Network{Egress: nil}` both leave IP networking
unchanged. To deny all IP traffic, use a **non-nil empty** allowlist:

```go
jail.Network{Egress: []jail.NetworkRule{}}
```

When decoding JSON into a fresh `jail.Network`, `{}` and `{"Egress":null}`
leave `Egress` nil. `{"Egress":[]}` produces a non-nil empty list and denies all
IP traffic. Preserve the distinction when loading or rewriting configuration;
for example, `omitempty` on an intermediate `Egress` field would omit both
forms on output. IP rules do not cover pathname Unix sockets.

A worker with a `Network` policy has its own loopback interface, which it can
use freely, as for a server it starts and talks to; it only reaches the worker
and what it starts. With egress rules, ICMP errors about an allowed connection,
such as that nothing listens on a UDP port, reach the worker. The worker can
only make Unix, IPv4 and IPv6 sockets: netlink is denied, so what lists or
configures interfaces or routes with it, such as Go's `net.Interfaces`, fails.

## Worker identity: zero inherits the parent

Without an `Identity`, a worker also inherits the parent's environment
variables, as unjailed workers do, so secrets in them are visible to it. With
one, it starts in `/` with only the variables that goproc sets.

`jail.Identity{UID: 0, GID: 0}` is the same as `jail.Identity{}`. Both inherit
the parent's credentials; neither requests root nor triggers validation of an
explicit root identity. If the parent is root, the worker can therefore inherit
root. It has no capabilities (see above), but it still owns, and can read and
write, what root owns wherever its `Filesystem` rules let it. To require a separate non-root identity, reject `Identity.IsZero()` in
your application's configuration validation, and provide either a non-root
account name (such as `jail.Identity{User: "goproc-worker"}`) or nonzero `UID`
and `GID` values. goproc validates the nonzero identity when registering the
policy.
