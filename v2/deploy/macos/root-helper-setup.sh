#!/bin/sh
LC_ALL=C
export LC_ALL
# root-helper-setup.sh: the one-time setup of the root helper of a lakehouse install on macOS (local-install spec
# section 7, owner decision O19). Run it with sudo, through `lakehouse deploy <host> --root-setup` on the workstation,
# which checks this script against its own git before it runs it as root. Its one argument is the release's
# deploy/macos folder. It installs the helper (checked against the digest below), writes the sudoers file that lets
# the calling account run the helper without a password, without SETENV and without kept variables, and makes the
# folder of the helper's run folders. It never edits /etc/sudoers. Run again, it replaces both files.

PATH=/usr/bin:/bin:/usr/sbin:/sbin
export PATH
umask 077
set -f

helper_sha256=211a94e80543f8f7dd8496732d8bf8f6a42077b37f04e40ae776a3a48e5a337d
helper=/Library/PrivilegedHelperTools/lakehouse-launchd
sudoers=/etc/sudoers.d/lakehouse-launchd
base=/private/var/db/lakehouse-launchd
account_chars='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-'
work=

fail() {
  printf 'root-helper-setup: %s\n' "$1" >&2
  exit 1
}

cleanup() {
  if [ -n "$work" ]; then
    /bin/rm -rf "$work"
  fi
}

trap 'cleanup' EXIT
trap 'cleanup; exit 129' HUP
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

if [ "$(/usr/bin/id -u)" != 0 ]; then
  fail "run it as root, with sudo"
fi
user=${SUDO_USER-}
case $user in
  ''|root|-*|*[!$account_chars]*) fail "run it with sudo from the account that runs the install, not as root" ;;
esac
release=${1-}
if [ -z "$release" ] || [ ! -f "$release/lakehouse-launchd" ]; then
  fail "name the release's deploy/macos folder, which holds lakehouse-launchd"
fi

if ! /usr/bin/grep -Eq '^[#@]includedir[[:space:]]+(/private)?/etc/sudoers\.d[[:space:]]*$' /etc/sudoers; then
  fail "/etc/sudoers has no #includedir /private/etc/sudoers.d line: add it with visudo, then run the setup again"
fi

if [ -L "$base" ]; then
  fail "$base is a symlink: remove it, then run the setup again"
fi
if [ ! -d "$base" ]; then
  /bin/mkdir -m 0700 "$base" || fail "cannot make $base"
fi
/usr/sbin/chown root:wheel "$base" || fail "cannot give $base to root:wheel"
/bin/chmod 0700 "$base" || fail "cannot set the mode of $base"
if [ "$(/usr/bin/stat -f '%u:%g:%Lp' "$base")" != "0:0:700" ]; then
  fail "$base is not root:wheel 0700"
fi

work=$(/usr/bin/mktemp -d /private/tmp/lakehouse-helper-setup.XXXXXX) || fail "cannot make a folder in /private/tmp"
/bin/cat "$release/lakehouse-launchd" >"$work/lakehouse-launchd" || fail "cannot copy the helper"
if ! printf '%s  %s\n' "$helper_sha256" "$work/lakehouse-launchd" | /usr/bin/shasum -a 256 -c - >/dev/null 2>&1; then
  fail "the helper in $release is not the one of this setup script: deploy one commit for both, then run it again"
fi
if [ ! -d /Library/PrivilegedHelperTools ]; then
  /usr/bin/install -d -m 0755 -o root -g wheel /Library/PrivilegedHelperTools || fail "cannot make the helper folder"
fi
/usr/bin/install -S -m 0755 -o root -g wheel "$work/lakehouse-launchd" "$helper" || fail "cannot install $helper"

{
  printf '%s ALL=(root) NOPASSWD: NOSETENV: %s\n' "$user" "$helper"
  printf 'Defaults!%s !env_keep\n' "$helper"
} >"$work/sudoers" || fail "cannot write the sudoers file"
/usr/sbin/visudo -cf "$work/sudoers" >/dev/null || fail "visudo refuses the new sudoers file"
/usr/bin/install -S -m 0440 -o root -g wheel "$work/sudoers" "$sudoers" || fail "cannot install $sudoers"
if ! /usr/sbin/visudo -c >/dev/null; then
  /bin/rm -f "$sudoers"
  fail "visudo -c refuses the sudoers files with $sudoers, so it is removed again"
fi

printf '{"setup": "ok", "helper": "%s", "sudoers": "%s", "account": "%s"}\n' "$helper" "$sudoers" "$user"
