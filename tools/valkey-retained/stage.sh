#!/bin/bash
# Public exact inputs are staged before running the isolated fixture.
# 在运行隔离测试前预备确切的公开输入。
set -euo pipefail
umask 077
[[ $# == 1 && "$1" == /* && ! -e "$1" ]]
root=$1
script=$(cd -- "$(dirname -- "$0")" && pwd)
mkdir -- "$root"
cd -- "$root"
export GIT_TERMINAL_PROMPT=0 GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
export GOTOOLCHAIN=local GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GONOSUMDB=none GONOPROXY=none GOPRIVATE= GOINSECURE= GOENV=off GOWORK=off
export GOMODCACHE="$root/modcache" GOCACHE="$root/buildcache" GOMAXPROCS=2 GOFLAGS=-p=1
base=3909308e6d5241e4cd9ccdc3c6165b838b84a2b1f0b1945e4929a700c2f0bc04
parent=v0.40.2-0.20261118051642-506170c77b9a
head=77cf8f9fe645f4431af42244f96d404590744167
pkg=github.com/centrifugal/centrifuge
fetch() {
  curl --disable --fail --silent --show-error --location --max-redirs 2 --proto '=https' --proto-redir '=https' \
    --connect-timeout 10 --max-time 75 --max-filesize "$3" --output "$2" "$1"
}
check() { printf '%s  %s\n' "$1" "$2" | sha256sum --check --status; }
fetch https://go.dev/dl/go1.27.5.linux-amd64.tar.gz go.tgz 70771336
[[ $(wc -c <go.tgz) == 70771336 ]]
check 174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 go.tgz
tar -xzf go.tgz
go="$root/go/bin/go"
[[ $("$go" version) == 'go version go1.27.5 linux/amd64' ]]
fetch https://download.valkey.io/releases/valkey-9.2.2-jammy-x86_64.tar.gz valkey.tgz 46869099
[[ $(wc -c <valkey.tgz) == 46869099 ]]
check b6c293fe97ca05fc189258ae5ebe8ff3efddfb68d4060305b2be024884ec7c73 valkey.tgz
tar -xOzf valkey.tgz valkey-9.2.2-jammy-x86_64/bin/valkey-server >valkey-server
check c05ac34e85d0c580a3b15d15f32f89544d8aa08a51efd757b3c3bccc63c5ab7e valkey-server
chmod 700 valkey-server
git init --quiet --object-format=sha256 source
timeout 90s git -C source -c credential.helper= -c core.hooksPath=/dev/null fetch --quiet --depth=1 --no-tags https://github.com/lqepoch/nexvox.git "$base"
[[ $(git -C source rev-parse FETCH_HEAD) == "$base" ]]
git -C source -c core.hooksPath=/dev/null checkout --quiet --detach FETCH_HEAD
check 2204aa0e61759c5d7ce4a915360317cf38183319eb98dcc2eff28151727058f1 "$script/retained-fixture.patch"
git -C source apply --unidiff-zero --index --check "$script/retained-fixture.patch"
git -C source apply --unidiff-zero --index "$script/retained-fixture.patch"
[[ $(git -C source write-tree) == 1e5ba1d6f164d74b1fa6480bfb526c62e389abead085dfdcd0a5e71aa2c45c39 ]]

cd source
timeout 120s "$go" mod download
cp go.mod "$root/parent.mod"
cp go.sum "$root/parent.sum"
"$go" mod edit -modfile="$root/parent.mod" -require="$pkg@$parent" -require=github.com/quagmt/udecimal@v1.11.0
cat >>"$root/parent.sum" <<SUMS
$pkg $parent h1:QFJK/0apIPzOxcZNoGeWuU6f20Net/xsdKhzR+LXWkM=
$pkg $parent/go.mod h1:6x/mqYwrlSHhS2fP5cidZt0ovQuMDnWwrhPiwi8Gb0c=
github.com/quagmt/udecimal v1.11.0 h1:WXkJLfCArI1jXg0zgxrdiYHZrX7aTDvPvuDbjnfseGE=
github.com/quagmt/udecimal v1.11.0/go.mod h1:ScmJ/xTGZcEoYiyMMzgDLn79PEJHcMBiJ4NNRT3FirA=
SUMS
timeout 60s "$go" mod download -modfile="$root/parent.mod" "$pkg@$parent" github.com/quagmt/udecimal@v1.11.0
"$go" mod verify
"$go" mod verify -modfile="$root/parent.mod"

# Bridge the exact two-blob official Git delta onto the checked parent module.
# 在已验证的父模块上叠加官方 Git 树的两个确切差异文件。
p="$GOMODCACHE/$pkg@$parent"
git init --quiet --object-format=sha1 "$root/git-sha1"
blob() { git -C "$root/git-sha1" hash-object --no-filters -- "$1"; }
[[ $(blob "$p/redis_pubsub_shared.go") == 230384535738ee30aa5c86508980f72da4308470 ]]
[[ ! -e "$p/broker_redis_sharded_failover_test.go" ]]
d="$root/official-head"
mkdir -- "$d"
cp -R -- "$p/." "$d/"
chmod u+w "$d" "$d/redis_pubsub_shared.go"
fetch "https://raw.githubusercontent.com/centrifugal/centrifuge/$head/redis_pubsub_shared.go" "$d/redis_pubsub_shared.go" 20703
fetch "https://raw.githubusercontent.com/centrifugal/centrifuge/$head/broker_redis_sharded_failover_test.go" "$d/broker_redis_sharded_failover_test.go" 5781
[[ $(wc -c <"$d/redis_pubsub_shared.go") == 20703 ]]
[[ $(wc -c <"$d/broker_redis_sharded_failover_test.go") == 5781 ]]
[[ $(blob "$d/redis_pubsub_shared.go") == 941cff75b18a8ca303c553786e02c5884eb6313a ]]
[[ $(blob "$d/broker_redis_sharded_failover_test.go") == 0c2127b0dc88c397fc3bc8d941dc79371cae20ae ]]
(cd "$d" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum) >"$root/head-tree.sha256"
check 46bee62fc279fb4388d9b5e4acb33c218f3098cc35843caf36bd2c7cbf605d60 "$root/head-tree.sha256"
cp "$root/parent.mod" "$root/head.mod"
cp "$root/parent.sum" "$root/head.sum"
"$go" mod edit -modfile="$root/head.mod" -replace="$pkg=$d"

# From here only local module cache reads; no source or runtime dial.
# 从此处只读本地模块缓存；不连接源码服务或运行时。
# All downloaded modules were already verified against checked sums above.
# 已下载模块均已对照上面的校验和完成验证。
export GOPROXY=off GOSUMDB=off
target=./internal/realtime/centrifuge/valkey
"$go" test -c -mod=readonly -race -o "$root/stock.test" "$target"
"$go" test -c -mod=readonly -race -modfile="$root/parent.mod" -o "$root/parent.test" "$target"
"$go" test -c -mod=readonly -race -modfile="$root/head.mod" -o "$root/head.test" "$target"
linked() { "$go" version -m "$1" | awk '$1 == "dep" && $2 != "github.com/centrifugal/centrifuge"'; }
diff -u <(linked "$root/parent.test") <(linked "$root/head.test")
git diff --exit-code HEAD -- go.mod go.sum
cd "$root"
sha256sum stock.test parent.test head.test valkey-server >executables.sha256
printf 'compile=stock_parent_head_verified\n'
