#!/usr/bin/env bash
#
# Copyright © 2026 James Carman
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Runs Pawl for a long time while things go wrong, and checks that nothing was lost, doubled or
# stuck. Three workers share one database. "steady" is never stopped, so that a leak shows; the
# other two are killed or closed every minute or two, and the database is restarted or killed as well.
#
#   soak/soak.sh here SECONDS [PER_SECOND] [DATABASE_TROUBLE_EVERY] [lgtm]
#   soak/soak.sh HOST SECONDS  ...      copies it all to that host first, and leaves it running there
#
# The database is Postgres, or with SOAK_DB=mysql, MySQL.
#
# With lgtm, metrics and traces go to a Grafana that only that machine can reach, on SOAK_GRAFANA or
# port 3000. It is left running, to look at afterwards: docker rm -f -v pawl-soak-lgtm
#
# In the run's directory: result.txt when it is over, driver.log with a line of numbers every 30
# seconds and every PROBLEM, steady.mem, chaos.log, and the workers' logs.
set -euo pipefail
cd "$(dirname "$0")"

if [ "$1" != run ]; then
  host=$1; shift
  bundle=target/bundle
  rm -rf target; mkdir -p $bundle/lib $bundle/classes
  (cd .. && ./mvnw -q -pl pawl-example -am test-compile dependency:build-classpath \
    -Dmdep.includeScope=test -Dmdep.outputFile="$PWD/soak/target/cp.txt")
  (cd .. && ./mvnw -q -pl pawl-mysql -am test-compile dependency:build-classpath \
    -Dmdep.includeScope=test -Dmdep.outputFile="$PWD/soak/target/mysql.txt")
  tr ':' '\n' < target/mysql.txt | grep 'mysql-connector.*\.jar$' | while read -r jar; do cp "$jar" $bundle/lib/; done
  tr ':' '\n' < target/cp.txt | grep '\.jar$' | while read -r jar; do cp "$jar" $bundle/lib/; done
  cp -R ../pawl-core/target/classes/. ../pawl-jdbc/target/classes/. ../pawl-mysql/target/classes/. \
    ../pawl-postgres/target/classes/. $bundle/classes/
  javac -Xlint:all,-processing,-classfile -d $bundle/classes -cp "$bundle/classes:$bundle/lib/*" src/soak/*.java
  cp soak.sh logback.xml $bundle/
  if [ "$host" = here ]; then exec $bundle/soak.sh run "$@"; fi
  dir=pawl-soak/$(date +%Y%m%d-%H%M%S)
  ssh "$host" mkdir -p "$dir"
  tar -C $bundle -cf - . | ssh "$host" tar -C "$dir" -xf -
  ssh "$host" "cd $dir && setsid nohup SOAK_DB=${SOAK_DB:-postgres} ./soak.sh run $* > soak.log 2>&1 < /dev/null &"
  echo "$host:$dir"
  exit
fi

seconds=$2 rate=${3:-25} trouble=${4:-900} lgtm=${5:-}
java=java
[ -x ~/.local/share/mise/installs/java/liberica-25.0.5.1+5/bin/java ] &&
  export PATH=~/.local/share/mise/installs/java/liberica-25.0.5.1+5/bin:$PATH
port=${SOAK_PORT:-55439} db=pawl-soak-$$
kind=${SOAK_DB:-postgres}
if [ "$kind" = mysql ]
then url="jdbc:mysql://127.0.0.1:$port/soak?allowPublicKeyRetrieval=true&sslMode=DISABLED"
else url=jdbc:postgresql://127.0.0.1:$port/soak
fi
pid() { cat "$1.pid"; }
stop() {
  kill $(cat ./*.pid 2>/dev/null) ${driver:-} 2>/dev/null || true
  docker rm -f -v "$db" > /dev/null 2>&1 || true
}
export LIQUIBASE_ANALYTICS_ENABLED=false
touch chaos.log
trap stop EXIT
note() { echo "$(date -u +%FT%TZ) $*" >> chaos.log; }
if [ "$kind" = mysql ]; then
  # As exact about names as Pawl's own tables are.
  docker run -d --name "$db" -p "127.0.0.1:$port:3306" -e MYSQL_USER=soak -e MYSQL_PASSWORD=soak \
    -e MYSQL_DATABASE=soak -e MYSQL_RANDOM_ROOT_PASSWORD=yes mysql:8.4 \
    --collation-server=utf8mb4_0900_bin > /dev/null
  ready() { docker exec "$db" mysql -h 127.0.0.1 -usoak -psoak soak -e "select 1" > /dev/null 2>&1; }
else
  docker run -d --name "$db" -p "127.0.0.1:$port:5432" -e POSTGRES_USER=soak -e POSTGRES_PASSWORD=soak \
    -e POSTGRES_DB=soak postgres:17-alpine -c max_connections=200 > /dev/null
  ready() { docker exec "$db" pg_isready -q -h localhost -U soak; }
fi
if [ "$lgtm" = lgtm ]; then
  # Not named after this run, so the next one replaces it.
  docker rm -f -v pawl-soak-lgtm > /dev/null 2>&1 || true
  docker run -d --name pawl-soak-lgtm --memory 8g -p "127.0.0.1:${SOAK_GRAFANA:-3000}:3000" \
    -p "127.0.0.1:${SOAK_OTLP_PORT:-4318}:4318" grafana/otel-lgtm:0.44.0 > /dev/null
  export SOAK_OTLP=http://127.0.0.1:${SOAK_OTLP_PORT:-4318}
fi
until ready; do sleep 0.5; done

run() { "$java" -Xmx${heap:-256m} -XX:+HeapDumpOnOutOfMemoryError -Dlogback.configurationFile=logback.xml "${@:2}" >> "$1.log" 2>&1 & }
work() {
  heap=256m run "$1" -cp "classes:lib/*" soak.Worker "$url" "$1" "${2:-1}"
  echo $! > "$1.pid"
}
heap=1g run driver -cp "classes:lib/*" soak.Driver "$url" "$seconds" "$rate"
driver=$!
until grep -q ^ready driver.log; do kill -0 $driver; sleep 0.5; done
work steady; work b; work c

now() { date +%s; }
kills=0 begin=$(now) next_kill=$((begin + 45)) next_db=$((begin + trouble)) next_mem=$((begin + 60)) hard=0
while kill -0 $driver 2>/dev/null; do
  sleep 2
  t=$(now)
  if [ "$t" -ge "$next_mem" ]; then
    next_mem=$((t + 120)); p=$(pid steady)
    jcmd "$p" GC.run > /dev/null 2>&1 || note "steady is gone"
    live=$(jcmd "$p" GC.class_histogram 2>/dev/null | awk 'END{print int($3/1024)}' || true)
    if [ -d /proc/$p ]; then
      os="rss_kb=$(awk '/VmRSS/{print $2}' /proc/$p/status) threads=$(awk '/Threads/{print $2}' /proc/$p/status) fds=$(ls /proc/$p/fd | wc -l)"
    else os="rss_kb=$(ps -o rss= -p "$p" || true)"; fi
    echo "$((t - begin)) live_kb=$live $os" >> steady.mem
  fi
  [ $((t - begin)) -lt "$seconds" ] || continue
  if [ "$t" -ge "$next_kill" ]; then
    next_kill=$((t + 45 + RANDOM % 90))
    who=$([ $((RANDOM % 2)) = 0 ] && echo b || echo c)
    old=$(pid $who) kills=$((kills + 1))
    kill -0 "$old" 2>/dev/null || note "DIED $who, before anybody killed it"
    if [ $((RANDOM % 10)) -lt 7 ]; then
      kill -9 "$old" || true; note "killed $who"
    else
      kill "$old" || true
      for i in $(seq 30); do kill -0 "$old" 2>/dev/null || break; sleep 1; done
      if kill -0 "$old" 2>/dev/null; then note "SLOW $who did not close in 30 s"; kill -9 "$old"
      else note "closed $who in $((i - 1)) s"; fi
    fi
    wait "$old" 2>/dev/null || true
    sleep $((RANDOM % 10)); work $who $((1 + kills % 2))
  fi
  if [ "$t" -ge "$next_db" ]; then
    next_db=$((t + trouble))
    if [ $hard = 1 ]; then docker kill "$db" > /dev/null; sleep $((RANDOM % 5)); docker start "$db" > /dev/null; note "killed $kind"
    else docker restart -t 10 "$db" > /dev/null; note "restarted $kind"; fi
    hard=$((1 - hard))
  fi
done
code=0; wait $driver || code=$?
kill -0 "$(pid steady)" 2>/dev/null || { note "steady died"; code=2; }
bad=$(grep -cE "SLOW|DIED" chaos.log || true)
{ [ $code = 0 ] && [ "$bad" = 0 ] && echo PASS || echo "FAIL code=$code chaos_problems=$bad"
  echo "problems: $(grep -c PROBLEM driver.log || true)"; tail -1 driver.log; tail -1 steady.mem || true; } > result.txt
cat result.txt
