#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#
# Can be executed with bats (https://github.com/bats-core/bats-core)
# bats local_opts.bats
#

load ozone-functions_test_helper

clear_heap_env() {
  unset OZONE_OPTS OZONE_HEAPSIZE OZONE_HEAPSIZE_MAX OZONE_HEAPSIZE_MIN
  unset HADOOP_HEAPSIZE HADOOP_HEAPSIZE_MAX HADOOP_HEAPSIZE_MIN
  unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS JDK_JAVA_OPTIONS
}

@test "Local heap defaults: applied when subcommand is local and no heap flags are set" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export OZONE_OPTS="-Dfoo=bar"

  ozone_finalize_heap

  [[ "${OZONE_OPTS}" =~ (^|[[:space:]])-Xms64m([[:space:]]|$) ]]
  [[ "${OZONE_OPTS}" =~ (^|[[:space:]])-Xmx512m([[:space:]]|$) ]]
}

@test "Local heap defaults: not applied to non-local subcommands" {
  clear_heap_env
  export OZONE_SUBCMD=fs
  export OZONE_OPTS="-Dfoo=bar"

  ozone_finalize_heap

  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
}

@test "Local heap defaults: OZONE_HEAPSIZE_MAX overrides default heap" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export OZONE_HEAPSIZE_MAX=1024

  ozone_finalize_heap

  [[ "${OZONE_OPTS}" =~ (^|[[:space:]])-Xmx1024m([[:space:]]|$) ]]
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]
}

@test "Local heap defaults: OZONE_HEAPSIZE_MIN suppresses conflicting default Xmx" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export OZONE_HEAPSIZE_MIN=1g

  ozone_finalize_heap

  [[ "${OZONE_OPTS}" =~ (^|[[:space:]])-Xms1g([[:space:]]|$) ]]
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
}

@test "Local heap defaults: explicit -Xmx in OZONE_OPTS overrides default heap" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export OZONE_OPTS="-Xmx2g"

  ozone_finalize_heap

  [[ "${OZONE_OPTS}" =~ (^|[[:space:]])-Xmx2g([[:space:]]|$) ]]
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]
}

@test "Local heap defaults: MaxRAMPercentage in OZONE_OPTS suppresses default heap" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export OZONE_OPTS="-XX:MaxRAMPercentage=60.0"

  ozone_finalize_heap

  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]
}

@test "Local heap defaults: JAVA_TOOL_OPTIONS, _JAVA_OPTIONS, and JDK_JAVA_OPTIONS suppress default heap" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export JAVA_TOOL_OPTIONS="-Xmx768m"

  ozone_finalize_heap
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]

  clear_heap_env
  export OZONE_SUBCMD=local
  export _JAVA_OPTIONS="-XX:MaxHeapSize=256m"

  ozone_finalize_heap
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]

  clear_heap_env
  export OZONE_SUBCMD=local
  export JDK_JAVA_OPTIONS="-Xms128m"

  ozone_finalize_heap
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
}

@test "Local heap defaults: quoted heap flags and JDK_JAVA_OPTIONS @argfile suppress defaults" {
  clear_heap_env
  export OZONE_SUBCMD=local
  export JAVA_TOOL_OPTIONS='"-Xmx1g"'

  ozone_finalize_heap
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]

  clear_heap_env
  export OZONE_SUBCMD=local
  export JDK_JAVA_OPTIONS="@/tmp/custom-jvm.args"

  ozone_finalize_heap
  [[ ! "${OZONE_OPTS}" =~ -Xmx512m ]]
  [[ ! "${OZONE_OPTS}" =~ -Xms64m ]]
}
