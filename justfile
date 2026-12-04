# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Apache Cassandra Fuzz - Task Runner
# https://github.com/casey/just

# Default recipe: list available recipes
default:
    @just --list

# Compile the project
build:
    ./gradlew classes testClasses

# Run tests
test *args:
    ./gradlew test {{ args }}

# Full verification: format + license check (RAT) + checkstyle + spotbugs + tests + coverage + javadoc
check *args: lint
    ./gradlew check javadoc {{ args }}

# Format all source files, apply Apache license headers, and sync doc snippets
lint *args:
    ./gradlew spotlessApply syncDocs {{ args }}

# Publish artifacts to local Maven repository (~/.m2/repository)
install:
    ./gradlew install

# Clean build artifacts
clean:
    ./gradlew clean
