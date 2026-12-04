/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.apache.cassandra.fuzz.build.DocSnippetsTask
import org.gradle.api.tasks.javadoc.Javadoc
import org.gradle.external.javadoc.StandardJavadocDocletOptions

val exampleSnippetFiles = fileTree("src/test/java") { include("**/*Examples*.java") }

tasks.withType<Javadoc>().configureEach {
    inputs.files(exampleSnippetFiles).withPathSensitivity(PathSensitivity.RELATIVE)
    (options as StandardJavadocDocletOptions).apply {
        addStringOption("-snippet-path", layout.projectDirectory.dir("src/test/java").asFile.absolutePath)
    }
}

val syncDocs = tasks.register<DocSnippetsTask>("syncDocs") {
    group = "documentation"
    description = "Syncs Markdown documentation snippets from tested Java example files."
    snippetSources.from(exampleSnippetFiles)
    markdownFiles.from(layout.projectDirectory.file("README.md"))
    checkOnly.set(false)
    mustRunAfter("spotlessApply")
}

val checkDocs = tasks.register<DocSnippetsTask>("checkDocs") {
    group = "verification"
    description = "Verifies Markdown documentation snippets match tested Java example files."
    snippetSources.from(exampleSnippetFiles)
    markdownFiles.from(layout.projectDirectory.file("README.md"))
    checkOnly.set(true)
    mustRunAfter(syncDocs, "spotlessApply")
}

tasks.named("check") {
    dependsOn(checkDocs)
}
