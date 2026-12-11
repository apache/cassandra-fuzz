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

package org.apache.cassandra.fuzz.build

import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction

abstract class DocSnippetsTask : DefaultTask() {
    @get:InputFiles
    @get:PathSensitive(PathSensitivity.RELATIVE)
    abstract val snippetSources: ConfigurableFileCollection

    @get:InputFiles
    @get:PathSensitive(PathSensitivity.RELATIVE)
    abstract val markdownFiles: ConfigurableFileCollection

    @get:Input
    abstract val checkOnly: Property<Boolean>

    @TaskAction
    fun execute() {
        val regions = extractRegions()
        syncOrCheckMarkdown(regions)
    }

    private fun extractRegions(): Map<String, String> {
        val startRegex = Regex("""^\s*//\s*@start\s+region="([^"]+)"\s*$""")
        val endRegex = Regex("""^\s*//\s*@end\s*$""")
        val regions = linkedMapOf<String, String>()

        for (file in snippetSources.files.sorted()) {
            if (!file.isFile) continue
            var activeRegion: String? = null
            val buffer = mutableListOf<String>()
            for (line in file.readLines()) {
                val startMatch = startRegex.matchEntire(line)
                if (startMatch != null) {
                    val name = startMatch.groupValues[1]
                    if (activeRegion != null) {
                        throw GradleException("Nested @start region \"$name\" inside \"$activeRegion\" in ${file.path}")
                    }
                    activeRegion = name
                    buffer.clear()
                } else if (endRegex.matches(line) && activeRegion != null) {
                    val existing = regions.put(activeRegion, dedent(buffer))
                    if (existing != null) {
                        throw GradleException("Duplicate snippet region \"$activeRegion\" in ${file.path}")
                    }
                    activeRegion = null
                    buffer.clear()
                } else if (activeRegion != null) {
                    buffer.add(line)
                }
            }
            if (activeRegion != null) {
                throw GradleException("Unclosed @start region \"$activeRegion\" in ${file.path}")
            }
        }
        return regions
    }

    private fun syncOrCheckMarkdown(regions: Map<String, String>) {
        val openRegex = Regex("""^\s*<!--\s*snippet:\s*([A-Za-z0-9._-]+)\s*-->\s*$""")
        val closeRegex = Regex("""^\s*<!--\s*end-snippet\s*-->\s*$""")
        val outOfDate = mutableListOf<String>()

        for (md in markdownFiles.files.sorted()) {
            if (!md.isFile) continue
            val original = md.readText()
            val result = StringBuilder()
            var insideSnippet: String? = null
            for (line in original.lines()) {
                if (insideSnippet != null) {
                    if (closeRegex.matches(line)) {
                        result.append(line).append('\n')
                        insideSnippet = null
                    }
                    continue
                }
                val openMatch = openRegex.matchEntire(line)
                if (openMatch != null) {
                    val name = openMatch.groupValues[1]
                    val code = regions[name]
                        ?: throw GradleException("Unknown snippet region \"$name\" referenced in ${md.path}")
                    result.append(line).append('\n')
                    result.append("```java\n").append(code).append("\n```\n")
                    insideSnippet = name
                } else {
                    result.append(line).append('\n')
                }
            }
            if (insideSnippet != null) {
                throw GradleException("Unclosed snippet \"$insideSnippet\" in ${md.path}")
            }
            val updated = result.toString().removeSuffix("\n")
            if (updated != original) {
                if (checkOnly.get()) {
                    outOfDate.add(md.name)
                } else {
                    md.writeText(updated)
                }
            }
        }
        if (outOfDate.isNotEmpty()) {
            throw GradleException(
                "Documentation snippets are out of date in ${outOfDate.joinToString(", ")}. Run `just lint` to sync.",
            )
        }
    }

    private fun dedent(lines: List<String>): String {
        val minIndent = lines
            .filter { it.isNotBlank() }
            .minOfOrNull { line -> line.indexOfFirst { !it.isWhitespace() }.let { if (it < 0) 0 else it } }
            ?: 0
        return lines.joinToString("\n") { line ->
            if (line.isBlank()) "" else line.drop(minIndent)
        }
    }
}
