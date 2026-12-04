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

import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsTask

plugins {
    `java-library`
    `maven-publish`
    signing
    checkstyle
    jacoco
    id("com.diffplug.spotless") version "8.4.0"
    id("com.github.spotbugs") version "6.4.4"
    id("net.ltgt.errorprone") version "4.1.0"
    id("org.nosphere.apache.rat") version "0.8.1"
    id("doc-snippets")
}

val fuzzGroup = providers.gradleProperty("fuzz_group").get()
val fuzzArtifactId = providers.gradleProperty("fuzz_artifactId").get()
val fuzzVersion = providers.gradleProperty("fuzz_version").get()

group = fuzzGroup
version = fuzzVersion

repositories {
    mavenCentral()
}

java {
    withJavadocJar()
    withSourcesJar()
}

dependencies {
    compileOnly(libs.spotbugs.annotations)
    testCompileOnly(libs.spotbugs.annotations)

    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)

    errorprone(libs.errorprone.core)
}

// Compile to JDK 21 bytecode & API while running Gradle and tests on JDK 25+
tasks.withType<JavaCompile>().configureEach {
    options.release.set(21)
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:deprecation", "-Xlint:unchecked", "-Werror", "-parameters"))
}

tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).apply {
        encoding = "UTF-8"
        addStringOption("Xdoclint:none", "-quiet")
    }
}

// Include Apache LICENSE and NOTICE in all published JARs
tasks.withType<Jar>().configureEach {
    from(rootProject.file("LICENSE.txt")) {
        into("META-INF")
        rename { "LICENSE" }
    }
    from(rootProject.file("NOTICE.txt")) {
        into("META-INF")
        rename { "NOTICE" }
    }
}

spotless {
    isEnforceCheck = false
    java {
        licenseHeaderFile(rootProject.file("config/spotless/apache-license.java"))
        palantirJavaFormat()
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts")
        licenseHeaderFile(
            rootProject.file("config/spotless/apache-license.java"),
            "(plugins|import|rootProject|//)",
        )
        trimTrailingWhitespace()
        endWithNewline()
    }
}

tasks.rat {
    excludes.addAll(
        listOf(
            "**/build/**",
            "**/.gradle/**",
            ".idea/**",
            "*.iml",
            ".project",
            ".classpath",
            ".factorypath",
            ".settings/**",
            "bin/**",
            "**/*.md",
            ".gitignore",
            "LICENSE.txt",
            "NOTICE.txt",
            "gradlew",
            "gradlew.bat",
            "gradle/wrapper/**",
            "config/spotless/**",
        ),
    )
    val ratExcludes = layout.projectDirectory.file(".rat-excludes.txt").asFile
    if (ratExcludes.exists()) {
        excludeFile.set(ratExcludes)
    }
    mustRunAfter("spotlessApply")
}

checkstyle {
    toolVersion = libs.versions.checkstyle.get()
    configDirectory = rootProject.file("config/checkstyle")
}

tasks.named<Checkstyle>("checkstyleTest") {
    configFile = rootProject.file("config/checkstyle/checkstyle-test.xml")
}

spotbugs {
    toolVersion = "4.9.8"
    effort = Effort.MAX
    reportLevel = Confidence.MEDIUM
}

tasks.withType<SpotBugsTask>().configureEach {
    reports.create("html") { required = true }
    reports.create("xml") { required = false }
}

tasks.named<SpotBugsTask>("spotbugsMain") {
    excludeFilter = rootProject.file("config/spotbugs/main-exclusion.xml")
}

tasks.named<SpotBugsTask>("spotbugsTest") {
    excludeFilter = rootProject.file("config/spotbugs/test-exclusion.xml")
}

tasks.named<Test>("test") {
    useJUnitPlatform()
    maxParallelForks = (Runtime.getRuntime().availableProcessors() / 2).coerceAtLeast(1)
    minHeapSize = "512m"
    maxHeapSize = "1g"
    jvmArgs("-XX:+HeapDumpOnOutOfMemoryError", "-XX:HeapDumpPath=${layout.buildDirectory.get().asFile}")
    finalizedBy(tasks.named("jacocoTestReport"))
}

val testTaskExcluded =
    gradle.startParameter.excludedTaskNames.any { it == "test" || it.endsWith(":test") }

tasks.named<JacocoReport>("jacocoTestReport") {
    dependsOn(tasks.named("test"))
    enabled = !testTaskExcluded
    reports {
        xml.required = true
        html.required = true
    }
}

tasks.named("check") {
    dependsOn("spotlessApply")
    dependsOn("rat")
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            artifactId = fuzzArtifactId
            from(components["java"])

            pom {
                name.set("Apache Cassandra Fuzz")
                description.set("Property-based testing and fuzzing utilities for Apache Cassandra")
                url.set("https://cassandra.apache.org/")
                inceptionYear.set("2026")
                licenses {
                    license {
                        name.set("The Apache Software License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                    }
                }
                developers {
                    developer {
                        name.set("The Apache Cassandra Developers")
                        email.set("dev@cassandra.apache.org")
                        organization.set("Apache Software Foundation")
                        organizationUrl.set("https://www.apache.org/")
                    }
                }
                scm {
                    connection.set("scm:https://gitbox.apache.org/repos/asf/cassandra-fuzz.git")
                    developerConnection.set("scm:https://gitbox.apache.org/repos/asf/cassandra-fuzz.git")
                    url.set("https://gitbox.apache.org/repos/asf?p=cassandra-fuzz.git;a=tree")
                }
            }

            pom.withXml {
                val parentNode = asNode().appendNode("parent")
                parentNode.appendNode("groupId", "org.apache")
                parentNode.appendNode("artifactId", "apache")
                parentNode.appendNode("version", "33")
            }
        }
    }

    repositories {
        maven {
            name = "apache"
            val isSnapshot = version.toString().endsWith("-SNAPSHOT")
            url = uri(
                if (isSnapshot) {
                    "https://repository.apache.org/content/repositories/snapshots"
                } else {
                    "https://repository.apache.org/service/local/staging/deploy/maven2"
                },
            )
            credentials {
                username = findProperty("apache.nexus.username")?.toString()
                    ?: System.getenv("APACHE_NEXUS_USERNAME")
                password = findProperty("apache.nexus.password")?.toString()
                    ?: System.getenv("APACHE_NEXUS_PASSWORD")
            }
        }
    }
}

signing {
    isRequired = !version.toString().endsWith("-SNAPSHOT") && gradle.taskGraph.hasTask("publish")
    sign(publishing.publications["mavenJava"])
}

tasks.register("install") {
    group = "publishing"
    description = "Publishes Maven publication to the local Maven repository."
    dependsOn(tasks.named("publishToMavenLocal"))
}
