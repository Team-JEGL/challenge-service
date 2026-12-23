plugins {
    kotlin("jvm") version "2.4.21"
    id("org.springframework.boot") version "4.2.0"
    id("org.jetbrains.kotlinx.kover") version "0.9.11"
    id("org.jlleitschuh.gradle.ktlint") version "14.2.0"
}

group = "com.github.teamjegl"
version = "0.1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(25)
    compilerOptions {
        freeCompilerArgs.add("-Xannotation-default-target=param-property")
    }
}

val detektCli by configurations.creating {
    isCanBeConsumed = false
    isTransitive = false
}

dependencies {
    implementation(platform("org.springframework.boot:spring-boot-dependencies:4.2.0"))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.springframework.boot:spring-boot-starter-security-oauth2-resource-server")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("tools.jackson.module:jackson-module-kotlin")
    implementation(kotlin("reflect"))
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testImplementation("com.networknt:json-schema-validator:2.0.8")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    detektCli("io.gitlab.arturbosch.detekt:detekt-cli:1.23.8:all")
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

ktlint {
    version.set("1.8.0")
}

kover {
    useJacoco("0.8.14")
    reports {
        verify {
            rule {
                minBound(80)
            }
        }
    }
}

val detekt by tasks.registering(JavaExec::class) {
    classpath = detektCli
    mainClass.set("io.gitlab.arturbosch.detekt.cli.Main")
    args("--input", "src", "--build-upon-default-config", "--config", "config/detekt.yml")
}

tasks.check {
    dependsOn(detekt, tasks.koverVerify)
}
