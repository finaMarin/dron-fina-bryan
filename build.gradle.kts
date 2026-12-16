plugins {
    kotlin("jvm") version "2.4.21"
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    testImplementation(kotlin("test"))
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass = "com.tello.hub.broker.BrokerMainKt"
}

tasks.test {
    useJUnitPlatform()
}

tasks.register<JavaExec>("runBroker") {
    group = "application"
    description = "Run the Tello broker."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "com.tello.hub.broker.BrokerMainKt"
}

tasks.register<JavaExec>("runClient") {
    group = "application"
    description = "Run a Tello client."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "com.tello.hub.client.ClientMainKt"
    standardInput = System.`in`
}

tasks.register<JavaExec>("runSimulator") {
    group = "application"
    description = "Run the local Tello simulator."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "com.tello.hub.simulator.TelloSimulator"
    standardInput = System.`in`
}

tasks.register<JavaExec>("createUser") {
    group = "application"
    description = "Add a user to config/users.db without exposing the password in arguments."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "com.tello.hub.broker.security.CreateUserMainKt"
    standardInput = System.`in`
    doFirst {
        val username = providers.gradleProperty("username").orNull
            ?: throw GradleException("Pass the account name with -Pusername=<name>")
        args(username)
    }
}
