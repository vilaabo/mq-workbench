plugins {
    application
    alias(libs.plugins.shadow)
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(libs.ibm.mq.allclient)

    // HTTP API
    implementation(libs.javalin)
    implementation(libs.jackson.databind)
    implementation(libs.slf4j.simple)

    // OpenAPI-спека генерируется annotation-процессором из @OpenApi на хендлерах; UI на /swagger.
    // Плагин тянет Swagger UI 3.x (2021) — подключаем актуальный webjar
    implementation(libs.javalin.openapi.plugin)
    implementation(libs.javalin.swagger.plugin)
    annotationProcessor(libs.javalin.openapi.processor)
    implementation(libs.swagger.ui)

    testImplementation(libs.junit.jupiter)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

application {
    mainClass = "me.waldemar.mqworkbench.MqWorkbench"
}

// версия (gradle.properties, в релизе — -Pversion=<тег>) попадает в jar: /health и OpenAPI берут её оттуда
val appVersion = project.version.toString()
tasks.processResources {
    // локальная копия: лямбда не должна держать ссылку на скрипт (configuration cache)
    val version = appVersion
    inputs.property("version", version)
    filesMatching("mq-workbench.properties") {
        expand(mapOf("version" to version))
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform()
}

tasks.shadowJar {
    archiveFileName.set("mq-workbench.jar")
    mergeServiceFiles()
    manifest {
        attributes("Implementation-Title" to "mq-workbench", "Implementation-Version" to appVersion)
    }
    // IBM MQ jars are signed; their signature files become invalid after merging.
    exclude("META-INF/*.SF")
    exclude("META-INF/*.DSA")
    exclude("META-INF/*.RSA")
}
