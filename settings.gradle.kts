plugins {
    // автоматически скачивает JDK 21 для toolchain, если его нет на машине
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "mq-workbench"
include("app")
