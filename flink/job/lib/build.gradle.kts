plugins {
    `java-library`
    application
    id("com.gradleup.shadow") version "9.0.0-beta12"
}

repositories {
    mavenCentral()
    maven {
        url = uri("https://packages.confluent.io/maven/")
    }
}

dependencies {
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.clients)
    implementation(libs.flink.connector.kafka)
    implementation(libs.flink.avro.confluent.registry)
    implementation(libs.flink.table.api.java)
    implementation(libs.flink.table.runtime)

    implementation(libs.iceberg.flink.runtime)
    implementation(libs.iceberg.aws.bundle)

    implementation(libs.schema.registry.client)
    implementation(libs.kafka.avro.serializer)

    implementation(libs.avro)

    implementation(libs.hadoop.common)
}

application {
    mainClass.set("org.example.DynamicIcebergSinkJob")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(11)
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform()
}

tasks.shadowJar {
    archiveBaseName.set("flink-kafka-iceberg-job")
    archiveClassifier.set("")
    archiveVersion.set("")
    isZip64 = true
    mergeServiceFiles()
}
