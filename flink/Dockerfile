FROM eclipse-temurin:17-jdk AS builder

WORKDIR /build
COPY job/gradlew job/gradlew
COPY job/gradle job/gradle
COPY job/settings.gradle.kts job/settings.gradle.kts
COPY job/gradle.properties job/gradle.properties
COPY job/lib/build.gradle.kts job/lib/build.gradle.kts
COPY job/lib/src job/lib/src

RUN cd job && chmod +x gradlew && ./gradlew :lib:shadowJar --no-daemon

FROM flink:1.20

RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop && \
    cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/

EXPOSE 8081

COPY start-cluster.sh /opt/start-cluster.sh
RUN chmod +x /opt/start-cluster.sh

COPY --from=builder /build/job/lib/build/libs/flink-kafka-iceberg-job.jar /opt/flink/usrlib/flink-kafka-iceberg-job.jar

CMD ["/opt/start-cluster.sh"]
