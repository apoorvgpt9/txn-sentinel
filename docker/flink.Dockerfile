# Flink 1.20 (LTS) + Kafka SQL connector + a tiny MEDIAN UDAF (Flink 1.20 has no built-in median).
FROM eclipse-temurin:17.0.13_11-jdk-jammy AS udf
COPY --from=flink:1.20.0-scala_2.12-java17 /opt/flink/lib /flinklib
COPY infra/flink/udf /src
RUN mkdir /out && javac -cp "/flinklib/*" -d /out /src/sentinel/*.java && jar cf /sentinel-udf.jar -C /out .

FROM flink:1.20.0-scala_2.12-java17
ADD --chown=flink:flink \
    --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    /opt/flink/lib/
COPY --from=udf --chown=flink:flink /sentinel-udf.jar /opt/flink/lib/
# Named volume for checkpoints/savepoints inherits this ownership on first use.
RUN mkdir -p /flink-data && chown flink:flink /flink-data
