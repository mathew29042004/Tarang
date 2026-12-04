# Flink 2.1 with RocksDB, the S3 filesystem (checkpoints), Paimon (+ the Hadoop classes its
# catalog needs) and the TARANG job jar. Build context: repo root. Run `make jar` first.

# Paimon needs org.apache.hadoop.conf.Configuration even without HDFS. The usual answer is
# flink-shaded-hadoop-2-uber, but it bundles an old commons-cli that shadows Flink's own and
# breaks `standalone-job --fromSavepoint` (NoSuchMethodError on CommandLine.hasOption(Option)).
# Strip it out. See docs/INCIDENTS.md.
FROM maven:3-eclipse-temurin-21 AS hadoop
RUN mkdir /x && cd /x && \
    curl -fsSLo /h.jar https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar && \
    jar xf /h.jar && rm -rf org/apache/commons/cli META-INF/*.SF META-INF/*.RSA META-INF/*.DSA && \
    jar cfm /hadoop-uber-nocli.jar META-INF/MANIFEST.MF -C /x .

FROM flink:2.1.2-java21
ARG PAIMON_VERSION=1.4.1
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop /opt/flink/usrlib && \
    cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/ && \
    wget -q -P /opt/flink/lib \
      https://repo1.maven.org/maven2/org/apache/paimon/paimon-flink-2.1/${PAIMON_VERSION}/paimon-flink-2.1-${PAIMON_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/paimon/paimon-s3/${PAIMON_VERSION}/paimon-s3-${PAIMON_VERSION}.jar
COPY --from=hadoop /hadoop-uber-nocli.jar /opt/flink/lib/flink-shaded-hadoop-2-uber-nocli.jar
COPY deploy/flink/config.yaml /opt/flink/conf/config.yaml
COPY flink-jobs/target/tarang-flink-jobs-0.1.0.jar /opt/flink/usrlib/tarang.jar
COPY --chmod=755 deploy/flink/start-job.sh /opt/flink/bin/start-job.sh
