# Flink 2.2.1 + connector jars cho cả JobManager, TaskManager và SQL Gateway.
#
# Vì sao 2.2.1 chứ không 2.3.0: mỗi connector phải có build chính thức cho đúng dòng Flink
# (Ruling Task 10). 2.3.0 chỉ có Fluss/Iceberg/agents; CDC và JDBC dừng ở 2.2.
FROM apache/flink:2.2.1

ARG MAVEN=https://repo1.maven.org/maven2
ARG FLUSS_VERSION=1.0.0
ARG ICEBERG_VERSION=1.12.0
# WORKAROUND(iceberg-aws 1.10.1 cần software.amazon.awssdk.http.apache trong bundle; bundle 1.12.0 chỉ có apache5,
# lỗi NoClassDefFoundError ApacheHttpClient$Builder, xem docs/spikes/2026-11-27-tiering-iceberg.md;
# bỏ khi Fluss bundle Iceberg >= 1.12 hoặc tiering chạy tách image khỏi iceberg-flink-runtime 1.12)
# Tiering của Fluss: jar job + lake connector Iceberg (Fluss 1.0.0 bundle Iceberg 1.10.1) + S3FileIO cùng bản 1.10.1.
ARG ICEBERG_FLUSS_VERSION=1.10.1
ARG CDC_VERSION=3.7.0-2.2
ARG JDBC_VERSION=4.1.0-2.2
ARG PG_DRIVER_VERSION=42.7.7
# WORKAROUND(flink-connector-jdbc-core 4.1.0-2.2 khai openlineage-java làm dependency nhưng jar jdbc-core/jdbc-postgres không
# bundle nó: SQL Gateway lỗi "NoClassDefFoundError io/openlineage/client/utils/jdbc/JdbcExtractor" khi nộp INSERT vào sink jdbc,
# xem docs/spikes/2026-11-27-sink-alerts.md; remove when `flink-connector-jdbc-core` bản mới hơn 4.1.0-2.2 nộp được INSERT sink jdbc từ SQL Gateway khi xoá dòng fetch openlineage-java khỏi image: thử bằng build không có jar đó).
# Phiên bản = openlineage.version trong flink-connector-jdbc-parent 4.1.0-2.2.
ARG OPENLINEAGE_VERSION=1.32.0
# Iceberg Flink runtime không bundle Hadoop, nhưng catalog Iceberg vẫn cần
# org.apache.hadoop.conf.Configuration khi khởi tạo FileIO.
ARG HADOOP_VERSION=3.4.1

USER root
RUN set -eux; \
    lib=/opt/flink/lib; \
    fetch() { curl -fsSL -o "$lib/$(basename "$1")" "$1"; }; \
    fetch "$MAVEN/org/apache/fluss/fluss-flink-2.2/$FLUSS_VERSION/fluss-flink-2.2-$FLUSS_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-flink-runtime-2.2/$ICEBERG_VERSION/iceberg-flink-runtime-2.2-$ICEBERG_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_FLUSS_VERSION/iceberg-aws-bundle-$ICEBERG_FLUSS_VERSION.jar"; \
    fetch "$MAVEN/org/apache/fluss/fluss-lake-iceberg/$FLUSS_VERSION/fluss-lake-iceberg-$FLUSS_VERSION.jar"; \
    fetch "$MAVEN/org/apache/iceberg/iceberg-aws/$ICEBERG_FLUSS_VERSION/iceberg-aws-$ICEBERG_FLUSS_VERSION.jar"; \
    mkdir -p /opt/flink/tiering; \
    curl -fsSL -o "/opt/flink/tiering/fluss-flink-tiering-$FLUSS_VERSION.jar" "$MAVEN/org/apache/fluss/fluss-flink-tiering/$FLUSS_VERSION/fluss-flink-tiering-$FLUSS_VERSION.jar"; \
    fetch "$MAVEN/org/apache/flink/flink-sql-connector-postgres-cdc/$CDC_VERSION/flink-sql-connector-postgres-cdc-$CDC_VERSION.jar"; \
    fetch "$MAVEN/org/apache/flink/flink-connector-jdbc-core/$JDBC_VERSION/flink-connector-jdbc-core-$JDBC_VERSION.jar"; \
    fetch "$MAVEN/org/apache/flink/flink-connector-jdbc-postgres/$JDBC_VERSION/flink-connector-jdbc-postgres-$JDBC_VERSION.jar"; \
    fetch "$MAVEN/org/postgresql/postgresql/$PG_DRIVER_VERSION/postgresql-$PG_DRIVER_VERSION.jar"; \
    fetch "$MAVEN/io/openlineage/openlineage-java/$OPENLINEAGE_VERSION/openlineage-java-$OPENLINEAGE_VERSION.jar"; \
    fetch "$MAVEN/org/apache/hadoop/hadoop-client-api/$HADOOP_VERSION/hadoop-client-api-$HADOOP_VERSION.jar"; \
    fetch "$MAVEN/org/apache/hadoop/hadoop-client-runtime/$HADOOP_VERSION/hadoop-client-runtime-$HADOOP_VERSION.jar"; \
    ls -l "$lib"

# Named volume flink-checkpoints chỉ kế thừa chủ sở hữu từ thư mục có sẵn trong image;
# thiếu bước này nó thuộc root và job không tạo được thư mục checkpoint (user flink = 9999).
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints

USER flink
