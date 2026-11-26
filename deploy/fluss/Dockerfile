# Fluss 1.0.0 + jar phụ cho plugin Iceberg (tiering sang Iceberg qua Lakekeeper + Silo).
# Nguồn: doc Fluss 1.0 "Lakekeeper" (hadoop-apache vào plugins/iceberg) và "Deploying Streaming Lakehouse"
# (iceberg-aws + iceberg-aws-bundle, khớp bản Iceberg 1.10.1 mà Fluss bundle).
FROM apache/fluss:1.0.0

ARG MAVEN=https://repo1.maven.org/maven2
ARG ICEBERG_FLUSS_VERSION=1.10.1

USER root
RUN set -eux; \
    d=/opt/fluss/plugins/iceberg; \
    curl -fsSL -o "$d/hadoop-apache-3.3.5-2.jar" "$MAVEN/io/trino/hadoop/hadoop-apache/3.3.5-2/hadoop-apache-3.3.5-2.jar"; \
    curl -fsSL -o "$d/iceberg-aws-$ICEBERG_FLUSS_VERSION.jar" "$MAVEN/org/apache/iceberg/iceberg-aws/$ICEBERG_FLUSS_VERSION/iceberg-aws-$ICEBERG_FLUSS_VERSION.jar"; \
    curl -fsSL -o "$d/iceberg-aws-bundle-$ICEBERG_FLUSS_VERSION.jar" "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_FLUSS_VERSION/iceberg-aws-bundle-$ICEBERG_FLUSS_VERSION.jar"; \
    chown fluss:fluss "$d"/*.jar; \
    ls -l "$d"
